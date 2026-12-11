"""Fast per-disk engine: journaled in-place edits, linear compaction, snapshots.

This replaces the per-request whole-image temp copy used by the original HTTP
path while preserving every on-disk FAT16 invariant the API promises:

* Mutations edit ``<name>.img`` directly through a journaled file proxy; every
  overwritten BPB sector's original bytes are appended to the undo journal
  *before* the write reaches the kernel.  A failed transaction is rolled back
  in-process; a hard-stopped process is recovered at startup
  (:func:`app.fat16.journal.recover_journal`).
* Compaction uses the proven single-spare permutation but with an O(1)
  predecessor index instead of an O(clusters) scan per moved cluster, and all
  I/O is bounded-chunked.
* Slow ``/export`` and file reads use a :class:`Snapshot` that reconstructs the
  committed image version at request start from the undo chain.  Snapshot
  streaming takes no writer lock for its duration, so long slow pulls never
  block small writes/deletes/queries and every export is a coherent,
  re-importable image.
* The cached :class:`~app.fat16.parser.ParsedImage` is swapped atomically after
  each commit; query endpoints serve that cache instead of re-parsing a file
  that a concurrent transaction may be mid-edit on.

Memory scales with the FAT entry count (bounded by FAT16's 65524 clusters) and
the small undo index of modified sectors -- never with the image byte length.
"""

from __future__ import annotations

import os
import threading
from typing import Callable, Iterator, Optional

from .editor import FatEditor
from .errors import AllocationError, DirectoryError, FatError
from .journal import Journal, journal_path, recover_journal
from .parser import Entry, ParsedImage, parse_image
from .geometry import FAT_BAD, FAT_FREE, FIRST_DATA_CLUSTER

COPY_CHUNK = 64 * 1024


class JournaledFile:
    """File-like proxy that journals sector before-images on every write."""

    def __init__(self, raw, engine: "DiskEngine"):
        self._raw = raw
        self._eng = engine
        self._pos = 0

    # -- positioning / I/O ------------------------------------------------
    def seek(self, offset: int, whence: int = 0) -> int:
        new = self._raw.seek(offset, whence)
        if whence == 0:
            self._pos = offset
        elif whence == 1:
            self._pos += offset
        else:
            self._pos = new
        return new

    def tell(self) -> int:
        return self._raw.tell()

    def read(self, n: int = -1) -> bytes:
        data = self._raw.read(n)
        self._pos = self._raw.tell()
        return data

    def write(self, data: bytes) -> int:
        if not data:
            return 0
        self._eng.journal_write(self._pos, data)
        view = memoryview(data)
        written = 0
        while written < len(data):
            n = self._raw.write(view[written:])
            if not n:
                raise OSError("short write to FAT16 image")
            written += n
        self._pos += written
        return written

    def flush(self) -> None:
        self._raw.flush()

    def close(self) -> None:
        self._raw.close()

    def fileno(self) -> int:
        return self._raw.fileno()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class FastEditor(FatEditor):
    """FatEditor with O(1) chain-predecessor lookup during compaction."""

    def __init__(self, path: str, parsed: ParsedImage, journaled: JournaledFile):
        super().__init__(path, parsed)
        self.f = journaled
        self.tmp_path = None
        max_c = parsed.geo.max_cluster
        self._pred = [-1] * (max_c + 1)
        for c in range(2, max_c + 1):
            v = self.fat[c]
            if 2 <= v <= max_c:
                self._pred[v] = c

    def patch_fat(self, cluster: int, value: int) -> None:
        old = self.fat[cluster]
        super().patch_fat(cluster, value)
        max_c = self.geo.max_cluster
        if 2 <= old <= max_c and self._pred[old] == cluster:
            self._pred[old] = -1
        if 2 <= value <= max_c:
            self._pred[value] = cluster

    def _predecessor_of(self, cluster: int) -> Optional[int]:
        p = self._pred[cluster]
        return p if p >= 0 else None

    def compact(self) -> None:
        fast_compact(self)


def fast_compact(ed: FastEditor) -> None:
    """Relocate every allocated cluster to a dense prefix in O(N) metadata.

    Uses the single-spare permutation (at most one free cluster as scratch;
    each cluster payload is copied a constant number of times).  FAT topology
    is tracked in memory and both FAT copies are rewritten once at the end, so
    a tens-of-thousands-cluster volume needs only O(moves) payload copies and
    a handful of bulk writes rather than tens of thousands of 2-byte syscalls.
    Directory first-cluster / "." / ".." fields are patched immediately.  The
    engine re-parses the image after commit.
    """
    geo = ed.geo
    fat = ed.fat
    max_c = geo.max_cluster
    targets = [
        c for c in range(FIRST_DATA_CLUSTER, max_c + 1)
        if fat[c] != FAT_FREE and fat[c] != FAT_BAD
    ]
    if not targets:
        return
    free = [
        c for c in range(FIRST_DATA_CLUSTER, max_c + 1)
        if fat[c] == FAT_FREE
    ]
    if not free:
        raise AllocationError(
            "compaction requires at least one free cluster as scratch space",
        )

    # Local predecessor index, maintained together with the in-memory FAT.
    pred = [-1] * (max_c + 1)
    for c in range(FIRST_DATA_CLUSTER, max_c + 1):
        v = fat[c]
        if FIRST_DATA_CLUSTER <= v <= max_c:
            pred[v] = c

    def set_fat(c: int, v: int) -> None:
        old = fat[c]
        fat[c] = v & 0xFFFF
        if FIRST_DATA_CLUSTER <= old <= max_c and pred[old] == c:
            pred[old] = -1
        if FIRST_DATA_CLUSTER <= v <= max_c:
            pred[v] = c

    # Current chain-head -> owning directory entry; re-keyed as heads move.
    head_entry: dict[int, Entry] = dict(ed.parsed.entries_by_head)

    def move(src: int, dst: int) -> None:
        if fat[dst] != FAT_FREE:
            raise AllocationError(
                f"move target {dst} is not free", cluster=dst,
            )
        pred_src = pred[src]
        is_head = pred_src == -1
        old_next = fat[src]
        entry: Optional[Entry] = None
        if is_head:
            entry = head_entry.pop(src, None)
            if entry is None:
                entry = ed._chain_head_owner_entry(src)
        # 1) payload (bounded chunks, journaled destination sectors)
        ed.copy_cluster(src, dst)
        # 2) FAT topology in memory; the bulk FAT write happens after the loop
        set_fat(dst, old_next)
        if is_head:
            if entry is None:
                raise DirectoryError(
                    f"chain head cluster {src} has no owning directory entry",
                    cluster=src,
                )
            # patch the owning directory entry's first cluster on disk
            ed.patch_first_cluster(entry.entry_offset, dst)
            entry.first_cluster = dst
            if entry.is_dir:
                # The directory's own "."/".." slots travel with its cluster;
                # shift their absolute offsets and fix "." self-pointer.
                delta = geo.cluster_offset(dst) - geo.cluster_offset(src)
                if entry.dot_offset is not None:
                    entry.dot_offset += delta
                    ed.patch_first_cluster(entry.dot_offset, dst)
                if entry.dotdot_offset is not None:
                    entry.dotdot_offset += delta
                for child in entry.children:
                    child.entry_offset += delta
                    if child.is_dir and child.dotdot_offset is not None:
                        # child subdirectory's ".." points at this parent head
                        ed.patch_first_cluster(child.dotdot_offset, dst)
            head_entry[dst] = entry
        else:
            # rewire the predecessor's FAT pointer to the new location
            set_fat(pred_src, dst)
        # 3) release the old cluster in the in-memory FAT
        set_fat(src, FAT_FREE)

    spare = free[0]
    loc = list(targets)  # loc[i] = current cluster holding target i's payload
    for i, dst in enumerate(
        range(FIRST_DATA_CLUSTER, FIRST_DATA_CLUSTER + len(targets))
    ):
        src = loc[i]
        if src == dst:
            continue
        if fat[dst] == FAT_FREE:
            move(src, dst)
            loc[i] = dst
            spare = src  # src is now free and becomes the scratch cluster
            continue
        # dst is occupied by a not-yet-placed target: evict it into spare
        occupant = dst
        move(occupant, spare)
        for j in range(i + 1, len(targets)):
            if loc[j] == occupant:
                loc[j] = spare
                break
        move(src, dst)
        loc[i] = dst
        spare = src  # the second move released src; keep a known-free spare

    # Publish the finalized FAT to both copies in one bulk write each.  The
    # proxy journals every touched FAT sector's before-image for rollback and
    # snapshot reconstruction.
    ed.flush_fats()


class Snapshot:
    """A coherent point-in-time view of one disk image."""

    def __init__(self, engine: "DiskEngine", base_txid: int):
        self.eng = engine
        self.base_txid = base_txid
        self.ifd = os.open(engine.path, os.O_RDONLY)
        self.jfd = os.open(engine.jpath, os.O_RDONLY)
        self.size = os.fstat(self.ifd).st_size
        self._closed = False

    def _revert(self, sector_off: int) -> Optional[bytes]:
        rec = self.eng.find_revert_record(sector_off, self.base_txid)
        if rec is None:
            return None
        joff, length = rec
        return os.pread(self.jfd, length, joff)

    def _patch(self, buf: bytearray, base_offset: int) -> bytes:
        """Return ``buf`` with any sectors belonging to this snapshot version
        replaced by their version-``base_txid`` before-images.

        Exactly one BPB sector slot is overwritten per record (clipped to the
        buffer end for a partial final read); surrounding bytes are untouched.
        """
        bps = self.eng.geo.bytes_per_sector
        first_sector = base_offset // bps
        out: Optional[bytearray] = None
        n_sectors = (len(buf) + bps - 1) // bps
        for i in range(n_sectors):
            so = (first_sector + i) * bps
            old = self._revert(so)
            if old is None:
                continue
            start = i * bps
            n = min(bps, len(buf) - start, len(old))
            if out is None:
                out = bytearray(buf)
            out[start:start + n] = old[:n]
        return bytes(out) if out is not None else bytes(buf)

    def iter_image(self, chunk_size: int = COPY_CHUNK) -> Iterator[bytes]:
        pos = 0
        while pos < self.size:
            want = min(chunk_size, self.size - pos)
            buf = os.pread(self.ifd, want, pos)
            if not buf:
                break
            yield self._patch(bytearray(buf), pos)
            pos += len(buf)

    def iter_entry(self, entry: Entry) -> Iterator[bytes]:
        """Stream one file's bytes through this snapshot's version view."""
        remaining = entry.file_size
        if entry.first_cluster == 0 or remaining == 0:
            return
        bpc = self.eng.geo.bytes_per_cluster
        for cluster in self.eng.parsed.chain_of(entry.first_cluster):
            if remaining <= 0:
                break
            off = self.eng.geo.cluster_offset(cluster)
            left = min(bpc, remaining)
            buf = os.pread(self.ifd, left, off)
            if not buf:
                raise FatError(
                    f"unexpected EOF reading cluster {cluster}", cluster=cluster,
                )
            yield self._patch(bytearray(buf), off)
            remaining -= left

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for fd in (self.ifd, self.jfd):
            try:
                os.close(fd)
            except OSError:
                pass
        self.eng.release_snapshot(self)


class DiskEngine:
    """Per-disk serialized mutation engine plus snapshot coordination."""

    def __init__(self, store_dir: str, name: str):
        self.store_dir = os.path.abspath(store_dir)
        self.name = name
        self.path = os.path.join(self.store_dir, name + ".img")
        self.jpath = journal_path(self.store_dir, name)
        # Recover any journal left by a previous hard-stopped process.
        recover_journal(self.jpath, self.path)

        self.parsed: ParsedImage = self._read_parsed()
        self.geo = self.parsed.geo

        self._rfd = os.open(self.path, os.O_RDONLY)
        self._wfd = os.open(self.path, os.O_RDWR)
        self.journal = Journal(self.jpath)

        self._lock = threading.Lock()
        self._snapshots = 0
        self._txid = 0
        self.version = 0
        # Blocking fsync per commit is opt-in: the journal is flushed into the
        # kernel before every data write, which is what SIGKILL/restart recovery
        # needs.  On slow shared/overlay storage the extra writeback wait would
        # dominate request latency; set FAT16_FSYNC=1 for power-loss hardening.
        self._fsync = os.environ.get("FAT16_FSYNC", "0") == "1"
        self._tx_logged: set[int] = set()
        self._undo: dict[int, bytes] = {}
        # sector offset -> list of (txid, journal byte offset, sector length)
        self._undo_chain: dict[int, list[tuple[int, int, int]]] = {}
        self._closed = False

    # ------------------------------------------------------------------
    def _read_parsed(self) -> ParsedImage:
        with open(self.path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            return parse_image(f, size)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            for fd in (self._rfd, self._wfd):
                if fd >= 0:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            try:
                self.journal.close()
            except OSError:
                pass
            try:
                os.unlink(self.jpath)
            except FileNotFoundError:
                pass
            except OSError:
                pass

    # ------------------------------------------------------------------
    # Journaling hook used by JournaledFile
    # ------------------------------------------------------------------
    def journal_write(self, offset: int, data: bytes) -> None:
        bps = self.geo.bytes_per_sector
        first = offset // bps
        last = (offset + len(data) - 1) // bps
        txid = self._txid
        for sector_index in range(first, last + 1):
            sector_off = sector_index * bps
            if sector_off in self._tx_logged:
                continue
            self._tx_logged.add(sector_off)
            before = os.pread(self._rfd, bps, sector_off)
            if len(before) < bps:
                before = before + b"\x00" * (bps - len(before))
            self._undo[sector_off] = before
            before_joff = self.journal.undo_sector(txid, sector_off, before)
            self._undo_chain.setdefault(sector_off, []).append(
                (txid, before_joff, bps)
            )
        self.journal.flush()

    def find_revert_record(
        self, sector_off: int, base_txid: int
    ) -> Optional[tuple[int, int]]:
        """Oldest undo record for ``sector_off`` newer than ``base_txid``.

        The undo chains are append-only and a snapshot can only resolve them
        while its epoch is pinned (``_snapshots > 0`` blocks journal reset), so
        this lock-free read is safe under CPython's GIL and never blocks a
        committing writer.
        """
        chain = self._undo_chain.get(sector_off)
        if not chain:
            return None
        for txid, joff, length in chain:  # appended in txid order
            if txid > base_txid:
                return joff, length
        return None

    # ------------------------------------------------------------------
    # Snapshot coordination
    # ------------------------------------------------------------------
    def open_snapshot(self) -> Snapshot:
        with self._lock:
            snap = Snapshot(self, self.version)
            self._snapshots += 1
            return snap

    def open_view(self) -> tuple[ParsedImage, Snapshot]:
        """Return the cached parsed model matching a fresh snapshot version."""
        with self._lock:
            snap = Snapshot(self, self.version)
            self._snapshots += 1
            return self.parsed, snap

    def release_snapshot(self, snap: Snapshot) -> None:
        with self._lock:
            self._snapshots = max(0, self._snapshots - 1)
            if self._snapshots == 0 and not self._closed:
                # No reader can need history: drop the journal and index.
                self._undo_chain.clear()
                try:
                    self.journal.reset()
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # Transaction runner
    # ------------------------------------------------------------------
    def _run(self, op: Callable[[FastEditor], object]):
        with self._lock:
            self._txid += 1
            txid = self._txid
            self._tx_logged.clear()
            self._undo.clear()
            self.journal.begin(txid)

            raw = open(self.path, "r+b", buffering=0)
            proxy = JournaledFile(raw, self)
            ed = FastEditor(self.path, self.parsed, proxy)
            try:
                result = op(ed)
                # Every FAT change already went through patch_fat() or the
                # compactor's bulk FAT rewrite; data writes are unbuffered and
                # the journal is flushed to the kernel.  A blocking fsync is
                # optional (FAT16_FSYNC=1) to keep request latency bounded on
                # slow volumes; SIGKILL restart recovery relies on the journal
                # frames reaching the page cache, which flush() guarantees.
                proxy.flush()
                if self._fsync:
                    os.fsync(proxy.fileno())
                self.journal.commit(txid, sync=self._fsync)
                try:
                    proxy.close()
                except OSError:
                    pass
                # Refresh the cached model from the committed image.
                self.parsed = self._read_parsed()
                self.geo = self.parsed.geo
                self.version = txid
                if self._snapshots == 0:
                    self._undo_chain.clear()
                    self.journal.reset()
                return result
            except BaseException:
                # In-process rollback: restore every captured sector.
                for sector_off, before in self._undo.items():
                    try:
                        os.pwrite(self._wfd, before, sector_off)
                    except OSError:
                        pass
                try:
                    os.fsync(self._wfd)
                except OSError:
                    pass
                try:
                    proxy.close()
                except OSError:
                    pass
                # Editor bookkeeping mutates the cached ParsedImage in place;
                # reload it from the rolled-back (committed) image so later
                # requests never observe a half-updated in-memory model.
                try:
                    self.parsed = self._read_parsed()
                    self.geo = self.parsed.geo
                except Exception:
                    pass
                raise

    # ------------------------------------------------------------------
    # Query helpers (serve the last committed cache)
    # ------------------------------------------------------------------
    def stats(self) -> dict:
        return self.parsed.stats()

    def tree(self) -> dict:
        return self.parsed.tree()

    def info_geometry(self) -> dict:
        p = self.parsed
        return {
            "name": self.name,
            "size_bytes": os.path.getsize(self.path),
            "geometry": {
                "bytes_per_sector": p.geo.bytes_per_sector,
                "sectors_per_cluster": p.geo.sectors_per_cluster,
                "bytes_per_cluster": p.geo.bytes_per_cluster,
                "total_sectors": p.geo.total_sectors,
                "reserved_sectors": p.geo.reserved_sectors,
                "num_fats": p.geo.num_fats,
                "fat_size_sectors": p.geo.fat_size_sectors,
                "root_entries": p.geo.root_entries,
                "media": f"0x{p.geo.media:02X}",
            },
        }

    # ------------------------------------------------------------------
    # Mutations
    # ------------------------------------------------------------------
    def write_file(
        self,
        components: list[str],
        reader: Callable[[int], bytes],
        size: int,
        contiguous: bool,
    ) -> dict:
        return self._run(
            lambda ed: ed.write_file(components, reader, size, contiguous)
        )

    def delete_file(self, components: list[str]) -> None:
        self._run(lambda ed: ed.delete_entry(components))

    def mkdir(self, components: list[str]) -> int:
        return self._run(lambda ed: ed.create_directory(components))

    def compact(self) -> tuple[dict, dict]:
        before = self.parsed.stats()

        def _do(ed: FastEditor) -> None:
            ed.compact()

        self._run(_do)
        after = self.parsed.stats()
        return before, after
