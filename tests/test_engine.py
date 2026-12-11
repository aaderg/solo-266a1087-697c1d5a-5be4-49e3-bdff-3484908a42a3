"""Tests for the journaled high-throughput DiskEngine used by the HTTP API.

These exercise the parts the performance/concurrency scenario relies on:
fast dense compaction at high cluster counts, snapshot reconstruction of a
prior version while mutations commit, and journal recovery.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import struct
import sys
import tempfile
import unittest
from io import BytesIO

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.fat16.builder import ImageBuilder  # noqa: E402
from app.fat16.engine import DiskEngine  # noqa: E402
from app.fat16.journal import Journal, recover_journal  # noqa: E402
from app.fat16.geometry import DIR_FST_CLUS_LO, DIR_ENTRY_SIZE  # noqa: E402
from app.fat16.parser import parse_image  # noqa: E402

TOTAL_SECTORS = 16384
BPS = 512
SPC = 2  # 1 KiB clusters -> ~8143 data clusters (genuine FAT16)


def payload(seed: str, size: int) -> bytes:
    out = bytearray()
    i = 0
    while len(out) < size:
        out.extend(hashlib.sha256(f"{seed}-{i}".encode()).digest())
        i += 1
    return bytes(out[:size])


def build_disk() -> bytes:
    b = ImageBuilder(TOTAL_SECTORS, BPS, SPC)
    b.add_file(b"FILLER1 TXT", payload("f1", b.bpc * 4))
    b.add_file(b"KEEP1   DAT", payload("k1", b.bpc * 3 + 11))
    b.add_file(b"FILLER2 TXT", payload("f2", b.bpc * 3))
    b.add_file(b"KEEP2   DAT", payload("k2", b.bpc * 2 + 99))
    d = b.add_directory(b"DIR        ")
    b.add_file(b"KEEP3   TXT", payload("k3", b.bpc + 5), parent_head=d)
    for name in (b"FILLER1 TXT", b"FILLER2 TXT"):
        item = b.remove_listing(name)
        b.free_chain(item["head"])
    return b.build()


def hash_all_files(image: bytes) -> dict[str, str]:
    parsed = parse_image(BytesIO(image), len(image))
    out = {}
    for entry in parsed.all_entries:
        if not entry.is_file:
            continue
        h = hashlib.sha256()
        remaining = entry.file_size
        for cluster in parsed.chain_of(entry.first_cluster):
            if remaining <= 0:
                break
            off = parsed.geo.cluster_offset(cluster)
            left = min(parsed.geo.bytes_per_cluster, remaining)
            h.update(image[off:off + left])
            remaining -= left
        out[entry.name] = h.hexdigest()
    return out


class DiskEngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.dir = os.path.join(self.tmp, "store")
        os.makedirs(self.dir)
        self.image = build_disk()
        self.path = os.path.join(self.dir, "d.img")
        with open(self.path, "wb") as f:
            f.write(self.image)
        self.before_hashes = hash_all_files(self.image)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_contiguous_write_triggers_fast_compaction_and_preserves_files(self):
        eng = DiskEngine(self.dir, "d")
        try:
            target = 220 * eng.geo.bytes_per_cluster  # forces relocation
            data = payload("big", target)
            pos = 0

            def reader(n):
                nonlocal pos
                chunk = data[pos:pos + n]
                pos += len(chunk)
                return chunk

            result = eng.write_file(["BIG.BIN"], reader, target, True)
            self.assertEqual(result["clusters"], 220)
            self.assertTrue(result["contiguous"])
            before, after = eng.compact()
            self.assertEqual(after["largest_contiguous_free"],
                             after["free_clusters"])
        finally:
            eng.close()

        data = open(self.path, "rb").read()
        parsed = parse_image(BytesIO(data), len(data))
        # every pre-existing file is byte-identical
        after_hashes = hash_all_files(data)
        for name, digest in self.before_hashes.items():
            self.assertEqual(after_hashes.get(name), digest,
                             f"file {name} changed during compaction")
        entry = parsed.resolve(["BIG.BIN"])
        chain = parsed.chain_of(entry.first_cluster)
        self.assertEqual(chain, list(range(chain[0], chain[0] + 220)))
        # dense prefix for all allocated clusters
        used = [c for c in range(2, parsed.geo.max_cluster + 1)
                if parsed.fat[c] not in (0, 0xFFF7)]
        self.assertEqual(used, list(range(2, 2 + len(used))))

    def test_snapshot_at_version_zero_is_byte_identical_after_mutations(self):
        eng = DiskEngine(self.dir, "d")
        try:
            snap = eng.open_snapshot()
            # mutate the live disk while the snapshot is held
            eng.write_file(
                ["NEW.TXT"], lambda n: b"X" * n if n <= 512 else b"",
                512, False)
            eng.delete_file(["KEEP2.DAT"])
            streamed = b"".join(snap.iter_image())
            snap.close()
        finally:
            eng.close()
        self.assertEqual(streamed, self.image)  # exact prior version

        # the live image is a valid mutated state
        live = open(self.path, "rb").read()
        parsed = parse_image(BytesIO(live), len(live))
        self.assertIn("NEW.TXT", {e.name for e in parsed.all_entries})
        with self.assertRaises(Exception):
            parsed.resolve(["KEEP2.DAT"])

    def test_journal_recovery_rolls_back_uncommitted_sector(self):
        jpath = os.path.join(self.dir, ".fat16-journal-d.log")
        journal = Journal(jpath)
        sector_off = 4096  # a data-region-ish absolute offset
        original = self.image[sector_off:sector_off + 512]
        journal.begin(1)
        journal.undo_sector(1, sector_off, original)
        journal.commit(2)  # committed txn 2 must not matter here
        journal.close()

        # simulate an uncommitted txn 3 that overwrites the sector
        journal = Journal(jpath)
        journal.begin(3)
        journal.undo_sector(3, sector_off, original)
        journal.close()
        with open(self.path, "r+b") as f:
            f.seek(sector_off)
            f.write(b"\xEE" * 512)

        rolled = recover_journal(jpath, self.path)
        self.assertTrue(rolled)
        self.assertFalse(os.path.exists(jpath))
        restored = open(self.path, "rb").read()
        self.assertEqual(restored[sector_off:sector_off + 512], original)
        parse_image(BytesIO(restored), len(restored))  # still valid

    def test_store_startup_recovers_leftover_journal(self):
        # A journal left by a hard stop is recovered by DiskStore init.
        from app.fat16.store import DiskStore
        jpath = os.path.join(self.dir, ".fat16-journal-d.log")
        journal = Journal(jpath)
        sector_off = 8192
        original = self.image[sector_off:sector_off + 512]
        journal.begin(7)
        journal.undo_sector(7, sector_off, original)
        journal.close()
        with open(self.path, "r+b") as f:
            f.seek(sector_off)
            f.write(b"\x11" * 512)
        DiskStore(self.dir)  # noqa: F841 - constructor performs recovery
        self.assertFalse(os.path.exists(jpath))
        restored = open(self.path, "rb").read()
        self.assertEqual(restored[sector_off:sector_off + 512], original)


if __name__ == "__main__":
    unittest.main(verbosity=2)
