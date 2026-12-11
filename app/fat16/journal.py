"""Undo journal for the in-place :class:`~app.fat16.engine.DiskEngine`.

The classic service copied the whole image into a transaction temp file for
every mutation, which doubled volume occupancy per write and forced slow
exports to take a global lock.  The fast engine instead edits the published
image in place and records, before every overwritten 512-byte BPB sector,
the sector's original bytes in a small append-only journal.

The journal serves two purposes:

1. Crash recovery: a transaction without a ``COMMIT`` frame is rolled back by
   restoring its logged sectors, so a hard stop exposes only the complete
   before or after image.
2. Snapshot exports: a snapshot taken at committed version ``v`` rebuilds the
   image as of ``v`` by reverting sectors touched by later transactions using
   the oldest undo record per sector.  Slow export streams therefore never
   block writers and never observe a torn image.

Frames are tiny and the journal is truncated as soon as no snapshot needs its
history, so steady-state extra occupancy is a few KiB and peak extra space is
bounded by the sectors actually modified by the workload (a few MiB here).
"""

from __future__ import annotations

import os
import struct
from typing import Iterator

JOURNAL_PREFIX = ".fat16-journal-"
JOURNAL_SUFFIX = ".log"
MAGIC = b"FJ01"
HEADER = struct.Struct("<4sBII")  # magic, kind, txid, payload_len
KIND_BEGIN = 1
KIND_UNDO = 2
KIND_COMMIT = 3

UNDO_HEADER = struct.Struct("<Q")  # absolute image offset of the sector


def journal_filename(name: str) -> str:
    return f"{JOURNAL_PREFIX}{name}{JOURNAL_SUFFIX}"


def journal_path(directory: str, name: str) -> str:
    return os.path.join(directory, journal_filename(name))


class Journal:
    """Append-only framed undo log owned by one :class:`DiskEngine`."""

    def __init__(self, path: str):
        self.path = path
        # Buffered append-only handle; frames are flushed after every write
        # batch so a SIGKILL cannot lose undo records trapped in userspace.
        self.f = open(path, "a+b", buffering=1 << 16)
        # Logical byte position of the next frame (deterministic even though
        # the buffered writer has not pushed everything to the kernel yet).
        self.pos = os.path.getsize(path) if os.path.exists(path) else 0

    def _frame(self, kind: int, txid: int, payload: bytes = b"") -> int:
        start = self.pos
        self.f.write(HEADER.pack(MAGIC, kind, txid, len(payload)))
        if payload:
            self.f.write(payload)
        self.pos += HEADER.size + len(payload)
        return start

    def begin(self, txid: int) -> None:
        self._frame(KIND_BEGIN, txid)
        self.f.flush()

    def undo_sector(self, txid: int, offset: int, sector: bytes) -> int:
        """Append an undo record and return the journal offset of the bytes."""
        payload = UNDO_HEADER.pack(offset) + sector
        frame_start = self._frame(KIND_UNDO, txid, payload)
        return frame_start + HEADER.size + UNDO_HEADER.size

    def flush(self) -> None:
        self.f.flush()

    def commit(self, txid: int, sync: bool = False) -> None:
        self._frame(KIND_COMMIT, txid)
        self.f.flush()
        if sync:
            os.fsync(self.f.fileno())

    def reset(self) -> None:
        """Drop all history (called when no snapshot can need it)."""
        self.f.seek(0)
        self.f.truncate(0)
        self.f.flush()
        self.pos = 0

    def close(self) -> None:
        try:
            self.f.close()
        except OSError:
            pass


def iter_frames(data: bytes) -> Iterator[tuple[int, int, bytes]]:
    """Yield ``(kind, txid, payload)`` from raw journal bytes.

    A torn tail (process killed mid-write) stops iteration cleanly.
    """
    pos = 0
    n = len(data)
    while pos + HEADER.size <= n:
        magic, kind, txid, plen = HEADER.unpack_from(data, pos)
        if magic != MAGIC:
            break
        pos += HEADER.size
        if pos + plen > n:
            break  # torn final frame
        payload = data[pos:pos + plen]
        pos += plen
        yield kind, txid, payload


def recover_journal(jpath: str, image_path: str) -> bool:
    """Roll back an unfinished transaction left by a hard-stopped process.

    Returns ``True`` when a rollback was performed.  The journal file is
    always removed afterwards; the published image is left as a complete,
    valid before/after state.
    """
    if not os.path.exists(jpath):
        return False
    try:
        with open(jpath, "rb") as f:
            data = f.read()
    except OSError:
        return False

    undo: dict[int, list[tuple[int, bytes]]] = {}
    committed: set[int] = set()
    max_tx = 0
    for kind, txid, payload in iter_frames(data):
        max_tx = max(max_tx, txid)
        if kind == KIND_COMMIT:
            committed.add(txid)
        elif kind == KIND_UNDO and len(payload) >= UNDO_HEADER.size:
            (offset,) = UNDO_HEADER.unpack_from(payload, 0)
            sector = payload[UNDO_HEADER.size:]
            undo.setdefault(txid, []).append((offset, sector))

    rolled_back = False
    if max_tx != 0 and max_tx not in committed and max_tx in undo:
        records = undo[max_tx]
        fd = os.open(image_path, os.O_RDWR)
        try:
            for offset, sector in records:
                os.pwrite(fd, sector, offset)
            os.fsync(fd)
        finally:
            os.close(fd)
        rolled_back = True

    try:
        os.unlink(jpath)
    except FileNotFoundError:
        pass
    except OSError:
        pass
    return rolled_back


def scan_revert_map(jpath: str, version: int) -> dict[int, tuple[int, int]]:
    """Build a snapshot revert index for committed version ``version``.

    Returns ``sector_offset -> (byte offset of before-sector in the journal,
    sector length)``.  The first undo record for a sector among transactions
    newer than ``version`` is exactly the sector bytes at version ``version``.
    """
    revert: dict[int, tuple[int, int]] = {}
    try:
        with open(jpath, "rb") as f:
            data = f.read()
    except FileNotFoundError:
        return revert

    # We need the absolute journal-file offset of each before-sector payload.
    pos = 0
    n = len(data)
    while pos + HEADER.size <= n:
        frame_start = pos
        magic, kind, txid, plen = HEADER.unpack_from(data, pos)
        if magic != MAGIC:
            break
        pos += HEADER.size
        if pos + plen > n:
            break
        if kind == KIND_UNDO and txid > version and plen >= UNDO_HEADER.size:
            (offset,) = UNDO_HEADER.unpack_from(data, pos)
            sector_len = plen - UNDO_HEADER.size
            before_joff = pos + UNDO_HEADER.size
            if offset not in revert:
                revert[offset] = (before_joff, sector_len)
        pos += plen
        # frame_start unused but keeps the layout explicit
        _ = frame_start
    return revert
