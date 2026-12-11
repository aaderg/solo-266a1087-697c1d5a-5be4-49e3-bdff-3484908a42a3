"""Persistent disk store: validation on import, per-disk locks and safe files."""

from __future__ import annotations

import os
import re
import tempfile
import threading
from typing import BinaryIO, Optional

from .editor import COPY_CHUNK, FatEditor
from .engine import DiskEngine
from .errors import FatError, NameError
from .journal import JOURNAL_PREFIX, JOURNAL_SUFFIX, recover_journal
from .locking import RWLock
from .parser import ParsedImage, parse_image

_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$")
DISK_SUFFIX = ".img"
TMP_PREFIX = ".fat16-tx-"
IMPORT_PREFIX = ".fat16-import-"


class DiskHandle:
    def __init__(self, name: str, path: str):
        self.name = name
        self.path = path
        self.lock = RWLock()


class DiskStore:
    def __init__(self, directory: str):
        self.directory = os.path.abspath(directory)
        os.makedirs(self.directory, exist_ok=True)
        self._handles: dict[str, DiskHandle] = {}
        self._engines: dict[str, DiskEngine] = {}
        self._guard = threading.Lock()
        self._cleanup_temp_files()
        self._recover_journals()

    # ------------------------------------------------------------------
    def _cleanup_temp_files(self) -> None:
        """Remove leftovers of transactions interrupted by a hard stop."""
        for entry in os.listdir(self.directory):
            if entry.startswith(TMP_PREFIX) or entry.startswith(IMPORT_PREFIX):
                try:
                    os.unlink(os.path.join(self.directory, entry))
                except OSError:
                    pass

    def _recover_journals(self) -> None:
        """Roll back any in-place transaction killed mid-flight last run."""
        for entry in os.listdir(self.directory):
            if not (entry.startswith(JOURNAL_PREFIX)
                    and entry.endswith(JOURNAL_SUFFIX)):
                continue
            name = entry[len(JOURNAL_PREFIX):-len(JOURNAL_SUFFIX)]
            jpath = os.path.join(self.directory, entry)
            img_path = os.path.join(self.directory, name + DISK_SUFFIX)
            try:
                if os.path.exists(img_path):
                    recover_journal(jpath, img_path)
                else:
                    os.unlink(jpath)
            except OSError:
                try:
                    os.unlink(jpath)
                except OSError:
                    pass

    @staticmethod
    def validate_name(name: str) -> str:
        if not _NAME_RE.match(name):
            raise NameError(
                "disk name must be 1-63 chars, start with a letter or digit "
                "and contain only letters, digits, dot, underscore or dash",
            )
        if name.endswith(".img"):
            raise NameError("do not include the .img suffix in the disk name")
        return name

    def _path_for(self, name: str) -> str:
        return os.path.join(self.directory, name + DISK_SUFFIX)

    def handle(self, name: str) -> DiskHandle:
        self.validate_name(name)
        with self._guard:
            h = self._handles.get(name)
            if h is None:
                path = self._path_for(name)
                if not os.path.exists(path):
                    raise FatError(
                        f"disk {name!r} does not exist", code="not_found",
                    )
                h = DiskHandle(name, path)
                self._handles[name] = h
            return h

    def engine(self, name: str) -> DiskEngine:
        """Return the cached fast engine for a stored disk."""
        self.handle(name)  # validates name and existence
        with self._guard:
            eng = self._engines.get(name)
            if eng is None:
                eng = DiskEngine(self.directory, name)
                self._engines[name] = eng
            return eng

    def _drop_engine(self, name: str) -> None:
        with self._guard:
            eng = self._engines.pop(name, None)
        if eng is not None:
            try:
                eng.close()
            except OSError:
                pass

    def list_disks(self) -> list[dict]:
        out = []
        for entry in sorted(os.listdir(self.directory)):
            if not entry.endswith(DISK_SUFFIX) or entry.startswith("."):
                continue
            name = entry[: -len(DISK_SUFFIX)]
            path = os.path.join(self.directory, entry)
            st = os.stat(path)
            out.append({
                "name": name,
                "size": st.st_size,
                "modified": int(st.st_mtime),
            })
        return out

    def exists(self, name: str) -> bool:
        return os.path.exists(self._path_for(name))

    # ------------------------------------------------------------------
    def parse(self, name: str) -> tuple[DiskHandle, ParsedImage]:
        h = self.handle(name)
        with open(h.path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            parsed = parse_image(f, size)
        return h, parsed

    def open_editor(self, name: str) -> tuple[DiskHandle, FatEditor, ParsedImage]:
        h = self.handle(name)
        with open(h.path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            parsed = parse_image(f, size)
        return h, FatEditor(h.path, parsed), parsed

    # ------------------------------------------------------------------
    def import_image(
        self,
        name: str,
        reader: BinaryIO,
        declared_size: Optional[int] = None,
        overwrite: bool = False,
    ) -> dict:
        """Stream an upload into a temp file, validate, then atomically publish.

        On validation failure the temp file is deleted, any previously stored
        image is untouched and the service keeps running.
        """
        self.validate_name(name)
        final_path = self._path_for(name)
        if os.path.exists(final_path) and not overwrite:
            raise FatError(
                f"disk {name!r} already exists", code="conflict",
            )
        fd, tmp_path = tempfile.mkstemp(prefix=IMPORT_PREFIX, dir=self.directory)
        bytes_seen = 0
        try:
            with os.fdopen(fd, "wb") as dst:
                while True:
                    chunk = reader.read(COPY_CHUNK)
                    if not chunk:
                        break
                    dst.write(chunk)
                    bytes_seen += len(chunk)
                    if declared_size is not None and bytes_seen > declared_size:
                        raise FatError(
                            "uploaded image exceeds declared content length",
                            code="truncated_image",
                        )
                dst.flush()
                os.fsync(dst.fileno())
            # full validation before anything is published
            with open(tmp_path, "rb") as check:
                parsed = parse_image(check, bytes_seen)
            os.replace(tmp_path, final_path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise
        # The published inode changed: discard any engine pinned to the old
        # one (its snapshots keep their own fds until the streams drain).
        self._drop_engine(name)
        with self._guard:
            self._handles.pop(name, None)
        return {
            "name": name,
            "size": bytes_seen,
            "stats": parsed.stats(),
        }

    def delete_disk(self, name: str) -> None:
        h = self.handle(name)
        self._drop_engine(name)
        with h.lock.write_lock():
            os.unlink(h.path)
            try:
                os.unlink(journal_path_for(self.directory, name))
            except FileNotFoundError:
                pass
            with self._guard:
                self._handles.pop(name, None)

    def export_stream(self, name: str):
        """Return (file object, size) holding a read lock for the whole export."""
        h = self.handle(name)
        h.lock.acquire_read()
        try:
            f = open(h.path, "rb")
            size = os.fstat(f.fileno()).st_size
            return h, f, size
        except Exception:
            h.lock.release_read()
            raise


def journal_path_for(directory: str, name: str) -> str:
    from .journal import journal_path
    return journal_path(directory, name)
