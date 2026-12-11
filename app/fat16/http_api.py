"""HTTP API for FAT16 validation, inspection, streaming I/O and compaction."""

from __future__ import annotations

import hashlib
import json
import os
import re
import traceback
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import parse_qs, urlsplit

from . import geometry as G
from .errors import FatError, NotFoundError
from .store import DiskStore

DISK_RE = r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}"
FILE_PATH_RE = re.compile(r"^/disks/(?P<disk>" + DISK_RE + r")/files(?P<rest>/.*)?$")


class ApiHandler(BaseHTTPRequestHandler):
    server_version = "Fat16Api/1.0"
    store: DiskStore  # injected by make_server

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def log_message(self, fmt: str, *args) -> None:  # quiet by default
        if getattr(self.server, "quiet", True):
            return
        super().log_message(fmt, *args)

    def send_json(self, status: int, payload: dict | list) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_error_json(self, exc: FatError,
                        status: int = HTTPStatus.UNPROCESSABLE_ENTITY) -> None:
        self.send_json(status, exc.to_dict())

    def send_raw_error(self, status: int, code: str, detail: str) -> None:
        self.send_json(status, {"error": code, "detail": detail})

    def query(self) -> dict[str, str]:
        q = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
        return {k: v[-1] for k, v in q.items()}

    def read_body_stream(self):
        return self.rfile

    def content_length(self) -> Optional[int]:
        raw = self.headers.get("Content-Length")
        if raw is None:
            return None
        try:
            value = int(raw)
        except ValueError:
            return None
        return value if value >= 0 else None

    class _LimitedReader:
        def __init__(self, rfile, limit: Optional[int]):
            self.rfile = rfile
            self.remaining = limit

        def read(self, n: int) -> bytes:
            if self.remaining is None:
                return self.rfile.read(n)
            if self.remaining <= 0:
                return b""
            chunk = self.rfile.read(min(n, self.remaining))
            self.remaining -= len(chunk)
            return chunk

    def _handle_unexpected(self, exc: Exception) -> None:
        traceback.print_exc()
        try:
            self.send_raw_error(
                HTTPStatus.INTERNAL_SERVER_ERROR, "internal_error", str(exc),
            )
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Routing
    # ------------------------------------------------------------------
    def do_GET(self) -> None:
        try:
            self._route_get()
        except FatError as exc:
            status = HTTPStatus.NOT_FOUND if exc.code == "not_found" else (
                HTTPStatus.UNPROCESSABLE_ENTITY
            )
            self.send_error_json(exc, status)
        except (ValueError, KeyError) as exc:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request", str(exc),
            )
        except BrokenPipeError:
            pass
        except Exception as exc:  # keep the process and service alive
            self._handle_unexpected(exc)

    def do_POST(self) -> None:
        try:
            self._route_post()
        except FatError as exc:
            status = HTTPStatus.NOT_FOUND if exc.code == "not_found" else (
                HTTPStatus.CONFLICT if exc.code == "conflict"
                else HTTPStatus.UNPROCESSABLE_ENTITY
            )
            self.send_error_json(exc, status)
        except (ValueError, KeyError) as exc:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request", str(exc),
            )
        except BrokenPipeError:
            pass
        except Exception as exc:
            self._handle_unexpected(exc)

    def do_DELETE(self) -> None:
        try:
            self._route_delete()
        except FatError as exc:
            status = HTTPStatus.NOT_FOUND if exc.code == "not_found" else (
                HTTPStatus.UNPROCESSABLE_ENTITY
            )
            self.send_error_json(exc, status)
        except BrokenPipeError:
            pass
        except Exception as exc:
            self._handle_unexpected(exc)

    # ------------------------------------------------------------------
    # GET routes
    # ------------------------------------------------------------------
    def _route_get(self) -> None:
        parts = [p for p in urlsplit(self.path).path.split("/") if p]
        # /health
        if parts == ["health"]:
            self.send_json(HTTPStatus.OK, {"status": "ok"})
            return
        # /disks
        if parts == ["disks"]:
            self.send_json(HTTPStatus.OK, {"disks": self.store.list_disks()})
            return
        # /disks/{name}
        if len(parts) == 2 and parts[0] == "disks":
            eng = self.store.engine(parts[1])
            self.send_json(HTTPStatus.OK, eng.info_geometry())
            return
        # /disks/{name}/stats
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "stats":
            eng = self.store.engine(parts[1])
            self.send_json(HTTPStatus.OK, eng.stats())
            return
        # /disks/{name}/tree
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "tree":
            eng = self.store.engine(parts[1])
            self.send_json(HTTPStatus.OK, eng.tree())
            return
        # /disks/{name}/sha256
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "sha256":
            self._handle_disk_sha256(parts[1])
            return
        # /disks/{name}/export
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "export":
            self._handle_export(parts[1])
            return
        # /disks/{name}/files/...
        m = FILE_PATH_RE.match(urlsplit(self.path).path)
        if m and m.group("rest"):
            self._handle_read_file(m.group("disk"), m.group("rest")[1:])
            return
        self.send_raw_error(HTTPStatus.NOT_FOUND, "not_found", "unknown route")

    def _handle_disk_sha256(self, name: str) -> None:
        eng = self.store.engine(name)
        parsed, snap = eng.open_view()
        try:
            digest = hashlib.sha256()
            for chunk in snap.iter_image():
                digest.update(chunk)
        finally:
            snap.close()
        self.send_json(HTTPStatus.OK, {
            "name": name,
            "size": snap.size,
            "sha256": digest.hexdigest(),
        })

    def _handle_export(self, name: str) -> None:
        # The snapshot is a coherent point-in-time view; streaming it holds no
        # writer lock, so a slow client never blocks same-disk mutations.
        eng = self.store.engine(name)
        snap = eng.open_snapshot()
        try:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(snap.size))
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="{name}.img"',
            )
            self.end_headers()
            for chunk in snap.iter_image():
                self.wfile.write(chunk)
            self.wfile.flush()
        finally:
            snap.close()

    def _handle_read_file(self, name: str, raw_path: str) -> None:
        components = G.split_path(raw_path)
        if not components:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request",
                "a file path is required, e.g. /files/DIR/FILE.TXT",
            )
            return
        want_hash = self.query().get("sha256") == "1"
        eng = self.store.engine(name)
        parsed, snap = eng.open_view()
        try:
            entry = parsed.resolve(components)
            if entry.is_dir:
                self.send_raw_error(
                    HTTPStatus.BAD_REQUEST, "not_a_file",
                    f"{'/'.join(components)} is a directory",
                )
                return
            digest = hashlib.sha256()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(entry.file_size))
            self.end_headers()
            for chunk in snap.iter_entry(entry):
                if want_hash:
                    digest.update(chunk)
                self.wfile.write(chunk)
            self.wfile.flush()
            if want_hash:
                # trailer carries the digest without buffering the body
                self.wfile.write(
                    b"\n# sha256=" + digest.hexdigest().encode("ascii")
                )
                self.wfile.flush()
        finally:
            snap.close()

    # ------------------------------------------------------------------
    # POST routes
    # ------------------------------------------------------------------
    def _route_post(self) -> None:
        parts = [p for p in urlsplit(self.path).path.split("/") if p]
        # /disks/{name}/import
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "import":
            self._handle_import(parts[1])
            return
        # /disks/{name}/compact
        if len(parts) == 3 and parts[0] == "disks" and parts[2] == "compact":
            self._handle_compact(parts[1])
            return
        # /disks/{name}/directories/...
        if (len(parts) >= 4 and parts[0] == "disks"
                and parts[2] == "directories"):
            self._handle_mkdir(parts[1], "/".join(parts[3:]))
            return
        # /disks/{name}/files/...
        m = FILE_PATH_RE.match(urlsplit(self.path).path)
        if m and m.group("rest"):
            self._handle_write_file(m.group("disk"), m.group("rest")[1:])
            return
        self.send_raw_error(HTTPStatus.NOT_FOUND, "not_found", "unknown route")

    def _handle_import(self, name: str) -> None:
        length = self.content_length()
        if length is None:
            self.send_raw_error(
                HTTPStatus.LENGTH_REQUIRED, "length_required",
                "Content-Length is required for image import",
            )
            return
        overwrite = self.query().get("overwrite") == "1"
        reader = self._LimitedReader(self.rfile, length)
        result = self.store.import_image(name, reader, length, overwrite)
        self.send_json(HTTPStatus.CREATED, result)

    def _handle_compact(self, name: str) -> None:
        eng = self.store.engine(name)
        before, after = eng.compact()
        self.send_json(HTTPStatus.OK, {"before": before, "after": after})

    def _handle_mkdir(self, name: str, raw_path: str) -> None:
        components = G.split_path(raw_path)
        if not components:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request", "directory path required",
            )
            return
        head = self.store.engine(name).mkdir(components)
        self.send_json(HTTPStatus.CREATED, {
            "path": "/" + "/".join(components),
            "first_cluster": head,
        })

    def _handle_write_file(self, name: str, raw_path: str) -> None:
        components = G.split_path(raw_path)
        if not components:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request", "file path required",
            )
            return
        length = self.content_length()
        if length is None:
            self.send_raw_error(
                HTTPStatus.LENGTH_REQUIRED, "length_required",
                "Content-Length is required for file writes",
            )
            return
        contiguous = self.query().get("contiguous") == "1"
        reader = self._LimitedReader(self.rfile, length)
        eng = self.store.engine(name)
        result = eng.write_file(
            components, reader.read, length, contiguous,
        )
        # make sure the upload consumed exactly Content-Length bytes
        tail = reader.read(1)
        if tail:
            raise FatError(
                "upload body contains more bytes than Content-Length",
                code="bad_request",
            )
        result["stats"] = eng.stats()
        self.send_json(HTTPStatus.CREATED, result)

    # ------------------------------------------------------------------
    # DELETE routes
    # ------------------------------------------------------------------
    def _route_delete(self) -> None:
        parts = [p for p in urlsplit(self.path).path.split("/") if p]
        if len(parts) == 2 and parts[0] == "disks":
            self.store.delete_disk(parts[1])
            self.send_json(HTTPStatus.OK, {"deleted": parts[1]})
            return
        m = FILE_PATH_RE.match(urlsplit(self.path).path)
        if m and m.group("rest"):
            self._handle_delete_file(m.group("disk"), m.group("rest")[1:])
            return
        self.send_raw_error(HTTPStatus.NOT_FOUND, "not_found", "unknown route")

    def _handle_delete_file(self, name: str, raw_path: str) -> None:
        components = G.split_path(raw_path)
        if not components:
            self.send_raw_error(
                HTTPStatus.BAD_REQUEST, "bad_request", "file path required",
            )
            return
        eng = self.store.engine(name)
        eng.delete_file(components)
        stats = eng.stats()
        self.send_json(HTTPStatus.OK, {
            "deleted": "/" + "/".join(components),
            "stats": stats,
        })


def make_server(host: str, port: int, data_dir: str) -> ThreadingHTTPServer:
    store = DiskStore(data_dir)
    handler = ApiHandler
    handler.store = store
    server = ThreadingHTTPServer((host, port), handler)
    server.quiet = True
    # Slow export client threads must not block process shutdown / restart.
    server.daemon_threads = True
    return server
