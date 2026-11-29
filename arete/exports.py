"""Scrubbed instance export jobs and offline new-host bundle import."""
from __future__ import annotations

import base64
import concurrent.futures
import gzip
import hashlib
import io
import json
import lzma
import os
import re
import secrets as py_secrets
import shutil
import socket
import sqlite3
import subprocess
import tarfile
import tempfile
import threading
import zlib
from contextlib import suppress
from pathlib import Path
from urllib.parse import urlsplit

from . import backup, codebase, config, configrepo, contract, environment, paths, principals, scrub, secretstore, util, vault
from .store import blobs as blob_store
from .store import db as foundation
from .store import exports as exports_store

BUNDLE_FORMAT = 1
PART_NAMES = ("arete.db", "runs.tar", "sessions.tar", "blobs.tar", "config.bundle")
REQUIRED_MANIFEST_KEYS = frozenset({
    "format", "instance_id", "instance_tag", "engine_sha", "schema_version",
    "parts", "counts", "principals", "secrets", "moved_to",
})
SCAN_CHUNK_BYTES = 256 * 1024
MAX_ARCHIVE_MEMBERS = 50_000
MAX_MEMBER_BYTES = 512 * 1024 * 1024
MAX_TOTAL_ARCHIVE_BYTES = 1024 * 1024 * 1024
MAX_GZIP_SCAN_BYTES = 256 * 1024 * 1024

_POOL_LOCK = threading.Lock()
_POOL: concurrent.futures.ThreadPoolExecutor | None = None


class ImportRefused(RuntimeError):
    pass


def _pool() -> concurrent.futures.ThreadPoolExecutor:
    global _POOL
    with _POOL_LOCK:
        if _POOL is None:
            _POOL = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="export")
        return _POOL


def _origin_key(url: str) -> tuple[str, str, int] | None:
    if not isinstance(url, str):
        return None
    cleaned = url.strip()
    if not cleaned or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in cleaned):
        return None
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https") or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port == 0:
        return None
    effective_port = port if port is not None else (443 if scheme == "https" else 80)
    return scheme, parsed.hostname.lower().rstrip("."), effective_port


def _own_origins(handler=None) -> set[tuple[str, str, int]]:
    origins: set[tuple[str, str, int]] = set()
    if handler is not None:
        if origin := getattr(handler, "origin", None):
            origins.add((str(origin[0]).lower(), str(origin[1]).lower().rstrip("."), int(origin[2])))
        server = getattr(handler, "server", None)
        node = getattr(server, "node", None) if server is not None else None
        port = getattr(server, "server_port", None) if server is not None else None
        scheme = "https" if getattr(server, "tls", None) is not None else "http"
        if node is not None and isinstance(port, int):
            for name in getattr(node, "names", ()):
                if isinstance(name, str) and name:
                    origins.add((scheme, name.lower().rstrip("."), port))
    record = util.read_json(paths.SERVER_FILE, None)
    if isinstance(record, dict) and isinstance(record.get("port"), int):
        rec_scheme = str(record.get("scheme") or "http").lower()
        rec_port = int(record["port"])
        for host in (*(record.get("addresses") or []), record.get("host") or ""):
            if isinstance(host, str) and host:
                origins.add((rec_scheme, host.lower().rstrip("."), rec_port))
    return origins


def validate_create(values: dict, *, handler=None) -> tuple[str, str | None, str | None]:
    raw_label = values.get("label")
    label = "" if raw_label is None else str(raw_label).strip()
    if len(label) > 200:
        raise contract.Problem("validation", "Export label may be at most 200 characters.")

    raw_since = values.get("runs_since")
    runs_since: str | None = None
    if raw_since is not None:
        if not isinstance(raw_since, str) or not raw_since.strip():
            raise contract.Problem("validation", "runs_since must be an ISO-8601 timestamp.")
        try:
            util.parse_iso(raw_since.strip())
        except ValueError:
            raise contract.Problem("validation", "runs_since must be a valid ISO-8601 timestamp.") from None
        runs_since = raw_since.strip()

    raw_moved = values.get("moved_to")
    moved_to: str | None = None
    if raw_moved is not None:
        if not isinstance(raw_moved, str) or not raw_moved.strip():
            raise contract.Problem("validation", "moved_to must be an http or https URL.")
        moved_to = raw_moved.strip()
        key = _origin_key(moved_to)
        if key is None:
            raise contract.Problem("validation", "moved_to must be a valid http or https URL.")
        if key in _own_origins(handler):
            raise contract.Problem("validation", "moved_to must not name this serve's own URL.")

    if runs_since is not None and moved_to is not None:
        raise contract.Problem("validation", "runs_since cannot be combined with moved_to.")

    return label, runs_since, moved_to


def create_and_start(values: dict, *, actor: str, handler=None) -> dict:
    label, runs_since, moved_to = validate_create(values, handler=handler)
    if moved := foundation.read_moved_to():
        raise contract.Problem("invalid_state", f"Cannot export: instance already moved to {moved}")
    try:
        with foundation.tx() as c:
            if not exports_store.available(c):
                raise contract.Problem("invalid_state", "Export table is not migrated yet.")
            blockers = exports_store.preflight_blockers(c)
            if blockers:
                raise contract.Problem(
                    "invalid_state",
                    "Cannot export: " + "; ".join(blockers),
                    blockers=blockers,
                )
            row = exports_store.create_row(
                c,
                label=label,
                runs_since=runs_since,
                moved_to=moved_to,
                created_by=actor,
            )
            num = int(row["id"])
            foundation.after_commit(lambda n=num: submit_export(n))
            return exports_store.public(row)
    except foundation.Moved as err:
        raise contract.Problem("invalid_state", f"Cannot export: instance already moved to {err.url}") from None


def submit_export(export_num: int) -> concurrent.futures.Future:
    return _pool().submit(run_export, export_num)


_BEARER_RE = re.compile(r"(?i)(\bBearer\s+)(?!\[redacted\])[A-Za-z0-9._~+/=-]{8,}")
_AUTH_HDR_RE = re.compile(r"(?i)(\bAuthorization\s*[:=]\s*(?:Basic|Token|Bearer|Vapid)\s+)(?!\[redacted\])[^\s\"',;]+")
_COOKIE_HDR_RE = re.compile(r"(?i)(\b(?:Cookie|Set-Cookie)\s*[:=]\s*)(?!\[redacted\])[^\r\n\"']+")
_SESSION_COOKIE_RE = re.compile(r"\b(arete_session=)(?!\[redacted\])[^;\s\"',]+")
_PROVIDER_KEY_RE = re.compile(
    r"\b(?:sk-(?:proj-|svcacct-|ant-[a-z0-9-]+-)?[A-Za-z0-9_-]{16,}"
    r"|gh[pousr]_[A-Za-z0-9_]{16,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|xox[baprs]-[A-Za-z0-9-]{10,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[0-9A-Za-z_-]{35}"
    r"|whsec_[A-Za-z0-9+/=_-]{16,})"
)
_HOME_PATH_RE = re.compile(r"(?<![A-Za-z0-9_])/(?:Users|home)/[^/\s\"',;:\]})>\\]+")
_PEM_BODY_LINE_RE = re.compile(r"^[A-Za-z0-9+/=]{24,}$")
_EXPLICIT_SECRET_ASSIGN_RE = re.compile(
    r"(?i)((?:['\"](?:api_?key|secret|token|password|passwd|private_?key|webhook_?secret|client_?secret|access_?token|refresh_?token)['\"]\s*:\s*['\"]?"
    r"|\b(?:api_?key|secret|token|password|passwd|private_?key|webhook_?secret|client_?secret|access_?token|refresh_?token)\s*(?:=\s*['\"]?|:\s+['\"]?)))"
    r"(?!\[redacted\]|\[token:)([^\x00-\x1f'\"\s,;}\]]{12,})(['\"]?)"
)

_PROTECTED_DB_COLUMNS = frozenset({
    "id", "run_id", "step_id", "task_id", "chat_id", "secret_id", "ref_id", "lease_id", "account_id",
    "status", "kind", "state", "store", "scope", "version", "price_version", "commit_sha", "blob",
    "sha256", "hash", "fingerprint", "fingerprint_after", "reference", "reference_after",
    "instance_id", "instance_tag", "created", "updated", "started", "finished", "ts", "at",
    "expires", "opened", "closed", "decided", "asked", "answered", "delivered", "polled",
    "linked", "saved", "pinned", "queued", "rebuilt", "checked", "raised", "resolved",
    "acked", "renewed", "ready", "principal", "audience", "subject", "origin", "author",
    "runner", "provider", "model", "auth_mode", "type", "area", "phase", "cls",
})


def _collect_file_secret_values(path: Path, needles: set[str]) -> None:
    if path.is_symlink() or not path.is_file():
        return
    try:
        raw = path.read_bytes()
    except OSError:
        return
    if len(raw) > 512 * 1024:
        return
    text = raw.decode("utf-8", errors="replace").strip()
    if len(text) >= vault.SHORTEST:
        needles.add(text)
    for val in scrub.file_secrets(path, every_value=True):
        if len(val) >= vault.SHORTEST:
            needles.add(val)
    for line in text.splitlines():
        stripped = line.strip()
        if len(stripped) >= vault.SHORTEST and not stripped.startswith("-----"):
            needles.add(stripped)
            if _PEM_BODY_LINE_RE.fullmatch(stripped):
                needles.add(stripped)
    if raw and not all(32 <= b < 127 or b in (9, 10, 13) for b in raw):
        for enc in (raw.hex(), base64.b64encode(raw).decode("ascii"), base64.urlsafe_b64encode(raw).decode("ascii")):
            if len(enc) >= vault.SHORTEST:
                needles.add(enc)


class _ExportScrubber:
    """Collects all known secrets and home paths for fail-closed export scrubbing."""

    def __init__(self, instance_tag: str = "") -> None:
        self.instance_tag = instance_tag
        base = scrub.load()
        extra_values: set[str] = set()
        if secretstore.configured_registry():
            with suppress(OSError, sqlite3.Error, foundation.NoDatabase, foundation.IncompatibleSchema,
                          secretstore.StoreError, secretstore.StoreMissing, RuntimeError, ValueError):
                for _row, value in secretstore.entries():
                    if isinstance(value, str) and len(value) >= vault.SHORTEST:
                        extra_values.add(value)
        with suppress(OSError, secretstore.StoreError, secretstore.StoreMissing, RuntimeError, ValueError):
            fp_key = secretstore.fingerprint_key()
            if fp_key:
                for enc in (
                    fp_key.decode("utf-8", errors="ignore"),
                    fp_key.hex(),
                    base64.b64encode(fp_key).decode("ascii"),
                    base64.urlsafe_b64encode(fp_key).decode("ascii"),
                ):
                    if len(enc) >= vault.SHORTEST:
                        extra_values.add(enc)

        for key_file in (
            paths.PUSH_KEY_FILE,
            paths.TLS_KEY_FILE,
            paths.FINGERPRINT_KEY_FILE,
            paths.PI_KEYS_FILE,
            paths.ZTE_AUTHORITY,
        ):
            _collect_file_secret_values(key_file, extra_values)
        for folder in (paths.STATE_DIR, paths.TOKEN_CLIENT_DIR):
            if folder.is_dir():
                for candidate in sorted(folder.iterdir()):
                    if candidate.name.startswith("token-signing-") or folder == paths.TOKEN_CLIENT_DIR:
                        _collect_file_secret_values(candidate, extra_values)
        cfg_root = paths.CONFIG_DIR
        if cfg_root.is_dir():
            for here, dirs, files in os.walk(cfg_root, followlinks=False):
                dirs[:] = sorted(d for d in dirs if d != ".git")
                for fname in sorted(files):
                    fpath = Path(here) / fname
                    rel_parts = fpath.relative_to(cfg_root).parts
                    if backup.forbidden_name(fname) or any(backup.forbidden_name(p) for p in rel_parts):
                        _collect_file_secret_values(fpath, extra_values)

        self.redactions = scrub.Redactions(extra_values, escape=True).merged_with(base)
        self.home_prefixes = sorted(
            {
                str(p)
                for p in (paths.HOME, Path.home(), paths.HOME.resolve())
                if len(str(p)) >= 4 and str(p) != "/"
            },
            key=len,
            reverse=True,
        )
        self.raw_needles: tuple[bytes, ...] = tuple(
            sorted(
                {
                    v.encode("utf-8")
                    for v in (*self.redactions.values, *extra_values)
                    if len(v) >= vault.SHORTEST
                },
                key=len,
                reverse=True,
            )
        )

    def scrub_plain(self, text: str) -> str:
        if not text:
            return text
        out = self.redactions.apply(text)[0]
        for home_prefix in self.home_prefixes:
            if home_prefix in out:
                out = out.replace(home_prefix, "[redacted-home]")
        out = _HOME_PATH_RE.sub("[redacted-home]", out)
        out = _BEARER_RE.sub(r"\1[redacted]", out)
        out = _AUTH_HDR_RE.sub(r"\1[redacted]", out)
        out = _COOKIE_HDR_RE.sub(r"\1[redacted]", out)
        out = _SESSION_COOKIE_RE.sub(r"\1[redacted]", out)
        out = _PROVIDER_KEY_RE.sub("[redacted]", out)
        out = _EXPLICIT_SECRET_ASSIGN_RE.sub(r"\1[redacted]\3", out)
        return out

    def _scrub_obj(self, obj: object) -> object:
        if isinstance(obj, str):
            return self.scrub_plain(obj)
        if isinstance(obj, list):
            return [self._scrub_obj(item) for item in obj]
        if isinstance(obj, dict):
            return {
                (self.scrub_plain(k) if isinstance(k, str) else k): self._scrub_obj(v)
                for k, v in obj.items()
            }
        return obj

    def scrub_text(self, text: str) -> str:
        if not text:
            return text
        stripped = text.lstrip()
        if stripped.startswith(("{", "[")):
            try:
                parsed = json.loads(text)
            except ValueError:
                pass
            else:
                scrubbed = self._scrub_obj(parsed)
                if scrubbed == parsed:
                    return text
                return json.dumps(scrubbed, ensure_ascii=False)
        return self.scrub_plain(text)

    def scan_bytes(self, data: bytes) -> str | None:
        if self.instance_tag:
            tag_prefix = f"ar_{self.instance_tag}_".encode("ascii")
            if tag_prefix in data:
                return f"token prefix {tag_prefix.decode('ascii')}"
        for needle in self.raw_needles:
            if needle in data:
                return "secret value"
        text = data.decode("utf-8", errors="ignore")
        if scrub.TOKEN_PATTERN.search(text):
            return "arete token"
        if scrub.PRIVATE_KEY_START.search(text):
            return "private key"
        if _PROVIDER_KEY_RE.search(text):
            return "provider API key"
        if _BEARER_RE.search(text) or _AUTH_HDR_RE.search(text):
            return "authorization bearer token"
        if _COOKIE_HDR_RE.search(text) or _SESSION_COOKIE_RE.search(text):
            return "session cookie"
        if _EXPLICIT_SECRET_ASSIGN_RE.search(text):
            return "inline credential assignment"
        for home_prefix in self.home_prefixes:
            if home_prefix in text:
                return f"home path {home_prefix}"
        if _HOME_PATH_RE.search(text):
            return "home directory path"
        return None


def _sha256_and_size(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while chunk := f.read(SCAN_CHUNK_BYTES):
            h.update(chunk)
            total += len(chunk)
    return h.hexdigest(), total


def _read_bounded_gzip(raw_gz: bytes, *, context: str) -> bytes:
    with gzip.GzipFile(fileobj=io.BytesIO(raw_gz)) as gz:
        chunks: list[bytes] = []
        total = 0
        while chunk := gz.read(SCAN_CHUNK_BYTES):
            total += len(chunk)
            if total > MAX_GZIP_SCAN_BYTES:
                raise RuntimeError(f"decompressed gzip member in {context} exceeds {MAX_GZIP_SCAN_BYTES} bytes")
            chunks.append(chunk)
        return b"".join(chunks)


def _part_find_leak(path: Path, scrubber: _ExportScrubber, *, inspect_tar: bool = False) -> str | None:
    if not inspect_tar:
        data = path.read_bytes()
        return scrubber.scan_bytes(data)
    try:
        with tarfile.open(path, "r") as tf:
            while (member := tf.next()) is not None:
                if reason := scrubber.scan_bytes(member.name.encode("utf-8", errors="replace")):
                    return f"member name ({reason})"
                if not member.isfile():
                    continue
                extracted = tf.extractfile(member)
                if extracted is None:
                    continue
                with extracted:
                    raw = extracted.read(MAX_MEMBER_BYTES + 1)
                if len(raw) > MAX_MEMBER_BYTES:
                    raise RuntimeError(f"part {path.name} member {member.name} exceeds size limit")
                if reason := scrubber.scan_bytes(raw):
                    return f"{member.name} ({reason})"
                if member.name.endswith(".gz"):
                    try:
                        decompressed = _read_bounded_gzip(raw, context=f"{path.name}:{member.name}")
                    except (OSError, EOFError, ValueError, zlib.error):
                        continue
                    if reason := scrubber.scan_bytes(decompressed):
                        return f"{member.name} decompressed ({reason})"
    except tarfile.TarError:
        pass
    return None


def _scrub_file_bytes(raw: bytes, arcname: str, scrubber: _ExportScrubber) -> bytes:
    if arcname.endswith(".gz"):
        try:
            inner = _read_bounded_gzip(raw, context=arcname)
        except (OSError, EOFError, ValueError, zlib.error):
            if reason := scrubber.scan_bytes(raw):
                raise RuntimeError(f"cannot export {arcname}: corrupt gzip holding {reason}") from None
            return raw
        try:
            text = inner.decode("utf-8")
        except UnicodeDecodeError:
            if reason := scrubber.scan_bytes(inner):
                raise RuntimeError(f"cannot export binary gzip {arcname} holding {reason}") from None
            return raw
        scrubbed_text = scrubber.scrub_text(text)
        if scrubbed_text == text:
            return raw
        return gzip.compress(scrubbed_text.encode("utf-8"), mtime=0)
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        if reason := scrubber.scan_bytes(raw):
            raise RuntimeError(f"cannot export binary file {arcname} holding {reason}") from None
        return raw
    scrubbed_text = scrubber.scrub_text(text)
    return raw if scrubbed_text == text else scrubbed_text.encode("utf-8")


def _add_directory_to_tar(
    tar_path: Path,
    source_dir: Path,
    *,
    skip_top_dirs: set[str] | None = None,
    skip_file_predicate=None,
    scrubber: _ExportScrubber | None = None,
) -> int:
    """Pack regular files and directories from source_dir into tar_path. Returns top-level dir count."""
    skip_top = skip_top_dirs or set()
    top_dirs = 0
    with tarfile.open(tar_path, "w") as tf:
        if not source_dir.is_dir():
            return 0
        for entry in sorted(source_dir.iterdir(), key=lambda p: p.name):
            if entry.is_symlink() or entry.name in skip_top or backup.forbidden_name(entry.name):
                continue
            if entry.is_dir():
                top_dirs += 1
                _add_tree(tf, entry, entry.name, skip_file_predicate=skip_file_predicate, scrubber=scrubber)
            elif entry.is_file():
                if skip_file_predicate and skip_file_predicate(entry):
                    continue
                _add_file(tf, entry, entry.name, scrubber=scrubber)
    return top_dirs


def _add_bytes_member(tf: tarfile.TarFile, arcname: str, data: bytes, *, mtime: int = 0, mode: int = 0o600) -> None:
    info = tarfile.TarInfo(name=arcname)
    info.size = len(data)
    info.mtime = mtime
    info.mode = mode & 0o755
    info.type = tarfile.REGTYPE
    tf.addfile(info, io.BytesIO(data))


def _add_file(tf: tarfile.TarFile, path: Path, arcname: str, *, scrubber: _ExportScrubber | None = None) -> None:
    st = path.lstat()
    if scrubber is not None:
        raw = path.read_bytes()
        cleaned = _scrub_file_bytes(raw, arcname, scrubber)
        _add_bytes_member(tf, arcname, cleaned, mtime=int(st.st_mtime), mode=st.st_mode & 0o755)
        return
    info = tarfile.TarInfo(name=arcname)
    info.size = st.st_size
    info.mtime = int(st.st_mtime)
    info.mode = st.st_mode & 0o755
    info.type = tarfile.REGTYPE
    with path.open("rb") as f:
        tf.addfile(info, f)


def _add_tree(
    tf: tarfile.TarFile,
    folder: Path,
    prefix: str,
    *,
    skip_file_predicate=None,
    scrubber: _ExportScrubber | None = None,
) -> None:
    st = folder.lstat()
    dir_info = tarfile.TarInfo(name=prefix)
    dir_info.type = tarfile.DIRTYPE
    dir_info.mtime = int(st.st_mtime)
    dir_info.mode = (st.st_mode & 0o755) or 0o755
    tf.addfile(dir_info)
    for child in sorted(folder.iterdir(), key=lambda p: p.name):
        if child.is_symlink() or backup.forbidden_name(child.name):
            continue
        rel = f"{prefix}/{child.name}"
        if child.is_dir():
            _add_tree(tf, child, rel, skip_file_predicate=skip_file_predicate, scrubber=scrubber)
        elif child.is_file():
            if skip_file_predicate and skip_file_predicate(child):
                continue
            _add_file(tf, child, rel, scrubber=scrubber)


def _pack_scrubbed_blobs_tar(
    tar_path: Path,
    blobs_dir: Path,
    *,
    export_blobs: set[str],
    scrubber: _ExportScrubber,
) -> dict[str, tuple[str, int]]:
    """Pack non-export blobs, scrubbing any text blobs that hold secrets/home paths."""
    renames: dict[str, tuple[str, int]] = {}
    written: set[str] = set()
    with tarfile.open(tar_path, "w") as tf:
        if not blobs_dir.is_dir():
            return renames
        for prefix_dir in sorted(blobs_dir.iterdir(), key=lambda p: p.name):
            if prefix_dir.is_symlink() or not prefix_dir.is_dir():
                continue
            for blob_file in sorted(prefix_dir.iterdir(), key=lambda p: p.name):
                if blob_file.is_symlink() or not blob_file.is_file():
                    continue
                name = blob_file.name
                if not name.endswith(".gz"):
                    continue
                old_sha = name[:-3]
                if old_sha in export_blobs:
                    continue
                raw_gz = blob_file.read_bytes()
                try:
                    plain = _read_bounded_gzip(raw_gz, context=f"blob:{old_sha}")
                except (OSError, EOFError, ValueError, zlib.error):
                    if reason := scrubber.scan_bytes(raw_gz):
                        raise RuntimeError(f"cannot export corrupt blob {old_sha} holding {reason}") from None
                    arcname = f"{prefix_dir.name}/{name}"
                    if arcname not in written:
                        written.add(arcname)
                        _add_bytes_member(tf, arcname, raw_gz, mode=0o600)
                    continue

                if scrubber.scan_bytes(plain) is None:
                    arcname = f"{prefix_dir.name}/{name}"
                    if arcname not in written:
                        written.add(arcname)
                        _add_bytes_member(tf, arcname, raw_gz, mode=0o600)
                    continue

                try:
                    text = plain.decode("utf-8")
                except UnicodeDecodeError:
                    raise RuntimeError(f"cannot export binary blob {old_sha} holding sensitive bytes") from None
                scrubbed_bytes = scrubber.scrub_text(text).encode("utf-8")
                if reason := scrubber.scan_bytes(scrubbed_bytes):
                    raise RuntimeError(f"blob {old_sha} still holds {reason} after scrubbing")
                new_sha = hashlib.sha256(scrubbed_bytes).hexdigest()
                new_gz = gzip.compress(scrubbed_bytes, mtime=0)
                renames[old_sha] = (new_sha, len(scrubbed_bytes))
                arcname = f"{new_sha[:2]}/{new_sha}.gz"
                if arcname not in written:
                    written.add(arcname)
                    _add_bytes_member(tf, arcname, new_gz, mode=0o600)
    return renames


def _user_table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    names = [
        str(r[0])
        for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
    ]
    return {
        name: int(conn.execute(f"SELECT COUNT(*) FROM {foundation.quoted(name)}").fetchone()[0])  # noqa: S608
        for name in names
    }


def _scrub_db_text_columns(conn: sqlite3.Connection, tables: set[str], scrubber: _ExportScrubber) -> None:
    skip_tables = {"schema_migrations", "schema_meta", "secrets", "secret_events"}
    for table in sorted(tables - skip_tables):
        if table.startswith("sqlite_"):
            continue
        q_table = foundation.quoted(table)
        fk_cols = {str(r[3]) for r in conn.execute(f"PRAGMA foreign_key_list({q_table})")}
        cols_info = conn.execute(f"PRAGMA table_info({q_table})").fetchall()
        text_cols = [
            str(r[1])
            for r in cols_info
            if int(r[5]) == 0
            and str(r[1]) not in _PROTECTED_DB_COLUMNS
            and str(r[1]) not in fk_cols
            and not str(r[1]).endswith(("_at", "_until", "_since"))
        ]
        if not text_cols:
            continue
        select_cols = ", ".join(["rowid AS _rowid", *(foundation.quoted(c) for c in text_cols)])
        rows = conn.execute(f"SELECT {select_cols} FROM {q_table}").fetchall()  # noqa: S608
        for row in rows:
            updates: list[str] = []
            params: list[object] = []
            for col in text_cols:
                val = row[col]
                if not isinstance(val, str) or not val:
                    continue
                cleaned = scrubber.scrub_text(val)
                if cleaned != val:
                    updates.append(f"{foundation.quoted(col)} = ?")
                    params.append(cleaned)
            if updates:
                params.append(row["_rowid"])
                conn.execute(
                    f"UPDATE {q_table} SET {', '.join(updates)} WHERE rowid = ?",  # noqa: S608
                    params,
                )


def _apply_blob_renames_in_db(
    conn: sqlite3.Connection,
    tables: set[str],
    blob_renames: dict[str, tuple[str, int]],
) -> None:
    if not blob_renames or "blobs" not in tables:
        return
    for old_sha, (new_sha, new_size) in blob_renames.items():
        if old_sha == new_sha:
            continue
        existing_new = conn.execute("SELECT 1 FROM blobs WHERE sha256 = ?", (new_sha,)).fetchone()
        if existing_new is not None:
            conn.execute("DELETE FROM blobs WHERE sha256 = ?", (old_sha,))
        else:
            conn.execute(
                "UPDATE blobs SET sha256 = ?, bytes = ? WHERE sha256 = ?",
                (new_sha, new_size, old_sha),
            )
        if "step_inputs" in tables:
            conn.execute("UPDATE step_inputs SET sha256 = ? WHERE sha256 = ?", (new_sha, old_sha))
        if "research" in tables:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(research)")}
            if "blob" in cols:
                conn.execute("UPDATE research SET blob = ? WHERE blob = ?", (new_sha, old_sha))
        if "outbox_revisions" in tables:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(outbox_revisions)")}
            if "payload_blob" in cols:
                conn.execute("UPDATE outbox_revisions SET payload_blob = ? WHERE payload_blob = ?", (new_sha, old_sha))


def _scrub_snapshot(
    staged_db: Path,
    *,
    runs_since: str | None,
    scrubber: _ExportScrubber,
    blob_renames: dict[str, tuple[str, int]] | None = None,
) -> dict:
    """Scrub secrets/tokens/host-bound rows from staged_db and return manifest inputs."""
    conn = foundation.connect_db(staged_db)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA secure_delete = ON")
        tables = {
            str(r[0])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        now = util.iso()
        conn.execute("BEGIN IMMEDIATE")
        try:
            if "schema_meta" in tables:
                conn.execute(
                    "DELETE FROM schema_meta WHERE key IN "
                    "('moving', 'moved_to', 'draining', 'token_key_ref', 'serve_host', 'serve_host_name')"
                )
                row_sd = conn.execute(
                    "SELECT value FROM schema_meta WHERE key = ?",
                    (secretstore.KEY_STORE_DIR,),
                ).fetchone()
                if row_sd is not None and row_sd[0]:
                    cleaned_sd = scrubber.scrub_plain(str(row_sd[0]))
                    if cleaned_sd != str(row_sd[0]):
                        conn.execute(
                            "UPDATE schema_meta SET value = ? WHERE key = ?",
                            (cleaned_sd, secretstore.KEY_STORE_DIR),
                        )
            if "tokens" in tables:
                conn.execute(
                    "UPDATE tokens SET "
                    "hash = 'exported:' || id, "
                    "revoked_at = COALESCE(revoked_at, ?), "
                    "revoke_reason = CASE WHEN revoked_at IS NULL THEN 'export' ELSE revoke_reason END, "
                    "last_used_node = NULL",
                    (now,),
                )
            if "leases" in tables:
                lease_info = {r[1]: r for r in conn.execute("PRAGMA table_info(leases)")}
                if "token_hash" in lease_info:
                    clear_val = "" if lease_info["token_hash"][3] else None
                    conn.execute("UPDATE leases SET token_hash = ?", (clear_val,))
                if "host_key_fingerprint" in lease_info:
                    clear_fp = "" if lease_info["host_key_fingerprint"][3] else None
                    conn.execute("UPDATE leases SET host_key_fingerprint = ?", (clear_fp,))
                if "address" in lease_info:
                    clear_addr = "" if lease_info["address"][3] else None
                    conn.execute("UPDATE leases SET address = ?", (clear_addr,))
            for table in ("lease_tokens", "idempotency", "pending_commands", "push_subscriptions", "principal_logins"):
                if table in tables:
                    conn.execute(f"DELETE FROM {foundation.quoted(table)}")  # noqa: S608
            active_humans = 0
            if "principals" in tables:
                active_humans = int(conn.execute(
                    "SELECT COUNT(*) FROM principals WHERE kind = 'human' AND status = 'active'"
                ).fetchone()[0])
            drop_chats = active_humans > 1
            if drop_chats:
                if "steps" in tables:
                    step_cols = {r[1] for r in conn.execute("PRAGMA table_info(steps)")}
                    if "chat_id" in step_cols:
                        conn.execute("UPDATE steps SET chat_id = NULL WHERE chat_id IS NOT NULL")
                for chat_table in ("chat_sessions", "chat_messages", "chats"):
                    if chat_table in tables:
                        conn.execute(f"DELETE FROM {foundation.quoted(chat_table)}")  # noqa: S608
            if blob_renames:
                _apply_blob_renames_in_db(conn, tables, blob_renames)
            _scrub_db_text_columns(conn, tables, scrubber)
            conn.execute("COMMIT")
        except BaseException:
            with suppress(BaseException):
                conn.execute("ROLLBACK")
            raise
        conn.execute("VACUUM")

        meta = foundation.metadata(conn)
        schema_version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        counts = _user_table_counts(conn)
        principals_list = [
            {"id": str(r["id"]), "kind": str(r["kind"]), "role": r["role"]}
            for r in conn.execute("SELECT id, kind, role FROM principals ORDER BY id")
        ] if "principals" in tables else []
        secrets_list = [
            {"name": str(r["name"]), "scope": str(r["scope"]), "fingerprint": r["fingerprint"]}
            for r in conn.execute("SELECT name, scope, fingerprint FROM secrets ORDER BY scope, name")
        ] if "secrets" in tables else []
        excluded_runs: set[str] = set()
        if runs_since and "runs" in tables:
            excluded_runs = {
                str(r[0])
                for r in conn.execute("SELECT id FROM runs WHERE started < ?", (runs_since,))
            }
        chat_run_ids: set[str] = set()
        if drop_chats:
            chat_run_ids.add("chat")
            if "runs" in tables:
                chat_run_ids.update(
                    str(r[0])
                    for r in conn.execute("SELECT id FROM runs WHERE kind = 'chat'")
                )
        export_blobs = exports_store.export_blob_shas(conn)
        return {
            "instance_id": str(meta.get("instance_id") or ""),
            "instance_tag": str(meta.get("instance_tag") or ""),
            "schema_version": schema_version,
            "counts": counts,
            "principals": principals_list,
            "secrets": secrets_list,
            "drop_chats": drop_chats,
            "excluded_runs": excluded_runs,
            "chat_run_ids": chat_run_ids,
            "export_blobs": export_blobs,
        }
    finally:
        conn.close()


def _git_objects_have_leaks(repo_dir: Path, env: dict[str, str], scrubber: _ExportScrubber) -> bool:
    listed = subprocess.run(
        ["git", "rev-list", "--objects", "--all"],
        cwd=repo_dir,
        env=env,
        capture_output=True,
        timeout=120,
        check=True,
    )
    for line in listed.stdout.decode("utf-8", errors="replace").splitlines():
        parts = line.split(" ", 1)
        obj_sha = parts[0].strip()
        if not obj_sha:
            continue
        obj_type = subprocess.run(
            ["git", "cat-file", "-t", obj_sha],
            cwd=repo_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        ).stdout.strip()
        if obj_type not in ("blob", "commit"):
            continue
        raw = subprocess.run(
            ["git", "cat-file", obj_type, obj_sha],
            cwd=repo_dir,
            env=env,
            capture_output=True,
            timeout=30,
            check=True,
        ).stdout
        if scrubber.scan_bytes(raw) is not None:
            return True
    return False


def _parse_commit_metadata(raw_commit: bytes) -> tuple[list[str], str, str, str]:
    header_bytes, _, message_bytes = raw_commit.partition(b"\n\n")
    parents: list[str] = []
    author_line = "arete <arete@local> 0 +0000"
    committer_line = "arete <arete@local> 0 +0000"
    for line in header_bytes.decode("utf-8", errors="replace").splitlines():
        if line.startswith("parent "):
            parents.append(line[7:].strip())
        elif line.startswith("author "):
            author_line = line[7:].strip()
        elif line.startswith("committer "):
            committer_line = line[10:].strip()
    return parents, author_line, committer_line, message_bytes.decode("utf-8", errors="replace")


def _split_git_ident(line: str, scrubber: _ExportScrubber) -> tuple[str, str, str]:
    # Format: Name <email> timestamp tz
    m = re.match(r"^(.*?) <([^>]*)> (\d+ [+-]\d{4})$", line)
    if not m:
        return "arete", "arete@local", "0 +0000"
    name = scrubber.scrub_plain(m.group(1))
    email = scrubber.scrub_plain(m.group(2))
    return name or "arete", email or "arete@local", m.group(3)


def _build_scrubbed_config_repo(src_root: Path, dst_root: Path, env: dict[str, str], scrubber: _ExportScrubber) -> None:
    subprocess.run(["git", "init", "--bare", "-q", str(dst_root)], check=True, capture_output=True, env=env, timeout=30)
    commits = subprocess.run(
        ["git", "rev-list", "--reverse", "--topo-order", "--all"],
        cwd=src_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    ).stdout.splitlines()
    sha_map: dict[str, str] = {}
    blob_cache: dict[str, str] = {}
    for old_commit in [c.strip() for c in commits if c.strip()]:
        raw_commit = subprocess.run(
            ["git", "cat-file", "commit", old_commit],
            cwd=src_root,
            env=env,
            capture_output=True,
            timeout=30,
            check=True,
        ).stdout
        parents, author_raw, committer_raw, message = _parse_commit_metadata(raw_commit)
        a_name, a_email, a_date = _split_git_ident(author_raw, scrubber)
        c_name, c_email, c_date = _split_git_ident(committer_raw, scrubber)
        clean_message = scrubber.scrub_plain(message)

        ls_tree = subprocess.run(
            ["git", "ls-tree", "-r", "-z", old_commit],
            cwd=src_root,
            env=env,
            capture_output=True,
            timeout=30,
            check=True,
        ).stdout
        index_lines: list[bytes] = []
        for entry in ls_tree.split(b"\x00"):
            if not entry:
                continue
            meta_part, _, rel_path_bytes = entry.partition(b"\t")
            mode_str, obj_type, old_blob_sha = meta_part.decode("ascii").split(" ")
            if obj_type != "blob":
                continue
            new_blob_sha = blob_cache.get(old_blob_sha)
            if new_blob_sha is None:
                raw_blob = subprocess.run(
                    ["git", "cat-file", "blob", old_blob_sha],
                    cwd=src_root,
                    env=env,
                    capture_output=True,
                    timeout=30,
                    check=True,
                ).stdout
                cleaned_blob = _scrub_file_bytes(raw_blob, rel_path_bytes.decode("utf-8", errors="replace"), scrubber)
                new_blob_sha = subprocess.run(
                    ["git", "--git-dir", str(dst_root), "hash-object", "-w", "--stdin"],
                    input=cleaned_blob,
                    env=env,
                    capture_output=True,
                    timeout=30,
                    check=True,
                ).stdout.decode("ascii").strip()
                blob_cache[old_blob_sha] = new_blob_sha
            index_lines.append(f"{mode_str} blob {new_blob_sha}\t".encode("ascii") + rel_path_bytes + b"\x00")

        subprocess.run(
            ["git", "--git-dir", str(dst_root), "read-tree", "--empty"],
            env=env,
            capture_output=True,
            timeout=30,
            check=True,
        )
        if index_lines:
            subprocess.run(
                ["git", "--git-dir", str(dst_root), "update-index", "-z", "--index-info"],
                input=b"".join(index_lines),
                env=env,
                capture_output=True,
                timeout=30,
                check=True,
            )
        new_tree = subprocess.run(
            ["git", "--git-dir", str(dst_root), "write-tree"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        ).stdout.strip()
        commit_cmd = ["git", "--git-dir", str(dst_root), "commit-tree", new_tree]
        for p in parents:
            commit_cmd.extend(["-p", sha_map[p]])
        commit_cmd.extend(["-F", "-"])
        commit_env = {
            **env,
            "GIT_AUTHOR_NAME": a_name,
            "GIT_AUTHOR_EMAIL": a_email,
            "GIT_AUTHOR_DATE": a_date,
            "GIT_COMMITTER_NAME": c_name,
            "GIT_COMMITTER_EMAIL": c_email,
            "GIT_COMMITTER_DATE": c_date,
        }
        new_commit = subprocess.run(
            commit_cmd,
            input=clean_message.encode("utf-8"),
            env=commit_env,
            capture_output=True,
            timeout=30,
            check=True,
        ).stdout.decode("ascii").strip()
        sha_map[old_commit] = new_commit

    refs = subprocess.run(
        ["git", "show-ref"],
        cwd=src_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    for line in refs.stdout.splitlines():
        parts = line.strip().split(" ", 1)
        if len(parts) == 2 and parts[0] in sha_map:
            subprocess.run(
                ["git", "--git-dir", str(dst_root), "update-ref", parts[1], sha_map[parts[0]]],
                env=env,
                capture_output=True,
                timeout=30,
                check=True,
            )
    head_ref = f"refs/heads/{configrepo.branch_name(src_root)}"
    subprocess.run(
        ["git", "--git-dir", str(dst_root), "symbolic-ref", "HEAD", head_ref],
        env=env,
        capture_output=True,
        timeout=30,
        check=False,
    )


def _create_config_bundle(target: Path, *, scrubber: _ExportScrubber | None = None) -> None:
    root = paths.CONFIG_DIR.resolve()
    if not configrepo.is_repo(root):
        with foundation.export_write_scope():
            configrepo.ensure_repo()
    backup._check_config_history(root)
    env = {
        **environment.build(()),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0",
    }
    bundle_cwd = root
    tmp_repo_dir: tempfile.TemporaryDirectory[str] | None = None
    try:
        if scrubber is not None and _git_objects_have_leaks(root, env, scrubber):
            tmp_repo_dir = tempfile.TemporaryDirectory(prefix="arete-cfg-scrub-")
            scrubbed_bare = Path(tmp_repo_dir.name) / "config.git"
            _build_scrubbed_config_repo(root, scrubbed_bare, env, scrubber)
            bundle_cwd = scrubbed_bare
        res = subprocess.run(
            ["git", "bundle", "create", str(target), "--all"],
            check=False,
            cwd=bundle_cwd,
            capture_output=True,
            timeout=300,
            env=env,
        )
        if res.returncode != 0 or not target.is_file() or target.stat().st_size == 0:
            raise RuntimeError(
                f"git bundle create failed ({res.returncode}): "
                f"{util.first_line(res.stderr.decode(errors='replace'), 200)}"
            )
        verified = subprocess.run(
            ["git", "bundle", "verify", str(target)],
            check=False,
            cwd=bundle_cwd,
            capture_output=True,
            timeout=300,
            env=env,
        )
        if verified.returncode != 0:
            raise RuntimeError(
                f"git bundle verify failed ({verified.returncode}): "
                f"{util.first_line(verified.stderr.decode(errors='replace'), 200)}"
            )
        if scrubber is not None:
            with tempfile.TemporaryDirectory(prefix="arete-cfg-verify-") as check_dir:
                check_bare = Path(check_dir) / "verify.git"
                subprocess.run(
                    ["git", "clone", "--bare", "-q", str(target), str(check_bare)],
                    check=True,
                    capture_output=True,
                    timeout=120,
                    env=env,
                )
                if _git_objects_have_leaks(check_bare, env, scrubber):
                    raise RuntimeError("part config.bundle holds unscrubbed sensitive data")
    finally:
        if tmp_repo_dir is not None:
            tmp_repo_dir.cleanup()


def run_export(export_num: int) -> dict | None:
    """Execute one queued export job in the background export pool."""
    with principals.acting("hand"):
        with foundation.export_write_scope(), foundation.tx() as c:
            row = exports_store.mark_running(c, export_num)
        if row is None:
            return None

        runs_since = row.get("runs_since")
        moved_to = row.get("moved_to")
        exports_root = paths.STATE_DIR / "exports"
        exports_root.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=f"EX-{export_num}-", dir=exports_root))
        try:
            staged_db = staging / "arete.db"
            taken = backup.snapshot("export", target=staged_db)
            if taken is None or not taken.is_file():
                raise RuntimeError("backup.snapshot produced no database copy")
            if taken != staged_db:
                shutil.copyfile(taken, staged_db)

            probe_conn = foundation.connect_db(staged_db, readonly=True)
            try:
                meta = foundation.metadata(probe_conn)
                instance_tag = str(meta.get("instance_tag") or "")
                export_blobs = exports_store.export_blob_shas(probe_conn)
            finally:
                probe_conn.close()

            scrubber = _ExportScrubber(instance_tag=instance_tag)
            blobs_tar = staging / "blobs.tar"
            blob_renames = _pack_scrubbed_blobs_tar(
                blobs_tar,
                blob_store.blobs_dir(),
                export_blobs=export_blobs,
                scrubber=scrubber,
            )

            info = _scrub_snapshot(
                staged_db,
                runs_since=runs_since,
                scrubber=scrubber,
                blob_renames=blob_renames,
            )

            skip_runs = set(info["excluded_runs"]) | set(info["chat_run_ids"])
            runs_tar = staging / "runs.tar"
            run_folders = _add_directory_to_tar(
                runs_tar,
                paths.RUNS_DIR,
                skip_top_dirs=skip_runs,
                scrubber=scrubber,
            )

            sessions_tar = staging / "sessions.tar"
            _add_directory_to_tar(sessions_tar, paths.STATE_DIR / "sessions", scrubber=scrubber)

            config_bundle = staging / "config.bundle"
            _create_config_bundle(config_bundle, scrubber=scrubber)

            parts_map = {
                "arete.db": staged_db,
                "runs.tar": runs_tar,
                "sessions.tar": sessions_tar,
                "blobs.tar": blobs_tar,
                "config.bundle": config_bundle,
            }

            part_entries: list[dict[str, str | int]] = []
            for part_name in PART_NAMES:
                part_path = parts_map[part_name]
                if part_name != "config.bundle":
                    if leak := _part_find_leak(part_path, scrubber, inspect_tar=part_name.endswith(".tar")):
                        raise RuntimeError(f"part {part_name} holds sensitive data ({leak})")
                digest, size = _sha256_and_size(part_path)
                part_entries.append({"name": part_name, "sha256": digest, "bytes": size})

            manifest = {
                "format": BUNDLE_FORMAT,
                "instance_id": info["instance_id"],
                "instance_tag": instance_tag,
                "engine_sha": codebase.STAMP or codebase.load(),
                "schema_version": info["schema_version"],
                "parts": part_entries,
                "counts": {**info["counts"], "run_folders": run_folders},
                "principals": info["principals"],
                "secrets": info["secrets"],
                "moved_to": moved_to,
            }
            manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8") + b"\n"
            if leak := scrubber.scan_bytes(manifest_bytes):
                raise RuntimeError(f"part manifest.json holds sensitive data ({leak})")
            manifest_path = staging / "manifest.json"
            manifest_path.write_bytes(manifest_bytes)

            bundle_path = staging / "bundle.tar"
            with tarfile.open(bundle_path, "w") as tf:
                _add_file(tf, manifest_path, "manifest.json")
                for part_name in PART_NAMES:
                    _add_file(tf, parts_map[part_name], part_name)

            bundle_bytes = bundle_path.read_bytes()
            with blob_store.lock():
                blob_sha, _ = blob_store.write_file(bundle_bytes)
                with foundation.export_write_scope(), foundation.tx() as c:
                    blob_store.record_row(c, blob_sha, "export", len(bundle_bytes))
                    done = exports_store.mark_done(
                        c,
                        export_num,
                        blob=blob_sha,
                        size=len(bundle_bytes),
                        manifest=manifest,
                        moved_to=moved_to,
                    )
            return exports_store.public(done)
        except BaseException as exc:
            error_text = util.first_line(str(exc) or type(exc).__name__, 500)
            with suppress(BaseException), foundation.export_write_scope(), foundation.tx() as c:
                exports_store.mark_failed(c, export_num, error_text)
            return None
        finally:
            shutil.rmtree(staging, ignore_errors=True)


_TAR_READ_ERRORS = (tarfile.TarError, EOFError, OSError, zlib.error, lzma.LZMAError, ValueError)


def _validate_tar_member(
    member: tarfile.TarInfo,
    dest: Path,
    *,
    seen_files: set[str] | None = None,
    seen_dirs: set[str] | None = None,
    allowed_top_names: frozenset[str] | None = None,
) -> tuple[Path, str]:
    raw_name = member.name
    if not raw_name or "\x00" in raw_name or "\\" in raw_name:
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_name):
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    if raw_name.startswith(("/", "~")) or (len(raw_name) >= 2 and raw_name[1] == ":"):
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    if member.issym() or member.islnk() or member.isfifo() or member.isdev() or member.linkname:
        raise ImportRefused(f"unsupported archive member type for {raw_name!r}")
    if not (member.isfile() or member.isdir()):
        raise ImportRefused(f"unsupported archive member type for {raw_name!r}")
    if member.size < 0 or member.size > MAX_MEMBER_BYTES:
        raise ImportRefused(f"archive member {raw_name!r} exceeds size limits ({member.size} bytes)")

    stripped = raw_name[:-1] if (member.isdir() and raw_name.endswith("/")) else raw_name
    parts = stripped.split("/")
    if not stripped or any(part in ("", ".", "..") for part in parts):
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    if allowed_top_names is not None:
        if len(parts) != 1 or parts[0] not in allowed_top_names or member.isdir():
            raise ImportRefused(f"unexpected archive member {raw_name!r}")

    norm_rel = "/".join(parts)
    if seen_files is not None and seen_dirs is not None:
        if member.isdir():
            if norm_rel in seen_files:
                raise ImportRefused(f"archive member type collision for {raw_name!r}")
            seen_dirs.add(norm_rel)
        else:
            if norm_rel in seen_files or norm_rel in seen_dirs:
                raise ImportRefused(f"duplicate archive member {raw_name!r}")
            seen_files.add(norm_rel)

    root = dest.resolve()
    target = (root / Path(*parts)).resolve(strict=False)
    if target != root and not target.is_relative_to(root):
        raise ImportRefused(f"archive member escapes destination: {raw_name!r}")
    cur = root
    for part in parts:
        cur = cur / part
        if cur.is_symlink():
            raise ImportRefused(f"destination path contains symlink: {cur}")
    return target, norm_rel


def _iter_tar_members(tf: tarfile.TarFile, tar_name: str):
    count = 0
    declared_total = 0
    while (member := tf.next()) is not None:
        count += 1
        if count > MAX_ARCHIVE_MEMBERS:
            raise ImportRefused(f"archive {tar_name} exceeds maximum member count ({MAX_ARCHIVE_MEMBERS})")
        if member.size > 0:
            declared_total += member.size
            if declared_total > MAX_TOTAL_ARCHIVE_BYTES:
                raise ImportRefused(f"archive {tar_name} exceeds maximum uncompressed size ({MAX_TOTAL_ARCHIVE_BYTES})")
        yield member


def _drain_archive_trailer(tf: tarfile.TarFile, tar_name: str, already_read: int = 0) -> None:
    """Drain remaining stream bytes so truncated gzip trailers (CRC/ISIZE) fail closed."""
    fileobj = getattr(tf, "fileobj", None)
    if fileobj is None:
        return
    total = already_read
    while chunk := fileobj.read(SCAN_CHUNK_BYTES):
        total += len(chunk)
        if total > MAX_TOTAL_ARCHIVE_BYTES:
            raise ImportRefused(f"archive {tar_name} exceeds maximum uncompressed size ({MAX_TOTAL_ARCHIVE_BYTES})")


def _validate_tar_archive(tar_path: Path, *, count_top_dirs: bool = False) -> int:
    top_dirs: set[str] = set()
    seen_files: set[str] = set()
    seen_dirs: set[str] = set()
    try:
        with tempfile.TemporaryDirectory(prefix="arete-tarcheck-") as dummy, tarfile.open(tar_path, "r") as tf:
            dummy_root = Path(dummy)
            declared_total = 0
            for member in _iter_tar_members(tf, tar_path.name):
                _, norm_rel = _validate_tar_member(
                    member, dummy_root, seen_files=seen_files, seen_dirs=seen_dirs
                )
                declared_total += max(0, member.size)
                if count_top_dirs:
                    parts = norm_rel.split("/")
                    if parts and (member.isdir() or len(parts) > 1):
                        top_dirs.add(parts[0])
            _drain_archive_trailer(tf, tar_path.name, declared_total)
    except _TAR_READ_ERRORS as err:
        raise ImportRefused(f"invalid archive {tar_path.name}: {err}") from None
    return len(top_dirs)


def _safe_extract_tar(
    tar_path: Path,
    dest: Path,
    *,
    allowed_top_names: frozenset[str] | None = None,
) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    seen_files: set[str] = set()
    seen_dirs: set[str] = set()
    total_extracted = 0
    try:
        with tarfile.open(tar_path, "r") as tf:
            for member in _iter_tar_members(tf, tar_path.name):
                target, _ = _validate_tar_member(
                    member,
                    dest,
                    seen_files=seen_files,
                    seen_dirs=seen_dirs,
                    allowed_top_names=allowed_top_names,
                )
                if member.isdir():
                    target.mkdir(parents=True, exist_ok=True)
                    with suppress(OSError):
                        os.chmod(target, (member.mode & 0o755) or 0o755)
                elif member.isfile():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    src = tf.extractfile(member)
                    if src is None:
                        raise ImportRefused(f"cannot read archive member {member.name!r}")
                    mode = (member.mode & 0o755) or 0o600
                    open_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
                    member_bytes = 0
                    with src:
                        fd = os.open(target, open_flags, mode)
                        try:
                            with os.fdopen(fd, "wb") as out:
                                while chunk := src.read(SCAN_CHUNK_BYTES):
                                    member_bytes += len(chunk)
                                    total_extracted += len(chunk)
                                    if member_bytes > MAX_MEMBER_BYTES or total_extracted > MAX_TOTAL_ARCHIVE_BYTES:
                                        raise ImportRefused(
                                            f"archive {tar_path.name} exceeded extraction byte limit"
                                        )
                                    out.write(chunk)
                        except BaseException:
                            with suppress(OSError):
                                target.unlink()
                            raise
                    if member_bytes != member.size:
                        with suppress(OSError):
                            target.unlink()
                        raise ImportRefused(
                            f"archive member {member.name!r} size mismatch "
                            f"(header {member.size}, actual {member_bytes})"
                        )
                    with suppress(OSError):
                        os.chmod(target, mode)
            _drain_archive_trailer(tf, tar_path.name, total_extracted)
    except _TAR_READ_ERRORS as err:
        raise ImportRefused(f"invalid archive {tar_path.name}: {err}") from None


def _rewrite_tag_prefix(reference: str, old_tag: str, new_tag: str) -> str:
    old_marker = f":arete/{old_tag}/"
    new_marker = f":arete/{new_tag}/"
    if old_marker in reference:
        return reference.replace(old_marker, new_marker, 1)
    return reference


def _clone_config_bundle(bundle_file: Path, config_dir: Path) -> None:
    env = environment.build(())
    config_dir.parent.mkdir(parents=True, exist_ok=True)
    res = subprocess.run(
        ["git", "clone", "-q", str(bundle_file), str(config_dir)],
        check=False,
        capture_output=True,
        timeout=300,
        env=env,
    )
    if res.returncode != 0:
        raise ImportRefused(
            f"git clone of config.bundle failed ({res.returncode}): "
            f"{util.first_line(res.stderr.decode(errors='replace'), 200)}"
        )
    root = config_dir.resolve()
    subprocess.run(["git", "remote", "remove", "origin"], cwd=root, check=False, capture_output=True, timeout=30, env=env)
    # Ensure expected branch is checked out and repo matches #291 layout.
    branch_check = subprocess.run(
        ["git", "show-ref", "--verify", "--quiet", f"refs/heads/{configrepo.BRANCH}"],
        cwd=root,
        check=False,
        capture_output=True,
        timeout=30,
        env=env,
    )
    if branch_check.returncode == 0:
        subprocess.run(
            ["git", "checkout", "-q", configrepo.BRANCH],
            cwd=root,
            check=False,
            capture_output=True,
            timeout=30,
            env=env,
        )
    for key, val in (
        ("core.fsync", "committed,reference,index"),
        ("core.fsyncMethod", "fsync"),
        ("commit.gpgsign", "false"),
    ):
        subprocess.run(["git", "config", key, val], cwd=root, check=True, capture_output=True, timeout=30, env=env)
    backup._check_config_history(root)
    configrepo._install_hook(root)


def _require_nonneg_int(val: object, field_name: str) -> int:
    if type(val) is not int or val < 0:
        raise ImportRefused(f"invalid integer field {field_name}: {val!r}")
    return val


def _check_manifest_counts(actual_counts: dict[str, int], manifest_counts: dict[str, int], *, deltas: dict[str, int] | None = None) -> None:
    adj = deltas or {}
    for table, expected in manifest_counts.items():
        if table == "run_folders":
            continue
        wanted = _require_nonneg_int(expected, f"counts.{table}") + int(adj.get(table, 0))
        got = actual_counts.get(table)
        if got is None or got != wanted:
            raise ImportRefused(f"table {table} row count mismatch (expected {wanted}, got {got})")


def _cleanup_written(
    state_dir: Path,
    config_dir: Path,
    *,
    state_existed: bool,
    config_existed: bool,
    pre_state: set[str],
    pre_config: set[str],
) -> None:
    for folder, existed, prior in ((state_dir, state_existed, pre_state), (config_dir, config_existed, pre_config)):
        if not folder.exists():
            continue
        if not existed:
            shutil.rmtree(folder, ignore_errors=True)
            continue
        for entry in list(folder.iterdir()):
            if entry.name in prior:
                continue
            if entry.is_dir() and not entry.is_symlink():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                with suppress(OSError):
                    entry.unlink()


def import_bundle(bundle_path: Path, *, mode: str) -> dict:
    """Import an exported bundle into an empty STATE_DIR and CONFIG_DIR (never through serve)."""
    if mode not in ("move", "copy"):
        raise ImportRefused(f"import mode must be 'move' or 'copy', not {mode!r}")

    serve_lock = paths.LOCKS_DIR / "serve.lock"
    if serve_lock.exists() and util.lock_is_held("serve"):
        raise ImportRefused("arete serve holds serve.lock; stop serve before importing")
    if paths.DB_FILE.exists():
        raise ImportRefused(f"{paths.DB_FILE} already exists; import requires an empty state directory")
    if paths.CONFIG_DIR.exists() and any(paths.CONFIG_DIR.iterdir()):
        raise ImportRefused(f"{paths.CONFIG_DIR} is not empty; import requires an empty config directory")
    if not bundle_path.is_file():
        raise ImportRefused(f"bundle {bundle_path} does not exist or is not a regular file")
    if bundle_path.stat().st_size > MAX_TOTAL_ARCHIVE_BYTES:
        raise ImportRefused(f"bundle {bundle_path} exceeds maximum archive size ({MAX_TOTAL_ARCHIVE_BYTES})")

    with tempfile.TemporaryDirectory(prefix="arete-import-") as tmp_root:
        staging = Path(tmp_root) / "bundle"
        _safe_extract_tar(
            bundle_path,
            staging,
            allowed_top_names=frozenset({"manifest.json", *PART_NAMES}),
        )

        manifest_file = staging / "manifest.json"
        if not manifest_file.is_file():
            raise ImportRefused("bundle is missing manifest.json")
        try:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        except (OSError, ValueError) as err:
            raise ImportRefused(f"manifest.json is unreadable: {err}") from None
        if not isinstance(manifest, dict):
            raise ImportRefused("manifest.json is not a JSON object")
        missing_keys = REQUIRED_MANIFEST_KEYS - set(manifest)
        if missing_keys:
            raise ImportRefused(f"manifest.json is missing fields: {', '.join(sorted(missing_keys))}")
        if manifest.get("format") != BUNDLE_FORMAT:
            raise ImportRefused(f"unsupported bundle format {manifest.get('format')!r}; expected {BUNDLE_FORMAT}")

        schema_version = manifest.get("schema_version")
        if type(schema_version) is not int or schema_version < 1:
            raise ImportRefused(f"invalid manifest schema_version {schema_version!r}")
        if schema_version > foundation.LATEST:
            raise ImportRefused(
                f"bundle schema_version {schema_version} is newer than this engine's latest migration {foundation.LATEST}"
            )
        if mode == "move" and not manifest.get("moved_to"):
            raise ImportRefused("bundle has no moved_to in manifest; refusing --move to avoid splitting the instance")

        parts = manifest.get("parts")
        if not isinstance(parts, list) or not parts:
            raise ImportRefused("manifest.json has no parts list")
        seen_parts: set[str] = set()
        for entry in parts:
            if not isinstance(entry, dict) or not {"name", "sha256", "bytes"} <= set(entry):
                raise ImportRefused(f"invalid part entry in manifest: {entry!r}")
            part_name = entry["name"]
            if not isinstance(part_name, str) or part_name not in PART_NAMES or part_name in seen_parts:
                raise ImportRefused(f"unexpected or duplicate part {part_name!r} in manifest")
            expected_bytes = _require_nonneg_int(entry["bytes"], f"parts[{part_name}].bytes")
            expected_sha = entry["sha256"]
            if not isinstance(expected_sha, str) or len(expected_sha) != 64:
                raise ImportRefused(f"invalid sha256 for part {part_name!r}")
            seen_parts.add(part_name)
            part_file = staging / part_name
            if not part_file.is_file():
                raise ImportRefused(f"bundle is missing part {part_name}")
            actual_sha, actual_bytes = _sha256_and_size(part_file)
            if actual_bytes != expected_bytes or actual_sha != expected_sha:
                raise ImportRefused(
                    f"part {part_name} failed integrity check "
                    f"(expected {expected_bytes} bytes / {expected_sha}, got {actual_bytes} bytes / {actual_sha})"
                )
        missing_parts = set(PART_NAMES) - seen_parts
        if missing_parts:
            raise ImportRefused(f"manifest is missing parts: {', '.join(sorted(missing_parts))}")

        manifest_counts = manifest.get("counts")
        if not isinstance(manifest_counts, dict):
            raise ImportRefused("manifest.json counts is not an object")

        staged_db = staging / "arete.db"
        check = backup.inspect(staged_db)
        if check["quick_check"] != "ok":
            raise ImportRefused(f"bundle arete.db failed quick_check: {check['quick_check']}")

        run_folders_in_tar = _validate_tar_archive(staging / "runs.tar", count_top_dirs=True)
        _validate_tar_archive(staging / "sessions.tar")
        _validate_tar_archive(staging / "blobs.tar")

        expected_run_folders = (
            _require_nonneg_int(manifest_counts["run_folders"], "counts.run_folders")
            if "run_folders" in manifest_counts
            else None
        )
        if expected_run_folders is not None and expected_run_folders != run_folders_in_tar:
            raise ImportRefused(
                f"run_folders count mismatch (expected {expected_run_folders}, got {run_folders_in_tar})"
            )

        check_conn = foundation.connect_db(staged_db, readonly=True)
        try:
            try:
                backup.validate_untrusted_schema(check_conn)
            except backup.Refused as err:
                raise ImportRefused(f"bundle arete.db failed schema validation: {err}") from None
            actual_ver = int(check_conn.execute("PRAGMA user_version").fetchone()[0])
            if actual_ver != schema_version:
                raise ImportRefused(
                    f"bundle schema_version mismatch (manifest {schema_version}, db {actual_ver})"
                )
            staged_meta = foundation.metadata(check_conn)
            if not staged_meta.get("instance_id") or not staged_meta.get("instance_tag"):
                raise ImportRefused("bundle arete.db is missing instance identity in schema_meta")
            if (
                str(staged_meta["instance_id"]) != str(manifest.get("instance_id") or "")
                or str(staged_meta["instance_tag"]) != str(manifest.get("instance_tag") or "")
            ):
                raise ImportRefused("bundle manifest identity does not match arete.db schema_meta")
            if check_conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tokens'").fetchone():
                unscrubbed = int(
                    check_conn.execute(
                        "SELECT COUNT(*) FROM tokens WHERE revoked_at IS NULL OR hash NOT LIKE 'exported:%'"
                    ).fetchone()[0]
                )
                if unscrubbed:
                    raise ImportRefused(f"bundle arete.db contains {unscrubbed} unscrubbed token row(s)")
            staged_counts = _user_table_counts(check_conn)
        except sqlite3.Error as err:
            raise ImportRefused(f"bundle arete.db is unreadable: {err}") from None
        finally:
            check_conn.close()
        _check_manifest_counts(staged_counts, manifest_counts)

        state_existed = False
        config_existed = False
        pre_state: set[str] = set()
        pre_config: set[str] = set()
        locked_entered = False

        try:
            paths.STATE_DIR.mkdir(parents=True, exist_ok=True)
            with util.lock("serve") as mine:
                if not mine:
                    raise ImportRefused("arete serve holds serve.lock; stop serve before importing")
                if paths.DB_FILE.exists():
                    raise ImportRefused(f"{paths.DB_FILE} already exists; import requires an empty state directory")
                if paths.CONFIG_DIR.exists() and any(paths.CONFIG_DIR.iterdir()):
                    raise ImportRefused(f"{paths.CONFIG_DIR} is not empty; import requires an empty config directory")
                state_existed = paths.STATE_DIR.exists()
                config_existed = paths.CONFIG_DIR.exists()
                pre_state = {p.name for p in paths.STATE_DIR.iterdir()} if state_existed else set()
                pre_config = {p.name for p in paths.CONFIG_DIR.iterdir()} if config_existed else set()
                locked_entered = True

                util.write_durably(paths.DB_FILE, staged_db.read_bytes(), 0o600)
                _safe_extract_tar(staging / "runs.tar", paths.RUNS_DIR)
                _safe_extract_tar(staging / "sessions.tar", paths.STATE_DIR / "sessions")
                _safe_extract_tar(staging / "blobs.tar", blob_store.blobs_dir())
                _clone_config_bundle(staging / "config.bundle", paths.CONFIG_DIR)

                foundation.mark_writer(True)
                now = util.iso()
                added_secret_events = 0
                secrets_marked_missing = 0
                new_instance_id = ""
                new_instance_tag = ""

                # If bundle predates m0084 and mode == 'copy', ensure accounts.fingerprint is nullable first.
                conn = foundation.connect_db(paths.DB_FILE)
                conn.row_factory = sqlite3.Row
                try:
                    meta_before = len(foundation.metadata(conn))
                    migrations_before = int(conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0])
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        meta = foundation.metadata(conn)
                        old_tag = str(meta["instance_tag"])
                        new_instance_id = str(meta["instance_id"])
                        new_instance_tag = old_tag
                        conn.execute(
                            "DELETE FROM schema_meta WHERE key IN ('moving', 'moved_to', 'token_key_ref', 'draining')"
                        )
                        for k, v in (("serve_host", paths.host_id()), ("serve_host_name", socket.gethostname())):
                            conn.execute(
                                "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                (k, v),
                            )
                        tables = {
                            str(r[0])
                            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
                        }
                        if mode == "copy":
                            new_instance_id = py_secrets.token_hex(16)
                            new_instance_tag = new_instance_id[:8]
                            for k, v in (
                                ("instance_id", new_instance_id),
                                ("instance_tag", new_instance_tag),
                                ("instance_created", now),
                            ):
                                conn.execute(
                                    "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (k, v),
                                )
                            if old_fp_ref := meta.get(secretstore.KEY_REF):
                                rewritten_fp = _rewrite_tag_prefix(old_fp_ref, old_tag, new_instance_tag)
                                conn.execute(
                                    "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (secretstore.KEY_REF, rewritten_fp),
                                )
                            conn.execute(
                                "DELETE FROM schema_meta WHERE key IN (?, ?, ?)",
                                (secretstore.KEY_PROOF, secretstore.KEY_STORE_DIR, secretstore.KEY_LOCAL),
                            )
                            if "secrets" in tables:
                                rows = conn.execute("SELECT * FROM secrets ORDER BY id").fetchall()
                                for row in rows:
                                    new_ref = _rewrite_tag_prefix(str(row["reference"]), old_tag, new_instance_tag)
                                    conn.execute(
                                        "UPDATE secrets SET reference = ?, status = 'missing', "
                                        "missing_since = ?, fingerprint = NULL, version = version + 1 "
                                        "WHERE id = ?",
                                        (new_ref, now, row["id"]),
                                    )
                                    conn.execute(
                                        "INSERT INTO secret_events "
                                        "(secret_id, event, actor, ok, fingerprint_after, reference_after, detail, at) "
                                        "VALUES (?, 'imported', 'hand', 0, NULL, ?, ?, ?)",
                                        (row["id"], new_ref, json.dumps({"mode": "copy"}), now),
                                    )
                                    added_secret_events += 1
                                    secrets_marked_missing += 1
                            if "accounts" in tables:
                                fp_col = next(
                                    (r for r in conn.execute("PRAGMA table_info(accounts)") if r[1] == "fingerprint"),
                                    None,
                                )
                                if fp_col is not None and not fp_col[3]:
                                    conn.execute(
                                        "UPDATE accounts SET fingerprint = NULL, version = version + 1 "
                                        "WHERE fingerprint IS NOT NULL"
                                    )
                        else:
                            settings = config.secret_settings()
                            if "secrets" in tables:
                                rows = conn.execute("SELECT * FROM secrets ORDER BY id").fetchall()
                                for row in rows:
                                    found = False
                                    try:
                                        ref = secretstore.parse_reference(str(row["reference"]), old_tag)
                                        found = secretstore.item_exists(ref, settings)
                                    except (ValueError, secretstore.StoreError, secretstore.StoreMissing):
                                        found = False
                                    if not found:
                                        conn.execute(
                                            "UPDATE secrets SET status = 'missing', "
                                            "missing_since = COALESCE(missing_since, ?), version = version + 1 "
                                            "WHERE id = ?",
                                            (now, row["id"]),
                                        )
                                        conn.execute(
                                            "INSERT INTO secret_events "
                                            "(secret_id, event, actor, ok, fingerprint_after, reference_after, detail, at) "
                                            "VALUES (?, 'imported', 'hand', 0, ?, ?, ?, ?)",
                                            (
                                                row["id"],
                                                row["fingerprint"],
                                                row["reference"],
                                                json.dumps({"mode": "move"}),
                                                now,
                                            ),
                                        )
                                        added_secret_events += 1
                                        secrets_marked_missing += 1
                        conn.execute("COMMIT")
                    except BaseException:
                        with suppress(BaseException):
                            conn.execute("ROLLBACK")
                        raise
                finally:
                    conn.close()

                foundation.migrate()

                # If bundle predated m0084 and mode == 'copy', clear accounts.fingerprint now that m0084 ran.
                if mode == "copy":
                    with foundation.tx() as c:
                        if c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'accounts'").fetchone():
                            c.execute(
                                "UPDATE accounts SET fingerprint = NULL, version = version + 1 "
                                "WHERE fingerprint IS NOT NULL"
                            )

                with principals.acting("hand"):
                    configrepo.rebuild_index()

                verify_conn = foundation.connect_db(paths.DB_FILE, readonly=True)
                try:
                    final_counts = _user_table_counts(verify_conn)
                    migrations_after = int(verify_conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0])
                    final_meta_count = len(foundation.metadata(verify_conn))
                finally:
                    verify_conn.close()

                deltas = {
                    "schema_meta": final_meta_count - meta_before,
                    "secret_events": added_secret_events,
                    "schema_migrations": migrations_after - migrations_before,
                }
                _check_manifest_counts(final_counts, manifest_counts, deltas=deltas)

                actual_run_folders = (
                    sum(1 for p in paths.RUNS_DIR.iterdir() if p.is_dir() and not p.is_symlink())
                    if paths.RUNS_DIR.is_dir()
                    else 0
                )
                if "run_folders" in manifest_counts and actual_run_folders != int(manifest_counts["run_folders"]):
                    raise ImportRefused(
                        f"run_folders count mismatch (expected {manifest_counts['run_folders']}, got {actual_run_folders})"
                    )

                return {
                    "mode": mode,
                    "instance_id": new_instance_id,
                    "instance_tag": new_instance_tag,
                    "secrets_marked_missing": secrets_marked_missing,
                    "counts": final_counts,
                }
        except BaseException:
            if locked_entered:
                _cleanup_written(
                    paths.STATE_DIR,
                    paths.CONFIG_DIR,
                    state_existed=state_existed,
                    config_existed=config_existed,
                    pre_state=pre_state,
                    pre_config=pre_config,
                )
            raise
