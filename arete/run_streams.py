from __future__ import annotations

import base64
import fcntl
import gzip
import hashlib
import http.client
import json
import math
import os
import re
import shutil
import sqlite3
import threading
import time
import zlib
from collections.abc import Callable, Sequence
from contextlib import nullcontext, suppress
from datetime import timedelta
from pathlib import Path
from urllib.parse import quote

from . import agent, contract, events, leases, paths, principals, record, scrub, util
from .store import blobs as blob_store
from .store import db as foundation
from .store import devices as device_store
from .store import events as event_store
from .store import loops as loop_store
from .store import outbox as outbox_store
from .store import runs as run_store
from .store import tokens as token_store

MEMBER_MEDIA_TYPE = "application/x-arete-member+gzip"
MAX_DECOMPRESSED_MEMBER_BYTES = 32 * 1024 * 1024
FEED_OUTPUT_LINES = 2000
FEED_LINE_CHARS = 500
BATCH_LIMIT = 250
ASK_TOKEN_MINUTES = 60
_SAFE_RECORD_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_RUN_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_LINE_BREAK_RE = re.compile(r"[\r\n\x0b\x0c\x85\u2028\u2029]+")
_PROTECTED_RUN_FIELDS = frozenset({"id", "host", "lease_id", "kind", "started", "end_reason"})
_PROTECTED_NOTE_FIELDS = _PROTECTED_RUN_FIELDS | frozenset({"status"})
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_STREAM_COND = threading.Condition()
_STREAM_GEN: dict[str, int] = {}
_BEFORE_FEED_COMMIT = None


def safe_run_id(run_id: object) -> str:
    if not isinstance(run_id, str) or not run_id or run_id in (".", "..") or not _SAFE_RUN_RE.fullmatch(run_id):
        raise contract.Problem("invalid_input", f"Invalid run id {run_id!r}.")
    runs_root = paths.RUNS_DIR.resolve()
    candidate = (paths.RUNS_DIR / run_id).resolve()
    if not candidate.is_relative_to(runs_root) or candidate == runs_root:
        raise contract.Problem("invalid_input", f"Run id escapes runs root: {run_id!r}.")
    return run_id


def sanitize_single_line(text: str) -> str:
    return _LINE_BREAK_RE.sub(" ", text.replace("\x00", ""))


def _has_control(text: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text)


def _require_same_run(value: object, run_id: str, label: str) -> None:
    if value is None or value == "":
        return
    if str(value).strip() != run_id:
        raise contract.Problem("forbidden", f"Lease token may act only on its own run ({label}).")


def _current_gen(run_id: str) -> int:
    return _STREAM_GEN.get(run_id, 0) + _STREAM_GEN.get("", 0)


def generation(run_id: str) -> int:
    with _STREAM_COND:
        return _current_gen(run_id)


def notify(run_id: str) -> None:
    with _STREAM_COND:
        _STREAM_GEN[run_id] = _STREAM_GEN.get(run_id, 0) + 1
        _STREAM_COND.notify_all()


def notify_all() -> None:
    with _STREAM_COND:
        _STREAM_GEN[""] = _STREAM_GEN.get("", 0) + 1
        _STREAM_COND.notify_all()


def wait(run_id: str, since: int, timeout: float) -> int:
    if timeout <= 0:
        return generation(run_id)
    with _STREAM_COND:
        cur = _current_gen(run_id)
        if cur != since:
            return cur
        deadline = time.monotonic() + float(timeout)
        while _current_gen(run_id) == since:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return _current_gen(run_id)
            _STREAM_COND.wait(timeout=remaining)
        return _current_gen(run_id)


def validate_gzip_members(blob: bytes) -> list[str]:
    if not blob or len(blob) < 18 or blob[:2] != b"\x1f\x8b":
        raise contract.Problem("invalid_input", "Record payload must be a complete gzip member.")
    pos = 0
    total = len(blob)
    total_decompressed = 0
    lines: list[str] = []
    while pos < total:
        if total - pos < 18 or blob[pos:pos + 2] != b"\x1f\x8b":
            raise contract.Problem("invalid_input", "Truncated or invalid gzip member header.")
        dec = zlib.decompressobj(wbits=31)
        remaining = MAX_DECOMPRESSED_MEMBER_BYTES - total_decompressed
        if remaining <= 0:
            raise contract.Problem("body_too_large", "Decompressed gzip payload exceeds maximum allowed size.")
        try:
            data = dec.decompress(blob[pos:], max_length=remaining + 1)
            if len(data) > remaining or dec.unconsumed_tail:
                raise contract.Problem("body_too_large", "Decompressed gzip member exceeds maximum allowed size.")
            tail = dec.flush(remaining - len(data) + 1)
            if len(data) + len(tail) > remaining or dec.unconsumed_tail:
                raise contract.Problem("body_too_large", "Decompressed gzip member exceeds maximum allowed size.")
            data += tail
        except zlib.error as exc:
            raise contract.Problem("invalid_input", f"Corrupt gzip member: {exc}") from None
        if not dec.eof:
            raise contract.Problem("invalid_input", "Truncated gzip member.")
        total_decompressed += len(data)
        consumed = (total - pos) - len(dec.unused_data)
        if consumed <= 0:
            raise contract.Problem("invalid_input", "Invalid gzip member length.")
        for raw in data.split(b"\n"):
            if raw.strip():
                lines.append(raw.decode("utf-8", errors="replace"))
        pos += consumed
    return lines


def _count_gzip_members_bytes(blob: bytes) -> int:
    if not blob:
        return 0
    view = memoryview(blob)
    pos = 0
    total = len(blob)
    count = 0
    while pos < total:
        dec = zlib.decompressobj(wbits=31)
        try:
            dec.decompress(view[pos:])
            dec.flush()
        except zlib.error:
            break
        if not dec.eof:
            break
        consumed = (total - pos) - len(dec.unused_data)
        if consumed <= 0:
            break
        count += 1
        pos += consumed
    return count


def _count_lines_bytes(data: bytes) -> int:
    if not data:
        return 0
    return data.count(b"\n")


def _max_jsonl_seq_bytes(data: bytes) -> int:
    if not data:
        return 0
    from . import run_lines

    found = 0
    for row in run_lines.whole(data):
        seq = run_lines.seq_of(row)
        if seq > found:
            found = seq
    return found


def _read_fd_all(fd: int) -> bytes:
    size = os.fstat(fd).st_size
    if size <= 0:
        return b""
    chunks: list[bytes] = []
    offset = 0
    while offset < size:
        chunk = os.pread(fd, min(size - offset, 1024 * 1024), offset)
        if not chunk:
            break
        chunks.append(chunk)
        offset += len(chunk)
    return b"".join(chunks)


def _assert_no_symlink(path: Path) -> None:
    if path.is_symlink():
        raise contract.Problem("invalid_input", f"Refusing symlink stream path: {path.name}")


def _write_all_fd(fd: int, payload: bytes, start: int) -> None:
    view = memoryview(payload)
    written = 0
    try:
        while written < len(payload):
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError("short write")
            written += n
    except OSError:
        with suppress(OSError):
            os.ftruncate(fd, start)
        raise


def append_bytes_locked(path: Path, payload: bytes) -> tuple[int, int]:
    path.parent.mkdir(parents=True, exist_ok=True)
    _assert_no_symlink(path)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | _O_NOFOLLOW, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            start = os.fstat(fd).st_size
            _write_all_fd(fd, payload, start)
            return start, len(payload)
        finally:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _append_unique_locked(path: Path, existing_seq_fn: Callable[[bytes], int], build_payload: Callable[[int], bytes]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    _assert_no_symlink(path)
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | _O_NOFOLLOW, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            existing_bytes = _read_fd_all(fd)
            existing_seq = existing_seq_fn(existing_bytes)
            payload = build_payload(existing_seq)
            start = os.fstat(fd).st_size
            if payload:
                _write_all_fd(fd, payload, start)
                return start + len(payload)
            return start
        finally:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _record_path(run_id: str, stream: str, filename: str = "") -> Path:
    safe_run_id(run_id)
    suffix = stream.removeprefix("record:")
    chosen = filename.strip() if filename else suffix
    if not chosen or chosen in (".", "..") or chosen.startswith("."):
        raise contract.Problem("invalid_input", "Record stream requires a valid filename or step id.")
    base = Path(chosen).name
    if base != chosen or not _SAFE_RECORD_RE.fullmatch(base):
        raise contract.Problem("invalid_input", f"Invalid record filename {chosen!r}.")
    if not base.endswith(record.RECORD_SUFFIX):
        base = f"{base}{record.RECORD_SUFFIX}"
    if base == record.TIMELINE:
        raise contract.Problem("invalid_input", "Timeline file cannot be written as a record stream.")
    rec_dir = paths.record_dir(run_id)
    target = rec_dir / base
    if not target.resolve().is_relative_to(rec_dir.resolve()):
        raise contract.Problem("invalid_input", f"Record path escapes run directory: {chosen!r}.")
    return target


def _stream_file(run_id: str, stream: str, filename: str = "") -> Path:
    safe_run_id(run_id)
    if stream == "run":
        from . import run_lines

        return run_lines.path(run_id)
    if stream == "log":
        return paths.RUNS_DIR / run_id / "run.log"
    if stream.startswith("record:"):
        return _record_path(run_id, stream, filename)
    raise contract.Problem("invalid_input", f"Unsupported stream {stream!r}.")


def _stream_columns(c: sqlite3.Connection) -> set[str]:
    return {r[1] for r in c.execute("PRAGMA table_info(run_streams)")}


def get_stream(c: sqlite3.Connection, run_id: str, stream: str) -> dict | None:
    cols = _stream_columns(c)
    if not cols:
        return None
    if "stream" in cols:
        row = c.execute(
            "SELECT * FROM run_streams WHERE run_id = ? AND (stream = ? OR name = ?) ORDER BY id DESC LIMIT 1",
            (run_id, stream, stream),
        ).fetchone()
    else:
        row = c.execute(
            "SELECT * FROM run_streams WHERE run_id = ? AND name = ? ORDER BY id DESC LIMIT 1",
            (run_id, stream),
        ).fetchone()
    return dict(row) if row else None


def list_streams(run_id: str, connect=foundation.reader) -> list[dict]:
    with connect() as c:
        if not c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_streams'").fetchone():
            return []
        rows = c.execute("SELECT * FROM run_streams WHERE run_id = ? ORDER BY id", (run_id,)).fetchall()
        out: list[dict] = []
        for r in rows:
            d = dict(r)
            out.append({
                "stream": d.get("stream") or d.get("name") or "",
                "path": d.get("path") or "",
                "last_seq": int(d.get("last_seq") or 0),
                "offset": int(d.get("offset") or 0),
                "expected_seq": d.get("expected_seq"),
                "closed": d.get("closed"),
            })
        return out


def _upsert_stream_in_tx(
    c: sqlite3.Connection,
    run_id: str,
    lease_id: int | None,
    stream: str,
    *,
    rel_path: str,
    last_seq: int,
    offset: int,
    feed_lines: int,
    feed_cut: int,
    expected_seq: int | None,
    now_iso: str,
) -> None:
    cols = _stream_columns(c)
    existing = get_stream(c, run_id, stream)
    if existing is None:
        if "last_seq" in cols:
            c.execute(
                "INSERT INTO run_streams "
                "(run_id, lease_id, name, stream, path, offset, last_seq, feed_lines, feed_cut, expected_seq, created, updated) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    run_id,
                    lease_id,
                    stream,
                    stream,
                    rel_path,
                    int(offset),
                    int(last_seq),
                    int(feed_lines),
                    int(feed_cut),
                    expected_seq,
                    now_iso,
                    now_iso,
                ),
            )
        else:
            c.execute(
                "INSERT INTO run_streams (run_id, lease_id, name, path, offset, created) VALUES (?, ?, ?, ?, ?, ?)",
                (run_id, lease_id, stream, rel_path, int(offset), now_iso),
            )
        return
    if "last_seq" in cols:
        c.execute(
            "UPDATE run_streams SET lease_id = COALESCE(?, lease_id), path = COALESCE(NULLIF(?, ''), path), "
            "offset = ?, last_seq = ?, feed_lines = ?, feed_cut = ?, "
            "expected_seq = COALESCE(?, expected_seq), updated = ? WHERE id = ?",
            (
                lease_id,
                rel_path,
                int(offset),
                int(last_seq),
                int(feed_lines),
                int(feed_cut),
                expected_seq,
                now_iso,
                int(existing["id"]),
            ),
        )
    else:
        c.execute(
            "UPDATE run_streams SET offset = ? WHERE id = ?",
            (int(offset), int(existing["id"])),
        )


def _is_finding_report_line(text: str) -> bool:
    stripped = text.lstrip()
    if not stripped.startswith("{"):
        return False
    try:
        parsed = json.loads(stripped)
    except ValueError:
        return False
    return isinstance(parsed, dict) and bool(parsed.get("title") and parsed.get("fingerprint"))


def _spool_pending_streams(run_id: str) -> dict[str, int]:
    safe_run_id(run_id)
    spool_dir = paths.RUNS_DIR / run_id / "spool"
    if not spool_dir.is_dir() or spool_dir.is_symlink():
        return {}
    pending: dict[str, int] = {}
    for file in sorted(spool_dir.glob("*.jsonl")):
        if file.is_symlink() or not file.is_file():
            continue
        try:
            for raw in file.read_text(encoding="utf-8", errors="replace").split("\n"):
                if not raw.strip():
                    continue
                entry = json.loads(raw)
                if (
                    isinstance(entry, dict)
                    and isinstance(entry.get("stream"), str)
                    and type(entry.get("seq")) is int
                ):
                    s = entry["stream"]
                    pending[s] = max(pending.get(s, 0), int(entry["seq"]))
        except (OSError, ValueError):
            continue
    return pending


def check_streams_complete_in_tx(
    c: sqlite3.Connection,
    run_id: str,
    declared: dict[str, int] | None = None,
    *,
    now_iso: str,
    lease_id: int | None = None,
    is_attempt_lease: bool = False,
) -> dict[str, dict[str, int]]:
    if not c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_streams'").fetchone():
        return {}
    cols = _stream_columns(c)
    if is_attempt_lease and lease_id is not None:
        rows = c.execute(
            "SELECT * FROM run_streams WHERE run_id = ? AND lease_id = ?",
            (run_id, int(lease_id)),
        ).fetchall()
    else:
        rows = c.execute("SELECT * FROM run_streams WHERE run_id = ?", (run_id,)).fetchall()
    by_stream: dict[str, dict] = {}
    for raw in rows:
        d = dict(raw)
        key = str(d.get("stream") or d.get("name") or "")
        if key:
            by_stream[key] = d
    missing: dict[str, dict[str, int]] = {}
    targets: dict[str, int] = {}
    for key, row in by_stream.items():
        if "expected_seq" in cols and row.get("expected_seq") is not None:
            targets[key] = max(targets.get(key, 0), int(row["expected_seq"]))
    for key, seq in (declared or {}).items():
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise contract.Problem("invalid_input", f"Stream seq for {key!r} must be a non-negative integer.")
        targets[str(key)] = max(targets.get(str(key), 0), seq)
    if not is_attempt_lease:
        for key, seq in _spool_pending_streams(run_id).items():
            targets[key] = max(targets.get(key, 0), int(seq))
    for key, expected in targets.items():
        actual = int((by_stream.get(key) or {}).get("last_seq") or 0)
        if actual < expected:
            missing[key] = {"expected": expected, "last_seq": actual}
    if not missing and rows:
        if is_attempt_lease and lease_id is not None:
            c.execute(
                "UPDATE run_streams SET closed = COALESCE(closed, ?) WHERE run_id = ? AND lease_id = ?",
                (now_iso, run_id, int(lease_id)),
            )
        else:
            c.execute(
                "UPDATE run_streams SET closed = COALESCE(closed, ?) WHERE run_id = ?",
                (now_iso, run_id),
            )
    return missing


def _normalize_items(
    stream: str,
    raw_items: Sequence[dict],
    *,
    raw_member: bytes | None = None,
    raw_seq: int | None = None,
) -> list[dict]:
    if raw_member is not None:
        if not stream.startswith("record:"):
            raise contract.Problem("invalid_input", "Gzip member media type is valid only for record:* streams.")
        if type(raw_seq) is not int or raw_seq < 1:
            raise contract.Problem("invalid_input", "Record member append requires seq >= 1.")
        validate_gzip_members(raw_member)
        return [{"seq": raw_seq, "member": raw_member}]
    items: list[dict] = []
    for item in raw_items:
        if not isinstance(item, dict):
            raise contract.Problem("invalid_input", "Each stream item must be an object.")
        seq = item.get("seq")
        if type(seq) is not int or seq < 1:
            raise contract.Problem("invalid_input", "Each stream item requires a positive integer seq.")
        entry = dict(item)
        if stream.startswith("record:"):
            if "member_b64" in entry:
                try:
                    blob = base64.b64decode(str(entry["member_b64"]), validate=True)
                except ValueError:
                    raise contract.Problem("invalid_input", "Invalid base64 gzip member.") from None
            elif "line" in entry:
                raw_val = entry["line"]
                line_text = json.dumps(raw_val, ensure_ascii=False, default=str) if isinstance(raw_val, dict) else str(raw_val)
                line_text = sanitize_single_line(line_text)
                blob = gzip.compress(f"{line_text}\n".encode("utf-8", errors="replace"))
            else:
                raise contract.Problem("invalid_input", "Record stream item requires member_b64 or line.")
            validate_gzip_members(blob)
            entry["member"] = blob
        items.append(entry)
    items.sort(key=lambda x: int(x["seq"]))
    for idx in range(1, len(items)):
        if int(items[idx]["seq"]) != int(items[idx - 1]["seq"]) + 1:
            raise contract.Problem("invalid_input", "Stream batch items must have contiguous seq values.")
    return items


def _build_run_payload(run_id: str, new_items: list[dict], existing_file_seq: int) -> bytes:
    chunks: list[bytes] = []
    for item in new_items:
        seq_val = int(item["seq"])
        if seq_val <= existing_file_seq:
            continue
        raw_line = item.get("line")
        if isinstance(raw_line, dict):
            line_obj = {**raw_line, "run": run_id, "seq": seq_val}
            text = scrub.text(json.dumps(line_obj, ensure_ascii=False, default=str), "run_lines", f"{run_id}/{line_obj.get('event', '')}")
        else:
            text = str(raw_line or "")
            try:
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    parsed["run"] = run_id
                    parsed["seq"] = seq_val
                    text = scrub.text(json.dumps(parsed, ensure_ascii=False, default=str), "run_lines", f"{run_id}/{parsed.get('event', '')}")
                else:
                    text = sanitize_single_line(scrub.text(text, "run_lines", run_id))
            except ValueError:
                text = sanitize_single_line(scrub.text(text, "run_lines", run_id))
        chunks.append(text.encode("utf-8", errors="replace") + b"\n")
    return b"".join(chunks)


def _build_log_payload(new_items: list[dict], existing_file_lines: int) -> bytes:
    chunks: list[bytes] = []
    for item in new_items:
        seq_val = int(item["seq"])
        if seq_val <= existing_file_lines:
            continue
        raw_text = str(item.get("raw") if item.get("raw") is not None else item.get("text") or "")
        single = sanitize_single_line(raw_text)
        chunks.append(single.encode("utf-8", errors="replace") + b"\n")
    return b"".join(chunks)


def _safe_float(value: object, default: float = 0.0) -> float:
    if isinstance(value, bool) or value is None:
        return default
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default
    return num if math.isfinite(num) else default


def _safe_int(value: object, default: int = 0) -> int:
    if isinstance(value, bool) or value is None:
        return default
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def http_append(
    lease_id: int,
    epoch: int,
    run_id: str,
    *,
    stream: str,
    items: Sequence[dict] = (),
    raw_member: bytes | None = None,
    raw_seq: int | None = None,
    filename: str = "",
    node: str = "worker",
    expected_seq: int | None = None,
) -> dict:
    run_id = safe_run_id(run_id)
    if not stream or not isinstance(stream, str):
        raise contract.Problem("invalid_input", "stream is required.")
    if filename and _has_control(filename):
        raise contract.Problem("invalid_input", "filename contains invalid control characters.")
    if node and _has_control(node):
        raise contract.Problem("invalid_input", "node contains invalid control characters.")
    from . import remote_worker

    placement = remote_worker.placement_for_lease(lease_id, run_id)
    if placement is not None and stream.startswith("record:"):
        target = remote_worker.placement_stream_file(run_id, lease_id)
    else:
        target = _stream_file(run_id, stream, filename)
    normalized = _normalize_items(stream, items, raw_member=raw_member, raw_seq=raw_seq)
    if not normalized:
        with foundation.reader() as rc:
            leases._check_lease_fence_in_tx(rc, lease_id, epoch, run_id)
            row = get_stream(rc, run_id, stream)
            last_seq = int(row.get("last_seq") or 0) if row else 0
            seq_head = event_store.metadata(rc)["head"]
        return {"seq": seq_head, "run": run_id, "stream": stream, "last_seq": last_seq, "accepted": 0}

    first_seq = int(normalized[0]["seq"])
    batch_max = int(normalized[-1]["seq"])

    with foundation.reader() as rc:
        leases._check_lease_fence_in_tx(rc, lease_id, epoch, run_id)
        existing_row = get_stream(rc, run_id, stream)
        cur_last = int(existing_row.get("last_seq") or 0) if existing_row else 0
        seq_head = event_store.metadata(rc)["head"]
        if first_seq > cur_last + 1:
            raise contract.Problem(
                "seq_gap",
                f"Expected seq {cur_last + 1} for stream {stream}, got {first_seq}.",
                expected_seq=cur_last + 1,
            )
        if batch_max <= cur_last:
            return {"seq": seq_head, "run": run_id, "stream": stream, "last_seq": cur_last, "accepted": 0}

    new_items = [item for item in normalized if int(item["seq"]) > cur_last]
    actor = f"run:{run_id}/{node or 'worker'}"
    now_iso = util.iso()
    rel_path = target.name
    with suppress(ValueError):
        rel_path = target.resolve().relative_to(paths.RUNS_DIR.resolve()).as_posix()

    # Step 1: Append to file under exclusive file lock while checking existing seqs so concurrent retries cannot duplicate.
    if stream == "run":
        file_offset = _append_unique_locked(
            target,
            _max_jsonl_seq_bytes,
            lambda existing_file_seq: _build_run_payload(run_id, new_items, existing_file_seq),
        )
    elif stream == "log":
        file_offset = _append_unique_locked(
            target,
            _count_lines_bytes,
            lambda existing_file_lines: _build_log_payload(new_items, existing_file_lines),
        )
    else:
        file_offset = _append_unique_locked(
            target,
            _count_gzip_members_bytes,
            lambda existing_members: b"".join(
                item["member"] for item in new_items if int(item["seq"]) > existing_members
            ),
        )

    if _BEFORE_FEED_COMMIT is not None:
        _BEFORE_FEED_COMMIT(run_id, stream, new_items)

    # Step 2: Single transaction to update feed, checkpoints, events_log, and run_streams.last_seq.
    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        row = get_stream(c, run_id, stream)
        tx_last = int(row.get("last_seq") or 0) if row else 0
        if first_seq > tx_last + 1:
            raise contract.Problem(
                "seq_gap",
                f"Expected seq {tx_last + 1} for stream {stream}, got {first_seq}.",
                expected_seq=tx_last + 1,
            )
        tx_items = [item for item in normalized if int(item["seq"]) > tx_last]
        if not tx_items:
            seq_head = event_store.metadata(c)["head"]
            return {"seq": seq_head, "run": run_id, "stream": stream, "last_seq": tx_last, "accepted": 0}

        feed_lines = int(row.get("feed_lines") or 0) if row else 0
        feed_cut = int(row.get("feed_cut") or 0) if row else 0

        if stream == "log":
            feed_batch: list[tuple[str, str, str, str]] = []
            for item in tx_items:
                kind = str(item.get("kind") if item.get("kind") is not None else "out")
                text = sanitize_single_line(str(item.get("text") or ""))
                ts = str(item.get("ts") or now_iso)
                if not kind:
                    continue
                if kind == "out":
                    if not text.strip() or _is_finding_report_line(text):
                        continue
                    feed_lines += 1
                    if feed_lines <= FEED_OUTPUT_LINES:
                        feed_batch.append((run_id, ts, "out", util.both_ends(text[:FEED_LINE_CHARS], 4000)))
                    elif not feed_cut:
                        feed_cut = 1
                        feed_batch.append((run_id, ts, "out", f"the rest is in {paths.short_path(target)}"))
                else:
                    feed_batch.append((run_id, ts, kind, util.both_ends(text, 4000)))
            if feed_batch:
                c.executemany(
                    "INSERT INTO feed (run_id, ts, kind, text) VALUES (?, ?, ?, ?)",
                    feed_batch,
                )
        elif stream == "run":
            rrow = run_store.run_get(run_id, connect=lambda: nullcontext(c))
            latest_cp: dict | None = None
            for item in tx_items:
                raw_line = item.get("line")
                parsed: dict | None = None
                if isinstance(raw_line, dict):
                    parsed = raw_line
                elif isinstance(raw_line, str):
                    with suppress(ValueError):
                        obj = json.loads(raw_line)
                        if isinstance(obj, dict):
                            parsed = obj
                if not parsed:
                    continue
                ev_name = parsed.get("event")
                if ev_name == "budget_checkpoint":
                    latest_cp = parsed
                elif ev_name in ("step_start", "step_end"):
                    step_name = str(parsed.get("step") or "")
                    attempt = parsed.get("try", 1)
                    try_int = attempt if type(attempt) is int and attempt >= 1 else 1
                    step_ver = run_store.step_version(run_id, step_name, try_int, connect=lambda: nullcontext(c))
                    step_actor = f"run:{run_id}/{step_name or node or 'worker'}"
                    with principals.acting(step_actor):
                        events.emit(
                            "step.started" if ev_name == "step_start" else "step.ended",
                            f"step:{run_id}/{step_name}/{try_int}",
                            cls="derived",
                            ver=step_ver,
                            task=rrow["issue"] if rrow else None,
                            data={**parsed, "run": run_id, "step": step_name, "try": try_int},
                            connection=c,
                        )
            if latest_cp is not None:
                run_store.checkpoint(
                    run_id,
                    _safe_float(latest_cp.get("active_seconds"), 0.0),
                    _safe_float(latest_cp.get("verify_seconds"), 0.0),
                    _safe_float(latest_cp.get("verify_open_seconds"), 0.0),
                    _safe_int(latest_cp.get("repair_calls"), 0),
                    str(latest_cp.get("measured_at") or latest_cp.get("ts") or now_iso),
                )

        new_last = int(tx_items[-1]["seq"])
        _upsert_stream_in_tx(
            c,
            run_id,
            lease_id,
            stream,
            rel_path=rel_path,
            last_seq=new_last,
            offset=file_offset,
            feed_lines=feed_lines,
            feed_cut=feed_cut,
            expected_seq=expected_seq,
            now_iso=now_iso,
        )
        events.emit(
            "run.stream",
            f"run:{run_id}",
            cls="derived",
            data={
                "run": run_id,
                "stream": stream,
                "from_seq": int(tx_items[0]["seq"]),
                "last_seq": new_last,
                "count": len(tx_items),
            },
            connection=c,
        )
        foundation.after_commit(lambda rid=run_id: notify(rid))
        seq_head = event_store.metadata(c)["head"]

    return {
        "seq": seq_head,
        "run": run_id,
        "stream": stream,
        "last_seq": new_last,
        "accepted": len(tx_items),
    }


def _reconstruct_result(call: dict) -> tuple[agent.Result, float]:
    res = agent.Result(
        ok=bool(call.get("ok", True)),
        text=str(call.get("text") or ""),
        error=str(call.get("error") or ""),
        runner=str(call.get("runner") or ""),
        model=str(call.get("model") or ""),
        provider=str(call.get("provider") or ""),
        auth_mode=str(call.get("auth_mode") or ""),
        cost_usd=float(call.get("cost_usd") or 0.0),
        cost_nusd=int(call["cost_nusd"]) if call.get("cost_nusd") is not None else None,
        paid_nusd=int(call["paid_nusd"]) if call.get("paid_nusd") is not None else None,
        price_version=str(call.get("price_version") or ""),
        tokens_in=int(call.get("tokens_in") or 0),
        tokens_out=int(call.get("tokens_out") or 0),
        cache_read=int(call.get("cache_read") or 0),
        cache_write=int(call.get("cache_write") or 0),
        first_context_tokens=int(call.get("first_context_tokens") or 0),
        turns=int(call.get("turns") or 0),
        api_seconds=float(call.get("api_seconds") or 0.0),
        aggregate_paid_usd=float(call["paid_usd"]) if call.get("paid_usd") is not None else None,
        effort=str(call.get("effort") or ""),
        credential=str(call.get("credential") or ""),
    )
    return res, float(call.get("seconds") or 0.0)


def http_step_report(
    lease_id: int,
    epoch: int,
    run_id: str,
    node: str,
    try_no: int,
    body: dict,
) -> dict:
    run_id = safe_run_id(run_id)
    if try_no < 1:
        raise contract.Problem("invalid_input", "try must be >= 1.")
    if _has_control(node):
        raise contract.Problem("invalid_input", "node contains invalid control characters.")
    from . import remote_worker

    placement = remote_worker.placement_for_lease(lease_id, run_id)
    if placement is None and body.get("worker_report"):
        raise contract.Problem("forbidden", "worker_report is permitted only for step placement leases.")
    if placement is not None:
        placed_node = str(placement.get("node") or "")
        placed_try = int(placement.get("try") or 1)
        if node != placed_node or try_no != placed_try:
            raise contract.Problem("forbidden", "Placement lease may report only its assigned step and try.")
        actor = f"run:{run_id}/{node}"
        step_name = str(body.get("step") or node)
        status = str(body.get("status") or ("done" if body.get("ok", True) else "fault"))
        if status not in ("queued", "waiting", "running", "done", "fault"):
            raise contract.Problem("invalid_input", f"Unsupported step status {status!r}.")
        report_payload: dict[str, object] = {
            "lease_id": int(lease_id),
            "run_id": run_id,
            "node": node,
            "step": step_name,
            "try": int(try_no),
            "status": status,
            "ok": bool(body.get("ok", status == "done")),
            "returncode": _safe_int(body.get("returncode"), 0 if body.get("ok", True) else 1),
            "timed_out": bool(body.get("timed_out", False)),
            "stderr": str(body.get("stderr") or ""),
            "last_seq": _safe_int(body.get("last_seq"), 0),
            "reported_at": util.iso(),
        }
        with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
            leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
            run_row = c.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
            if run_row is None:
                raise contract.Problem("not_found", f"No run {run_id}.")
            if run_row["status"] not in ("running", "queued"):
                raise contract.Problem("invalid_state", f"Run {run_id} is {run_row['status']}, not running.")
            step_id_out = int(placement["step_id"]) if placement.get("step_id") is not None else None
            events.emit(
                "step.reported",
                f"step:{run_id}/{node}/{try_no}",
                cls="durable",
                ver=1,
                data={
                    "run": run_id,
                    "node": node,
                    "step": step_name,
                    "try": try_no,
                    "status": status,
                    "step_id": step_id_out,
                    "worker_lease_id": int(lease_id),
                },
                connection=c,
            )
            seq_head = event_store.metadata(c)["head"]
        remote_worker.record_worker_report(run_id, lease_id, report_payload)
        notify(run_id)
        return {
            "seq": seq_head,
            "run": run_id,
            "node": node,
            "try": try_no,
            "step_id": step_id_out,
            "version": 1,
        }
    step_name = str(body.get("step") or node)
    actor = f"run:{run_id}/{node}"
    status = str(body.get("status") or ("done" if body.get("ok", True) else "fault"))
    if status not in ("queued", "waiting", "running", "done", "fault"):
        raise contract.Problem("invalid_input", f"Unsupported step status {status!r}.")
    base_version = body.get("base_version")
    norm_node, resolved_chat_id = run_store.step_node_and_chat(
        step_name,
        int(body["chat_id"]) if body.get("chat_id") is not None else None,
    )
    atom = str(body.get("atom") or "")
    ab = str(body.get("ab") or "")
    ab_side = str(body.get("ab_side") or "")
    ab_arm = body.get("ab_arm") if isinstance(body.get("ab_arm"), dict) else None

    raw_calls = body.get("calls")
    if isinstance(raw_calls, list) and raw_calls:
        calls = [_reconstruct_result(c) for c in raw_calls if isinstance(c, dict)]
    else:
        calls = [_reconstruct_result(body)]

    raw_blob_rows = body.get("blob_rows") or ()
    blob_rows: list[tuple[str, str, int]] = []
    for br in raw_blob_rows:
        if isinstance(br, (list, tuple)) and len(br) == 3:
            blob_rows.append((str(br[0]), str(br[1]), int(br[2])))

    mark_fields: dict[str, object] | None = None

    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        run_row = c.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if run_row is None:
            raise contract.Problem("not_found", f"No run {run_id}.")
        if run_row["status"] not in ("running", "queued"):
            raise contract.Problem("invalid_state", f"Run {run_id} is {run_row['status']}, not running.")
        existing = c.execute(
            "SELECT * FROM steps WHERE run_id = ? AND (node = ? OR step = ?) AND try = ? ORDER BY id DESC LIMIT 1",
            (run_id, norm_node, step_name, try_no),
        ).fetchone()
        if existing is not None:
            cur_ver = int(existing["version"] or 1)
            if base_version is not None and int(base_version) != cur_ver:
                raise contract.Problem("stale_report", f"Step {node}/{try_no} is at version {cur_ver}, not {base_version}.")
            if existing["status"] in ("done", "fault") and status in ("queued", "waiting", "running"):
                raise contract.Problem("invalid_state", f"Step {node}/{try_no} already settled as {existing['status']}.")
            if existing["status"] in ("done", "fault") and status in ("done", "fault") and base_version is None:
                raise contract.Problem("stale_report", f"Step {node}/{try_no} already reported.")
        existing_step_id = int(existing["id"]) if existing is not None else (
            int(body["step_id"]) if body.get("step_id") is not None else None
        )

        if status in ("queued", "waiting", "running"):
            now_iso = util.iso()
            if existing is None:
                cur = c.execute(
                    "INSERT INTO steps (run_id, step, node, status, queued_at, ts, try, chat_id, effort, tier, kind, "
                    "device, account_id, runner, runner_version, model, provider, auth_mode, ok, version) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1)",
                    (
                        run_id,
                        step_name,
                        norm_node,
                        status,
                        now_iso,
                        now_iso,
                        try_no,
                        resolved_chat_id,
                        str(body.get("effort") or ""),
                        str(body.get("tier") or ""),
                        str(body.get("kind") or ""),
                        str(body.get("device") or ""),
                        body.get("account_id"),
                        str(body.get("runner") or ""),
                        str(body.get("runner_version") or ""),
                        str(body.get("model") or ""),
                        str(body.get("provider") or ""),
                        str(body.get("auth_mode") or ""),
                    ),
                )
                step_id_out = int(cur.lastrowid)
                ver_out = 1
            else:
                c.execute(
                    "UPDATE steps SET status = ?, waiting_since = CASE WHEN ? = 'waiting' THEN ? ELSE NULL END, "
                    "device = COALESCE(NULLIF(?, ''), device), account_id = COALESCE(?, account_id), "
                    "runner = COALESCE(NULLIF(?, ''), runner), runner_version = COALESCE(NULLIF(?, ''), runner_version), "
                    "model = COALESCE(NULLIF(?, ''), model), provider = COALESCE(NULLIF(?, ''), provider), "
                    "auth_mode = COALESCE(NULLIF(?, ''), auth_mode), version = version + 1 WHERE id = ?",
                    (
                        status,
                        status,
                        now_iso,
                        str(body.get("device") or ""),
                        body.get("account_id"),
                        str(body.get("runner") or ""),
                        str(body.get("runner_version") or ""),
                        str(body.get("model") or ""),
                        str(body.get("provider") or ""),
                        str(body.get("auth_mode") or ""),
                        int(existing["id"]),
                    ),
                )
                step_id_out = int(existing["id"])
                ver_out = int(c.execute("SELECT version FROM steps WHERE id = ?", (step_id_out,)).fetchone()[0])
            if body.get("billing_context") and run_store.has_money_expand(c):
                bc = body["billing_context"]
                bc_str = json.dumps(bc, sort_keys=True, separators=(",", ":")) if isinstance(bc, dict) else str(bc)
                c.execute("UPDATE steps SET billing_context = ? WHERE id = ?", (bc_str, step_id_out))
        else:
            run_store.insert_steps(
                run_id,
                step_name,
                calls,
                effort=str(body.get("effort") or ""),
                tier=str(body.get("tier") or ""),
                kind=str(body.get("kind") or ""),
                try_no=try_no,
                auth_mode=str(body.get("auth_mode") or ""),
                inputs=body.get("inputs") or (),
                settings_sha=str(body.get("settings_sha") or ""),
                settings_snapshots=body.get("settings_snapshots") if isinstance(body.get("settings_snapshots"), dict) else None,
                blob_rows=tuple(blob_rows),
                prompt_version=str(body.get("prompt_version") or ""),
                prompt_level=str(body.get("prompt_level") or ""),
                schema_version=str(body.get("schema_version") or ""),
                step_id=existing_step_id,
                chat_id=resolved_chat_id,
                device=str(body.get("device") or ""),
                account_id=body.get("account_id"),
                runner_version=str(body.get("runner_version") or ""),
                unread=int(body.get("unread") or 0),
            )
            written = c.execute(
                "SELECT id, version FROM steps WHERE run_id = ? AND (node = ? OR step = ?) AND try = ? ORDER BY id DESC LIMIT 1",
                (run_id, norm_node, step_name, try_no),
            ).fetchone()
            step_id_out = int(written["id"]) if written else None
            ver_out = int(written["version"]) if written and written["version"] is not None else 1
            if body.get("billing_context") and step_id_out is not None and run_store.has_money_expand(c):
                bc = body["billing_context"]
                bc_str = json.dumps(bc, sort_keys=True, separators=(",", ":")) if isinstance(bc, dict) else str(bc)
                c.execute("UPDATE steps SET billing_context = ? WHERE id = ?", (bc_str, step_id_out))
            labels: dict[str, str] = {}
            if atom:
                labels["atom"] = atom
            if ab:
                labels["ab"] = ab
            if ab_side:
                labels["ab_side"] = ab_side
            if labels:
                run_store.label_step(run_id, step_name, try_no, **labels)
                if step_id_out is not None:
                    ver_out = int(c.execute("SELECT version FROM steps WHERE id = ?", (step_id_out,)).fetchone()[0])
            if ab and atom and ab_arm is not None:
                run_store.hold_ab(run_id, atom, ab, ab_side, ab_arm)
            unread_count = int(body.get("unread") or 0)
            if unread_count > 0:
                from .store import incidents as incident_store

                first_res = calls[0][0]
                alert_key = (
                    f"record:unread:{first_res.runner}:{body.get('runner_version') or ''}:"
                    f"{body.get('first_unknown') or 'unknown'}"
                )
                if not incident_store.alert_get(alert_key):
                    incident_store.alert_set(alert_key, None)
            if body.get("write_mark", True):
                primary_res, primary_secs = calls[0]
                mark_fields = {
                    "at": str(body.get("at") or util.iso()),
                    "step": step_name,
                    "record": str(body.get("record") or ""),
                    "runner": primary_res.runner,
                    "model": primary_res.model,
                    "ok": primary_res.ok,
                    "auth_mode": primary_res.auth_mode or str(body.get("auth_mode") or ""),
                    "provider": primary_res.provider,
                    "seconds": round(sum(s for _, s in calls), 1),
                    "cost_usd": sum(r.cost_usd for r, _ in calls),
                    "turns": sum(r.turns for r, _ in calls),
                }
                if atom:
                    mark_fields["atom"] = atom
                for extra_k in ("auth_modes", "paid_usd", "credential", "effort"):
                    if extra_k in body and body[extra_k] is not None:
                        mark_fields[extra_k] = body[extra_k]
                if primary_res.error:
                    mark_fields["error"] = util.first_line(primary_res.error, 300)

        events.emit(
            "step.reported",
            f"step:{run_id}/{node}/{try_no}",
            cls="durable",
            ver=ver_out,
            data={"run": run_id, "node": node, "step": step_name, "try": try_no, "status": status, "step_id": step_id_out},
            connection=c,
        )
        seq_head = event_store.metadata(c)["head"]

    # Write agent timeline mark strictly AFTER the steps commit succeeds!
    if mark_fields is not None:
        record.mark(run_id, "agent", **mark_fields)

    return {
        "seq": seq_head,
        "run": run_id,
        "node": node,
        "try": try_no,
        "step_id": step_id_out,
        "version": ver_out,
    }


def _sanitize_run_fields(fields: dict, protected: frozenset[str]) -> dict:
    return {k: v for k, v in fields.items() if k not in protected}


def _check_ws_owner(ws_row: dict | None, run_id: str) -> None:
    if ws_row is None:
        return
    owner_run = ws_row.get("owner_run")
    if owner_run and str(owner_run) != run_id:
        raise contract.Problem("forbidden", "Lease token may act only on its own run's workspace.")


def _safe_ws_path(raw: object) -> Path:
    text = str(raw or "")
    if "\x00" in text:
        raise contract.Problem("invalid_input", "Workspace path contains null byte.")
    return Path(text)


def http_run_note(
    lease_id: int,
    epoch: int,
    run_id: str,
    body: dict,
) -> dict:
    run_id = safe_run_id(run_id)
    node = str(body.get("node") or "worker")
    if _has_control(node):
        raise contract.Problem("invalid_input", "node contains invalid control characters.")
    actor = f"run:{run_id}/{node}"
    raw_fields = dict(body.get("fields") or {})
    fields = _sanitize_run_fields(raw_fields, _PROTECTED_NOTE_FIELDS)
    status = body.get("status")
    expect = tuple(str(s) for s in (body.get("expect") or ()))
    base_version = body.get("base_version")
    pin = body.get("pin") if isinstance(body.get("pin"), dict) else None
    task_state = body.get("task_state") if isinstance(body.get("task_state"), dict) else None
    task_comment = body.get("task_comment") if isinstance(body.get("task_comment"), dict) else None
    workspace_op = body.get("workspace_op") if isinstance(body.get("workspace_op"), dict) else None
    feedback_op = body.get("feedback_op") if isinstance(body.get("feedback_op"), dict) else None
    evidence_op = body.get("evidence_op") if isinstance(body.get("evidence_op"), dict) else None
    ab_held_payload = body.get("ab_held") if isinstance(body.get("ab_held"), dict) else None
    take_passed_over = bool(body.get("take_passed_over"))

    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        existing = run_store.run_get(run_id, connect=lambda: nullcontext(c))
        if existing is None:
            raise contract.Problem("not_found", f"No run {run_id}.")
        if pin is not None and run_store.has_pins(c):
            for br in pin.get("blob_rows") or ():
                if isinstance(br, (list, tuple)) and len(br) == 3:
                    blob_store.record_row(c, str(br[0]), str(br[1]), int(br[2]))
            if isinstance(pin.get("settings_snapshots"), dict) and pin["settings_snapshots"]:
                run_store.save_settings_snapshots(c, pin["settings_snapshots"])
        if status is not None:
            moved = run_store.move(
                run_id,
                str(status),
                expect or ("queued", "running"),
                base_version=base_version,
                **run_store.filter_run_fields(c, fields),
            )
            if not moved:
                raise contract.Problem("invalid_state", f"Run {run_id} could not move to {status}.")
            if fields.get("pid"):
                from .store import factory

                factory.register(c, run_id, int(fields["pid"]), "run")
        elif fields:
            run_store.note(run_id, base_version=base_version, **fields)
        if ab_held_payload:
            for role, entry in ab_held_payload.items():
                if isinstance(entry, (list, tuple)) and len(entry) == 3 and isinstance(entry[2], dict):
                    run_store.hold_ab(run_id, str(role), str(entry[0]), str(entry[1]), entry[2])
        if task_state:
            from .store import tasks as task_store

            target_task = task_state.get("task_id")
            if isinstance(target_task, str) and not (target_task.isascii() and target_task.isdigit()):
                tid_arg: int | str = target_task
            else:
                tid_arg = int(target_task)
            if task_state.get("from_states"):
                task_store.task_set_state(
                    tid_arg,
                    str(task_state["state"]),
                    int(task_state.get("fault") or 0),
                    from_states=tuple(str(s) for s in task_state["from_states"]),
                )
            else:
                task_store.task_set_state(
                    tid_arg,
                    str(task_state["state"]),
                    int(task_state.get("fault") or 0),
                )
        if task_comment:
            from .store import tasks as task_store

            task_store.task_comment(
                str(task_comment["task_id"]),
                str(task_comment.get("author") or "arete"),
                str(task_comment.get("body") or ""),
            )
        if workspace_op:
            from . import workspace as ws_mod
            from .store import workspaces as ws_store

            op = str(workspace_op.get("op") or "")
            ws_path = _safe_ws_path(workspace_op.get("path"))
            if op == "claim":
                _require_same_run(workspace_op.get("owner_run"), run_id, "workspace_op.owner_run")
                raw_checkouts = workspace_op.get("checkouts") or ()
                c_objs = [ws_mod.Checkout.from_row(co) for co in raw_checkouts if isinstance(co, dict)]
                ws_store.claim(
                    ws_path,
                    str(workspace_op["repo"]),
                    str(workspace_op["ticket"]),
                    run_id,
                    checkouts=c_objs,
                    lock=False,
                )
            elif op == "keep":
                _check_ws_owner(ws_store.open_for(ws_path.name), run_id)
                ws_store.keep(ws_path, str(workspace_op.get("reason") or ""), lock=False)
            elif op == "save_snapshot":
                row_id = workspace_op.get("row_id")
                ws_row = ws_store.get(int(row_id)) if row_id is not None else ws_store.open_for(ws_path.name)
                _check_ws_owner(ws_row, run_id)
                if ws_row is not None and isinstance(workspace_op.get("snapshot"), dict):
                    owner_data = workspace_op.get("owner")
                    owner_obj = None
                    if isinstance(owner_data, dict):
                        _require_same_run(owner_data.get("run"), run_id, "workspace_op.owner.run")
                        c_objs = [
                            ws_mod.Checkout.from_row({**{k: co[k] for k in ws_mod.OWNER_CHECKOUT_FIELDS}, "base": ""})
                            for co in (owner_data.get("checkouts") or ())
                            if isinstance(co, dict)
                        ]
                        owner_obj = ws_mod.WorkspaceOwner(
                            run_id,
                            str(owner_data.get("repo") or ""),
                            str(owner_data.get("ticket") or ""),
                            c_objs,
                        )
                    ws_store.save_snapshot(ws_row, workspace_op["snapshot"], owner=owner_obj)
            elif op == "release":
                _check_ws_owner(ws_store.open_for(ws_path.name), run_id)
                raw_checkouts = workspace_op.get("checkouts")
                c_objs = (
                    [ws_mod.Checkout.from_row(co) for co in raw_checkouts if isinstance(co, dict)]
                    if isinstance(raw_checkouts, list)
                    else None
                )
                excluded = [_safe_ws_path(p) for p in (workspace_op.get("excluded") or ())]
                ws_store.release(ws_path, c_objs, excluded=excluded, lock=False)
            elif op == "record_release":
                row_id = workspace_op.get("row_id")
                ws_row = ws_store.get(int(row_id)) if row_id is not None else ws_store.open_for(ws_path.name)
                _check_ws_owner(ws_row, run_id)
                raw_checkouts = workspace_op.get("checkouts") or ()
                c_objs = [ws_mod.Checkout.from_row(co) for co in raw_checkouts if isinstance(co, dict)]
                rel = ws_mod.Release(
                    str(workspace_op.get("state") or "removed"),
                    held_by=tuple(str(x) for x in (workspace_op.get("held_by") or ())),
                )
                excluded = [_safe_ws_path(p) for p in (workspace_op.get("excluded") or ())]
                ws_store.record_release(ws_path, c_objs, ws_row, rel, excluded=excluded)
            elif op == "change":
                row_id = workspace_op.get("row_id")
                ws_row = ws_store.get(int(row_id)) if row_id is not None else ws_store.open_for(ws_path.name)
                _check_ws_owner(ws_row, run_id)
                if ws_row is not None and isinstance(workspace_op.get("fields"), dict):
                    ws_store.change(ws_row, **workspace_op["fields"])
            elif op == "remove":
                row_id = workspace_op.get("row_id")
                ws_row = ws_store.get(int(row_id)) if row_id is not None else ws_store.open_for(ws_path.name)
                _check_ws_owner(ws_row, run_id)
                if ws_row is not None:
                    ws_store.change(ws_row, state="removed", kept_reason="", held_by=[], bytes=0)
        if feedback_op:
            from .store import feedback as fb_store

            _require_same_run(feedback_op.get("run_id"), run_id, "feedback_op.run_id")
            fb_op = str(feedback_op.get("op") or "")
            if fb_op == "claim_worker":
                fb_store.claim_worker_comments(
                    str(feedback_op["repo"]),
                    str(feedback_op["ticket"]),
                    run_id,
                )
            elif fb_op == "settle_worker":
                fb_store.settle_worker_comments(
                    run_id,
                    str(feedback_op.get("status") or "applied"),
                )
            elif fb_op == "release_worker":
                fb_store.release_worker_comments(run_id)
        if evidence_op:
            from .store import evidence as ev_store

            _require_same_run(evidence_op.get("run_id"), run_id, "evidence_op.run_id")
            if str(evidence_op.get("op") or "") == "mark_resumed":
                ev_store.mark_resumed(
                    str(evidence_op["repo"]),
                    str(evidence_op["ticket"]),
                    run_id,
                )
        if take_passed_over and existing.get("repo") and existing.get("issue"):
            from .store import sources as source_store

            source_store.take_passed_over(str(existing["repo"]), str(existing["issue"]))
        draft_result = None
        draft_op = body.get("draft_op") if isinstance(body.get("draft_op"), dict) else None
        if draft_op and str(draft_op.get("op") or "") == "create_and_check":
            from . import drafts

            draft_row, _ = drafts.create_and_check(
                str(draft_op["kind"]),
                str(draft_op["name"]),
                str(draft_op["body"]),
                author=str(draft_op.get("author") or actor),
                path=str(draft_op.get("path") or ""),
                base_version=draft_op.get("base_version", 0),
                why=str(draft_op.get("why") or ""),
                instruction=str(draft_op.get("instruction") or ""),
                model=str(draft_op.get("model") or ""),
                level=draft_op.get("level"),
                run_check=bool(draft_op.get("run_check", True)),
            )
            draft_result = drafts.public(draft_row)
        updated = run_store.run_get(run_id, connect=lambda: nullcontext(c))
        seq_head = event_store.metadata(c)["head"]
    result = {"seq": seq_head, "run": updated}
    if draft_result is not None:
        result["draft"] = draft_result
    return result


def http_run_settle(
    lease_id: int,
    epoch: int,
    run_id: str,
    body: dict,
) -> dict:
    run_id = safe_run_id(run_id)
    node = str(body.get("node") or "worker")
    if _has_control(node):
        raise contract.Problem("invalid_input", "node contains invalid control characters.")
    actor = f"run:{run_id}/{node}"
    status = str(body["status"])
    summary = str(body.get("summary") or "")
    end_line = str(body.get("end_line") or "")
    extra_fields = _sanitize_run_fields(dict(body.get("fields") or {}), _PROTECTED_NOTE_FIELDS)
    if summary and "summary" not in extra_fields:
        extra_fields["summary"] = summary[:500]
    finished = util.iso()
    settle_fields = {**extra_fields, "status": status, "finished": finished}
    base_version = body.get("base_version")
    claim_how = str(body.get("claim_how") or "")
    claim_count_attempt = bool(body.get("claim_count_attempt", True))
    claim_max_attempts = body.get("claim_max_attempts")
    device_wait = body.get("device_wait") if isinstance(body.get("device_wait"), dict) else None
    poll_source = body.get("poll_source") if isinstance(body.get("poll_source"), dict) else None

    settled: dict | None = None
    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        if device_wait:
            subject = str(device_wait["subject"])
            if subject.startswith("run:") and subject != f"run:{run_id}":
                raise contract.Problem("forbidden", "Lease token may open run waits only for its own run.")
            device_store.open_wait(
                c,
                subject,
                str(device_wait["blocker"]),
                str(device_wait.get("reason") or "")[:500],
            )
        if claim_how:
            loop_store.end_claim(
                c,
                run_id,
                claim_how,
                summary,
                count_attempt=claim_count_attempt,
                max_attempts=int(claim_max_attempts) if claim_max_attempts is not None else None,
            )
        settled = run_store.settle(
            run_id, settle_fields, end_line=end_line, base_version=base_version, release_lease=False,
        )
        if settled is None:
            existing = run_store.run_get(run_id, connect=lambda: nullcontext(c))
            if existing is None:
                raise contract.Problem("not_found", f"No run {run_id}.")
            raise contract.Problem("invalid_state", f"Run {run_id} is already {existing['status']}.")
        if poll_source:
            from . import config, loops, sources
            from .store import sources as source_store

            if source_store.has_durable_sources(c):
                cfg, _ = config.load_or_problem()
                loop_name = str(poll_source.get("loop") or "poll")
                try:
                    loop_obj = loops.find(loop_name, cfg)
                except loops.LoopError:
                    loop_obj = None
                if loop_obj is not None:
                    pipeline_src = next(
                        (s for s in sources.load_all(cfg, [loop_obj]) if s.id == "pipeline"),
                        None,
                    )
                    if pipeline_src is not None:
                        ok = status == "done"
                        source_store.source_poll(
                            c,
                            pipeline_src,
                            str(settled.get("started") or finished),
                            ok,
                            0,
                            0,
                            None if ok else summary[:500],
                            None,
                            None,
                            detail="ok" if ok else summary[:500],
                        )
        foundation.after_commit(lambda rid=run_id: notify(rid))
        seq_head = event_store.metadata(c)["head"]

    # Write settled run's result mark strictly AFTER settle commits!
    mark_extra = {k: v for k, v in settle_fields.items() if k != "finished"}
    record.mark(run_id, "result", at=finished, **mark_extra)
    return {"seq": seq_head, "run": settled}


def http_issue_ask_token(
    lease_id: int,
    epoch: int,
    run_id: str,
    *,
    step: str,
    try_no: int = 1,
    node: str = "worker",
) -> dict:
    run_id = safe_run_id(run_id)
    if not step.strip() or _has_control(step) or "/" in step or ":" in step:
        raise contract.Problem("invalid_input", "step is invalid.")
    if _has_control(node) or "/" in node:
        raise contract.Problem("invalid_input", "node is invalid.")
    attempt = max(1, int(try_no or 1))
    actor = f"run:{run_id}/{node or step}"
    expires = util.iso(util.now() + timedelta(minutes=ASK_TOKEN_MINUTES))
    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        if c.execute("SELECT 1 FROM runs WHERE id = ? AND status IN ('running', 'queued')", (run_id,)).fetchone() is None:
            raise contract.Problem("invalid_state", f"Run {run_id} is not running.")
        token_store.ensure_key(c)
        _, text = token_store.insert(
            c,
            principals.owner(),
            f"ask:{run_id}:{step}:{attempt}",
            ["inbox:raise", "read"],
            kind="ask",
            expires=expires,
            lease_id=lease_id,
            run_id=run_id,
        )
        seq_head = event_store.metadata(c)["head"]
    return {"seq": seq_head, "token": text, "step": step, "try": attempt, "expires": expires}


def http_queue_claim(
    lease_id: int,
    epoch: int,
    run_id: str,
    item_id: int,
    *,
    node: str = "worker",
) -> dict:
    actor = f"run:{run_id}/{node or 'worker'}"
    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        claimed = loop_store.claim(c, int(item_id), run_id)
        seq_head = event_store.metadata(c)["head"]
    return {"seq": seq_head, "item": int(item_id), "claimed": claimed, "run": run_id}


def http_outbox_post(
    lease_id: int,
    epoch: int,
    run_id: str,
    body: dict,
) -> dict:
    from . import outbox as outbox_mod

    node = str(body.get("node") or body.get("step") or "worker")
    actor = f"run:{run_id}/{node}"
    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        slot = str(body.get("slot") or "")
        if not slot and body.get("slot_prefix"):
            n = outbox_store.run_kind_count(c, run_id, str(body["kind"])) + 1
            slot = outbox_mod.agent_slot(
                run_id,
                str(body.get("step") or ""),
                str(body["kind"]),
                str(body.get("object") or ""),
                f"{body['slot_prefix']}:{n}",
            )
        item_id = outbox_mod.draft(
            c,
            target=str(body["target"]),
            kind=str(body["kind"]),
            object=str(body.get("object") or ""),
            audience=str(body["audience"]) if body.get("audience") is not None else None,
            body=str(body["body"]),
            drafted_by=str(body.get("drafted_by") or f"run:{run_id}"),
            slot=slot,
            summary=str(body.get("summary") or ""),
            run_id=run_id,
            step=str(body.get("step") or "") or None,
            loop=str(body.get("loop") or "") or None,
            task_id=str(body.get("task_id") or "") or None,
            ref_id=str(body.get("ref_id") or "") or None,
            posts_as=str(body.get("posts_as") or "") or None,
            base_remote_updated=str(body.get("base_remote_updated") or "") or None,
            review=str(body.get("review") or ""),
            on_conflict_ignore=bool(body.get("on_conflict_ignore")),
            hold_as_draft=bool(body.get("hold_as_draft")),
        )
        if body.get("approve"):
            outbox_mod.approve(
                item_id,
                approved_by=actor,
                approved_rule=str(body.get("approved_rule") or "worker"),
                approved_rule_version=str(body.get("approved_rule_version") or ""),
                c=c,
            )
        item = outbox_store.get(item_id, connect=lambda: nullcontext(c))
        seq_head = event_store.metadata(c)["head"]
    if body.get("deliver_now"):
        with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"):
            item = outbox_mod.deliver_now(item_id, retry_unknown=False)
            with foundation.one_read() as rc:
                seq_head = event_store.metadata(rc)["head"]
    return {"seq": seq_head, "item": item}


def recover_on_start() -> dict[str, int]:
    """Recover un-committed log lines into feed and missing result marks for settled runs."""
    if not paths.DB_FILE.is_file():
        return {"feed_recovered": 0, "marks_recovered": 0}
    with foundation.reader() as rc:
        if int(rc.execute("PRAGMA user_version").fetchone()[0]) < foundation.RUN_STREAMS_SCHEMA:
            return {"feed_recovered": 0, "marks_recovered": 0}
    feed_recovered = 0
    with foundation.tx(fenced=False) as c:
        has_streams = (
            c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_streams'").fetchone() is not None
        )
        if has_streams:
            cols = _stream_columns(c)
            if "last_seq" in cols:
                stream_rows = c.execute(
                    "SELECT * FROM run_streams WHERE stream = 'log' OR name = 'log' ORDER BY id"
                ).fetchall()
                seen_runs: set[str] = set()
                for raw in stream_rows:
                    row = dict(raw)
                    rid = str(row["run_id"])
                    seen_runs.add(rid)
                    feed_recovered += _recover_run_log_in_tx(c, rid, row)
                # Also check runs that have a run.log on disk but no run_streams row yet (crashed before first commit).
                if paths.RUNS_DIR.is_dir():
                    for rrow in c.execute("SELECT id FROM runs WHERE status IN ('running', 'queued') ORDER BY started DESC LIMIT 200").fetchall():
                        rid = str(rrow["id"])
                        if rid in seen_runs:
                            continue
                        if (paths.RUNS_DIR / rid / "run.log").is_file():
                            existing_feed = c.execute("SELECT COUNT(*) FROM feed WHERE run_id = ?", (rid,)).fetchone()[0]
                            if existing_feed == 0:
                                feed_recovered += _recover_run_log_in_tx(c, rid, None)

    marks_recovered = recover_missing_result_marks()
    return {"feed_recovered": feed_recovered, "marks_recovered": marks_recovered}


def _recover_run_log_in_tx(c: sqlite3.Connection, run_id: str, stream_row: dict | None) -> int:
    safe_run_id(run_id)
    log_file = paths.RUNS_DIR / run_id / "run.log"
    if log_file.is_symlink() or not log_file.is_file():
        return 0
    raw_text = log_file.read_text(encoding="utf-8", errors="replace")
    raw_lines = raw_text.split("\n")
    if raw_lines and raw_lines[-1] == "":
        raw_lines.pop()
    last_seq = int(stream_row.get("last_seq") or 0) if stream_row else 0
    if len(raw_lines) <= last_seq:
        return 0
    feed_lines = int(stream_row.get("feed_lines") or 0) if stream_row else 0
    feed_cut = int(stream_row.get("feed_cut") or 0) if stream_row else 0
    now_iso = util.iso()
    batch: list[tuple[str, str, str, str]] = []
    for line in raw_lines[last_seq:]:
        if not line.strip() or _is_finding_report_line(line):
            continue
        feed_lines += 1
        if feed_lines <= FEED_OUTPUT_LINES:
            batch.append((run_id, now_iso, "out", util.both_ends(line[:FEED_LINE_CHARS], 4000)))
        elif not feed_cut:
            feed_cut = 1
            batch.append((run_id, now_iso, "out", f"the rest is in {paths.short_path(log_file)}"))
    if batch:
        c.executemany("INSERT INTO feed (run_id, ts, kind, text) VALUES (?, ?, ?, ?)", batch)
    rel_path = f"{run_id}/run.log"
    _upsert_stream_in_tx(
        c,
        run_id,
        stream_row.get("lease_id") if stream_row else None,
        "log",
        rel_path=rel_path,
        last_seq=len(raw_lines),
        offset=log_file.stat().st_size,
        feed_lines=feed_lines,
        feed_cut=feed_cut,
        expected_seq=stream_row.get("expected_seq") if stream_row else None,
        now_iso=now_iso,
    )
    return len(batch)


def recover_missing_result_marks() -> int:
    if not paths.DB_FILE.is_file():
        return 0
    with foundation.reader() as c:
        if int(c.execute("PRAGMA user_version").fetchone()[0]) < foundation.RUN_STREAMS_SCHEMA:
            return 0
        rows = [
            run_store.run_row(r)
            for r in c.execute(
                "SELECT * FROM runs WHERE status NOT IN ('running', 'queued') "
                "AND COALESCE(files_purged, '') = '' AND COALESCE(records_purged, '') = '' "
                "ORDER BY finished DESC, started DESC LIMIT 500"
            ).fetchall()
        ]
    written = 0
    for row in rows:
        rid = str(row["id"])
        run_dir = paths.RUNS_DIR / rid
        if not run_dir.is_dir():
            continue
        timeline = paths.record_dir(rid) / record.TIMELINE
        has_result = False
        if timeline.is_file():
            with suppress(OSError):
                has_result = any(entry.get("kind") == "result" for entry in record.lines(timeline))
        if not has_result:
            fields: dict[str, object] = {"status": row["status"]}
            if row.get("summary"):
                fields["summary"] = row["summary"]
            if row.get("pr_url"):
                fields["pr_url"] = row["pr_url"]
            if row.get("branch"):
                fields["branch"] = row["branch"]
            record.mark(rid, "result", at=str(row.get("finished") or row.get("started") or util.iso()), **fields)
            written += 1
    return written


class SpoolSender:
    """Durable per-run stream spool under runs/<id>/spool with background HTTP batch sender."""

    def __init__(self, client, run_id: str, token: str, lease_header: str, *, spool_dir: Path | None = None) -> None:
        safe_run_id(run_id)
        self.client = client
        self.run_id = run_id
        self.token = token
        self.lease_header = lease_header
        self.spool_dir = spool_dir or (paths.RUNS_DIR / run_id / "spool")
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._next_seq: dict[str, int] = {}
        self._acked_seq: dict[str, int] = {}
        self._filenames: dict[str, str] = {}
        self._pending: dict[str, list[dict]] = {}
        self._stop = threading.Event()
        self._lost = False
        self._thread: threading.Thread | None = None

    def _stream_spool_file(self, stream: str) -> Path:
        safe = re.sub(r"[^A-Za-z0-9._-]+", "_", stream).strip(".") or "stream"
        digest = hashlib.sha256(stream.encode("utf-8", errors="replace")).hexdigest()[:8]
        return self.spool_dir / f"{safe}-{digest}.jsonl"

    def start(self) -> None:
        with self._lock:
            if self._thread is not None:
                return
            self._thread = threading.Thread(
                target=self._run,
                name=f"spool-sender-{self.run_id}",
                daemon=True,
            )
            self._thread.start()

    def enqueue(self, stream: str, item: dict, *, filename: str = "") -> int:
        with self._lock:
            seq = self._next_seq.get(stream, 0) + 1
            self._next_seq[stream] = seq
            if filename:
                self._filenames[stream] = filename
            entry = {**item, "seq": seq}
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            spool_file = self._stream_spool_file(stream)
            _assert_no_symlink(spool_file)
            spool_record = {"stream": stream, **entry}
            fd = os.open(spool_file, os.O_WRONLY | os.O_APPEND | os.O_CREAT | _O_NOFOLLOW, 0o600)
            try:
                os.write(fd, (json.dumps(spool_record, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            finally:
                os.close(fd)
            self._pending.setdefault(stream, []).append(entry)
            self._cond.notify_all()
            return seq

    def expected_seqs(self) -> dict[str, int]:
        with self._lock:
            return dict(self._next_seq)

    def _has_pending_locked(self) -> bool:
        return any(self._pending.get(s) for s in self._pending)

    def flush(self, timeout: float = 30.0) -> bool:
        deadline = time.monotonic() + float(timeout)
        with self._lock:
            self._cond.notify_all()
            while self._has_pending_locked() and not self._lost:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(0.2, remaining))
            return not self._has_pending_locked()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._cond.notify_all()
            th = self._thread
        if th is not None and th is not threading.current_thread():
            th.join(timeout=5.0)

    def cleanup(self) -> None:
        self.stop()
        shutil.rmtree(self.spool_dir, ignore_errors=True)

    def _reload_from_spool(self, stream: str, from_seq: int) -> list[dict]:
        spool_file = self._stream_spool_file(stream)
        if spool_file.is_symlink() or not spool_file.is_file():
            return []
        reloaded: list[dict] = []
        for raw in spool_file.read_text(encoding="utf-8", errors="replace").split("\n"):
            if not raw.strip():
                continue
            with suppress(ValueError):
                row = json.loads(raw)
                if (
                    isinstance(row, dict)
                    and row.get("stream") == stream
                    and type(row.get("seq")) is int
                    and int(row["seq"]) >= from_seq
                ):
                    row.pop("stream", None)
                    reloaded.append(row)
        reloaded.sort(key=lambda x: int(x["seq"]))
        return reloaded

    def _send_batch(self, stream: str, batch: list[dict], filename: str) -> tuple[int, dict]:
        encoded_run = quote(self.run_id, safe="")
        if stream.startswith("record:") and len(batch) == 1 and "member_b64" in batch[0]:
            blob = base64.b64decode(str(batch[0]["member_b64"]))
            seq_val = int(batch[0]["seq"])
            q = f"stream={quote(stream, safe='')}&seq={seq_val}"
            if filename:
                q += f"&filename={quote(filename, safe='')}"
            return self.client.request_bytes(
                "POST",
                f"/api/v1/runs/{encoded_run}/lines?{q}",
                blob,
                content_type=MEMBER_MEDIA_TYPE,
                bearer=self.token,
                lease_header=self.lease_header,
                timeout=10.0,
            )
        payload: dict[str, object] = {
            "stream": stream,
            "items": batch,
            "node": "worker",
        }
        if filename:
            payload["filename"] = filename
        return self.client.request(
            "POST",
            f"/api/v1/runs/{encoded_run}/lines",
            payload,
            bearer=self.token,
            lease_header=self.lease_header,
            timeout=10.0,
        )

    def _run(self) -> None:
        backoff = 0.05
        last_gap: tuple[str, int] | None = None
        gap_repeats = 0
        while True:
            with self._lock:
                while not self._has_pending_locked() and not self._stop.is_set() and not self._lost:
                    self._cond.wait(timeout=0.5)
                if self._lost or (self._stop.is_set() and not self._has_pending_locked()):
                    return
                chosen_stream = next((s for s, items in self._pending.items() if items), None)
                if chosen_stream is None:
                    continue
                limit = 1 if chosen_stream.startswith("record:") else BATCH_LIMIT
                batch = list(self._pending[chosen_stream][:limit])
                filename = self._filenames.get(chosen_stream, "")

            try:
                status, data = self._send_batch(chosen_stream, batch, filename)
            except (OSError, http.client.HTTPException):
                with self._lock:
                    self._cond.wait(timeout=backoff)
                backoff = min(0.5, backoff * 2)
                continue

            if status == 200:
                backoff = 0.05
                last_gap = None
                gap_repeats = 0
                acked = int(data.get("last_seq") or batch[-1]["seq"])
                with self._lock:
                    self._acked_seq[chosen_stream] = max(self._acked_seq.get(chosen_stream, 0), acked)
                    remaining = [item for item in self._pending.get(chosen_stream, []) if int(item["seq"]) > acked]
                    self._pending[chosen_stream] = remaining
                    self._cond.notify_all()
            elif status == 409 and data.get("code") == "seq_gap":
                expected = max(1, _safe_int(data.get("expected_seq"), 1))
                reloaded = self._reload_from_spool(chosen_stream, expected)
                gap_key = (chosen_stream, expected)
                if gap_key == last_gap:
                    gap_repeats += 1
                else:
                    last_gap = gap_key
                    gap_repeats = 1
                # Avoid infinite spin if spool lacks expected_seq or gap repeats identically.
                unrecoverable = not reloaded or int(reloaded[0]["seq"]) > expected
                with self._lock:
                    self._pending[chosen_stream] = [] if (unrecoverable and gap_repeats >= 3) else reloaded
                    self._cond.notify_all()
                if gap_repeats >= 2 or unrecoverable:
                    with self._lock:
                        self._cond.wait(timeout=backoff)
                    backoff = min(0.5, backoff * 2)
            elif status == 410:
                with self._lock:
                    self._lost = True
                    self._cond.notify_all()
                return
            elif status >= 500 or status in (408, 429):
                with self._lock:
                    self._cond.wait(timeout=backoff)
                backoff = min(0.5, backoff * 2)
            else:
                # 4xx permanent error on this batch: drop to avoid infinite spin.
                with self._lock:
                    max_seq = int(batch[-1]["seq"])
                    self._pending[chosen_stream] = [
                        item for item in self._pending.get(chosen_stream, []) if int(item["seq"]) > max_seq
                    ]
                    self._cond.notify_all()
