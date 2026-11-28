from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import urllib.error
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from . import contract, paths, tool_events, util
from .store import db as foundation
from .store import intake as intake_store
from .store import sources as source_store

HOST_ID_RE = re.compile(r"^[0-9a-f]{8}$")
HEADLESS_ENTRYPOINT = "sdk-cli"
SKIP_PREFIXES = (
    "<command-name>",
    "<command-message>",
    "<local-command-stdout>",
    "<local-command-stderr>",
    "<system-reminder>",
    "Caveat:",
    "<bash-input>",
    "<bash-stdout>",
    "<bash-stderr>",
    "<task-notification>",
    "This session is being continued",
    "<user-prompt-submit-hook>",
)
APPROVALS = re.compile(
    r"^(y|yes|yep|yeah|ok|okay|k|sure|go|go ahead|do it|continue|proceed|lgtm|looks good|great|perfect|thanks|"
    r"thank you|ty|nice|cool|sounds good|good|done|next|keep going|yes please|please do|ship it)[.! ]*$",
    re.IGNORECASE,
)
USER_REJECT = "doesn't want to proceed with this tool use"
CLASSIFIER = "auto mode classifier"
TRANSCRIPT_EVENTS_PATH = "/api/v1/transcript-events"
SHIP_TIMEOUT_SECONDS = 30.0


@dataclass(frozen=True)
class TranscriptBatch:
    rel_file: str
    cursor_key: str
    cursor: dict[str, int]
    base_version: int
    items: list[dict]


@dataclass(frozen=True)
class HookBatch:
    cursor_key: str
    cursor: dict[str, int]
    base_version: int
    items: list[dict]


def host_id(state_dir: Path | None = None) -> str:
    path = (state_dir / paths.HOST_ID_FILE.name) if state_dir is not None else paths.state_path(paths.HOST_ID_FILE)
    try:
        text = path.read_text(encoding="utf-8").strip()
        if HOST_ID_RE.fullmatch(text):
            return text
    except OSError:
        pass
    value = secrets.token_hex(4)
    path.parent.mkdir(parents=True, exist_ok=True)
    util.write_bytes_atomic(path, (value + "\n").encode("utf-8"))
    return value


def validate_rel_file(rel: str) -> str:
    if not isinstance(rel, str) or not rel or "\x00" in rel:
        raise ValueError("file must be a non-empty relative path")
    normalized = rel.replace("\\", "/")
    if normalized.startswith("/") or normalized.endswith("/"):
        raise ValueError("file must be a relative path")
    parts = [p for p in normalized.split("/") if p]
    if not parts or any(p in (".", "..") for p in parts):
        raise ValueError("file path must not contain traversal segments")
    return "/".join(parts)


def _text_blocks(content) -> list[str]:
    if isinstance(content, str):
        return [content]
    out: list[str] = []
    for b in content or []:
        if isinstance(b, dict) and b.get("type") == "text":
            out.append(str(b.get("text", "")))
    return out


def _short(s: str, n: int) -> str:
    s = re.sub(r"\s+", " ", s or "").strip()
    return s if len(s) <= n else s[: n - 3] + "..."


def _tool_summary(block: dict) -> str:
    inp = block.get("input") or {}
    detail = (
        inp.get("command")
        or inp.get("file_path")
        or inp.get("skill")
        or inp.get("pattern")
        or inp.get("description")
        or ""
    )
    return f"{block.get('name')}({_short(str(detail), 120)})"


def _parse_cursor_entry(entry: object) -> tuple[dict[str, int] | None, int]:
    if not isinstance(entry, dict):
        return None, 0
    version = int(entry.get("version") or 0)
    raw_val = entry.get("value")
    if isinstance(raw_val, str) and raw_val.strip():
        try:
            raw_val = json.loads(raw_val)
        except ValueError:
            raw_val = None
    if isinstance(raw_val, dict):
        inode = raw_val.get("inode")
        size = raw_val.get("size")
        offset = raw_val.get("offset")
        if all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in (inode, size, offset)):
            return {"inode": int(inode), "size": int(size), "offset": int(offset)}, version
    return None, version


def _iter_complete_lines(data: bytes) -> tuple[list[tuple[int, int, bytes]], int]:
    """Return ([(line_no, byte_offset, raw_line_bytes), ...], end_offset)."""
    lines: list[tuple[int, int, bytes]] = []
    pos = 0
    line_no = 0
    total = len(data)
    while pos < total:
        nl = data.find(b"\n", pos)
        if nl != -1:
            line_no += 1
            raw = data[pos:nl].rstrip(b"\r")
            lines.append((line_no, pos, raw))
            pos = nl + 1
            continue
        raw = data[pos:].rstrip(b"\r")
        if not raw.strip():
            pos = total
            break
        try:
            json.loads(raw.decode("utf-8", "replace"))
        except ValueError:
            break
        line_no += 1
        lines.append((line_no, pos, raw))
        pos = total
        break
    return lines, pos


def _iso_ts(raw_ts: str) -> tuple[str, float]:
    if not raw_ts:
        return "", 0.0
    try:
        dt = util.parse_iso(raw_ts)
        return util.iso(dt), dt.timestamp()
    except ValueError:
        return "", 0.0


def _read_transcript_file(
    path: Path,
    rel_file: str,
    cursor_key: str,
    prev_cursor: dict[str, int] | None,
    base_version: int,
    mark_ts: float,
    *,
    st: os.stat_result,
    state_dir: Path,
    worktrees_dir: Path,
) -> TranscriptBatch | None:
    if prev_cursor is not None and prev_cursor["inode"] == st.st_ino and st.st_size >= prev_cursor["offset"]:
        start_offset = prev_cursor["offset"]
    else:
        start_offset = 0
    try:
        data = path.read_bytes()
    except OSError:
        return None
    lines, end_offset = _iter_complete_lines(data)
    sid = path.stem
    entry: str | None = None
    cwd = ""
    last_agent = ""
    tools_by_id: dict[object, dict] = {}
    recent_tools: list[str] = []
    n_human = 0
    pending_items: list[tuple[str, str, str, int, str, int, int]] = []

    for line_no, byte_offset, raw_bytes in lines:
        if not raw_bytes.strip():
            continue
        try:
            d = json.loads(raw_bytes.decode("utf-8", "replace"))
        except ValueError:
            continue
        if not isinstance(d, dict):
            continue
        if d.get("entrypoint"):
            entry = entry or str(d["entrypoint"])
        if d.get("isSidechain"):
            continue
        if d.get("cwd"):
            cwd = str(d["cwd"])
        ts_raw = str(d.get("timestamp") or "")
        ts_iso, t = _iso_ts(ts_raw)
        typ = d.get("type")
        msg = d.get("message") or {}
        if typ == "assistant":
            for b in msg.get("content") or []:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "text" and str(b.get("text") or "").strip():
                    last_agent = str(b["text"])
                elif b.get("type") == "tool_use":
                    tools_by_id[b.get("id")] = b
                    recent_tools = (recent_tools + [_tool_summary(b)])[-3:]
            continue
        if typ != "user" or d.get("isMeta") or d.get("isCompactSummary"):
            continue
        content = msg.get("content")
        hhmm = ts_raw[11:16] if len(ts_raw) >= 16 else ""
        past_cursor = byte_offset >= start_offset
        after_mark = bool(ts_iso) and t >= mark_ts
        rev = hashlib.sha256(raw_bytes).hexdigest()
        line_signals: list[tuple[str, int, int]] = []

        if isinstance(content, list):
            for b in content:
                if not (isinstance(b, dict) and b.get("type") == "tool_result" and b.get("is_error")):
                    continue
                txt = b.get("content")
                txt = txt if isinstance(txt, str) else json.dumps(txt)
                if not (past_cursor and after_mark):
                    continue
                tool = _tool_summary(tools_by_id.get(b.get("tool_use_id"), {}))
                if USER_REJECT in txt:
                    reason = txt.split("the user said:", 1)[1] if "the user said:" in txt else ""
                    rendered = f"[{hhmm}] REJECTED by human: {tool}" + (
                        f" reason: {_short(reason, 400)}" if reason else ""
                    )
                    line_signals.append((rendered, 1, 0))
                elif CLASSIFIER in txt:
                    line_signals.append((f"[{hhmm}] DENIED by permission classifier: {tool}", 0, 0))

        for text in _text_blocks(content):
            text = text.strip()
            if not text or text.startswith(SKIP_PREFIXES):
                continue
            if text.startswith("[Request interrupted"):
                if past_cursor and after_mark:
                    rendered = f"[{hhmm}] INTERRUPTED the agent during: {', '.join(recent_tools) or 'a reply'}"
                    line_signals.append((rendered, 1, 0))
                continue
            if APPROVALS.match(text):
                continue
            n_human += 1
            if past_cursor and after_mark:
                if n_human == 1:
                    line_signals.append((f"[{hhmm}] HUMAN (task): {_short(text, 500)}", 0, 0))
                else:
                    ctx = f"  agent before: {_short(last_agent, 300)}" if last_agent else ""
                    tools = f"  agent tools: {', '.join(recent_tools)}" if recent_tools else ""
                    rendered = (
                        f"[{hhmm}] HUMAN: {_short(text, 600)}"
                        + (f"\n{ctx}" if ctx else "")
                        + (f"\n{tools}" if tools else "")
                    )
                    line_signals.append((rendered, 0, 1))
            recent_tools = []

        for sub_idx, (rendered, strike, reply) in enumerate(line_signals):
            line_key = str(line_no) if sub_idx == 0 else f"{line_no}.{sub_idx}"
            pending_items.append((line_key, ts_iso, rev, line_no, rendered, strike, reply))

    if entry == HEADLESS_ENTRYPOINT:
        return None
    if cwd and any(str(d) in cwd for d in (state_dir, worktrees_dir)):
        return None

    items = [
        {
            "line": line_key,
            "occurred": ts_iso,
            "rev": rev,
            "raw": {
                "session": sid[:8],
                "cwd": cwd,
                "line": line_no,
                "text": rendered,
                "strike": strike,
                "reply": reply,
            },
        }
        for line_key, ts_iso, rev, line_no, rendered, strike, reply in pending_items
    ]
    if not items and prev_cursor is not None and prev_cursor["inode"] == st.st_ino and end_offset <= start_offset:
        return None
    if not items and prev_cursor is None:
        return None
    return TranscriptBatch(
        rel_file=rel_file,
        cursor_key=cursor_key,
        cursor={"inode": int(st.st_ino), "size": int(st.st_size), "offset": int(end_offset)},
        base_version=base_version,
        items=items,
    )


def read_transcripts(
    host: str,
    cursors: dict[str, dict],
    mark: str,
    *,
    projects_dir: Path | None = None,
    state_dir: Path | None = None,
    worktrees_dir: Path | None = None,
) -> list[TranscriptBatch]:
    root = projects_dir or (paths.HOME / ".claude" / "projects")
    sdir = state_dir or paths.STATE_DIR
    wdir = worktrees_dir or paths.WORKTREES_DIR
    if not root.is_dir():
        return []
    _, mark_ts = _iso_ts(mark)
    batches: list[TranscriptBatch] = []
    for f in sorted(root.glob("*/*.jsonl")):
        try:
            st = f.stat()
        except OSError:
            continue
        rel_file = f.relative_to(root).as_posix()
        cursor_key = f"claude_transcripts/{host}/{rel_file}"
        prev_cursor, base_version = _parse_cursor_entry(cursors.get(cursor_key))
        if prev_cursor is not None and prev_cursor["inode"] == st.st_ino and prev_cursor["size"] == st.st_size:
            continue
        if mark_ts and st.st_mtime < mark_ts:
            continue
        batch = _read_transcript_file(
            f,
            rel_file,
            cursor_key,
            prev_cursor,
            base_version,
            mark_ts,
            st=st,
            state_dir=sdir,
            worktrees_dir=wdir,
        )
        if batch is not None:
            batches.append(batch)
    return batches


def _read_hook_file_items(path: Path, host: str, inode: int, start_offset: int, mark_ts: float) -> tuple[list[dict], int]:
    try:
        data = path.read_bytes()
    except OSError:
        return [], start_offset
    lines, end_offset = _iter_complete_lines(data)
    items: list[dict] = []
    for line_no, byte_offset, raw_bytes in lines:
        if byte_offset < start_offset or not raw_bytes.strip():
            continue
        try:
            ev = json.loads(raw_bytes.decode("utf-8", "replace"))
        except ValueError:
            continue
        if not isinstance(ev, dict) or ev.get("agent"):
            continue
        ts_iso, t = _iso_ts(str(ev.get("ts") or ""))
        if not ts_iso or (mark_ts and t < mark_ts):
            continue
        ev.pop(tool_events.INGEST_MARK, None)
        items.append({
            "external_key": f"{host}:events@{inode}:{line_no}",
            "external_rev": hashlib.sha256(raw_bytes).hexdigest(),
            "occurred": ts_iso,
            "raw": ev,
        })
    return items, end_offset


def _find_rotated_inode(folder: Path, current: Path, target_inode: int) -> Path | None:
    try:
        for entry in sorted(folder.iterdir()):
            if entry == current or entry.is_symlink() or not entry.is_file():
                continue
            try:
                if entry.stat().st_ino == target_inode:
                    return entry
            except OSError:
                continue
    except OSError:
        return None
    return None


def read_events(
    host: str,
    cursors: dict[str, dict],
    mark: str,
    *,
    events_file: Path | None = None,
) -> HookBatch | None:
    target = events_file or paths.EVENTS_FILE
    try:
        st = target.stat()
    except OSError:
        return None
    cursor_key = f"hook_events/{host}"
    prev_cursor, base_version = _parse_cursor_entry(cursors.get(cursor_key))
    if prev_cursor is not None and prev_cursor["inode"] == st.st_ino and prev_cursor["size"] == st.st_size:
        return None
    _, mark_ts = _iso_ts(mark)
    items: list[dict] = []
    if prev_cursor is not None and prev_cursor["inode"] != st.st_ino:
        rotated = _find_rotated_inode(target.parent, target, prev_cursor["inode"])
        if rotated is not None:
            try:
                rot_st = rotated.stat()
            except OSError:
                rot_st = None
            if rot_st is not None and rot_st.st_size > prev_cursor["offset"]:
                rot_items, _ = _read_hook_file_items(rotated, host, prev_cursor["inode"], prev_cursor["offset"], mark_ts)
                items.extend(rot_items)
        start_offset = 0
    elif prev_cursor is not None and st.st_size >= prev_cursor["offset"]:
        start_offset = prev_cursor["offset"]
    else:
        start_offset = 0
    cur_items, end_offset = _read_hook_file_items(target, host, int(st.st_ino), start_offset, mark_ts)
    items.extend(cur_items)
    return HookBatch(
        cursor_key=cursor_key,
        cursor={"inode": int(st.st_ino), "size": int(st.st_size), "offset": int(end_offset)},
        base_version=base_version,
        items=items,
    )


def host_cursors(host: str, *, connect=foundation.reader) -> dict:
    if not HOST_ID_RE.fullmatch(host):
        raise contract.Problem("invalid_input", "host must be 8 lowercase hex characters")
    prefix = f"claude_transcripts/{host}/"
    with connect() as c:
        cutover = intake_store.miner_cutover(connect=lambda: util.nullcontext_of(c)) if hasattr(util, "nullcontext_of") else ""
        if not cutover:
            row = c.execute("SELECT value FROM schema_meta WHERE key = ?", (intake_store.MINER_CUTOVER_META_KEY,)).fetchone()
            cutover = str(row["value"]) if row is not None and row["value"] else ""
        rows = c.execute(
            "SELECT source, value, version FROM cursors WHERE source LIKE ? ORDER BY source",
            (prefix + "%",),
        ).fetchall()
    out: dict[str, dict] = {}
    for r in rows:
        parsed_val, ver = _parse_cursor_entry({"value": r["value"], "version": r["version"]})
        if parsed_val is not None:
            out[str(r["source"])] = {"value": parsed_val, "version": ver}
    return {"host": host, "miner_cutover": cutover, "cursors": out}


def _check_cursor_version(c, cursor_key: str, base_version: int | None, cutover: str) -> tuple[dict | None, int]:
    row = c.execute("SELECT value, version FROM cursors WHERE source = ?", (cursor_key,)).fetchone()
    if row is not None:
        cur_val, cur_ver = _parse_cursor_entry({"value": row["value"], "version": row["version"]})
        cur_ver = cur_ver or 1
        if base_version is None or int(base_version) != cur_ver:
            raise contract.Problem(
                "version_conflict",
                f"cursor {cursor_key} is at version {cur_ver}",
                current={"cursor": cur_val, "version": cur_ver, "miner_cutover": cutover},
            )
        return cur_val, cur_ver
    if base_version is not None and int(base_version) != 0:
        raise contract.Problem(
            "version_conflict",
            f"cursor {cursor_key} does not exist yet",
            current={"cursor": None, "version": 0, "miner_cutover": cutover},
        )
    return None, 0


def _upsert_file_cursor(c, cursor_key: str, cursor_val: dict[str, int], started: str, ended_ts: str, detail: str) -> int:
    encoded = json.dumps(cursor_val, sort_keys=True)
    row = source_store.upsert_cursor_ok(
        c,
        cursor_key,
        started,
        value=encoded,
        advanced=True,
        detail=detail,
        ended=ended_ts,
    )
    return int(row["version"] or 1)


def ingest_transcript_batch(
    host: str,
    rel_file: str,
    cursor: dict[str, int],
    base_version: int | None,
    items: list[dict],
    *,
    actor: str = "",
) -> dict:
    if not HOST_ID_RE.fullmatch(host):
        raise contract.Problem("invalid_input", "host must be 8 lowercase hex characters")
    try:
        clean_file = validate_rel_file(rel_file)
    except ValueError as e:
        raise contract.Problem("invalid_input", str(e)) from None
    if not isinstance(cursor, dict) or not all(
        isinstance(cursor.get(k), int) and not isinstance(cursor.get(k), bool) and int(cursor[k]) >= 0
        for k in ("inode", "size", "offset")
    ):
        raise contract.Problem("invalid_input", "cursor must have non-negative integer inode, size and offset")
    clean_cursor = {"inode": int(cursor["inode"]), "size": int(cursor["size"]), "offset": int(cursor["offset"])}
    cursor_key = f"claude_transcripts/{host}/{clean_file}"
    started = util.iso()
    fallback_session = Path(clean_file).stem[:8]

    prepared: list[tuple[str, str, str, str, str | None, str | None, str, int]] = []
    for item in items:
        line_val = str(item.get("line") or "")
        occ_raw = str(item.get("occurred") or "")
        occ_iso, _ = _iso_ts(occ_raw)
        rev = str(item.get("rev") or "")
        raw_obj = item.get("raw")
        if isinstance(raw_obj, dict):
            session = str(raw_obj.get("session") or fallback_session)
            title = util.first_line(str(raw_obj.get("text") or ""), 300)
            raw_bytes = json.dumps(raw_obj, sort_keys=True, default=str).encode("utf-8")
        else:
            session = fallback_session
            raw_str = str(raw_obj or "")
            title = util.first_line(raw_str, 300)
            raw_bytes = raw_str.encode("utf-8")
        raw_text, raw_blob, raw_sha = intake_store.prepare_raw(raw_bytes)
        ext_key = f"{host}:{session}:{line_val}"
        prepared.append((ext_key, rev, occ_iso, title, raw_text, raw_blob, raw_sha, len(raw_bytes)))

    with foundation.tx() as c:
        meta_row = c.execute("SELECT value FROM schema_meta WHERE key = ?", (intake_store.MINER_CUTOVER_META_KEY,)).fetchone()
        cutover = str(meta_row["value"]) if meta_row is not None and meta_row["value"] else ""
        _, cutover_ts = _iso_ts(cutover)
        _check_cursor_version(c, cursor_key, base_version, cutover)

        poll_id = source_store.begin_poll_row(c, "claude_transcripts", started, actor=actor)
        inserted = 0
        for ext_key, ext_rev, occ_iso, title, raw_text, raw_blob, raw_sha, raw_len in prepared:
            if cutover_ts:
                _, item_ts = _iso_ts(occ_iso)
                if not item_ts or item_ts < cutover_ts:
                    continue
            intake_store.record_raw_blob(c, raw_blob, raw_len)
            _, created = intake_store.insert_item(
                c,
                source="claude_transcripts",
                poll_id=poll_id,
                external_key=ext_key,
                external_rev=ext_rev,
                kind="transcript",
                title=title,
                author="",
                origin_url=clean_file,
                trust="untrusted",
                quarantined=1,
                raw=raw_text,
                raw_blob=raw_blob,
                raw_sha256=raw_sha,
                status="new",
                shape="transcript",
                received=started,
                occurred=occ_iso or None,
            )
            if created:
                inserted += 1

        ended_ts = util.iso()
        new_version = _upsert_file_cursor(
            c,
            cursor_key,
            clean_cursor,
            started,
            ended_ts,
            f"{len(items)} read, {inserted} new",
        )
        source_store.upsert_cursor_ok(
            c,
            "claude_transcripts",
            started,
            detail=f"{len(items)} read, {inserted} new",
            ended=ended_ts,
        )
        source_store.finish_poll_row(
            c,
            poll_id,
            ended=ended_ts,
            ok=True,
            read=len(items),
            new=inserted,
            refused=0,
        )
    return {
        "received": len(items),
        "inserted": inserted,
        "cursor": clean_cursor,
        "version": new_version,
    }


def ingest_hook_events(
    host: str,
    cursor: dict[str, int],
    base_version: int | None,
    items: list[dict],
    *,
    actor: str = "serve",
) -> dict:
    if not HOST_ID_RE.fullmatch(host):
        raise contract.Problem("invalid_input", "host must be 8 lowercase hex characters")
    if not isinstance(cursor, dict):
        raise contract.Problem("invalid_input", "cursor must be an object")
    clean_cursor: dict[str, int] = {}
    for field in ("inode", "size", "offset"):
        val = cursor.get(field)
        if isinstance(val, bool) or not isinstance(val, int) or val < 0 or val > (1 << 63) - 1:
            raise contract.Problem("invalid_input", f"cursor.{field} must be a nonnegative 64-bit integer")
        clean_cursor[field] = val
    if not isinstance(items, list):
        raise contract.Problem("invalid_input", "items must be a list")
    cursor_key = f"hook_events/{host}"
    started = util.iso()

    prepared: list[tuple[str, str, str, str, str | None, str | None, str, int]] = []
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("external_key"), str) or not item["external_key"].strip():
            raise contract.Problem("invalid_input", "each item must be an object with non-empty external_key")
        ext_key = item["external_key"]
        ext_rev = str(item.get("external_rev") or "")
        occ_iso, _ = _iso_ts(str(item.get("occurred") or ""))
        raw_obj = item.get("raw")
        if isinstance(raw_obj, dict):
            title = util.first_line(f"{raw_obj.get('kind', '')}/{raw_obj.get('cls', '')}: {raw_obj.get('detail', '')}", 300)
            raw_bytes = json.dumps(raw_obj, sort_keys=True, default=str).encode("utf-8")
        else:
            raw_str = str(raw_obj or "")
            title = util.first_line(raw_str, 300)
            raw_bytes = raw_str.encode("utf-8")
        raw_text, raw_blob, raw_sha = intake_store.prepare_raw(raw_bytes)
        prepared.append((ext_key, ext_rev, occ_iso, title, raw_text, raw_blob, raw_sha, len(raw_bytes)))

    with foundation.tx() as c:
        meta_row = c.execute("SELECT value FROM schema_meta WHERE key = ?", (intake_store.MINER_CUTOVER_META_KEY,)).fetchone()
        cutover = str(meta_row["value"]) if meta_row is not None and meta_row["value"] else ""
        _, cutover_ts = _iso_ts(cutover)
        _check_cursor_version(c, cursor_key, base_version, cutover)

        poll_id = source_store.begin_poll_row(c, "hook_events", started, actor=actor)
        inserted = 0
        for ext_key, ext_rev, occ_iso, title, raw_text, raw_blob, raw_sha, raw_len in prepared:
            if cutover_ts:
                _, item_ts = _iso_ts(occ_iso)
                if not item_ts or item_ts < cutover_ts:
                    continue
            intake_store.record_raw_blob(c, raw_blob, raw_len)
            _, created = intake_store.insert_item(
                c,
                source="hook_events",
                poll_id=poll_id,
                external_key=ext_key,
                external_rev=ext_rev,
                kind="hook_event",
                title=title,
                author="",
                origin_url=paths.EVENTS_FILE.name,
                trust="untrusted",
                quarantined=1,
                raw=raw_text,
                raw_blob=raw_blob,
                raw_sha256=raw_sha,
                status="new",
                shape="event",
                received=started,
                occurred=occ_iso or None,
            )
            if created:
                inserted += 1

        ended_ts = util.iso()
        new_version = _upsert_file_cursor(
            c,
            cursor_key,
            clean_cursor,
            started,
            ended_ts,
            f"{len(items)} read, {inserted} new",
        )
        source_store.upsert_cursor_ok(
            c,
            "hook_events",
            started,
            detail=f"{len(items)} read, {inserted} new",
            ended=ended_ts,
        )
        source_store.finish_poll_row(
            c,
            poll_id,
            ended=ended_ts,
            ok=True,
            read=len(items),
            new=inserted,
            refused=0,
        )
    return {
        "received": len(items),
        "inserted": inserted,
        "cursor": clean_cursor,
        "version": new_version,
    }


def ingest_local(
    *,
    actor: str = "serve",
    projects_dir: Path | None = None,
    events_file: Path | None = None,
    state_dir: Path | None = None,
    worktrees_dir: Path | None = None,
) -> dict[str, int]:
    """Run one serve-host ingest pass for local transcripts and hook events."""
    if not paths.DB_FILE.exists():
        return {"transcripts": 0, "events": 0}
    hid = host_id(state_dir)
    info = host_cursors(hid)
    mark = info["miner_cutover"]
    t_inserted = 0
    for batch in read_transcripts(
        hid,
        info["cursors"],
        mark,
        projects_dir=projects_dir,
        state_dir=state_dir,
        worktrees_dir=worktrees_dir,
    ):
        try:
            res = ingest_transcript_batch(
                hid,
                batch.rel_file,
                batch.cursor,
                batch.base_version,
                batch.items,
                actor=actor,
            )
            t_inserted += int(res.get("inserted") or 0)
        except contract.Problem as err:
            if err.code == "version_conflict":
                continue
            raise

    e_inserted = 0
    hook_key = f"hook_events/{hid}"
    with foundation.reader() as c:
        row = c.execute("SELECT value, version FROM cursors WHERE source = ?", (hook_key,)).fetchone()
    hook_cursors: dict[str, dict] = {}
    if row is not None:
        parsed_val, ver = _parse_cursor_entry({"value": row["value"], "version": row["version"]})
        if parsed_val is not None:
            hook_cursors[hook_key] = {"value": parsed_val, "version": ver}
    hbatch = read_events(hid, hook_cursors, mark, events_file=events_file)
    if hbatch is not None:
        try:
            res = ingest_hook_events(
                hid,
                hbatch.cursor,
                hbatch.base_version,
                hbatch.items,
                actor=actor,
            )
            e_inserted += int(res.get("inserted") or 0)
        except contract.Problem as err:
            if err.code != "version_conflict":
                raise
    return {"transcripts": t_inserted, "events": e_inserted}


def _http_post_transcript(base_url: str, token: str, body: dict, idem_key: str) -> dict:
    url = base_url.rstrip("/") + TRANSCRIPT_EVENTS_PATH
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Idempotency-Key": idem_key,
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = util.http_request(
        url,
        data=json.dumps(body, sort_keys=True, default=str).encode("utf-8"),
        headers=headers,
        method="POST",
        schemes=("http", "https"),
    )
    try:
        with util.urlopen_http(req, timeout=SHIP_TIMEOUT_SECONDS, schemes=("http", "https")) as resp:
            raw = resp.read()
            return json.loads(raw.decode("utf-8")) if raw else {}
    except urllib.error.HTTPError as err:
        raw = err.read() if hasattr(err, "read") else b""
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else {}
        except ValueError:
            parsed = {}
        code = str(parsed.get("code") or "upstream_failed")
        detail = str(parsed.get("detail") or parsed.get("error") or err.reason or f"HTTP {err.code}")
        extra = {k: v for k, v in parsed.items() if k in ("current",)}
        raise contract.Problem(code, detail, **extra) from err


def ship(
    *,
    host: str | None = None,
    projects_dir: Path | None = None,
    state_dir: Path | None = None,
    worktrees_dir: Path | None = None,
    post: Callable[[dict], dict] | None = None,
    server_url: str = "",
    token: str = "",
) -> dict[str, int]:
    """Ship grown local transcript files from this host to serve."""
    hid = host or host_id(state_dir)

    if post is None:
        resolved_url = server_url.strip()
        resolved_token = token.strip()
        if not resolved_url:
            from . import client

            where = client.configured_server()
            if where is None:
                return ingest_local(
                    projects_dir=projects_dir,
                    state_dir=state_dir,
                    worktrees_dir=worktrees_dir,
                )
            resolved_url = f"{where.scheme}://{where.host}:{where.port}"
            if not resolved_token:
                stored, _ = client.stored_credential(where)
                resolved_token = stored or ""

        def _send(payload: dict) -> dict:
            key_basis = f"ship:{hid}:{payload.get('file', '')}:{payload.get('base_version', 0)}:{len(payload.get('items', []))}:{secrets.token_hex(4)}"
            return _http_post_transcript(resolved_url, resolved_token, payload, key_basis)

        post = _send

    query_resp = post({"host": hid})
    data = query_resp.get("data") if isinstance(query_resp, dict) else {}
    if not isinstance(data, dict):
        data = {}
    cursors = data.get("cursors") if isinstance(data.get("cursors"), dict) else {}
    mark = str(data.get("miner_cutover") or "")

    batches = read_transcripts(
        hid,
        cursors,
        mark,
        projects_dir=projects_dir,
        state_dir=state_dir,
        worktrees_dir=worktrees_dir,
    )
    sent_files = 0
    inserted = 0
    for batch in batches:
        body = {
            "host": hid,
            "file": batch.rel_file,
            "cursor": batch.cursor,
            "base_version": batch.base_version,
            "items": batch.items,
        }
        res = post(body)
        sent_files += 1
        if isinstance(res, dict):
            inserted += int(res.get("inserted") or 0)
    return {"files": sent_files, "inserted": inserted}
