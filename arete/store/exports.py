"""Durable export records, relative path registry inspection, and move-fence helpers."""
from __future__ import annotations

import ast
import json
import re
import sqlite3
from pathlib import Path

from .. import util
from . import db as foundation
from . import events

TABLES = {"exports": "kept"}
PATHS: list[tuple[str, str, str]] = []
PATH_ROOTS = frozenset({"state", "config", "worktrees", "repo"})
EXPORT_ID = re.compile(r"^(?:EX-)?([1-9][0-9]{0,17})$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MAX_SQLITE_INT = (1 << 63) - 1
OPEN_OUTBOX_KINDS = ("push", "pr", "digest")
OPEN_OUTBOX_STATES = ("draft", "edited", "approved", "held", "failed")


def format_id(num: int) -> str:
    return f"EX-{num}"


def subject(num: int) -> str:
    return f"export:{num}"


def parse_id(value: str | int) -> int:
    if isinstance(value, bool):
        raise ValueError("invalid export id")
    if isinstance(value, int):
        if value <= 0 or value > _MAX_SQLITE_INT:
            raise ValueError("invalid export id")
        return value
    if not isinstance(value, str):
        raise ValueError("invalid export id")
    match = EXPORT_ID.fullmatch(value.strip())
    if not match:
        raise ValueError(f"invalid export id: {value!r}")
    return int(match.group(1))


def available(conn: sqlite3.Connection | None = None) -> bool:
    if conn is not None:
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'exports'"
        ).fetchone() is not None
    try:
        with foundation.reader() as c:
            return available(c)
    except (sqlite3.Error, foundation.NoDatabase, foundation.IncompatibleSchema):
        return False


def public(row: sqlite3.Row | dict | None) -> dict | None:
    if row is None:
        return None
    raw = dict(row)
    manifest_raw = raw.get("manifest")
    manifest = None
    if isinstance(manifest_raw, str) and manifest_raw:
        try:
            manifest = json.loads(manifest_raw)
        except ValueError:
            manifest = None
    elif isinstance(manifest_raw, dict):
        manifest = manifest_raw
    num = int(raw["id"])
    return {
        "id": format_id(num),
        "subject": subject(num),
        "state": str(raw["state"]),
        "format": int(raw["format"]),
        "label": str(raw.get("label") or ""),
        "runs_since": raw.get("runs_since"),
        "moved_to": raw.get("moved_to"),
        "created": str(raw["created"]),
        "created_by": str(raw["created_by"]),
        "finished": raw.get("finished"),
        "bytes": int(raw["bytes"]) if raw.get("bytes") is not None else None,
        "blob": raw.get("blob"),
        "manifest": manifest,
        "error": raw.get("error"),
        "version": int(raw["version"]),
    }


def _emit_event(conn: sqlite3.Connection, row: dict, kind: str) -> None:
    num = int(row["id"])
    events.emit(
        kind,
        subject(num),
        cls="durable",
        ver=int(row["version"]),
        data={
            "id": format_id(num),
            "state": row["state"],
            "label": row.get("label") or "",
            "moved_to": row.get("moved_to"),
            "blob": row.get("blob"),
            "bytes": row.get("bytes"),
            "error": row.get("error"),
            "version": int(row["version"]),
        },
        connection=conn,
    )


def get_raw(conn: sqlite3.Connection, num: int) -> dict | None:
    if not available(conn):
        return None
    row = conn.execute("SELECT * FROM exports WHERE id = ?", (num,)).fetchone()
    return dict(row) if row is not None else None


def get(export_id: str | int, *, connect=foundation.reader) -> dict | None:
    try:
        num = parse_id(export_id)
    except ValueError:
        return None
    with connect() as c:
        row = get_raw(c, num)
    return public(row)


def is_export_blob(sha256: str, *, connect=foundation.reader) -> bool:
    if not isinstance(sha256, str) or not sha256 or "\x00" in sha256:
        return False
    try:
        with connect() as c:
            if not available(c):
                return False
            return c.execute("SELECT 1 FROM exports WHERE blob = ? LIMIT 1", (sha256,)).fetchone() is not None
    except (sqlite3.Error, foundation.NoDatabase, foundation.IncompatibleSchema):
        return False


def export_blob_shas(conn: sqlite3.Connection) -> set[str]:
    if not available(conn):
        return set()
    return {
        str(row[0])
        for row in conn.execute("SELECT DISTINCT blob FROM exports WHERE blob IS NOT NULL AND blob != ''")
    }


def registered_paths(store_dir: Path | None = None) -> list[tuple[str, str, str]]:
    """Collect (table, column, root) entries from PATHS declarations across arete/store/*.py."""
    folder = Path(__file__).resolve().parent if store_dir is None else Path(store_dir)
    found: list[tuple[str, str, str]] = []
    for path in sorted(folder.glob("*.py")):
        if path.stem.startswith("_"):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in tree.body:
            target_is_paths = (
                isinstance(node, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "PATHS" for t in node.targets)
            ) or (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.target.id == "PATHS"
                and node.value is not None
            )
            if not target_is_paths:
                continue
            value_node = node.value
            if value_node is None:
                continue
            entries = ast.literal_eval(value_node)
            if not isinstance(entries, (list, tuple)):
                raise ValueError(f"{path.name}: PATHS must be a list or tuple of (table, column, root)")
            for item in entries:
                if (
                    not isinstance(item, (list, tuple))
                    or len(item) != 3
                    or not all(isinstance(part, str) and part for part in item)
                ):
                    raise ValueError(f"{path.name}: invalid PATHS entry {item!r}")
                table, column, root = item
                if not _IDENT_RE.fullmatch(table) or not _IDENT_RE.fullmatch(column):
                    raise ValueError(f"{path.name}: PATHS entry {item!r} must use valid SQL identifiers")
                if root not in PATH_ROOTS:
                    raise ValueError(f"{path.name}: PATHS root {root!r} must be one of {sorted(PATH_ROOTS)}")
                found.append((table, column, root))
    return found


def _row_label_column(conn: sqlite3.Connection, table: str) -> str:
    if not _IDENT_RE.fullmatch(table):
        raise ValueError(f"invalid table identifier: {table!r}")
    cols = {r[1] for r in conn.execute(f"PRAGMA table_info({foundation.quoted(table)})")}
    for candidate in ("id", "run_id", "name", "workspace", "ref"):
        if candidate in cols:
            return candidate
    return "rowid"


def non_relative_path_values(conn: sqlite3.Connection) -> list[str]:
    """Return descriptions like 'runs.log of <run id>' for any PATHS entry that is absolute or starts with ~."""
    bad: list[str] = []
    for table, column, _root in registered_paths():
        if not _IDENT_RE.fullmatch(table) or not _IDENT_RE.fullmatch(column):
            raise ValueError(f"invalid PATHS identifier: {table!r}.{column!r}")
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        if not exists:
            continue
        cols = {r[1] for r in conn.execute(f"PRAGMA table_info({foundation.quoted(table)})")}
        if column not in cols:
            continue
        id_col = _row_label_column(conn, table)
        q_table = foundation.quoted(table)
        q_col = foundation.quoted(column)
        q_id = "rowid" if id_col == "rowid" else foundation.quoted(id_col)
        rows = conn.execute(
            f"SELECT {q_id} AS ident, {q_col} AS val FROM {q_table} "  # noqa: S608
            f"WHERE {q_col} IS NOT NULL AND {q_col} != '' "
            f"AND (substr({q_col}, 1, 1) IN ('/', '~') OR instr({q_col}, '\\') > 0) "
            f"ORDER BY {q_id}",
        ).fetchall()
        for row in rows:
            val = str(row["val"])
            if val.startswith(("~", "/")) or Path(val).is_absolute():
                bad.append(f"{table}.{column} of {row['ident']}")
    return bad


def preflight_blockers(conn: sqlite3.Connection) -> list[str]:
    """Check all export.create preconditions inside an active write transaction."""
    blockers: list[str] = []
    meta = foundation.metadata(conn)
    if moved := meta.get("moved_to"):
        blockers.append(f"instance already moved to {moved}")
    if available(conn):
        for row in conn.execute(
            "SELECT id, state FROM exports WHERE state IN ('queued', 'running') ORDER BY id"
        ):
            blockers.append(f"{format_id(int(row['id']))} ({row['state']})")
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'runs'").fetchone():
        for row in conn.execute("SELECT id FROM runs WHERE status = 'running' ORDER BY id"):
            blockers.append(f"run {row['id']}")
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'leases'").fetchone():
        for row in conn.execute("SELECT id, run_id FROM leases WHERE released IS NULL ORDER BY id"):
            suffix = f" ({row['run_id']})" if row["run_id"] else ""
            blockers.append(f"lease L-{row['id']}{suffix}")
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'outbox'").fetchone():
        kind_marks = ",".join("?" for _ in OPEN_OUTBOX_KINDS)
        state_marks = ",".join("?" for _ in OPEN_OUTBOX_STATES)
        rows = conn.execute(
            f"SELECT id, kind, state FROM outbox "  # noqa: S608
            f"WHERE state = 'sending' OR (kind IN ({kind_marks}) AND state IN ({state_marks})) "
            "ORDER BY id",
            (*OPEN_OUTBOX_KINDS, *OPEN_OUTBOX_STATES),
        ).fetchall()
        for row in rows:
            blockers.append(f"ob-{row['id']} ({row['kind']}, {row['state']})")
    blockers.extend(non_relative_path_values(conn))
    return blockers


def create_row(
    conn: sqlite3.Connection,
    *,
    label: str = "",
    runs_since: str | None = None,
    moved_to: str | None = None,
    created_by: str,
) -> dict:
    now = util.iso()
    row = dict(conn.execute(
        "INSERT INTO exports (state, format, label, runs_since, moved_to, created, created_by, version) "
        "VALUES ('queued', 1, ?, ?, ?, ?, ?, 1) RETURNING *",
        (label, runs_since, moved_to, now, created_by),
    ).fetchone())
    export_id = format_id(int(row["id"]))
    conn.execute(
        "INSERT INTO schema_meta (key, value) VALUES ('moving', ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (export_id,),
    )
    _emit_event(conn, row, "export.created")
    return row


def mark_running(conn: sqlite3.Connection, num: int) -> dict | None:
    row = conn.execute(
        "UPDATE exports SET state = 'running', version = version + 1 "
        "WHERE id = ? AND state = 'queued' RETURNING *",
        (num,),
    ).fetchone()
    if row is None:
        return None
    data = dict(row)
    _emit_event(conn, data, "export.changed")
    return data


def mark_done(
    conn: sqlite3.Connection,
    num: int,
    *,
    blob: str,
    size: int,
    manifest: dict,
    moved_to: str | None = None,
) -> dict | None:
    now = util.iso()
    row = conn.execute(
        "UPDATE exports SET state = 'done', finished = ?, bytes = ?, blob = ?, manifest = ?, "
        "error = NULL, version = version + 1 "
        "WHERE id = ? AND state = 'running' RETURNING *",
        (now, size, blob, json.dumps(manifest, separators=(",", ":")), num),
    ).fetchone()
    if row is None:
        return None
    conn.execute("DELETE FROM schema_meta WHERE key = 'moving'")
    if moved_to:
        conn.execute(
            "INSERT INTO schema_meta (key, value) VALUES ('moved_to', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (moved_to,),
        )
    data = dict(row)
    _emit_event(conn, data, "export.changed")
    return data


def mark_failed(conn: sqlite3.Connection, num: int, error: str) -> dict | None:
    now = util.iso()
    row = conn.execute(
        "UPDATE exports SET state = 'failed', finished = ?, error = ?, version = version + 1 "
        "WHERE id = ? AND state IN ('queued', 'running') RETURNING *",
        (now, error, num),
    ).fetchone()
    if row is None:
        return None
    conn.execute("DELETE FROM schema_meta WHERE key = 'moving' AND value = ?", (format_id(num),))
    data = dict(row)
    _emit_event(conn, data, "export.changed")
    return data


def fail_incomplete_on_start() -> list[dict]:
    """Fail any queued/running export rows left behind by a crashed serve and clear moving."""
    try:
        with foundation.reader() as rc:
            if not available(rc):
                return []
            meta = foundation.metadata(rc)
            if meta.get("moved_to"):
                return []
            has_open = rc.execute(
                "SELECT 1 FROM exports WHERE state IN ('queued', 'running') LIMIT 1"
            ).fetchone() is not None
            if not has_open:
                return []
    except (sqlite3.Error, foundation.NoDatabase, foundation.IncompatibleSchema):
        return []

    failed: list[dict] = []
    now = util.iso()
    with foundation.export_write_scope(), foundation.tx() as c:
        if not available(c):
            return []
        rows = c.execute(
            "UPDATE exports SET state = 'failed', finished = ?, error = ?, version = version + 1 "
            "WHERE state IN ('queued', 'running') RETURNING *",
            (now, "serve stopped during the export"),
        ).fetchall()
        if rows:
            c.execute("DELETE FROM schema_meta WHERE key = 'moving'")
        for row in rows:
            data = dict(row)
            _emit_event(c, data, "export.changed")
            failed.append(public(data))
    return failed


def check_launch_fence(conn: sqlite3.Connection) -> None:
    """Raise control.Busy if moving or moved_to is set, or control.Draining if draining is set."""
    from .. import control

    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'").fetchone():
        return
    meta = dict(conn.execute("SELECT key, value FROM schema_meta WHERE key IN ('moving', 'moved_to', 'draining')"))
    if moved := meta.get("moved_to"):
        raise control.Busy("moved", message=f"this instance moved to {moved}")
    if moving := meta.get("moving"):
        raise control.Busy("export", message=f"export {moving} is in progress")
    if meta.get("draining"):
        raise control.Draining()


def require_not_fenced() -> None:
    """Read-only check for launch admission before creating rows or settling runs."""
    from .. import control

    moving, moved_to = foundation.read_move_fence()
    if moved_to:
        raise control.Busy("moved", message=f"this instance moved to {moved_to}")
    if moving:
        raise control.Busy("export", message=f"export {moving} is in progress")
    if foundation.read_draining():
        raise control.Draining()


def _drain_run_view(row: sqlite3.Row | dict) -> dict:
    d = dict(row)
    issue = d.get("issue_key") if "issue_key" in d else d.get("issue")
    return {
        "id": str(d["id"]),
        "kind": str(d.get("kind") or ""),
        "repo": d.get("repo"),
        "issue": str(issue) if issue is not None else None,
        "loop": d.get("loop"),
        "status": str(d.get("status") or ""),
        "summary": d.get("summary"),
    }


def drain_snapshot(conn: sqlite3.Connection | None = None) -> dict:
    """Return current draining state, running runs, sending outbox items, and drain-parked runs."""
    def _read(c: sqlite3.Connection) -> dict:
        meta = foundation.metadata(c)
        since = meta.get("draining") or None
        running: list[dict] = []
        parked: list[dict] = []
        sending: list[dict] = []
        if c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'runs'").fetchone():
            has_leases = c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'leases'").fetchone()
            running_sql = (
                "SELECT * FROM runs WHERE status = 'running' "
                "OR id IN (SELECT run_id FROM leases WHERE released IS NULL AND run_id IS NOT NULL) "
                "ORDER BY started, id"
                if has_leases
                else "SELECT * FROM runs WHERE status = 'running' ORDER BY started, id"
            )
            running = [_drain_run_view(r) for r in c.execute(running_sql)]
            if since:
                parked = [
                    _drain_run_view(r)
                    for r in c.execute(
                        "SELECT * FROM runs WHERE status = 'failed' "
                        "AND summary LIKE 'parked: the instance is draining%' "
                        "AND COALESCE(finished, started) >= ? ORDER BY finished, id",
                        (since,),
                    )
                ]
        if c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'outbox'").fetchone():
            sending = [
                {
                    "id": f"OB-{int(r['id'])}",
                    "kind": str(r["kind"] or ""),
                    "target": str(r["target"] or ""),
                    "object": str(r["object"] or ""),
                }
                for r in c.execute(
                    "SELECT id, kind, target, object FROM outbox WHERE state = 'sending' ORDER BY id"
                )
            ]
        return {
            "draining": bool(since),
            "since": since,
            "running": running,
            "sending": sending,
            "parked": parked,
        }

    if conn is not None:
        return _read(conn)
    with foundation.reader() as c:
        return _read(c)


def drain_start() -> tuple[dict, list[int]]:
    """Set schema_meta.draining and enqueue one pause(ref=drain) control per open pipeline lease."""
    from . import devices as device_store

    woken: list[int] = []
    now = util.iso()
    with foundation.tx(fenced=False) as c:
        meta = foundation.metadata(c)
        if not meta.get("draining"):
            c.execute(
                "INSERT INTO schema_meta (key, value) VALUES ('draining', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (now,),
            )
        has_leases = c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'leases'").fetchone()
        has_controls = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_controls'"
        ).fetchone()
        if has_leases and has_controls:
            open_rows = c.execute(
                "SELECT l.id AS lease_id, l.run_id "
                "FROM leases l JOIN runs r ON r.id = l.run_id "
                "WHERE l.released IS NULL AND r.kind = 'pipeline' AND r.status IN ('running', 'queued') "
                "ORDER BY l.id"
            ).fetchall()
            for row in open_rows:
                lid = int(row["lease_id"])
                rid = str(row["run_id"])
                exists = c.execute(
                    "SELECT 1 FROM run_controls "
                    "WHERE run_id = ? AND lease_id = ? AND kind = 'pause' "
                    "AND json_extract(payload, '$.ref') = 'drain' LIMIT 1",
                    (rid, lid),
                ).fetchone()
                if exists is None:
                    device_store.insert_run_control(c, rid, lid, "pause", {"ref": "drain"})
                    woken.append(lid)
        snap = drain_snapshot(c)
    return snap, woken


def drain_clear() -> dict:
    """Clear schema_meta.draining; parked runs stay parked."""
    with foundation.tx(fenced=False) as c:
        c.execute("DELETE FROM schema_meta WHERE key = 'draining'")
    return {"draining": False}
