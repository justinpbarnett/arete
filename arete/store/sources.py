from __future__ import annotations

import math
from collections.abc import Callable
from contextlib import nullcontext
from datetime import timedelta

from .. import paths, util
from .db import db, reader, tx

TABLES = {
    "cursors": "kept",
    "source_owners": "kept",
    "source_polls": "until retention prunes",
    "passed_over": "until taken or dropped",
}

_UNSET = object()
_CURSOR_ADD_COLUMNS: tuple[tuple[str, str], ...] = (
    ("source_version", "TEXT"),
    ("scope_sha", "TEXT"),
    ("advanced", "TEXT"),
    ("error_streak", "INTEGER NOT NULL DEFAULT 0"),
    ("backoff_until", "TEXT"),
    ("version", "INTEGER NOT NULL DEFAULT 1"),
)
_PASSED_OVER_ADD_COLUMNS: tuple[tuple[str, str], ...] = (
    ("kind", "TEXT NOT NULL DEFAULT 'slot'"),
    ("name", "TEXT NOT NULL DEFAULT ''"),
    ("why", "TEXT NOT NULL DEFAULT ''"),
    ("title", "TEXT NOT NULL DEFAULT ''"),
    ("url", "TEXT NOT NULL DEFAULT ''"),
    ("blocker_kind", "TEXT NOT NULL DEFAULT ''"),
    ("answer_run", "TEXT NOT NULL DEFAULT ''"),
)


def apply_expand(conn) -> None:
    existing = {r["name"] for r in conn.execute("PRAGMA table_info(cursors)")}
    for col, col_type in _CURSOR_ADD_COLUMNS:
        if col not in existing:
            conn.execute(f"ALTER TABLE cursors ADD COLUMN {col} {col_type}")  # noqa: S608
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS source_polls (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT NOT NULL,
            started TEXT NOT NULL,
            ended TEXT NOT NULL,
            ok INTEGER NOT NULL,
            read INTEGER NOT NULL DEFAULT 0,
            new INTEGER NOT NULL DEFAULT 0,
            refused INTEGER,
            error TEXT,
            rate_remaining INTEGER,
            retry_after INTEGER,
            backoff_s INTEGER
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS source_polls_source ON source_polls (source, id)")


def apply_cutover_expand(conn) -> None:
    existing = {r["name"] for r in conn.execute("PRAGMA table_info(passed_over)")}
    for col, col_type in _PASSED_OVER_ADD_COLUMNS:
        if col not in existing:
            conn.execute(f"ALTER TABLE passed_over ADD COLUMN {col} {col_type}")  # noqa: S608


def apply_actor_expand(conn) -> None:
    if not has_durable_sources(conn):
        return
    existing = {r["name"] for r in conn.execute("PRAGMA table_info(source_polls)")}
    if "actor" not in existing:
        conn.execute("ALTER TABLE source_polls ADD COLUMN actor TEXT NOT NULL DEFAULT ''")


def _has_passed_over_kind(c) -> bool:
    return any(r["name"] == "kind" for r in c.execute("PRAGMA table_info(passed_over)"))


def _has_poll_actor(c) -> bool:
    return has_durable_sources(c) and any(r["name"] == "actor" for r in c.execute("PRAGMA table_info(source_polls)"))


def has_durable_sources(c) -> bool:
    return c.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'source_polls'"
    ).fetchone() is not None


def _int_or_none(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return math.ceil(value)
    if isinstance(value, str):
        try:
            parsed = float(value.strip())
        except ValueError:
            return None
        return math.ceil(parsed) if math.isfinite(parsed) else None
    return None


def _rate_values(rate: object) -> tuple[int | None, int | None]:
    if rate is None:
        return None, None
    if isinstance(rate, dict):
        return _int_or_none(rate.get("remaining")), _int_or_none(rate.get("retry_after"))
    return _int_or_none(getattr(rate, "remaining", None)), _int_or_none(getattr(rate, "retry_after", None))


def cursor(source: str, connect=reader) -> dict | None:
    with connect() as c:
        r = c.execute("SELECT * FROM cursors WHERE source = ?", (source,)).fetchone()
        return dict(r) if r else None


def set_cursor(source: str, value: str | None, ok: bool, detail: str = "", connect=db, started=None) -> None:
    now = util.iso()
    last_ok_insert = (started or now) if ok else None
    with connect() as c:
        if has_durable_sources(c):
            c.execute(
                "INSERT INTO cursors (source, value, polled, ok, detail, last_ok, version) "
                "VALUES (?, ?, ?, ?, ?, ?, 1) "
                "ON CONFLICT(source) DO UPDATE SET "
                "value = COALESCE(excluded.value, cursors.value), "
                "polled = excluded.polled, "
                "ok = excluded.ok, "
                "detail = excluded.detail, "
                "version = COALESCE(cursors.version, 1) + 1",
                (source, value, now, int(ok), detail[:500], last_ok_insert),
            )
        else:
            c.execute(
                "INSERT INTO cursors (source, value, polled, ok, detail, last_ok) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(source) DO UPDATE SET "
                "value = COALESCE(excluded.value, cursors.value), "
                "polled = excluded.polled, "
                "ok = excluded.ok, "
                "detail = excluded.detail",
                (source, value, now, int(ok), detail[:500], last_ok_insert),
            )


def cursors(connect=reader) -> list[dict]:
    with connect() as c:
        return [dict(r) for r in c.execute("SELECT * FROM cursors ORDER BY source")]


def _resolve_actor(actor: str | None) -> str:
    if actor is not None:
        return str(actor)
    from .. import principals

    return str(principals.current() or "")


def begin_poll_row(c, sid: str, started: str, *, actor: str | None = None) -> int:
    if _has_poll_actor(c):
        cur = c.execute(
            "INSERT INTO source_polls ("
            "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s, actor"
            ") VALUES (?, ?, ?, 1, 0, 0, 0, NULL, NULL, NULL, NULL, ?)",
            (sid, started, started, _resolve_actor(actor)),
        )
    else:
        cur = c.execute(
            "INSERT INTO source_polls ("
            "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s"
            ") VALUES (?, ?, ?, 1, 0, 0, 0, NULL, NULL, NULL, NULL)",
            (sid, started, started),
        )
    return int(cur.lastrowid)


def finish_poll_row(
    c,
    poll_id: int,
    *,
    ended: str,
    ok: bool,
    read: int,
    new: int,
    refused: int | None,
    error: str | None = None,
    rate: object = None,
    backoff_s: int | float | None = None,
) -> None:
    rate_remaining, retry_after = _rate_values(rate)
    backoff_int = _int_or_none(backoff_s)
    err_text = (error or "")[:500] if error is not None else None
    c.execute(
        "UPDATE source_polls SET ended = ?, ok = ?, read = ?, new = ?, refused = ?, "
        "error = ?, rate_remaining = ?, retry_after = ?, backoff_s = ? WHERE id = ?",
        (ended, int(ok), int(read), int(new), refused, err_text, rate_remaining, retry_after, backoff_int, poll_id),
    )


def record_poll_error(
    c,
    sid: str,
    started: str,
    error: str,
    *,
    rate: object = None,
    ended: str | None = None,
    actor: str | None = None,
) -> int:
    """Insert a failed source_polls row without mutating cursors or cursor version."""
    ended_ts = ended or util.iso()
    rate_remaining, retry_after = _rate_values(rate)
    err_text = (error or "poll failed")[:500]
    if _has_poll_actor(c):
        cur = c.execute(
            "INSERT INTO source_polls ("
            "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s, actor"
            ") VALUES (?, ?, ?, 0, 0, 0, NULL, ?, ?, ?, NULL, ?)",
            (sid, started, ended_ts, err_text, rate_remaining, retry_after, _resolve_actor(actor)),
        )
    else:
        cur = c.execute(
            "INSERT INTO source_polls ("
            "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s"
            ") VALUES (?, ?, ?, 0, 0, 0, NULL, ?, ?, ?, NULL)",
            (sid, started, ended_ts, err_text, rate_remaining, retry_after),
        )
    return int(cur.lastrowid)


def upsert_cursor_ok(
    c,
    src,
    started: str,
    *,
    value: object = _UNSET,
    advanced: bool = False,
    detail: str = "",
    ended: str | None = None,
) -> dict:
    sid = src.id if hasattr(src, "id") else str(src)
    src_version = getattr(src, "version", None)
    scope_sha = getattr(src, "scope_sha", None)
    ended_ts = ended or util.iso()
    keep_val = 1 if value is _UNSET else 0
    val_arg = None if value is _UNSET else value
    adv_ts = started if advanced else None
    detail_text = (detail or "ok")[:500]
    c.execute(
        "INSERT INTO cursors ("
        "source, value, polled, ok, detail, last_ok, "
        "source_version, scope_sha, advanced, error_streak, backoff_until, version"
        ") VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, 0, NULL, 1) "
        "ON CONFLICT(source) DO UPDATE SET "
        "value = CASE WHEN ? THEN cursors.value ELSE excluded.value END, "
        "polled = excluded.polled, "
        "ok = 1, "
        "detail = excluded.detail, "
        "last_ok = excluded.last_ok, "
        "source_version = excluded.source_version, "
        "scope_sha = excluded.scope_sha, "
        "advanced = COALESCE(excluded.advanced, cursors.advanced), "
        "error_streak = 0, "
        "backoff_until = NULL, "
        "version = COALESCE(cursors.version, 1) + 1",
        (sid, val_arg, ended_ts, detail_text, started, src_version, scope_sha, adv_ts, keep_val),
    )
    return dict(c.execute("SELECT * FROM cursors WHERE source = ?", (sid,)).fetchone())


def source_poll(
    c,
    src,
    started: str,
    ok: bool,
    read: int,
    new: int,
    error: str | None,
    rate: object,
    backoff_s: int | float | None,
    *,
    value: object = _UNSET,
    advanced: bool = False,
    detail: str = "",
    ended: str | None = None,
    actor: str | None = None,
) -> dict:
    sid = src.id if hasattr(src, "id") else str(src)
    src_version = getattr(src, "version", None)
    scope_sha = getattr(src, "scope_sha", None)
    ended_ts = ended or util.iso()
    rate_remaining, retry_after = _rate_values(rate)
    has_actor = _has_poll_actor(c)
    actor_val = _resolve_actor(actor) if has_actor else ""
    if ok:
        keep_val = 1 if value is _UNSET else 0
        val_arg = None if value is _UNSET else value
        adv_ts = started if advanced else None
        detail_text = (detail or "ok")[:500]
        c.execute(
            "INSERT INTO cursors ("
            "source, value, polled, ok, detail, last_ok, "
            "source_version, scope_sha, advanced, error_streak, backoff_until, version"
            ") VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, 0, NULL, 1) "
            "ON CONFLICT(source) DO UPDATE SET "
            "value = CASE WHEN ? THEN cursors.value ELSE excluded.value END, "
            "polled = excluded.polled, "
            "ok = 1, "
            "detail = excluded.detail, "
            "last_ok = excluded.last_ok, "
            "source_version = excluded.source_version, "
            "scope_sha = excluded.scope_sha, "
            "advanced = COALESCE(excluded.advanced, cursors.advanced), "
            "error_streak = 0, "
            "backoff_until = NULL, "
            "version = COALESCE(cursors.version, 1) + 1",
            (sid, val_arg, ended_ts, detail_text, started, src_version, scope_sha, adv_ts, keep_val),
        )
        if has_actor:
            c.execute(
                "INSERT INTO source_polls ("
                "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s, actor"
                ") VALUES (?, ?, ?, 1, ?, ?, NULL, NULL, ?, ?, NULL, ?)",
                (sid, started, ended_ts, int(read), int(new), rate_remaining, retry_after, actor_val),
            )
        else:
            c.execute(
                "INSERT INTO source_polls ("
                "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s"
                ") VALUES (?, ?, ?, 1, ?, ?, NULL, NULL, ?, ?, NULL)",
                (sid, started, ended_ts, int(read), int(new), rate_remaining, retry_after),
            )
    else:
        backoff_int = _int_or_none(backoff_s)
        backoff_until = (
            util.iso(util.parse_iso(ended_ts) + timedelta(seconds=backoff_int))
            if backoff_int is not None and backoff_int > 0
            else None
        )
        err_text = (error or detail or "poll failed")[:500]
        c.execute(
            "INSERT INTO cursors ("
            "source, value, polled, ok, detail, last_ok, "
            "source_version, scope_sha, advanced, error_streak, backoff_until, version"
            ") VALUES (?, NULL, ?, 0, ?, NULL, ?, NULL, NULL, 1, ?, 1) "
            "ON CONFLICT(source) DO UPDATE SET "
            "polled = excluded.polled, "
            "ok = 0, "
            "detail = excluded.detail, "
            "source_version = COALESCE(excluded.source_version, cursors.source_version), "
            "error_streak = COALESCE(cursors.error_streak, 0) + 1, "
            "backoff_until = excluded.backoff_until, "
            "version = COALESCE(cursors.version, 1) + 1",
            (sid, ended_ts, err_text, src_version, backoff_until),
        )
        if has_actor:
            c.execute(
                "INSERT INTO source_polls ("
                "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s, actor"
                ") VALUES (?, ?, ?, 0, ?, ?, NULL, ?, ?, ?, ?, ?)",
                (sid, started, ended_ts, int(read), int(new), err_text, rate_remaining, retry_after, backoff_int, actor_val),
            )
        else:
            c.execute(
                "INSERT INTO source_polls ("
                "source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s"
                ") VALUES (?, ?, ?, 0, ?, ?, NULL, ?, ?, ?, ?)",
                (sid, started, ended_ts, int(read), int(new), err_text, rate_remaining, retry_after, backoff_int),
            )
    row = c.execute("SELECT * FROM cursors WHERE source = ?", (sid,)).fetchone()
    return dict(row)


class SourceReading:
    """One pass reading a source (pipeline, triage, etc.), committing cursor + poll + event on close."""

    def __init__(
        self,
        src,
        *,
        dry_run: bool = False,
        cursor_value: str | None = None,
        actor: str | None = None,
    ) -> None:
        self.src = src
        self.sid = src.id if hasattr(src, "id") else str(src)
        self.dry_run = dry_run
        self.started = util.iso()
        self.read = 0
        self.new = 0
        self.error: str | None = None
        self.rate: object = None
        self.cursor_value: str | None = cursor_value
        self.detail: str = ""
        self.actor = actor
        self._closed = False
        self._on_commit: list[Callable] = []

    def note_read(self, count: int) -> None:
        if count > 0:
            self.read += int(count)

    def note_new(self, count: int) -> None:
        if count > 0:
            self.new += int(count)

    def note_rate(self, rate: object) -> None:
        if rate is not None:
            self.rate = rate

    def note_error(self, error: BaseException | str) -> None:
        if self.error is not None:
            return
        if isinstance(error, BaseException):
            self.error = f"{type(error).__name__}: {util.first_line(str(error), 300)}"
        else:
            self.error = util.first_line(str(error), 300)

    def set_cursor_value(self, value: str | None) -> None:
        self.cursor_value = value

    def on_commit(self, fn: Callable) -> None:
        self._on_commit.append(fn)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self.dry_run:
            return
        from .. import events, sources as sources_mod

        ended_ts = util.iso()
        with tx() as c:
            if not has_durable_sources(c):
                return
            if self.error is None:
                for fn in self._on_commit:
                    fn(c)
                val = self.cursor_value if self.cursor_value is not None else self.started
                detail = self.detail or f"{self.read} read"
                row = source_poll(
                    c,
                    self.src,
                    self.started,
                    True,
                    self.read,
                    self.new,
                    None,
                    self.rate,
                    None,
                    value=val,
                    advanced=True,
                    detail=detail,
                    ended=ended_ts,
                    actor=self.actor,
                )
                events.emit(
                    "source.polled",
                    f"source:{self.sid}",
                    cls="notice",
                    ver=row["version"],
                    data={
                        "source": self.sid,
                        "read": self.read,
                        "new": self.new,
                        "mode": "poll",
                    },
                    connection=c,
                )
            else:
                known = c.execute("SELECT error_streak FROM cursors WHERE source = ?", (self.sid,)).fetchone()
                next_streak = (int(known["error_streak"]) if known and known["error_streak"] is not None else 0) + 1
                defn = getattr(self.src, "definition", {})
                every_s = sources_mod.every(defn) if isinstance(defn, dict) else sources_mod.DEFAULT_EVERY
                _, retry_after = _rate_values(self.rate)
                backoff_s = sources_mod.compute_backoff(every_s, next_streak, retry_after)
                row = source_poll(
                    c,
                    self.src,
                    self.started,
                    False,
                    self.read,
                    self.new,
                    self.error,
                    self.rate,
                    backoff_s,
                    ended=ended_ts,
                    actor=self.actor,
                )
                events.emit(
                    "source.failed",
                    f"source:{self.sid}",
                    cls="notice",
                    ver=row["version"],
                    data={
                        "source": self.sid,
                        "error": self.error,
                        "error_streak": int(row["error_streak"] or 0),
                        "backoff_s": backoff_s,
                        "backoff_until": row["backoff_until"],
                    },
                    connection=c,
                )

    def __enter__(self) -> SourceReading:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_val is not None:
            self.note_error(exc_val)
        self.close()


def reading(
    src,
    *,
    dry_run: bool = False,
    cursor_value: str | None = None,
    actor: str | None = None,
) -> SourceReading:
    return SourceReading(src, dry_run=dry_run, cursor_value=cursor_value, actor=actor)


def recent_polls(c, source: str, limit: int = 20) -> list[dict]:
    if not has_durable_sources(c):
        return []
    rows = c.execute(
        "SELECT id, source, started, ended, ok, read, new, refused, error, rate_remaining, retry_after, backoff_s "
        "FROM source_polls WHERE source = ? ORDER BY id DESC LIMIT ?",
        (source, int(limit)),
    ).fetchall()
    return [
        {
            "id": int(r["id"]),
            "source": r["source"],
            "started": r["started"],
            "ended": r["ended"],
            "ok": bool(r["ok"]),
            "read": int(r["read"]),
            "new": int(r["new"]),
            "refused": int(r["refused"]) if r["refused"] is not None else None,
            "error": r["error"],
            "rate_remaining": int(r["rate_remaining"]) if r["rate_remaining"] is not None else None,
            "retry_after": int(r["retry_after"]) if r["retry_after"] is not None else None,
            "backoff_s": int(r["backoff_s"]) if r["backoff_s"] is not None else None,
        }
        for r in rows
    ]


def latest_rate_limit(c, source: str) -> dict | None:
    if not has_durable_sources(c):
        return None
    row = c.execute(
        "SELECT rate_remaining, retry_after, ended, started FROM source_polls "
        "WHERE source = ? AND (rate_remaining IS NOT NULL OR retry_after IS NOT NULL) "
        "ORDER BY id DESC LIMIT 1",
        (source,),
    ).fetchone()
    if row is None:
        return None
    return {
        "remaining": int(row["rate_remaining"]) if row["rate_remaining"] is not None else None,
        "retry_after": int(row["retry_after"]) if row["retry_after"] is not None else None,
        "at": row["ended"] or row["started"],
    }


def poll_counts_since(c, source: str, since: str) -> dict[str, int]:
    if not has_durable_sources(c):
        return {"polls": 0, "read": 0, "new": 0}
    row = c.execute(
        "SELECT COUNT(*) AS polls, COALESCE(SUM(read), 0) AS read, COALESCE(SUM(new), 0) AS new "
        "FROM source_polls WHERE source = ? AND started >= ?",
        (source, since),
    ).fetchone()
    if row is None:
        return {"polls": 0, "read": 0, "new": 0}
    return {"polls": int(row["polls"]), "read": int(row["read"]), "new": int(row["new"])}


def prune(c, *, polls_days: float, unused_days: float, active_ids: set[str] | None = None) -> int:
    if not has_durable_sources(c):
        return 0
    now = util.now()
    polls_since = util.iso(now - timedelta(days=polls_days))
    unused_since = util.iso(now - timedelta(days=unused_days))
    removed = c.execute("DELETE FROM source_polls WHERE started < ?", (polls_since,)).rowcount
    if active_ids is None:
        from .. import config, loops, sources

        cfg, problem = config.load_or_problem()
        if problem:
            return removed
        active_ids = {s.id for s in sources.load_all(cfg, loops.load_all(cfg))}
    rows = c.execute("SELECT source, polled FROM cursors WHERE polled IS NOT NULL AND polled < ?", (unused_since,)).fetchall()
    for row in rows:
        sid = str(row["source"])
        if sid.startswith(("oncall:", "claude_transcripts/", "hook_events/")) or sid in active_ids:
            continue
        from . import intake as intake_store

        removed += c.execute("DELETE FROM source_polls WHERE source = ?", (sid,)).rowcount
        removed += intake_store.prune_unused_source(c, sid)
        removed += c.execute("DELETE FROM source_owners WHERE source = ?", (sid,)).rowcount
        removed += c.execute("DELETE FROM cursors WHERE source = ?", (sid,)).rowcount
    return removed


def pass_over(repo: str, issue: str) -> None:
    from .. import principals
    from . import tasks as task_store

    now = util.iso()
    with db() as c:
        has_kind = _has_passed_over_kind(c)
        if task_store.has_identity_expand(c):
            task_num: int | None = None
            try:
                task_num, _ = task_store.TaskStore.task_for_ticket(c, repo, str(issue), principals.current())
            except LookupError:
                task_num = task_store.TaskStore.find_task_num(c, repo, str(issue))
            if has_kind:
                c.execute(
                    "INSERT INTO passed_over (repo, issue, since, task_id, kind, name, why, title, url, blocker_kind, answer_run) "
                    "VALUES (?, ?, ?, ?, 'slot', '', '', '', '', '', '') "
                    "ON CONFLICT(repo, issue) DO UPDATE SET "
                    "kind = 'slot', "
                    "since = CASE WHEN passed_over.kind = 'slot' THEN passed_over.since ELSE excluded.since END, "
                    "task_id = COALESCE(passed_over.task_id, excluded.task_id), "
                    "name = '', why = '', title = '', url = '', blocker_kind = '', answer_run = ''",
                    (repo, str(issue), now, task_num),
                )
            else:
                c.execute(
                    "INSERT OR IGNORE INTO passed_over (repo, issue, since, task_id) VALUES (?,?,?,?)",
                    (repo, str(issue), now, task_num),
                )
                if task_num is not None:
                    c.execute(
                        "UPDATE passed_over SET task_id = ? WHERE repo = ? AND issue = ? AND task_id IS NULL",
                        (task_num, repo, str(issue)),
                    )
        elif has_kind:
            c.execute(
                "INSERT INTO passed_over (repo, issue, since, kind, name, why, title, url, blocker_kind, answer_run) "
                "VALUES (?, ?, ?, 'slot', '', '', '', '', '', '') "
                "ON CONFLICT(repo, issue) DO UPDATE SET "
                "kind = 'slot', "
                "since = CASE WHEN passed_over.kind = 'slot' THEN passed_over.since ELSE excluded.since END, "
                "name = '', why = '', title = '', url = '', blocker_kind = '', answer_run = ''",
                (repo, str(issue), now),
            )
        else:
            c.execute("INSERT OR IGNORE INTO passed_over (repo, issue, since) VALUES (?,?,?)",
                      (repo, str(issue), now))


def tickets_passed_over(connect=reader) -> list[dict]:
    with connect() as c:
        if _has_passed_over_kind(c):
            return [dict(r) for r in c.execute("SELECT * FROM passed_over WHERE kind = 'slot' ORDER BY since")]
        return [dict(r) for r in c.execute("SELECT * FROM passed_over ORDER BY since")]


def take_passed_over(repo: str, issue: str) -> str:
    with db() as c:
        if _has_passed_over_kind(c):
            r = c.execute(
                "SELECT since FROM passed_over WHERE repo = ? AND issue = ? AND kind = 'slot'",
                (repo, str(issue)),
            ).fetchone()
            c.execute(
                "DELETE FROM passed_over WHERE repo = ? AND issue = ? AND kind = 'slot'",
                (repo, str(issue)),
            )
        else:
            r = c.execute("SELECT since FROM passed_over WHERE repo = ? AND issue = ?", (repo, str(issue))).fetchone()
            c.execute("DELETE FROM passed_over WHERE repo = ? AND issue = ?", (repo, str(issue)))
    return r["since"] if r else ""


def drop_passed_over(repo: str, keep: str = "") -> None:
    with db() as c:
        if _has_passed_over_kind(c):
            c.execute(
                "DELETE FROM passed_over WHERE repo = ? AND issue != ? AND kind = 'slot'",
                (repo, str(keep)),
            )
        else:
            c.execute("DELETE FROM passed_over WHERE repo = ? AND issue != ?", (repo, str(keep)))


def blocked_tickets(connect=reader) -> dict[str, dict]:
    with connect() as c:
        if not _has_passed_over_kind(c):
            return {}
        rows = c.execute(
            "SELECT repo, issue, since, name, why, title, url, blocker_kind, answer_run "
            "FROM passed_over WHERE kind = 'blocked' ORDER BY name, repo, issue"
        ).fetchall()
    out: dict[str, dict] = {}
    for r in rows:
        name = str(r["name"] or r["issue"] or "")
        if not name:
            continue
        entry: dict[str, object] = {
            "why": str(r["why"] or ""),
            "title": str(r["title"] or ""),
            "url": str(r["url"] or ""),
            "repo": str(r["repo"] or ""),
            "id": str(r["issue"] or ""),
            "since": str(r["since"] or ""),
            "blocker_kind": str(r["blocker_kind"] or ""),
        }
        if r["answer_run"]:
            entry["answer_run"] = str(r["answer_run"])
        out[name] = entry
    return out


def replace_blocked_tickets(entries: dict[str, dict], *, c=None) -> None:
    from . import tasks as task_store

    def _write(conn) -> None:
        if not _has_passed_over_kind(conn):
            return
        conn.execute("DELETE FROM passed_over WHERE kind = 'blocked'")
        has_task = task_store.has_identity_expand(conn)
        now = util.iso()
        for name, entry in entries.items():
            if not isinstance(entry, dict):
                continue
            repo = str(entry.get("repo") or "")
            issue = str(entry.get("id") or name) if repo else str(name)
            since = str(entry.get("since") or now)
            why = str(entry.get("why") or "")
            title = str(entry.get("title") or "")
            url = str(entry.get("url") or "")
            blocker_kind = str(entry.get("blocker_kind") or "")
            answer_run = str(entry.get("answer_run") or "")
            task_num: int | None = None
            if has_task and repo:
                task_num = task_store.TaskStore.find_task_num(conn, repo, issue)
            if has_task:
                conn.execute(
                    "INSERT INTO passed_over "
                    "(repo, issue, since, task_id, kind, name, why, title, url, blocker_kind, answer_run) "
                    "VALUES (?, ?, ?, ?, 'blocked', ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(repo, issue) DO UPDATE SET "
                    "kind = 'blocked', since = excluded.since, task_id = COALESCE(excluded.task_id, passed_over.task_id), "
                    "name = excluded.name, why = excluded.why, title = excluded.title, url = excluded.url, "
                    "blocker_kind = excluded.blocker_kind, answer_run = excluded.answer_run",
                    (repo, issue, since, task_num, str(name), why, title, url, blocker_kind, answer_run),
                )
            else:
                conn.execute(
                    "INSERT INTO passed_over "
                    "(repo, issue, since, kind, name, why, title, url, blocker_kind, answer_run) "
                    "VALUES (?, ?, ?, 'blocked', ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(repo, issue) DO UPDATE SET "
                    "kind = 'blocked', since = excluded.since, name = excluded.name, why = excluded.why, "
                    "title = excluded.title, url = excluded.url, blocker_kind = excluded.blocker_kind, "
                    "answer_run = excluded.answer_run",
                    (repo, issue, since, str(name), why, title, url, blocker_kind, answer_run),
                )

    if c is not None:
        _write(c)
        return
    with tx() as conn:
        _write(conn)


def import_legacy_side_files(conn) -> None:
    """Import loops.json, skipped.json, pr_seen.json, and triage.json into SQLite inside an active tx."""
    from .. import config, gh
    from .. import sources as sources_mod
    from . import loops as loop_store
    from . import tasks as task_store
    from . import triage as triage_store

    # 1. loops.json -> loop_state mark columns
    loops_path = paths.legacy_state_file("loops.json")
    raw_loops = util.read_json(loops_path, {}) if loops_path.is_file() else {}
    if isinstance(raw_loops, dict):
        loop_store.apply_marks_expand(conn)
        for loop_name, entry in raw_loops.items():
            if not isinstance(loop_name, str) or not isinstance(entry, dict):
                continue
            ts = str(entry.get("ts") or "")
            if not ts:
                continue
            existing = conn.execute("SELECT mark_at FROM loop_state WHERE loop = ?", (loop_name,)).fetchone()
            if existing is not None and existing["mark_at"] and str(existing["mark_at"]) >= ts:
                continue
            loop_store.mark_loop(
                loop_name,
                bool(entry.get("ok", True)),
                str(entry.get("detail") or ""),
                at=ts,
                c=conn,
            )

    # 2. skipped.json -> passed_over (kind = 'blocked'), preserving blocker_kind when present without inferring
    skipped_path = paths.legacy_state_file("skipped.json")
    raw_skipped = util.read_json(skipped_path, {}) if skipped_path.is_file() else {}
    if isinstance(raw_skipped, dict) and _has_passed_over_kind(conn):
        has_task = task_store.has_identity_expand(conn)
        now = util.iso()
        for name, entry in raw_skipped.items():
            if not isinstance(name, str) or not isinstance(entry, dict):
                continue
            repo = str(entry.get("repo") or "")
            issue = str(entry.get("id") or name) if repo else name
            since = str(entry.get("since") or now)
            why = str(entry.get("why") or "")
            title = str(entry.get("title") or "")
            url = str(entry.get("url") or "")
            blocker_kind = str(entry.get("blocker_kind") or "")
            answer_run = str(entry.get("answer_run") or "")
            task_num = task_store.TaskStore.find_task_num(conn, repo, issue) if (has_task and repo) else None
            if has_task:
                conn.execute(
                    "INSERT INTO passed_over "
                    "(repo, issue, since, task_id, kind, name, why, title, url, blocker_kind, answer_run) "
                    "VALUES (?, ?, ?, ?, 'blocked', ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(repo, issue) DO NOTHING",
                    (repo, issue, since, task_num, name, why, title, url, blocker_kind, answer_run),
                )
            else:
                conn.execute(
                    "INSERT INTO passed_over "
                    "(repo, issue, since, kind, name, why, title, url, blocker_kind, answer_run) "
                    "VALUES (?, ?, ?, 'blocked', ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(repo, issue) DO NOTHING",
                    (repo, issue, since, name, why, title, url, blocker_kind, answer_run),
                )

    # 3. pr_seen.json -> pr-comments-<repo> cursor set to oldest non-empty stamp among repo's PRs
    pr_seen_path = paths.legacy_state_file("pr_seen.json")
    raw_pr_seen = util.read_json(pr_seen_path, {}) if pr_seen_path.is_file() else {}
    if isinstance(raw_pr_seen, dict) and raw_pr_seen:
        cfg, problem = config.load_or_problem()
        by_github: dict[str, str] = {}
        if not problem:
            for r in cfg.repos:
                if r.github:
                    by_github[r.github.casefold()] = r.name
        stamps_by_source: dict[str, list[str]] = {}
        for pr_url, stamp in raw_pr_seen.items():
            if not isinstance(pr_url, str) or not isinstance(stamp, str) or not stamp.strip():
                continue
            repo_name = by_github.get(gh.pr_repo(pr_url).casefold(), "")
            if not repo_name:
                run_row = conn.execute(
                    "SELECT repo FROM runs WHERE pr_url IS NOT NULL AND pr_url LIKE ? AND repo IS NOT NULL LIMIT 1",
                    (f"%{pr_url}%",),
                ).fetchone()
                if run_row and run_row["repo"]:
                    repo_name = str(run_row["repo"])
            if not repo_name:
                continue
            sid = sources_mod.pr_comments_source_id(repo_name)
            stamps_by_source.setdefault(sid, []).append(stamp.strip())
        now = util.iso()
        durable = has_durable_sources(conn)
        for sid, stamps in stamps_by_source.items():
            oldest = min(stamps)
            existing = conn.execute("SELECT value FROM cursors WHERE source = ?", (sid,)).fetchone()
            if existing is not None and existing["value"]:
                continue
            if durable:
                conn.execute(
                    "INSERT INTO cursors (source, value, polled, ok, detail, last_ok, version) "
                    "VALUES (?, ?, ?, 1, 'imported from pr_seen.json', ?, 1) "
                    "ON CONFLICT(source) DO UPDATE SET "
                    "value = CASE WHEN COALESCE(cursors.value, '') = '' THEN excluded.value ELSE cursors.value END",
                    (sid, oldest, now, now),
                )
            else:
                conn.execute(
                    "INSERT INTO cursors (source, value, polled, ok, detail, last_ok) "
                    "VALUES (?, ?, ?, 1, 'imported from pr_seen.json', ?) "
                    "ON CONFLICT(source) DO UPDATE SET "
                    "value = CASE WHEN COALESCE(cursors.value, '') = '' THEN excluded.value ELSE cursors.value END",
                    (sid, oldest, now, now),
                )

    # 4. triage.json -> schema_meta['triage.board']
    triage_path = paths.legacy_state_file("triage.json")
    raw_triage = util.read_json(triage_path, {}) if triage_path.is_file() else {}
    if isinstance(raw_triage, dict) and raw_triage:
        current_meta = triage_store.board_meta(connect=lambda: nullcontext(conn))
        cur_refreshed = str(current_meta.get("refreshed") or "")
        new_refreshed = str(raw_triage.get("refreshed") or "")
        if not current_meta or (new_refreshed and new_refreshed > cur_refreshed):
            triage_store.set_board_meta(raw_triage, c=conn)


def write_scan_cursor(c, source: str, value: str | None, ok: bool, detail: str) -> None:
    now = util.iso()
    if has_durable_sources(c):
        c.execute(
            "INSERT INTO cursors (source, value, polled, ok, detail, version) "
            "VALUES (?, ?, ?, ?, ?, 1) "
            "ON CONFLICT(source) DO UPDATE SET "
            "value = excluded.value, "
            "polled = excluded.polled, "
            "ok = excluded.ok, "
            "detail = excluded.detail, "
            "version = COALESCE(cursors.version, 1) + 1",
            (source, value, now, int(ok), detail[:500]),
        )
    else:
        c.execute(
            "INSERT INTO cursors (source, value, polled, ok, detail) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(source) DO UPDATE SET "
            "value = excluded.value, "
            "polled = excluded.polled, "
            "ok = excluded.ok, "
            "detail = excluded.detail",
            (source, value, now, int(ok), detail[:500]),
        )
