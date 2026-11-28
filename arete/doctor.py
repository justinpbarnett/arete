from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from fnmatch import fnmatchcase

from . import backup, derived, install, paths, sync, util
from . import bands as _bands  # noqa: F401
from . import derived_stores as _derived_stores  # noqa: F401
from .store import approvals as approvals_store
from .store import chats as chats_store
from .store import db as foundation
from .store import insights as insights_store
from .store import loops as loops_store
from .store import runs as run_store

SAMPLE_LIMIT = 5
YOUNG_MINUTES = 10
CHAT_GRACE_SECONDS = 300
APPROVAL_HOURS = 1
BACKUP_MAX_HOURS = 3
UNFOLDERED_KINDS = ("session",)
UNRECORDED_FOLDERS = ()
UNRECORDED_PATTERNS = ("eva-*-prompts",)
ORPHAN_TABLES = ("steps", "evals", "feed", "verdicts")
NAMES = ("orphans", "foreign_keys", "folders", "stuck", "store", "backup", "payer", "vocabulary")
DERIVED_PREFIX = "derived:"
_VOCABULARY_CHECKS: tuple[tuple[str, str, str], ...] = (
    ("runs", "status", "runs_status"),
    ("runs", "kind", "runs_kind"),
    ("steps", "status", "steps_status"),
    ("verdicts", "kind", "verdicts_kind"),
    ("verdicts", "outcome", "verdicts_outcome"),
    ("config_drafts", "state", "config_drafts_state"),
)


@dataclass
class Result:
    name: str
    severity: str
    count: int
    ids: list[str] = field(default_factory=list)
    detail: str = ""
    derived_check: derived.CheckRecord | None = None

    @property
    def failing(self) -> bool:
        return self.severity == "fail" and self.count > 0


@dataclass
class Listing:
    folders: dict[str, float] | None = None
    error: Exception | None = None


def result(name: str, severity: str, ids: list[str], detail: str = "", count: int | None = None) -> Result:
    return Result(name, severity, len(ids) if count is None else count, ids[:SAMPLE_LIMIT], detail)


def status(r: Result) -> str:
    return "OK" if r.count == 0 else ("FAIL" if r.severity == "fail" else "INFO")


def summary(r: Result) -> str:
    text = f"{r.detail} [{', '.join(r.ids)}]" if r.ids else r.detail
    return " ".join(text.split())


def line(r: Result) -> str:
    return f"{status(r):<4} {r.name:<8} {r.count:>4}  {summary(r)}"


def older_than(stamp: str | None, cutoff: datetime) -> bool:
    if not stamp:
        return True
    try:
        return util.parse_iso(stamp) < cutoff
    except ValueError:
        return True


def list_folders() -> Listing:
    try:
        with os.scandir(paths.RUNS_DIR) as entries:
            return Listing({e.name: e.stat(follow_symlinks=False).st_mtime for e in entries
                            if e.is_dir(follow_symlinks=False)})
    except FileNotFoundError:
        return Listing({})
    except OSError as e:
        return Listing(error=e)


def check_payer(conn: sqlite3.Connection) -> Result:
    step_ids: list[str] = []
    if derived.table_exists(conn, "accounts") and derived.column_exists(conn, "steps", "account_id"):
        has_chat_payer = derived.column_exists(conn, "chats", "payer") and derived.column_exists(conn, "steps", "chat_id")
        has_run_payer = derived.column_exists(conn, "runs", "payer")
        if has_run_payer and has_chat_payer:
            rows = conn.execute(
                "SELECT s.id, s.account_id FROM steps s "
                "JOIN accounts a ON a.id = s.account_id "
                "LEFT JOIN runs r ON r.id = s.run_id "
                "LEFT JOIN chats ch ON ch.id = s.chat_id "
                "WHERE s.account_id IS NOT NULL AND a.usage = 'personal' "
                "  AND a.holder IS NOT COALESCE(r.payer, ch.payer) "
                "ORDER BY s.id"
            ).fetchall()
        elif has_run_payer:
            rows = conn.execute(
                "SELECT s.id, s.account_id FROM steps s "
                "JOIN accounts a ON a.id = s.account_id "
                "LEFT JOIN runs r ON r.id = s.run_id "
                "WHERE s.account_id IS NOT NULL AND a.usage = 'personal' "
                "  AND a.holder IS NOT r.payer "
                "ORDER BY s.id"
            ).fetchall()
        else:
            rows = []
        step_ids = [f"step#{row['id']}:{row['account_id']}" for row in rows]
    event_ids: list[str] = []
    if derived.table_exists(conn, "events_log"):
        ev_rows = conn.execute(
            "SELECT seq, actor FROM events_log "
            "WHERE class = 'durable' AND (actor = 'owner' OR instr(actor, '@') > 0) "
            "ORDER BY seq"
        ).fetchall()
        event_ids = [f"event#{row['seq']}:{row['actor']}" for row in ev_rows]
    parts: list[str] = []
    if step_ids:
        parts.append(f"{len(step_ids)} personal account {'step' if len(step_ids) == 1 else 'steps'} on wrong payer")
    if event_ids:
        parts.append(f"{len(event_ids)} durable {'event' if len(event_ids) == 1 else 'events'} with raw actor")
    ids = step_ids + event_ids
    detail = ", ".join(parts) if parts else "payers and durable actors are valid"
    return result("payer", "fail", ids, detail, len(ids))


def check_vocabulary(conn: sqlite3.Connection) -> Result:
    vocab = sync.stored_vocabularies()
    unknown: list[str] = []
    for table, column, key in _VOCABULARY_CHECKS:
        if not derived.column_exists(conn, table, column):
            continue
        allowed = vocab.get(key, frozenset())
        tbl_q = derived._ident(table)
        col_q = derived._ident(column)
        rows = conn.execute(
            f"SELECT DISTINCT {col_q} FROM {tbl_q} WHERE {col_q} IS NOT NULL ORDER BY 1"  # noqa: S608
        ).fetchall()
        for row in rows:
            val = str(row[0])
            if val not in allowed:
                unknown.append(f"{table}.{column}={val!r}")
    detail = (
        f"{len(unknown)} unknown stored {'word' if len(unknown) == 1 else 'words'}"
        if unknown
        else "stored words match vocabularies"
    )
    return result("vocabulary", "fail", unknown, detail, len(unknown))


def check_orphans(conn: sqlite3.Connection) -> Result:
    total, ids, per_table = 0, [], []
    for table in ORPHAN_TABLES:
        owner = run_store if table in ("steps", "feed") else insights_store
        n, rows = owner.orphan_rows(conn, table, SAMPLE_LIMIT if len(ids) < SAMPLE_LIMIT else 0)
        if n:
            per_table.append(f"{n} in {table}")
        total += n
        if len(ids) < SAMPLE_LIMIT:
            ids += [f"{table}#{r[0]}:{r[1]}" for r in rows]
    detail = ", ".join(per_table) + " with no runs row" if per_table else "every row names a run"
    return result("orphans", "fail", ids, detail, total)


def check_foreign_keys(conn: sqlite3.Connection) -> Result:
    rows = conn.execute("PRAGMA foreign_key_check").fetchall()
    if not rows:
        return Result("foreign_keys", "fail", 0, [], "foreign_key_check ok")
    ids = [f"{r[0]}#{r[1]}->{r[2]}" for r in rows]
    tables = sorted({str(r[0]) for r in rows})
    detail = f"{len(rows)} foreign key violation(s) in {', '.join(tables)}"
    return result("foreign_keys", "fail", ids, detail, len(rows))


def unrecorded(name: str) -> bool:
    return name in UNRECORDED_FOLDERS or any(fnmatchcase(name, p) for p in UNRECORDED_PATTERNS)


def check_folders(conn: sqlite3.Connection, listing: Listing, now: datetime) -> Result:
    if listing.error:
        raise listing.error
    cutoff = now - timedelta(minutes=YOUNG_MINUTES)
    rows = run_store.folder_rows(conn)
    known = {r["id"] for r in rows}
    stray = sorted(n for n, mtime in listing.folders.items()
                   if n not in known and not unrecorded(n) and mtime < cutoff.timestamp())
    reasons: dict[str, list[str]] = {}
    for r in rows:
        if r["files_purged"] or not older_than(r["started"], cutoff):
            continue
        if r["kind"] not in UNFOLDERED_KINDS and r["id"] not in listing.folders:
            reasons.setdefault(r["id"], []).append("no folder")
        if r["log"] and not paths.expand(r["log"]).exists():
            reasons.setdefault(r["id"], []).append("log missing")
    ids = stray + sorted(reasons)
    parts = []
    if stray:
        parts.append(f"{len(stray)} folders without a row")
    for why in ("no folder", "log missing"):
        n = sum(why in v for v in reasons.values())
        if n:
            parts.append(f"{n} rows with {why}")
    return result("folders", "fail", ids, ", ".join(parts) or "folders and rows agree")


def check_stuck(conn: sqlite3.Connection, now: datetime) -> Result:
    from . import chat

    chat_cutoff = util.iso(now - timedelta(seconds=chat.TIMEOUT_SECONDS + CHAT_GRACE_SECONDS))
    approval_cutoff = util.iso(now - timedelta(hours=APPROVAL_HOURS))
    chats = [f"chat#{r[0]}" for r in chats_store.stale_busy(conn, chat_cutoff)]
    queue = [f"queue#{r[0]}" for r in loops_store.settled_claims(conn)]
    approvals = [f"approval#{r[0]}" for r in approvals_store.stale_approved(conn, approval_cutoff)]
    parts = [f"{len(v)} {label}" for v, label in ((chats, "busy chats"), (queue, "queue claims on settled runs"),
                                                 (approvals, "approvals left approved")) if v]
    return result("stuck", "fail", chats + queue + approvals, ", ".join(parts) or "nothing is stuck")


def check_store(conn: sqlite3.Connection) -> Result:
    messages = foundation.quick_check(conn)
    if messages == ["ok"]:
        return Result("store", "fail", 0, [], "quick_check ok")
    return Result("store", "fail", len(messages) or 1, [], f"quick_check: {(messages or ['no answer'])[0]}")


def check_backup(now: datetime) -> Result:
    newest = backup.newest_snapshot()
    if newest is None:
        if install.serve_installed():
            return result("backup", "fail", [], "no snapshot of arete.db yet, though serve is installed", 1)
        return result("backup", "info", [], "no snapshot yet; serve is not installed", 1)
    hours = (now.timestamp() - newest.stat().st_mtime) / 3600
    recorded = backup.read_last().get("quick_check")
    if not isinstance(recorded, str) or not recorded:
        return result("backup", "fail", [newest.name], f"no recorded quick_check, {hours:.1f} hours old", 1)
    if recorded != "ok":
        return result("backup", "fail", [newest.name], f"recorded quick_check: {recorded}", 1)
    if hours > BACKUP_MAX_HOURS:
        return result("backup", "fail", [newest.name], f"newest snapshot is {hours:.1f} hours old", 1)
    return Result("backup", "fail", 0, [], f"{newest.name}, {hours:.1f} hours old, quick_check ok")


def check_derived(conn: sqlite3.Connection, store_name: str, *, required_by: Sequence[str] | None = None) -> Result:
    outcome = derived.check_store(conn, store_name, required_by=required_by)
    return Result(
        f"{DERIVED_PREFIX}{store_name}",
        "fail",
        outcome.diff_rows,
        list(outcome.sample_ids[:SAMPLE_LIMIT]),
        outcome.detail,
        derived_check=outcome.record,
    )


def failed(name: str, error: Exception) -> Result:
    return Result(name, "fail", 1, [], f"{type(error).__name__}: {error}")


def run(checks: Sequence[str] | None = None) -> list[Result]:
    now = util.now()
    listing = list_folders()
    out: list[Result] = []
    with ExitStack() as stack:
        conn, opened = None, None
        try:
            conn = stack.enter_context(foundation.reader())
        except Exception as e:
            conn, opened = None, e

        def guarded(name: str, check: Callable[[], Result]) -> None:
            try:
                if name != "backup" and conn is None:
                    raise opened
                out.append(check())
            except Exception as e:
                out.append(failed(name, e))

        builtin: dict[str, Callable[[], Result]] = {
            "orphans": lambda: check_orphans(conn),
            "foreign_keys": lambda: check_foreign_keys(conn),
            "folders": lambda: check_folders(conn, listing, now),
            "stuck": lambda: check_stuck(conn, now),
            "store": lambda: check_store(conn),
            "backup": lambda: check_backup(now),
            "payer": lambda: check_payer(conn),
            "vocabulary": lambda: check_vocabulary(conn),
        }

        if checks is None:
            for name in NAMES:
                guarded(name, builtin[name])
            if conn is not None:
                for target in derived.doctor_targets(conn):
                    guarded(
                        f"{DERIVED_PREFIX}{target.name}",
                        lambda t=target: check_derived(conn, t.name, required_by=t.required_by),
                    )
            else:
                for name in derived.required_doctor_names():
                    guarded(f"{DERIVED_PREFIX}{name}", lambda n=name: check_derived(conn, n))
        else:
            for name in checks:
                if name in builtin:
                    guarded(name, builtin[name])
                elif name.startswith(DERIVED_PREFIX) and len(name) > len(DERIVED_PREFIX):
                    store_name = name.removeprefix(DERIVED_PREFIX)
                    guarded(name, lambda s=store_name: check_derived(conn, s))
                else:
                    out.append(Result(name, "fail", 1, [], f"unknown doctor check {name!r}"))
    return out
