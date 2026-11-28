from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence

from . import configrepo, derived, paths, pi, record, sync, util
from .store import config as config_store
from .store import events as events_store

RUNS_COST_CODE_VERSION = 1
RUNS_TOKENS_IN_CODE_VERSION = 1
RUNS_TOKENS_OUT_CODE_VERSION = 1
CHATS_SPENT_CODE_VERSION = 1
TURN_INDEX_CODE_VERSION = 1
CONFIG_INDEX_CODE_VERSION = 1
REFS_SYNC_CODE_VERSION = 1
SECRET_USES_CODE_VERSION = 1

CORE_PROVIDERS: tuple[str, ...] = (
    "chats.spent_nusd",
    "config_index",
    "refs.sync",
    "runs.cost_nusd",
    "runs.tokens_in",
    "runs.tokens_out",
    "turn_index",
)
CHART_PROVIDERS: tuple[str, ...] = (
    "runs.cost_nusd",
    "runs.tokens_in",
    "runs.tokens_out",
)

_TURN_INDEX_BASE_COLS: tuple[str, ...] = (
    "step_id",
    "n",
    "run_id",
    "at",
    "status",
    "tool",
    "excerpt",
    "seconds",
    "tokens_in",
    "cache_read",
    "tokens_out",
    "cost_nusd",
    "file",
    "member_offset",
    "member_len",
)
_TURN_INDEX_EXPAND_COLS: tuple[str, ...] = (
    "step_id",
    "n",
    "run_id",
    "at",
    "status",
    "tool",
    "excerpt",
    "seconds",
    "tokens_in",
    "cache_read",
    "tokens_out",
    "cost_nusd",
    "paid_nusd",
    "auth_mode",
    "price_version",
    "cache_write",
    "billing_context",
    "file",
    "member_offset",
    "member_len",
)
_STATIC_SECRET_USES: tuple[tuple[str, str, str], ...] = (
    ("global", "GITHUB_APP_PRIVATE_KEY", "code:gh"),
    ("global", "JIRA_API_TOKEN", "code:jira"),
    *(("global", key, f"code:pi:{provider}") for provider, key in sorted(pi.KEY_NAMES.items())),
)


def _events_head(conn: sqlite3.Connection) -> str:
    if not derived.table_exists(conn, "events_log"):
        return "0.0"
    return str(events_store.metadata(conn).get("head") or "0.0")


def _mark(conn: sqlite3.Connection, fingerprint: str) -> str:
    return f"{fingerprint}:{_events_head(conn)}"


def _coalesced_int_diff(
    conn: sqlite3.Connection,
    *,
    live_table: str,
    temp_table: str,
    key_col: str,
    value_col: str,
    source_mark: str,
    sample_limit: int = 5,
) -> derived.DiffReport:
    live_q = derived._ident(live_table)
    temp_q = derived._ident(temp_table)
    key_q = derived._ident(key_col)
    val_q = derived._ident(value_col)
    base_sql = (
        f"SELECT {key_q} FROM ("  # noqa: S608
        f"  SELECT {key_q}, COALESCE({val_q}, 0) AS {val_q} FROM main.{live_q}"
        f"  EXCEPT"
        f"  SELECT {key_q}, {val_q} FROM temp.{temp_q}"
        f") UNION "
        f"SELECT {key_q} FROM ("
        f"  SELECT {key_q}, {val_q} FROM temp.{temp_q}"
        f"  EXCEPT"
        f"  SELECT {key_q}, COALESCE({val_q}, 0) AS {val_q} FROM main.{live_q}"
        f")"
    )
    count = int(conn.execute(f"SELECT COUNT(*) FROM ({base_sql})").fetchone()[0])  # noqa: S608
    if count == 0:
        return derived.DiffReport(diff_rows=0, sample_ids=(), detail="matches source", source_mark=source_mark)
    rows = conn.execute(
        f"SELECT {key_q} FROM ({base_sql}) ORDER BY {key_q} LIMIT ?",  # noqa: S608
        (sample_limit,),
    ).fetchall()
    samples = tuple(str(row[0]) for row in rows)
    return derived.DiffReport(
        diff_rows=count,
        sample_ids=samples,
        detail=f"{count} diff {'row' if count == 1 else 'rows'}",
        source_mark=source_mark,
    )


def _timeline_unmatched_paid_marks(conn: sqlite3.Connection) -> list[str]:
    purged = record.purged_turn_runs(conn)
    run_ids = [str(r[0]) for r in conn.execute("SELECT id FROM runs ORDER BY id") if str(r[0]) not in purged]
    if not run_ids:
        return []
    has_node = derived.column_exists(conn, "steps", "node")
    step_pairs: set[tuple[str, str]] = set()
    if has_node:
        for row in conn.execute("SELECT run_id, step, node FROM steps"):
            rid = str(row[0] or "")
            if row[1]:
                step_pairs.add((rid, str(row[1])))
            if row[2]:
                step_pairs.add((rid, str(row[2])))
    else:
        for row in conn.execute("SELECT run_id, step FROM steps"):
            rid = str(row[0] or "")
            if row[1]:
                step_pairs.add((rid, str(row[1])))
    missing: list[str] = []
    for rid in run_ids:
        tl = paths.record_dir(rid) / record.TIMELINE
        if not tl.is_file():
            continue
        for entry in record.lines(tl):
            if entry.get("kind") != "agent":
                continue
            paid = entry.get("paid_nusd") if entry.get("paid_nusd") is not None else entry.get("paid_usd")
            if not (isinstance(paid, (int, float)) and not isinstance(paid, bool) and paid > 0):
                continue
            step_name = str(entry.get("step") or "")
            if (rid, step_name) not in step_pairs:
                missing.append(f"{rid}:{step_name or 'agent'}:timeline")
    return missing


def _timeline_stat_signature(conn: sqlite3.Connection) -> list[tuple[str, int, int]]:
    purged = record.purged_turn_runs(conn)
    sig: list[tuple[str, int, int]] = []
    for row in conn.execute("SELECT id FROM runs ORDER BY id"):
        rid = str(row[0])
        if rid in purged:
            continue
        tl = paths.record_dir(rid) / record.TIMELINE
        try:
            st = tl.stat()
        except OSError:
            continue
        sig.append((rid, st.st_size, st.st_mtime_ns))
    return sig


def _runs_cost_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    run_ids = [r[0] for r in conn.execute("SELECT id FROM runs ORDER BY id")]
    step_rows = [tuple(r) for r in conn.execute("SELECT id, run_id, COALESCE(cost_nusd, 0) FROM steps ORDER BY id")]
    tl_sig = _timeline_stat_signature(conn)
    digest = util.digest(json.dumps({"runs": run_ids, "steps": step_rows, "tl": tl_sig}, separators=(",", ":")))
    return _mark(conn, digest)


def _runs_cost_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _runs_cost_source_mark(conn, name)
    conn.execute("CREATE TEMP TABLE temp_runs_cost_nusd (id TEXT PRIMARY KEY, cost_nusd INTEGER NOT NULL) STRICT")
    conn.execute(
        "INSERT INTO temp.temp_runs_cost_nusd (id, cost_nusd) "
        "SELECT r.id, COALESCE(SUM(COALESCE(s.cost_nusd, 0)), 0) "
        "FROM main.runs r LEFT JOIN main.steps s ON s.run_id = r.id "
        "GROUP BY r.id"
    )
    report = _coalesced_int_diff(
        conn,
        live_table="runs",
        temp_table="temp_runs_cost_nusd",
        key_col="id",
        value_col="cost_nusd",
        source_mark=mark,
    )
    unmatched = _timeline_unmatched_paid_marks(conn)
    if not unmatched:
        return report
    total = report.diff_rows + len(unmatched)
    samples = tuple([*report.sample_ids, *unmatched][:5])
    parts: list[str] = []
    if report.diff_rows:
        parts.append(f"{report.diff_rows} diff {'row' if report.diff_rows == 1 else 'rows'}")
    parts.append(f"{len(unmatched)} paid timeline {'mark' if len(unmatched) == 1 else 'marks'} with no steps row")
    return derived.DiffReport(diff_rows=total, sample_ids=samples, detail=", ".join(parts), source_mark=mark)


def _runs_cost_rebuild(conn: sqlite3.Connection, name: str) -> str:
    conn.execute(
        "UPDATE runs SET cost_nusd = COALESCE(("
        "  SELECT SUM(COALESCE(s.cost_nusd, 0)) FROM steps s WHERE s.run_id = runs.id"
        "), 0)"
    )
    return _runs_cost_source_mark(conn, name)


def _runs_tokens_source_mark(conn: sqlite3.Connection, col: str) -> str:
    col_q = derived._ident(col)
    run_ids = [r[0] for r in conn.execute("SELECT id FROM runs ORDER BY id")]
    step_rows = [
        tuple(r)
        for r in conn.execute(f"SELECT id, run_id, COALESCE({col_q}, 0) FROM steps ORDER BY id")  # noqa: S608
    ]
    digest = util.digest(json.dumps({"runs": run_ids, "steps": step_rows}, separators=(",", ":")))
    return _mark(conn, digest)


def _runs_tokens_diff(conn: sqlite3.Connection, col: str) -> derived.DiffReport:
    mark = _runs_tokens_source_mark(conn, col)
    temp_name = f"temp_runs_{col}"
    temp_q = derived._ident(temp_name)
    col_q = derived._ident(col)
    conn.execute(f"CREATE TEMP TABLE {temp_q} (id TEXT PRIMARY KEY, {col_q} INTEGER NOT NULL) STRICT")
    conn.execute(
        f"INSERT INTO temp.{temp_q} (id, {col_q}) "  # noqa: S608
        f"SELECT r.id, COALESCE(SUM(COALESCE(s.{col_q}, 0)), 0) "
        f"FROM main.runs r LEFT JOIN main.steps s ON s.run_id = r.id "
        f"GROUP BY r.id"
    )
    return _coalesced_int_diff(
        conn,
        live_table="runs",
        temp_table=temp_name,
        key_col="id",
        value_col=col,
        source_mark=mark,
    )


def _runs_tokens_rebuild(conn: sqlite3.Connection, col: str) -> str:
    col_q = derived._ident(col)
    conn.execute(
        f"UPDATE runs SET {col_q} = COALESCE(("  # noqa: S608
        f"  SELECT SUM(COALESCE(s.{col_q}, 0)) FROM steps s WHERE s.run_id = runs.id"
        f"), 0)"
    )
    return _runs_tokens_source_mark(conn, col)


def _chats_spent_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    chat_ids = [r[0] for r in conn.execute("SELECT id FROM chats ORDER BY id")]
    msg_rows = [
        tuple(r)
        for r in conn.execute("SELECT id, chat_id, COALESCE(cost_nusd, 0) FROM chat_messages ORDER BY id")
    ]
    digest = util.digest(json.dumps({"chats": chat_ids, "msgs": msg_rows}, separators=(",", ":")))
    return _mark(conn, digest)


def _chats_spent_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _chats_spent_source_mark(conn, name)
    conn.execute("CREATE TEMP TABLE temp_chats_spent_nusd (id INTEGER PRIMARY KEY, spent_nusd INTEGER NOT NULL) STRICT")
    conn.execute(
        "INSERT INTO temp.temp_chats_spent_nusd (id, spent_nusd) "
        "SELECT c.id, COALESCE(SUM(COALESCE(m.cost_nusd, 0)), 0) "
        "FROM main.chats c LEFT JOIN main.chat_messages m ON m.chat_id = c.id "
        "GROUP BY c.id"
    )
    return _coalesced_int_diff(
        conn,
        live_table="chats",
        temp_table="temp_chats_spent_nusd",
        key_col="id",
        value_col="spent_nusd",
        source_mark=mark,
    )


def _chats_spent_rebuild(conn: sqlite3.Connection, name: str) -> str:
    conn.execute(
        "UPDATE chats SET spent_nusd = COALESCE(("
        "  SELECT SUM(COALESCE(m.cost_nusd, 0)) FROM chat_messages m WHERE m.chat_id = chats.id"
        "), 0)"
    )
    return _chats_spent_source_mark(conn, name)


def _turn_index_cols(conn: sqlite3.Connection) -> tuple[str, ...]:
    existing = {r[1] for r in conn.execute("PRAGMA table_info(turn_index)")}
    if "paid_nusd" in existing:
        return _TURN_INDEX_EXPAND_COLS
    return _TURN_INDEX_BASE_COLS


def _turn_index_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    skip = record.purged_turn_runs(conn)
    file_sig: list[tuple[str, int, int]] = []
    for folder in record.run_folders():
        if folder.name in skip:
            continue
        for path in record.record_files(folder.name):
            try:
                st = path.stat()
            except OSError:
                continue
            file_sig.append((f"{folder.name}/{path.name}", st.st_size, st.st_mtime_ns))
    step_turns = [
        tuple(r)
        for r in conn.execute("SELECT id, run_id, COALESCE(turns, 0) FROM steps ORDER BY id")
        if str(r[1]) not in skip
    ]
    digest = util.digest(json.dumps({"files": file_sig, "steps": step_turns}, separators=(",", ":")))
    return _mark(conn, digest)


def _create_temp_turn_index(conn: sqlite3.Connection, cols: tuple[str, ...]) -> None:
    if "paid_nusd" in cols:
        conn.execute(
            "CREATE TEMP TABLE temp_turn_index ("
            "  step_id INTEGER NOT NULL, n INTEGER NOT NULL, run_id TEXT NOT NULL, at TEXT NOT NULL,"
            "  status TEXT NOT NULL, tool TEXT NOT NULL DEFAULT '', excerpt TEXT NOT NULL DEFAULT '',"
            "  seconds REAL NOT NULL DEFAULT 0, tokens_in INTEGER NOT NULL DEFAULT 0,"
            "  cache_read INTEGER NOT NULL DEFAULT 0, tokens_out INTEGER NOT NULL DEFAULT 0,"
            "  cost_nusd INTEGER, paid_nusd INTEGER, auth_mode TEXT, price_version TEXT,"
            "  cache_write INTEGER NOT NULL DEFAULT 0, billing_context TEXT,"
            "  file TEXT NOT NULL, member_offset INTEGER NOT NULL, member_len INTEGER NOT NULL,"
            "  PRIMARY KEY (step_id, n)"
            ") STRICT"
        )
    else:
        conn.execute(
            "CREATE TEMP TABLE temp_turn_index ("
            "  step_id INTEGER NOT NULL, n INTEGER NOT NULL, run_id TEXT NOT NULL, at TEXT NOT NULL,"
            "  status TEXT NOT NULL, tool TEXT NOT NULL DEFAULT '', excerpt TEXT NOT NULL DEFAULT '',"
            "  seconds REAL NOT NULL DEFAULT 0, tokens_in INTEGER NOT NULL DEFAULT 0,"
            "  cache_read INTEGER NOT NULL DEFAULT 0, tokens_out INTEGER NOT NULL DEFAULT 0,"
            "  cost_nusd INTEGER, file TEXT NOT NULL, member_offset INTEGER NOT NULL,"
            "  member_len INTEGER NOT NULL, PRIMARY KEY (step_id, n)"
            ") STRICT"
        )


def _turn_index_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _turn_index_source_mark(conn, name)
    cols = _turn_index_cols(conn)
    _create_temp_turn_index(conn, cols)
    collected = record.collect_all_turns(conn)
    if collected:
        placeholders = ", ".join("?" for _ in cols)
        cols_q = ", ".join(derived._ident(c) for c in cols)
        conn.executemany(
            f"INSERT OR REPLACE INTO temp.temp_turn_index ({cols_q}) VALUES ({placeholders})",  # noqa: S608
            [tuple(row[c] for c in cols) for row in collected],
        )
    table_diff = derived.exact_table_diff(
        conn,
        "turn_index",
        "temp_turn_index",
        cols,
        key_columns=("step_id", "n"),
        source_mark=mark,
    )
    skip = record.purged_turn_runs(conn)
    bad_steps: list[str] = []
    step_rows = conn.execute(
        "SELECT s.id, s.run_id, COALESCE(s.turns, 0) AS step_turns, "
        "COALESCE(t.cnt, 0) AS idx_turns "
        "FROM main.steps s "
        "LEFT JOIN (SELECT step_id, COUNT(*) AS cnt FROM temp.temp_turn_index GROUP BY step_id) t "
        "  ON t.step_id = s.id "
        "WHERE (t.cnt IS NOT NULL OR EXISTS (SELECT 1 FROM main.turn_index m WHERE m.step_id = s.id)) "
        "  AND COALESCE(s.turns, 0) != COALESCE(t.cnt, 0) "
        "ORDER BY s.id"
    ).fetchall()
    for row in step_rows:
        if str(row["run_id"]) in skip:
            continue
        bad_steps.append(f"steps.turns#{row['id']}({row['step_turns']}!={row['idx_turns']})")
    if not bad_steps:
        return table_diff
    total = table_diff.diff_rows + len(bad_steps)
    turn_samples = [f"turn_index#{sid}" for sid in table_diff.sample_ids]
    if turn_samples and bad_steps:
        samples = tuple((turn_samples[:3] + bad_steps[:2])[:5])
    else:
        samples = tuple((turn_samples + bad_steps)[:5])
    parts: list[str] = []
    if table_diff.diff_rows:
        parts.append(f"{table_diff.diff_rows} turn_index diff {'row' if table_diff.diff_rows == 1 else 'rows'}")
    parts.append(f"{len(bad_steps)} steps.turns {'mismatch' if len(bad_steps) == 1 else 'mismatches'}")
    return derived.DiffReport(diff_rows=total, sample_ids=samples, detail=", ".join(parts), source_mark=mark)


def _turn_index_rebuild(conn: sqlite3.Connection, name: str) -> str:
    cols = _turn_index_cols(conn)
    collected = record.collect_all_turns(conn)
    conn.execute("DELETE FROM turn_index")
    if collected:
        placeholders = ", ".join("?" for _ in cols)
        cols_q = ", ".join(derived._ident(c) for c in cols)
        conn.executemany(
            f"INSERT OR REPLACE INTO turn_index ({cols_q}) VALUES ({placeholders})",  # noqa: S608
            [tuple(row[c] for c in cols) for row in collected],
        )
    return _turn_index_source_mark(conn, name)


def _config_index_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    live = configrepo.live_sha()
    digest = util.digest(live)
    return _mark(conn, digest)


def _config_index_cols(conn: sqlite3.Connection) -> tuple[str, ...]:
    return config_store.COLUMNS if config_store.has_ver(conn) else config_store.COLUMNS[:-1]


def _config_index_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _config_index_source_mark(conn, name)
    cols = _config_index_cols(conn)
    with_ver = "ver" in cols
    ver_ddl = ", ver INTEGER NOT NULL DEFAULT 0" if with_ver else ""
    conn.execute(
        "CREATE TEMP TABLE temp_config_index ("
        "  kind TEXT NOT NULL, name TEXT NOT NULL, origin TEXT NOT NULL, path TEXT NOT NULL,"
        "  sha256 TEXT NOT NULL, version TEXT NOT NULL, n INTEGER NOT NULL, commit_sha TEXT NOT NULL,"
        "  author TEXT NOT NULL, source TEXT NOT NULL, note TEXT NOT NULL DEFAULT '',"
        f"  at TEXT NOT NULL, live INTEGER NOT NULL DEFAULT 0, fields TEXT NOT NULL DEFAULT '{{}}'{ver_ddl},"
        "  PRIMARY KEY (origin, path, sha256)"
        ") STRICT"
    )
    built = configrepo._walk_history_rows(configrepo._root())
    if built:
        placeholders = ", ".join("?" for _ in cols)
        cols_q = ", ".join(derived._ident(c) for c in cols)
        conn.executemany(
            f"INSERT INTO temp.temp_config_index ({cols_q}) VALUES ({placeholders})",  # noqa: S608
            [tuple(row[c] for c in cols) for row in built],
        )
    return derived.exact_table_diff(
        conn,
        "config_index",
        "temp_config_index",
        cols,
        key_columns=("origin", "path", "sha256"),
        source_mark=mark,
    )


def _config_index_rebuild(conn: sqlite3.Connection, name: str) -> str:
    built = configrepo._walk_history_rows(configrepo._root())
    config_store.replace_all(conn, built)
    return _config_index_source_mark(conn, name)


def _refs_sync_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    refs_rows = [
        tuple(r)
        for r in conn.execute(
            "SELECT id, COALESCE(fetched_at, ''), CASE WHEN sync = 'off' THEN 'off' ELSE '' END "
            "FROM refs ORDER BY id"
        )
    ]
    field_rows = [
        tuple(r)
        for r in conn.execute("SELECT ref, field, COALESCE(conflict, 0) FROM ref_fields ORDER BY ref, field")
    ]
    outbox_rows = [
        tuple(r)
        for r in conn.execute("SELECT id, ref_id, state FROM outbox WHERE ref_id IS NOT NULL ORDER BY id")
    ]
    digest = util.digest(
        json.dumps({"refs": refs_rows, "fields": field_rows, "outbox": outbox_rows}, separators=(",", ":"))
    )
    return _mark(conn, digest)


def _refs_sync_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _refs_sync_source_mark(conn, name)
    conn.execute("CREATE TEMP TABLE temp_refs_sync (id INTEGER PRIMARY KEY, sync TEXT NOT NULL) STRICT")
    computed = [
        (int(row["id"]), sync.recompute_ref_sync(conn, int(row["id"])))
        for row in conn.execute("SELECT id FROM main.refs ORDER BY id")
    ]
    if computed:
        conn.executemany("INSERT INTO temp.temp_refs_sync (id, sync) VALUES (?, ?)", computed)
    return derived.exact_table_diff(
        conn,
        "refs",
        "temp_refs_sync",
        ("id", "sync"),
        key_columns=("id",),
        source_mark=mark,
    )


def _refs_sync_rebuild(conn: sqlite3.Connection, name: str) -> str:
    for row in conn.execute("SELECT id, sync FROM refs ORDER BY id").fetchall():
        rid = int(row["id"])
        expected = sync.recompute_ref_sync(conn, rid)
        if row["sync"] != expected:
            conn.execute("UPDATE refs SET sync = ? WHERE id = ?", (expected, rid))
    return _refs_sync_source_mark(conn, name)


def _collect_secret_uses(conn: sqlite3.Connection) -> list[tuple[str, str, str]]:
    uses: set[tuple[str, str, str]] = set(_STATIC_SECRET_USES)
    for row in conn.execute("SELECT kind, name, fields FROM config_index WHERE live = 1 ORDER BY origin, path"):
        raw = row["fields"]
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(parsed, dict):
            continue
        raw_uses = parsed.get("secrets") or parsed.get("secret_uses")
        if isinstance(raw_uses, list):
            where = f"config:{row['kind']}/{row['name']}"
            for entry in raw_uses:
                if isinstance(entry, str) and "/" in entry:
                    scope, secret_name = entry.split("/", 1)
                    if scope and secret_name:
                        uses.add((scope, secret_name, where))
    return sorted(uses)


def _secret_uses_source_mark(conn: sqlite3.Connection, _name: str) -> str:
    rows = [
        tuple(r)
        for r in conn.execute(
            "SELECT kind, name, fields FROM config_index WHERE live = 1 ORDER BY origin, path"
        )
    ]
    digest = util.digest(json.dumps({"config": rows, "static": list(_STATIC_SECRET_USES)}, separators=(",", ":")))
    return _mark(conn, digest)


def _secret_uses_diff(conn: sqlite3.Connection, name: str) -> derived.DiffReport:
    mark = _secret_uses_source_mark(conn, name)
    conn.execute(
        "CREATE TEMP TABLE temp_secret_uses ("
        "  scope TEXT NOT NULL, name TEXT NOT NULL, used_by TEXT NOT NULL, PRIMARY KEY (scope, name, used_by)"
        ") STRICT"
    )
    computed = _collect_secret_uses(conn)
    if computed:
        conn.executemany("INSERT INTO temp.temp_secret_uses (scope, name, used_by) VALUES (?, ?, ?)", computed)
    return derived.exact_table_diff(
        conn,
        "secret_uses",
        "temp_secret_uses",
        ("scope", "name", "used_by"),
        key_columns=("scope", "name", "used_by"),
        source_mark=mark,
    )


def _secret_uses_rebuild(conn: sqlite3.Connection, name: str) -> str:
    computed = _collect_secret_uses(conn)
    conn.execute("DELETE FROM secret_uses")
    if computed:
        conn.executemany("INSERT INTO secret_uses (scope, name, used_by) VALUES (?, ?, ?)", computed)
    return _secret_uses_source_mark(conn, name)


def build_providers() -> tuple[derived.Provider, ...]:
    return (
        derived.Provider(
            name="runs.cost_nusd",
            code_version=RUNS_COST_CODE_VERSION,
            required_tables=("runs", "steps"),
            required_columns={"runs": ("id", "cost_nusd"), "steps": ("id", "run_id", "cost_nusd")},
            source_mark=_runs_cost_source_mark,
            diff=_runs_cost_diff,
            rebuild=_runs_cost_rebuild,
        ),
        derived.Provider(
            name="runs.tokens_in",
            code_version=RUNS_TOKENS_IN_CODE_VERSION,
            required_tables=("runs", "steps"),
            required_columns={"runs": ("id", "tokens_in"), "steps": ("id", "run_id", "tokens_in")},
            source_mark=lambda conn, _name: _runs_tokens_source_mark(conn, "tokens_in"),
            diff=lambda conn, _name: _runs_tokens_diff(conn, "tokens_in"),
            rebuild=lambda conn, _name: _runs_tokens_rebuild(conn, "tokens_in"),
        ),
        derived.Provider(
            name="runs.tokens_out",
            code_version=RUNS_TOKENS_OUT_CODE_VERSION,
            required_tables=("runs", "steps"),
            required_columns={"runs": ("id", "tokens_out"), "steps": ("id", "run_id", "tokens_out")},
            source_mark=lambda conn, _name: _runs_tokens_source_mark(conn, "tokens_out"),
            diff=lambda conn, _name: _runs_tokens_diff(conn, "tokens_out"),
            rebuild=lambda conn, _name: _runs_tokens_rebuild(conn, "tokens_out"),
        ),
        derived.Provider(
            name="chats.spent_nusd",
            code_version=CHATS_SPENT_CODE_VERSION,
            required_tables=("chats", "chat_messages"),
            required_columns={"chats": ("id", "spent_nusd"), "chat_messages": ("id", "chat_id", "cost_nusd")},
            source_mark=_chats_spent_source_mark,
            diff=_chats_spent_diff,
            rebuild=_chats_spent_rebuild,
        ),
        derived.Provider(
            name="turn_index",
            code_version=TURN_INDEX_CODE_VERSION,
            required_tables=("turn_index", "steps", "runs"),
            required_columns={
                "turn_index": ("step_id", "n", "run_id"),
                "steps": ("id", "run_id", "turns"),
                "runs": ("id", "files_purged"),
            },
            source_mark=_turn_index_source_mark,
            diff=_turn_index_diff,
            rebuild=_turn_index_rebuild,
        ),
        derived.Provider(
            name="config_index",
            code_version=CONFIG_INDEX_CODE_VERSION,
            required_tables=("config_index",),
            required_columns={"config_index": ("origin", "path", "sha256", "live")},
            source_mark=_config_index_source_mark,
            diff=_config_index_diff,
            rebuild=_config_index_rebuild,
        ),
        derived.Provider(
            name="refs.sync",
            code_version=REFS_SYNC_CODE_VERSION,
            required_tables=("refs", "ref_fields", "outbox"),
            required_columns={
                "refs": ("id", "sync", "fetched_at"),
                "ref_fields": ("ref", "conflict"),
                "outbox": ("ref_id", "state"),
            },
            source_mark=_refs_sync_source_mark,
            diff=_refs_sync_diff,
            rebuild=_refs_sync_rebuild,
        ),
        derived.Provider(
            name="secret_uses",
            code_version=SECRET_USES_CODE_VERSION,
            required_tables=("secret_uses", "config_index", "secrets"),
            required_columns={
                "secret_uses": ("scope", "name", "used_by"),
                "config_index": ("origin", "path", "live", "fields"),
            },
            source_mark=_secret_uses_source_mark,
            diff=_secret_uses_diff,
            rebuild=_secret_uses_rebuild,
        ),
    )


def register_all(
    registry: derived.Registry | None = None,
    *,
    core_required: Sequence[str] = CORE_PROVIDERS,
    chart_required: Sequence[str] = CHART_PROVIDERS,
) -> None:
    reg = derived.REGISTRY if registry is None else registry
    for provider in build_providers():
        reg.register(provider, replace=True)
    reg.expect_coverage("core", core_required, require_in_doctor=True)
    reg.expect_coverage("charts", chart_required, require_in_doctor=True)


def active_manifest(conn: sqlite3.Connection) -> tuple[str, ...]:
    names = list(CORE_PROVIDERS)
    if derived.table_exists(conn, "secret_uses"):
        names.append("secret_uses")
    return tuple(sorted(names))


def full_coverage(conn: sqlite3.Connection, registry: derived.Registry | None = None) -> derived.CoverageReport:
    reg = derived.REGISTRY if registry is None else registry
    return reg.coverage(conn, "core")


register_all()
