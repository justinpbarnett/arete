from __future__ import annotations

import json
import re
from contextlib import nullcontext
from datetime import UTC, datetime

from .. import jira, util
from ._rows import insert_sql, lists_read, lists_written
from .db import MONEY_CONTRACT_SCHEMA, MONEY_EXPAND_SCHEMA, db, migration_applied, reader, tx

TABLES = {
    "triage_verdicts": "kept",
    "triage_approvals": "kept",
}

TRIAGE_BOARD_META_KEY = "triage.board"
_SLUG_RE = re.compile(r"[^a-z0-9]+")

TRIAGE_VIEW_SQL = """
CREATE VIEW triage AS
SELECT
    COALESCE(NULLIF(json_extract(r.facts, '$.triage_ref'), ''), v.ref, r.key) AS ref,
    COALESCE(NULLIF(json_extract(r.facts, '$.source_name'), ''), NULLIF(v.source, ''), r.connector) AS source,
    r.system AS tracker,
    COALESCE(v.repo, '') AS repo,
    COALESCE(v.route, '') AS route,
    r.title AS title,
    r.url AS url,
    COALESCE(r.remote_updated, '') AS updated,
    v.ready AS ready,
    v.code AS code,
    COALESCE(v.size, '') AS size,
    COALESCE(v.questions, '[]') AS questions,
    COALESCE(v.plan, '[]') AS plan,
    CASE
        WHEN v.id IS NULL THEN 'waiting: more than 20 tickets were due in one refresh'
        WHEN v.ready IS NULL AND COALESCE(v.reason, '') != '' THEN 'triage failed: ' || v.reason
        ELSE COALESCE(v.why, '')
    END AS why,
    COALESCE(v.cost_nusd, 0) / 1000000000.0 AS cost,
    COALESCE(v.at, r.updated, '') AS ts,
    COALESCE(v.kind, '') AS kind,
    COALESCE(v.repos, '[]') AS repos,
    COALESCE(v.assumptions, '[]') AS assumptions,
    json_extract(r.facts, '$.sprint') AS in_sprint,
    COALESCE(json_extract(r.facts, '$.parent'), '') AS parent,
    '' AS closed,
    COALESCE(v.checks, '[]') AS checks,
    COALESCE(v.id, r.version, 1) AS version,
    r.id AS ref_id,
    v.cost_nusd AS cost_nusd
FROM refs r
JOIN cursors cur ON (cur.source = r.connector OR cur.source = 'triage:' || r.connector)
                AND cur.value IS NOT NULL
                AND r.listed_at = cur.value
LEFT JOIN triage_verdicts v ON v.id = (
    SELECT MAX(tv.id) FROM triage_verdicts tv WHERE tv.ref_id = r.id
)
WHERE NOT EXISTS (
    SELECT 1 FROM triage_approvals a
    WHERE a.ref_id = r.id
      AND a.ts >= COALESCE(r.remote_updated, '')
)
UNION ALL
SELECT
    COALESCE(NULLIF(json_extract(r.facts, '$.triage_ref'), ''), v.ref, rs.ref, r.key) AS ref,
    COALESCE(NULLIF(json_extract(r.facts, '$.source_name'), ''), NULLIF(rs.source, ''), NULLIF(r.connector, ''), '') AS source,
    r.system AS tracker,
    COALESCE(v.repo, '') AS repo,
    COALESCE(v.route, '') AS route,
    COALESCE(NULLIF(r.title, ''), rs.title, '') AS title,
    COALESCE(NULLIF(r.url, ''), rs.url, '') AS url,
    COALESCE(NULLIF(rs.updated, ''), r.remote_updated, '') AS updated,
    v.ready AS ready,
    v.code AS code,
    COALESCE(v.size, '') AS size,
    COALESCE(v.questions, '[]') AS questions,
    COALESCE(v.plan, '[]') AS plan,
    CASE
        WHEN v.id IS NULL THEN ''
        WHEN v.ready IS NULL AND COALESCE(v.reason, '') != '' THEN 'triage failed: ' || v.reason
        ELSE COALESCE(v.why, '')
    END AS why,
    COALESCE(v.cost_nusd, 0) / 1000000000.0 AS cost,
    COALESCE(v.at, rs.ts, r.updated, '') AS ts,
    COALESCE(v.kind, '') AS kind,
    COALESCE(v.repos, '[]') AS repos,
    COALESCE(v.assumptions, '[]') AS assumptions,
    json_extract(r.facts, '$.sprint') AS in_sprint,
    COALESCE(json_extract(r.facts, '$.parent'), '') AS parent,
    rs.delivered AS closed,
    COALESCE(v.checks, '[]') AS checks,
    COALESCE(v.id, r.version, 1) AS version,
    r.id AS ref_id,
    v.cost_nusd AS cost_nusd
FROM research rs
JOIN refs r ON r.id = rs.ref_id
JOIN cursors cur ON (
    cur.source = COALESCE(NULLIF(r.connector, ''), rs.source, '')
    OR cur.source = 'triage:' || COALESCE(NULLIF(r.connector, ''), rs.source, '')
)
                AND cur.value IS NOT NULL
LEFT JOIN triage_verdicts v ON v.id = (
    SELECT MAX(tv.id) FROM triage_verdicts tv WHERE tv.ref_id = r.id
)
WHERE COALESCE(rs.delivered, '') != ''
  AND rs.delivered >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-7 days')
  AND COALESCE(r.listed_at, '') != cur.value
  AND NOT EXISTS (
      SELECT 1 FROM triage_approvals a
      WHERE a.ref_id = r.id
        AND a.ts >= COALESCE(r.remote_updated, '')
  )
"""


def _slug(text: str) -> str:
    return _SLUG_RE.sub("-", text.lower()).strip("-")


def triage_source_id(source: str, *, tracker: str = "") -> str:
    raw = str(source or "").strip()
    if not raw:
        return ""
    if raw.startswith("triage:") :
        raw = raw[len("triage:"):].strip()
    elif raw.startswith("triage-") and re.fullmatch(r"triage-[a-z0-9][a-z0-9-]*", raw):
        return raw[:64]
    low = raw.lower()
    if low.startswith("jira "):
        slug = _slug(raw[5:])
        return f"triage-jira-{slug}"[:64] if slug else "triage-jira"
    if low.startswith("github "):
        slug = _slug(raw[7:])
        return f"triage-{slug}"[:64] if slug else "triage-github"
    slug = _slug(raw)
    if tracker == "jira":
        return f"triage-jira-{slug}"[:64] if slug else "triage-jira"
    return f"triage-{slug}"[:64] if slug else "triage"


def board_meta(connect=reader) -> dict:
    with connect() as c:
        row = c.execute("SELECT value FROM schema_meta WHERE key = ?", (TRIAGE_BOARD_META_KEY,)).fetchone()
        if row is None or not row["value"]:
            return {}
        try:
            parsed = json.loads(row["value"])
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}


def set_board_meta(meta: dict, *, c=None) -> None:
    encoded = json.dumps(meta, sort_keys=True, default=str)
    if c is not None:
        c.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES (?, ?)",
            (TRIAGE_BOARD_META_KEY, encoded),
        )
        return
    with tx() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO schema_meta (key, value) VALUES (?, ?)",
            (TRIAGE_BOARD_META_KEY, encoded),
        )


def rename_legacy_triage_cursors(conn) -> None:
    cursor_rows = conn.execute("SELECT * FROM cursors WHERE source LIKE 'triage:%'").fetchall()
    renamed_names: dict[str, str] = {}
    for row in cursor_rows:
        old_key = str(row["source"])
        old_name = old_key[len("triage:"):]
        new_id = triage_source_id(old_key)
        if not new_id or new_id == old_key:
            continue
        renamed_names[old_name] = new_id
        existing = conn.execute("SELECT 1 FROM cursors WHERE source = ?", (new_id,)).fetchone()
        if existing is None:
            conn.execute("UPDATE cursors SET source = ? WHERE source = ?", (new_id, old_key))
        else:
            conn.execute("DELETE FROM cursors WHERE source = ?", (old_key,))
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'source_polls'").fetchone():
            conn.execute("UPDATE source_polls SET source = ? WHERE source = ?", (new_id, old_key))
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'source_owners'").fetchone():
            if conn.execute("SELECT 1 FROM source_owners WHERE source = ?", (new_id,)).fetchone() is None:
                conn.execute("UPDATE source_owners SET source = ? WHERE source = ?", (new_id, old_key))
            else:
                conn.execute("DELETE FROM source_owners WHERE source = ?", (old_key,))

    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'refs'").fetchone():
        ref_rows = conn.execute(
            "SELECT id, connector, system, facts FROM refs WHERE COALESCE(connector, '') != ''"
        ).fetchall()
        for r in ref_rows:
            conn_val = str(r["connector"] or "")
            new_id = renamed_names.get(conn_val)
            if new_id is None and (conn_val.startswith(("GitHub ", "Jira ", "triage:"))):
                new_id = triage_source_id(conn_val, tracker=str(r["system"] or ""))
            if not new_id or new_id == conn_val:
                continue
            facts: dict[str, object] = {}
            if r["facts"]:
                try:
                    parsed = json.loads(r["facts"])
                    if isinstance(parsed, dict):
                        facts = parsed
                except ValueError:
                    facts = {}
            if not facts.get("source_name"):
                facts["source_name"] = conn_val.removeprefix("triage:")
            conn.execute(
                "UPDATE refs SET connector = ?, facts = ? WHERE id = ?",
                (new_id, json.dumps(facts), int(r["id"])),
            )

    tbl = conn.execute("SELECT type FROM sqlite_master WHERE name = 'triage'").fetchone()
    if tbl is not None and tbl[0] == "view":
        conn.execute("DROP VIEW triage")
        conn.execute(TRIAGE_VIEW_SQL)


TRIAGE_COLUMNS = ("ref", "source", "tracker", "repo", "route", "title", "url", "updated", "ready", "code", "size",
                  "questions", "plan", "why", "cost", "ts", "kind", "repos", "assumptions", "in_sprint", "parent",
                  "closed", "checks", "version")


TRIAGE_LISTS = ("questions", "plan", "repos", "assumptions", "checks")


APPROVAL_COLUMNS = ("ref", "repo", "route", "title", "url", "kind", "size", "plan", "assumptions", "why", "ts", "tracker",
                    "sent_by", "checks")


APPROVAL_LISTS = ("plan", "assumptions", "checks")

VERDICT_COLUMNS = (
    "ref", "ref_id", "source", "tracker", "repo", "route", "ready", "code", "size", "kind",
    "reason", "model", "run_id", "at", "questions", "plan", "assumptions", "checks", "repos",
    "why", "cost", "judged_updated",
)
VERDICT_COLUMNS_CONTRACT = (
    "ref", "ref_id", "source", "tracker", "repo", "route", "ready", "code", "size", "kind",
    "reason", "model", "run_id", "at", "questions", "plan", "assumptions", "checks", "repos",
    "why", "cost_nusd", "judged_updated",
)


def _verdict_row(r) -> dict:
    d = lists_read(dict(r), TRIAGE_LISTS)
    if "cost_nusd" in d and "cost" not in d:
        d["cost"] = int(d["cost_nusd"] or 0) / 1_000_000_000
    return d


def iso_updated(raw: str | None) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        when = jira.parse_time(text)
    except ValueError:
        return util.iso(datetime.min.replace(tzinfo=UTC))
    if not when.tzinfo:
        when = when.replace(tzinfo=UTC)
    return util.iso(when)


def _json_list_str(value: object) -> str:
    if isinstance(value, str):
        return value if value.strip() else "[]"
    if value is None:
        return "[]"
    return json.dumps(list(value))


def _resolve_ref_id(c, ref: str, *, tracker: str = "", repo: str = "", url: str = "",
                    title: str = "", key_override: str = "", actor: str = "hand",
                    create: bool = False) -> int | None:
    from . import tasks as task_store

    if not task_store.has_identity_expand(c):
        return None
    raw = str(ref or "").strip()
    if not raw:
        return None
    if key_override:
        sys_norm = (tracker or ("jira" if jira.KEY_RE.fullmatch(key_override.upper()) else "github")).strip().lower()
        key_norm = key_override.upper() if sys_norm == "jira" else key_override
        if create:
            ref_dict, _ = task_store.TaskStore.ensure_ref(
                c, sys_norm, key_norm, title=title, url=url, actor=actor, emit_event=False,
            )
            return int(ref_dict["num"])
        found = c.execute("SELECT id FROM refs WHERE system = ? AND key = ? LIMIT 1", (sys_norm, key_norm)).fetchone()
        if found is not None:
            return int(found[0])
    if create:
        return task_store.TaskStore.ref_for_triage(
            c, {"ref": raw, "tracker": tracker, "repo": repo, "url": url, "title": title},
            actor=actor, emit_event=False,
        )
    if jira.KEY_RE.fullmatch(raw.upper()):
        found = c.execute("SELECT id FROM refs WHERE system = 'jira' AND key = ? LIMIT 1", (raw.upper(),)).fetchone()
        if found is not None:
            return int(found[0])
    found = c.execute(
        "SELECT id FROM refs WHERE key = ? OR json_extract(facts, '$.triage_ref') = ? ORDER BY id ASC LIMIT 1",
        (raw, raw),
    ).fetchone()
    if found is not None:
        return int(found[0])
    if "#" in raw:
        left, right = raw.rsplit("#", 1)
        if left and right.isascii() and right.isdigit():
            sys_name, _, key, _, _, _ = task_store._parse_external_ticket(left, right)
            found = c.execute("SELECT id FROM refs WHERE system = ? AND key = ? LIMIT 1", (sys_name, key)).fetchone()
            if found is not None:
                return int(found[0])
    return None


def upsert_listed_ref(
    c,
    *,
    source: str,
    tracker: str,
    ref: str,
    title: str = "",
    url: str = "",
    updated: str = "",
    ext_state: str = "",
    in_sprint: object = None,
    parent: str = "",
    listed_at: str | None = None,
    repo: str = "",
    key_override: str = "",
    actor: str = "hand",
    source_id: str = "",
) -> int:
    ref_id = _resolve_ref_id(
        c, ref, tracker=tracker, repo=repo, url=url, title=title,
        key_override=key_override, actor=actor, create=True,
    )
    if ref_id is None:
        raise ValueError(f"could not resolve ref {ref!r}")
    existing = c.execute("SELECT facts FROM refs WHERE id = ?", (ref_id,)).fetchone()
    facts: dict[str, object] = {}
    if existing is not None and existing["facts"]:
        try:
            parsed = json.loads(existing["facts"])
            if isinstance(parsed, dict):
                facts = parsed
        except ValueError:
            facts = {}
    facts["triage_ref"] = ref
    if source:
        facts["source_name"] = source
    connector_val = source_id or triage_source_id(source, tracker=tracker) or source
    if in_sprint is not None:
        facts["sprint"] = int(in_sprint) if isinstance(in_sprint, bool) else in_sprint
    elif "sprint" not in facts:
        facts["sprint"] = None
    facts["parent"] = str(parent or "")
    now = util.iso()
    updated_iso = iso_updated(updated)
    ref_cols = {r[1] for r in c.execute("PRAGMA table_info(refs)")}
    if "listed_at" in ref_cols:
        c.execute(
            "UPDATE refs SET connector = ?, title = ?, url = ?, "
            "ext_state = CASE WHEN ? != '' THEN ? ELSE ext_state END, "
            "remote_updated = ?, facts = ?, listed_at = ?, updated = ? WHERE id = ?",
            (connector_val, title or "", url or "", ext_state or "", ext_state or "",
             updated_iso, json.dumps(facts), listed_at, now, ref_id),
        )
    else:
        c.execute(
            "UPDATE refs SET connector = ?, title = ?, url = ?, "
            "ext_state = CASE WHEN ? != '' THEN ? ELSE ext_state END, "
            "remote_updated = ?, facts = ?, updated = ? WHERE id = ?",
            (connector_val, title or "", url or "", ext_state or "", ext_state or "",
             updated_iso, json.dumps(facts), now, ref_id),
        )
    return ref_id


def next_read_stamp(c, cur_name: str, stamp: str) -> str:
    prev_row = c.execute("SELECT value FROM cursors WHERE source = ?", (cur_name,)).fetchone()
    prev_val = str(prev_row["value"]) if prev_row and prev_row["value"] else ""
    read_stamp = stamp
    if prev_val and read_stamp <= prev_val:
        if "#" in prev_val:
            base, seq_s = prev_val.rsplit("#", 1)
            next_seq = int(seq_s) + 1 if seq_s.isascii() and seq_s.isdigit() else 1
            read_stamp = f"{base}#{next_seq}"
        else:
            read_stamp = f"{prev_val}#1"
    return read_stamp


def record_source_read(
    source: str,
    tracker: str,
    candidates: list,
    stamp: str,
    *,
    ok: bool = True,
    detail: str = "",
    key_for=None,
    repo_for=None,
    source_id: str = "",
    conn=None,
    write_cursor: bool = True,
    stamp_out: list[str] | None = None,
) -> dict[str, int]:
    from .. import principals
    from . import sources as source_store

    actor = principals.current() or "hand"
    cur_name = source_id or triage_source_id(source, tracker=tracker)
    ref_ids: dict[str, int] = {}

    def _run(c) -> dict[str, int]:
        if ok:
            read_stamp = next_read_stamp(c, cur_name, stamp)
            if stamp_out is not None:
                stamp_out.append(read_stamp)
            for cand in candidates:
                key_override = key_for(cand) if key_for else ""
                repo_name = repo_for(cand) if repo_for else ""
                rid = upsert_listed_ref(
                    c,
                    source=source,
                    tracker=tracker,
                    ref=cand.ref,
                    title=cand.title,
                    url=cand.url,
                    updated=cand.updated,
                    ext_state=getattr(cand, "ext_state", ""),
                    in_sprint=cand.in_sprint,
                    parent=cand.parent,
                    listed_at=read_stamp,
                    repo=repo_name,
                    key_override=key_override,
                    actor=actor,
                    source_id=cur_name,
                )
                ref_ids[cand.ref] = rid
            if write_cursor:
                source_store.set_cursor(cur_name, read_stamp, True, detail, connect=lambda: nullcontext(c))
        elif write_cursor:
            source_store.set_cursor(cur_name, None, False, detail, connect=lambda: nullcontext(c))
        return ref_ids

    if conn is not None:
        return _run(conn)
    with db() as c:
        return _run(c)


def drop_unconfigured_cursors(active_sources: list[str]) -> None:
    keep = list(dict.fromkeys([triage_source_id(name) for name in active_sources] + [f"triage:{name}" for name in active_sources]))
    with db() as c:
        has_intake = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'intake_items'"
        ).fetchone() is not None
        intake_guard = (
            "AND NOT EXISTS (SELECT 1 FROM intake_items WHERE intake_items.source = cursors.source)"
            if has_intake
            else ""
        )
        if keep:
            placeholders = ",".join("?" * len(keep))
            c.execute(
                f"DELETE FROM cursors WHERE (source LIKE 'triage:%' OR source LIKE 'triage-%') "  # noqa: S608
                f"AND source NOT IN ({placeholders}) {intake_guard}",
                keep,
            )
        else:
            c.execute(
                f"DELETE FROM cursors WHERE (source LIKE 'triage:%' OR source LIKE 'triage-%') {intake_guard}"  # noqa: S608
            )


def record_verdict(
    row: dict,
    *,
    model: str = "",
    run_id: str = "",
    reason: str = "",
    judged_updated: str | None = None,
    ensure_listed: bool = False,
    key_override: str = "",
    conn=None,
) -> int:
    from .. import principals
    from . import sources as source_store

    actor = principals.current() or "hand"

    def _write(c) -> int:
        ref_str = str(row.get("ref") or "").strip()
        source = str(row.get("source") or "").strip()
        tracker_name = str(row.get("tracker") or "").strip()
        ref_id = row.get("ref_id")
        raw_updated = row.get("updated") or ""
        if ensure_listed:
            cur_name = triage_source_id(source, tracker=tracker_name)
            existing_cur = c.execute("SELECT value FROM cursors WHERE source = ?", (cur_name,)).fetchone()
            stamp = str(existing_cur["value"]) if existing_cur and existing_cur["value"] else util.iso()
            if existing_cur is None or not existing_cur["value"]:
                source_store.set_cursor(cur_name, stamp, True, "", connect=lambda: nullcontext(c))
            ref_id = upsert_listed_ref(
                c,
                source=source,
                tracker=tracker_name,
                ref=ref_str,
                title=str(row.get("title") or ""),
                url=str(row.get("url") or ""),
                updated=str(raw_updated),
                in_sprint=row.get("in_sprint"),
                parent=str(row.get("parent") or ""),
                listed_at=None if row.get("closed") else stamp,
                repo=str(row.get("repo") or ""),
                key_override=key_override,
                actor=actor,
                source_id=cur_name,
            )
        elif ref_id is None:
            ref_id = _resolve_ref_id(
                c, ref_str, tracker=tracker_name, repo=str(row.get("repo") or ""),
                url=str(row.get("url") or ""), title=str(row.get("title") or ""),
                key_override=key_override, actor=actor, create=True,
            )
        judged = iso_updated(judged_updated if judged_updated is not None else str(raw_updated))
        ready_raw = row.get("ready")
        ready_val = None if ready_raw in (None, "") else int(bool(ready_raw))
        code_raw = row.get("code")
        code_val = None if code_raw in (None, "") else int(bool(code_raw))
        at_ts = str(row.get("ts") or util.iso())
        cost_val = float(row.get("cost") or 0.0)
        cost_nusd = util.nusd(cost_val)
        base_values = (
            ref_str,
            int(ref_id) if ref_id is not None else None,
            source,
            tracker_name,
            str(row.get("repo") or ""),
            str(row.get("route") or ""),
            ready_val,
            code_val,
            str(row.get("size") or ""),
            str(row.get("kind") or ""),
            str(reason or ""),
            str(model or ""),
            str(run_id or ""),
            at_ts,
            _json_list_str(row.get("questions")),
            _json_list_str(row.get("plan")),
            _json_list_str(row.get("assumptions")),
            _json_list_str(row.get("checks")),
            _json_list_str(row.get("repos")),
            str(row.get("why") or ""),
            (cost_nusd / 1_000_000_000) if cost_nusd is not None else cost_val,
            judged,
        )
        if migration_applied(MONEY_CONTRACT_SCHEMA, c):
            contract_values = (*base_values[:20], cost_nusd, judged)
            cur = c.execute(insert_sql("triage_verdicts", VERDICT_COLUMNS_CONTRACT), contract_values)
        elif migration_applied(MONEY_EXPAND_SCHEMA, c):
            cur = c.execute(
                insert_sql("triage_verdicts", (*VERDICT_COLUMNS, "cost_nusd")),
                (*base_values, cost_nusd),
            )
        else:
            cur = c.execute(insert_sql("triage_verdicts", VERDICT_COLUMNS), base_values)
        return int(cur.lastrowid)

    if conn is not None:
        return _write(conn)
    with db() as c:
        return _write(c)


def latest_verdicts(connect=reader) -> dict[int, dict]:
    with connect() as c:
        rows = c.execute(
            "SELECT v.* FROM triage_verdicts v "
            "JOIN (SELECT ref_id, MAX(id) AS max_id FROM triage_verdicts WHERE ref_id IS NOT NULL GROUP BY ref_id) m "
            "  ON v.id = m.max_id"
        ).fetchall()
        return {int(r["ref_id"]): _verdict_row(r) for r in rows}


def latest_verdict_by_ref(ref: str, connect=reader) -> dict | None:
    with connect() as c:
        ref_id = _resolve_ref_id(c, ref)
        r = None
        if ref_id is not None:
            r = c.execute(
                "SELECT * FROM triage_verdicts WHERE ref_id = ? ORDER BY id DESC LIMIT 1",
                (ref_id,),
            ).fetchone()
        if r is None:
            r = c.execute(
                "SELECT * FROM triage_verdicts WHERE ref = ? ORDER BY id DESC LIMIT 1",
                (ref.strip(),),
            ).fetchone()
        return _verdict_row(r) if r else None


def verdicts_for_ref(ref: str | int, connect=reader) -> list[dict]:
    with connect() as c:
        if isinstance(ref, int) and not isinstance(ref, bool):
            rows = c.execute(
                "SELECT * FROM triage_verdicts WHERE ref_id = ? ORDER BY id ASC",
                (ref,),
            ).fetchall()
        else:
            ref_id = _resolve_ref_id(c, str(ref))
            if ref_id is not None:
                rows = c.execute(
                    "SELECT * FROM triage_verdicts WHERE ref_id = ? ORDER BY id ASC",
                    (ref_id,),
                ).fetchall()
            else:
                rows = c.execute(
                    "SELECT * FROM triage_verdicts WHERE ref = ? ORDER BY id ASC",
                    (str(ref).strip(),),
                ).fetchall()
        return [_verdict_row(r) for r in rows]


def copy_verdict_after_move(ref: str, before: str, after: str) -> bool:
    before_iso = iso_updated(before)
    after_iso = iso_updated(after)
    if not before_iso or not after_iso or before_iso == after_iso:
        return False
    copied = False
    with db() as c:
        ref_id = _resolve_ref_id(c, ref)
        vrow = None
        if ref_id is not None:
            vrow = c.execute(
                "SELECT * FROM triage_verdicts WHERE ref_id = ? ORDER BY id DESC LIMIT 1",
                (ref_id,),
            ).fetchone()
        if vrow is None:
            vrow = c.execute(
                "SELECT * FROM triage_verdicts WHERE ref = ? ORDER BY id DESC LIMIT 1",
                (ref.strip(),),
            ).fetchone()
        if vrow is not None:
            v = dict(vrow)
            if iso_updated(v.get("judged_updated")) == before_iso:
                now = util.iso()
                copy_values = (
                    v["ref"],
                    v["ref_id"],
                    v["source"],
                    v["tracker"],
                    v["repo"],
                    v["route"],
                    v["ready"],
                    v["code"],
                    v["size"],
                    v["kind"],
                    v["reason"],
                    v["model"],
                    v["run_id"],
                    now,
                    v["questions"],
                    v["plan"],
                    v["assumptions"],
                    v["checks"],
                    v["repos"],
                    v["why"],
                    0.0,
                    after_iso,
                )
                if migration_applied(MONEY_CONTRACT_SCHEMA, c):
                    c.execute(
                        insert_sql("triage_verdicts", VERDICT_COLUMNS_CONTRACT),
                        (*copy_values[:20], 0, after_iso),
                    )
                elif migration_applied(MONEY_EXPAND_SCHEMA, c):
                    c.execute(
                        insert_sql("triage_verdicts", (*VERDICT_COLUMNS, "cost_nusd")),
                        (*copy_values, 0),
                    )
                else:
                    c.execute(insert_sql("triage_verdicts", VERDICT_COLUMNS), copy_values)
                copied = True
        if ref_id is not None:
            c.execute(
                "UPDATE refs SET remote_updated = ?, updated = ? WHERE id = ? AND remote_updated = ?",
                (after_iso, util.iso(), ref_id, before_iso),
            )
            rs = c.execute("SELECT ref, updated FROM research WHERE ref_id = ? LIMIT 1", (ref_id,)).fetchone()
            if rs is not None and iso_updated(rs["updated"]) == before_iso:
                c.execute("UPDATE research SET updated = ? WHERE ref_id = ?", (after_iso, ref_id))
        else:
            rs = c.execute("SELECT ref, updated FROM research WHERE ref = ? LIMIT 1", (ref.strip(),)).fetchone()
            if rs is not None and iso_updated(rs["updated"]) == before_iso:
                c.execute("UPDATE research SET updated = ? WHERE ref = ?", (after_iso, rs["ref"]))
    return copied


def triage_rows(connect=reader) -> list[dict]:
    with connect() as c:
        return [lists_read({**dict(r), "version": int(r["version"]) if "version" in r.keys() and r["version"] else 1}, TRIAGE_LISTS)
                for r in c.execute("SELECT * FROM triage")]


def triage_approve(row: dict, sent_by: str) -> None:
    from .. import principals
    from . import tasks as task_store

    with db() as c:
        has_ref = task_store.has_identity_expand(c)
        cols = (*APPROVAL_COLUMNS, "ref_id") if has_ref else APPROVAL_COLUMNS
        item = {**row, "ts": util.iso(), "sent_by": sent_by}
        if has_ref and item.get("ref_id") is None:
            item["ref_id"] = _resolve_ref_id(
                c,
                str(item.get("ref") or ""),
                tracker=str(item.get("tracker") or ""),
                repo=str(item.get("repo") or ""),
                url=str(item.get("url") or ""),
                title=str(item.get("title") or ""),
                actor=principals.current() or "hand",
                create=True,
            )
        c.execute(insert_sql("triage_approvals", cols, "INSERT OR REPLACE"),
                  lists_written(item, cols, APPROVAL_LISTS))


def triage_approvals(since: str = "", connect=reader) -> list[dict]:
    with connect() as c:
        rows = c.execute("SELECT * FROM triage_approvals WHERE ts >= ? ORDER BY ts DESC", (since,))
        return [lists_read(dict(r), APPROVAL_LISTS) for r in rows]


def triage_approval(ref: str, connect=reader) -> dict | None:
    with connect() as c:
        ref_id = _resolve_ref_id(c, ref)
        r = None
        if ref_id is not None:
            r = c.execute("SELECT * FROM triage_approvals WHERE ref_id = ? LIMIT 1", (ref_id,)).fetchone()
        if r is None:
            r = c.execute("SELECT * FROM triage_approvals WHERE ref = ? COLLATE NOCASE", (ref,)).fetchone()
    return lists_read(dict(r), APPROVAL_LISTS) if r else None
