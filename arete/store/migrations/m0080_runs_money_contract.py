from __future__ import annotations

PHASE = "contract"

_MIRROR_TWINS: tuple[tuple[str, str, str], ...] = (
    ("steps", "cost_usd", "cost_nusd"),
    ("runs", "cost_usd", "cost_nusd"),
    ("evals", "cost_usd", "cost_nusd"),
    ("triage_verdicts", "cost", "cost_nusd"),
    ("research", "cost", "cost_nusd"),
    ("chats", "spent", "spent_nusd"),
    ("chat_messages", "cost", "cost_nusd"),
    ("chat_messages", "paid_usd", "paid_nusd"),
    ("captures", "jev_cost_usd", "jev_cost_nusd"),
    ("captures", "inspect_cost_usd", "inspect_cost_nusd"),
)

_DROP_COLUMNS: tuple[tuple[str, str], ...] = (
    ("runs", "cost_usd"),
    ("steps", "cost_usd"),
    ("evals", "cost_usd"),
    ("triage_verdicts", "cost"),
    ("research", "cost"),
    ("chats", "spent"),
    ("chats", "session_spent"),
    ("chat_messages", "cost"),
    ("chat_messages", "paid_usd"),
    ("captures", "jev_cost_usd"),
    ("captures", "inspect_cost_usd"),
)

TRIAGE_VIEW_CONTRACT_SQL = """
CREATE VIEW triage AS
SELECT
    COALESCE(NULLIF(json_extract(r.facts, '$.triage_ref'), ''), v.ref, r.key) AS ref,
    r.connector AS source,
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
JOIN cursors cur ON cur.source = 'triage:' || r.connector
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
    COALESCE(NULLIF(r.connector, ''), rs.source, '') AS source,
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
JOIN cursors cur ON cur.source = 'triage:' || COALESCE(NULLIF(r.connector, ''), rs.source, '')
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


def apply(conn) -> None:
    from arete.store import db

    cols_by_table: dict[str, set[str]] = {}

    def _cols(table: str) -> set[str]:
        if table not in cols_by_table:
            cols_by_table[table] = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
        return cols_by_table[table]

    # Defensive catch-up: fill any remaining NULL integer twins before dropping REAL columns.
    for table, real_col, nusd_col in _MIRROR_TWINS:
        cols = _cols(table)
        if real_col in cols and nusd_col in cols:
            conn.execute(
                f"UPDATE {table} SET {nusd_col} = CAST(round({real_col} * 1e9) AS INTEGER) "  # noqa: S608
                f"WHERE {nusd_col} IS NULL AND {real_col} IS NOT NULL"
            )

    # Verify steps backfill completeness before destructive removal.
    missing_steps = int(
        conn.execute(
            "SELECT COUNT(*) FROM steps WHERE paid_nusd IS NULL OR COALESCE(price_version, '') = ''"
        ).fetchone()[0]
    )
    if missing_steps:
        raise RuntimeError(
            f"{missing_steps} steps row(s) have NULL paid_nusd or empty price_version; backfill before contracting"
        )

    # Drop legacy mirror triggers before dropping REAL columns.
    for table, _, nusd_col in _MIRROR_TWINS:
        conn.execute(f"DROP TRIGGER IF EXISTS {table}_{nusd_col}_mirror_ins")
        conn.execute(f"DROP TRIGGER IF EXISTS {table}_{nusd_col}_mirror_upd")

    triage_obj = conn.execute("SELECT type FROM sqlite_master WHERE name = 'triage'").fetchone()
    recreate_triage_view = triage_obj is not None and triage_obj[0] == "view"
    if recreate_triage_view:
        conn.execute("DROP VIEW triage")

    for table, col in _DROP_COLUMNS:
        if col in _cols(table):
            conn.execute(f"ALTER TABLE {table} DROP COLUMN {col}")
            cols_by_table[table].discard(col)

    if recreate_triage_view:
        conn.execute(TRIAGE_VIEW_CONTRACT_SQL)

    target = str(db.MONEY_CONTRACT_SCHEMA)
    conn.execute(
        "UPDATE schema_meta SET value = CASE WHEN CAST(COALESCE(value, '0') AS INTEGER) < ? "
        "THEN ? ELSE value END WHERE key = 'oldest_writer'",
        (db.MONEY_CONTRACT_SCHEMA, target),
    )
