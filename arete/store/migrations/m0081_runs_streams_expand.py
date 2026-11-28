from __future__ import annotations

PHASE = "expand"


def apply(conn) -> None:
    stream_cols = {r[1] for r in conn.execute("PRAGMA table_info(run_streams)")}
    if "stream" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN stream TEXT NOT NULL DEFAULT ''")
    if "last_seq" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN last_seq INTEGER NOT NULL DEFAULT 0")
    if "feed_lines" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN feed_lines INTEGER NOT NULL DEFAULT 0")
    if "feed_cut" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN feed_cut INTEGER NOT NULL DEFAULT 0")
    if "expected_seq" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN expected_seq INTEGER")
    if "updated" not in stream_cols:
        conn.execute("ALTER TABLE run_streams ADD COLUMN updated TEXT NOT NULL DEFAULT ''")
    conn.execute("UPDATE run_streams SET stream = name WHERE stream = '' AND name != ''")
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS run_streams_run_stream "
        "ON run_streams (run_id, stream) WHERE stream != ''"
    )

    outbox_cols = {r[1] for r in conn.execute("PRAGMA table_info(outbox)")}
    if outbox_cols and "hold_reason" not in outbox_cols:
        conn.execute("ALTER TABLE outbox ADD COLUMN hold_reason TEXT NOT NULL DEFAULT ''")

    asks_cols = {r[1] for r in conn.execute("PRAGMA table_info(asks)")}
    if asks_cols and "try" not in asks_cols:
        conn.execute("ALTER TABLE asks ADD COLUMN try INTEGER NOT NULL DEFAULT 0")
    if asks_cols:
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS asks_one_open_attempt "
            "ON asks (run, step, try) WHERE status = 'open' AND try > 0"
        )

    queue_cols = {r[1] for r in conn.execute("PRAGMA table_info(queue)")}
    if queue_cols and "last_restart" not in queue_cols:
        conn.execute("ALTER TABLE queue ADD COLUMN last_restart TEXT NOT NULL DEFAULT ''")
