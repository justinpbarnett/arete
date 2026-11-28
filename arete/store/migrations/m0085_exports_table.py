PHASE = "expand"

SQL = """
CREATE TABLE exports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    state TEXT NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'running', 'done', 'failed')),
    format INTEGER NOT NULL DEFAULT 1 CHECK (format = 1),
    label TEXT NOT NULL DEFAULT '',
    runs_since TEXT,
    moved_to TEXT,
    created TEXT NOT NULL,
    created_by TEXT NOT NULL,
    finished TEXT,
    bytes INTEGER,
    blob TEXT,
    manifest TEXT,
    error TEXT,
    version INTEGER NOT NULL DEFAULT 1
) STRICT;
"""
