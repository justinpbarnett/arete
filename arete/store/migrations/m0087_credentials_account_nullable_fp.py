from __future__ import annotations

PHASE = "expand"
FOREIGN_KEYS_OFF = True


def apply(conn) -> None:
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'accounts'").fetchone():
        return
    saved_triggers = [
        (str(row[0]), str(row[1]))
        for row in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL AND sql LIKE '%accounts%'"
        ).fetchall()
    ]
    for name, _sql in saved_triggers:
        conn.execute(f'DROP TRIGGER IF EXISTS "{name.replace(chr(34), chr(34) * 2)}"')
    conn.execute("""
        CREATE TABLE accounts_new (
            id TEXT PRIMARY KEY,
            provider TEXT NOT NULL,
            identity TEXT NOT NULL,
            mode TEXT NOT NULL,
            holder TEXT NOT NULL,
            usage TEXT NOT NULL CHECK(usage IN ('personal', 'workspace')),
            fingerprint TEXT,
            usage_scope TEXT,
            secret_id INTEGER REFERENCES secrets(id),
            version INTEGER NOT NULL DEFAULT 1,
            created TEXT NOT NULL,
            CHECK (mode != 'subscription' OR usage = 'personal'),
            CHECK (mode != 'subscription' OR holder LIKE 'u:%'),
            UNIQUE (provider, mode, identity)
        ) STRICT
    """)
    cols = "id, provider, identity, mode, holder, usage, fingerprint, usage_scope, secret_id, version, created"
    conn.execute(f"INSERT INTO accounts_new ({cols}) SELECT {cols} FROM accounts")  # noqa: S608
    conn.execute("DROP TABLE accounts")
    conn.execute("ALTER TABLE accounts_new RENAME TO accounts")
    for _name, sql in saved_triggers:
        conn.execute(sql)
    violations = conn.execute("PRAGMA foreign_key_check").fetchall()
    if violations:
        sample = ", ".join(f"{r[0]}#{r[1]}->{r[2]}" for r in violations[:5])
        raise RuntimeError(f"foreign_key_check failed with {len(violations)} violation(s): {sample}")
