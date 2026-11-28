from __future__ import annotations

from pathlib import Path

from arete import paths

PHASE = "backfill"


def apply(conn) -> None:
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'runs'").fetchone():
        return
    cols = {r[1] for r in conn.execute("PRAGMA table_info(runs)")}
    if "log" not in cols:
        return
    state_root = paths.STATE_DIR.resolve(strict=False)
    updates: list[tuple[str, str]] = []
    for row in conn.execute("SELECT id, log FROM runs WHERE log IS NOT NULL AND log != ''"):
        raw = str(row["log"])
        if not raw.startswith("~") and not Path(raw).is_absolute():
            continue
        expanded = paths.expand(raw).resolve(strict=False)
        if expanded.is_relative_to(state_root):
            rel = expanded.relative_to(state_root).as_posix()
            if rel != raw:
                updates.append((rel, str(row["id"])))
    if updates:
        conn.executemany("UPDATE runs SET log = ? WHERE id = ?", updates)
