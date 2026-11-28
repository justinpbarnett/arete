from __future__ import annotations

PHASE = "expand"


def apply(conn) -> None:
    from arete.store import intake, sources

    sources.apply_actor_expand(conn)
    intake.apply_files_miner_expand(conn)
