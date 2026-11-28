from __future__ import annotations

PHASE = "expand"


def apply(conn) -> None:
    from arete.store import loops, sources, triage

    loops.apply_marks_expand(conn)
    sources.apply_cutover_expand(conn)
    triage.rename_legacy_triage_cursors(conn)
    sources.import_legacy_side_files(conn)
