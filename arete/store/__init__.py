from __future__ import annotations

from .db import (
    LeaseFenced,
    Moved,
    NotWriter,
    forbid_writes,
    is_writer,
    mark_writer,
    one_read,
    reader,
    require_writer,
    tx,
)


def add_feed(run_id: str, kind: str, text: str) -> None:
    from . import runs

    runs.add_feed(run_id, kind, text)


__all__ = [
    "LeaseFenced",
    "Moved",
    "NotWriter",
    "add_feed",
    "forbid_writes",
    "is_writer",
    "mark_writer",
    "one_read",
    "reader",
    "require_writer",
    "tx",
]
