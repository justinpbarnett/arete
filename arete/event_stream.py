from __future__ import annotations

import json
import math
import time

from . import contract, control, events, scrub
from .credential_http import problem
from .store import db as foundation


def read_page(conn, epoch, seq, selected):
    now_epoch, top, rows, reason, meta = events.scan(conn, epoch, seq, selected)
    if reason:
        return now_epoch, top, meta, {
            "events": [],
            "next": f"{now_epoch}.{seq or 0}",
            "reset": {"kind": "reset", "reason": reason},
        }
    return now_epoch, top, meta, {
        "events": [events.envelope(conn, row, now_epoch) for row in rows],
        "next": meta["head"],
        "reset": None,
    }


def page(query, *, conn=None):
    try:
        epoch, seq = events.cursor(query.get("since"))
        selected = events.filters(query)
    except ValueError as e:
        raise contract.Problem("invalid_input", str(e)) from None

    def _run(c):
        nonlocal epoch, seq
        if seq is None and query.get("idem"):
            meta = events.metadata(c)
            epoch, _ = events.cursor(meta["head"])
            seq = max(events.cursor(meta["trim"][cls])[1] for cls in selected[2])
        _, _, _, data = read_page(c, epoch, seq, selected)
        return data

    if conn is not None:
        return _run(conn)
    with foundation.one_read() as c:
        return _run(c)


def _sse_line(value: object) -> str:
    return str(value).replace("\r", " ").replace("\n", " ")


def serve(handler, query, code):
    try:
        return stream(handler, query, code)
    except (OSError, TimeoutError):
        handler.close_connection = True


def stream(handler, query, code):
    from .dashboard import Refusal

    try:
        epoch, seq = events.cursor(handler.headers.get("Last-Event-ID", query.get("since")))
        selected = events.filters(query)
        timeout = float(query.get("timeout", "25"))
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("invalid event timeout")
        timeout = min(25, timeout)
    except ValueError as e:
        raise Refusal(400, str(e)) from None
    accept = handler.headers.get("Accept", "")
    fmt = "json" if "application/json" in accept else "ndjson" if "application/x-ndjson" in accept else "sse"
    def start(content_type, instance, head, length=None):
        handler.read_seq = head
        handler.send_response(200)
        handler.send_header("Content-Type", content_type)
        handler.send_header("X-Arete-Code", code)
        if length is not None:
            handler.send_header("Content-Length", str(length))
        for key, value in (("Cache-Control", "no-store"), ("X-Accel-Buffering", "no"),
                           ("Connection", "close"), ("Arete-Instance", instance)):
            handler.send_header(key, value)
        handler.send_security_headers()
        handler.stream_headers()
        handler.connection.settimeout(30)

    started = time.monotonic()
    if seq is None and query.get("idem"):
        with foundation.one_read() as c:
            meta = events.metadata(c)
            epoch, _ = events.cursor(meta["head"])
            seq = max(events.cursor(meta["trim"][cls])[1] for cls in selected[2])
    if fmt == "json":
        while True:
            if issue := handler.stream_problem():
                raise problem(issue)
            if handler.verify_controls is not None:
                handler.verify_controls.poll()
            with foundation.one_read() as c:
                instance = foundation.metadata(c)["instance_id"]
                epoch, top, meta, page_data = read_page(c, epoch, seq, selected)
                if page_data["reset"] is not None or page_data["events"] or time.monotonic() - started >= timeout:
                    data = page_data
                else:
                    data = None
            if data is not None:
                block = scrub.text(json.dumps(data), "api", "/api/v1/events").encode()
                start("application/json", instance, meta["head"], len(block))
                handler.stream_write(block)
                return
            seq = top
            time.sleep(min(.25, max(0, timeout - (time.monotonic() - started))))

    with foundation.one_read() as c:
        instance = foundation.metadata(c)["instance_id"]
        head = events.metadata(c)["head"]
    if fmt == "sse" and seq is None:
        epoch, seq = events.cursor(head)
    with handler.event_connection() as dropped, foundation.reader(streaming=True) as c:
        start("application/x-ndjson" if fmt == "ndjson" else "text/event-stream", instance, head)

        def message(kind, data, ident=None):
            payload = _sse_line(scrub.text(json.dumps(data), "api", "/api/v1/events"))
            if fmt == "ndjson":
                handler.stream_write((payload + "\n").encode())
            else:
                frame = (f"id: {_sse_line(ident)}\n" if ident is not None else "")
                if kind in ("reset", "serve.beat") or query.get("named"):
                    frame += f"event: {_sse_line(kind)}\n"
                handler.stream_write((frame + "data: " + payload + "\n\n").encode())

        beat = started + 15
        try:
            if fmt == "sse":
                handler.stream_write(b"retry: 2000\n\n")
            while dropped is None or not dropped():
                if handler.stream_problem():
                    return
                epoch, top, rows, reason, meta = events.scan(c, epoch, seq, selected)
                if reason:
                    message("reset", {"kind": "reset", "reason": reason})
                    return
                for row in rows:
                    if handler.stream_problem():
                        return
                    position = f"{epoch}.{row['seq']}"
                    message(row["kind"], events.envelope(c, row, epoch), position)
                    if time.monotonic() >= beat:
                        message("serve.beat", {**control.serve_beat(), "kind": "serve.beat", "code": code,
                                               "head": meta["head"]}, position)
                        beat = time.monotonic() + 15
                seq = top
                if time.monotonic() >= beat:
                    message("serve.beat", {**control.serve_beat(), "kind": "serve.beat", "code": code,
                                           "head": meta["head"]}, f"{epoch}.{seq}")
                    beat = time.monotonic() + 15
                time.sleep(0.25)
        except (OSError, TimeoutError):
            return
