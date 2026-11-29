from __future__ import annotations

import http.client
import json
import os
import signal
import ssl
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager, suppress
from urllib.parse import quote, urlsplit

from . import codebase, control, leases, run_streams
from .store import db as foundation

CLAIM_STDIN_ENV = "ARETE_CLAIM_STDIN"
LINE_SHAPE = leases.LINE_SHAPE
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
_CURRENT_LOCK = threading.Lock()
_CURRENT_LEASE: AdoptedLease | None = None


def current() -> AdoptedLease | None:
    with _CURRENT_LOCK:
        return _CURRENT_LEASE


def pause_requested(run_id: str = "") -> bool:
    adopted = current()
    if adopted is None:
        return False
    if run_id and adopted.run_id and adopted.run_id != run_id:
        return False
    return adopted.pause_requested


class WorkerError(control.Refused):
    def __init__(self, status: int, code: str, message: str, *, epoch: int | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.epoch = epoch


def _check_http_token(value: str, label: str) -> str:
    if not isinstance(value, str) or any(ch in value for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"invalid {label}: contains forbidden control characters")
    return value


class WorkerClient:
    def __init__(self, base_url: str, *, timeout: float = 30.0) -> None:
        raw_url = _check_http_token(base_url, "base_url").strip()
        parsed = urlsplit(raw_url)
        scheme = (parsed.scheme or "http").lower()
        if scheme not in ("http", "https"):
            raise ValueError(f"unsupported worker URL scheme: {scheme!r}")
        if parsed.username or parsed.password:
            raise ValueError("worker URL must not include userinfo")
        try:
            parsed_port = parsed.port
        except ValueError as exc:
            raise ValueError(f"invalid worker URL port: {exc}") from None
        port = parsed_port if parsed_port is not None else (443 if scheme == "https" else 8797)
        if not 1 <= port <= 65535:
            raise ValueError(f"worker URL port out of range: {port}")
        self.scheme = scheme
        self.base_url = raw_url.rstrip("/")
        self.host = parsed.hostname or "127.0.0.1"
        self.port = port
        self.timeout = timeout

    def _connect(self, timeout: float | None = None) -> http.client.HTTPConnection:
        eff_timeout = self.timeout if timeout is None else timeout
        if self.scheme == "https":
            return http.client.HTTPSConnection(
                self.host,
                self.port,
                timeout=eff_timeout,
                context=ssl.create_default_context(),
            )
        return http.client.HTTPConnection(self.host, self.port, timeout=eff_timeout)

    def request_bytes(
        self,
        method: str,
        path: str,
        payload: bytes | None,
        *,
        content_type: str = "application/json",
        bearer: str,
        lease_header: str = "",
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict]:
        _check_http_token(method, "method")
        _check_http_token(path, "path")
        _check_http_token(bearer, "bearer")
        _check_http_token(content_type, "content_type")
        headers: dict[str, str] = {
            "Accept": "application/json",
            "Authorization": f"Bearer {bearer}",
        }
        if lease_header:
            _check_http_token(lease_header, "lease_header")
            headers["X-Arete-Lease"] = lease_header
        if extra_headers:
            for k, v in extra_headers.items():
                ks = _check_http_token(str(k), "header name")
                if ":" in ks or any(ch.isspace() for ch in ks):
                    raise ValueError(f"invalid header name: {ks!r}")
                headers[ks] = _check_http_token(str(v), f"header {ks}")
        if payload is not None:
            headers["Content-Type"] = content_type
            headers["Content-Length"] = str(len(payload))
        conn = self._connect(timeout=timeout)
        with closing(conn):
            conn.request(method, path, payload, headers)
            with conn.getresponse() as resp:
                raw = resp.read(MAX_RESPONSE_BYTES + 1)
                if len(raw) > MAX_RESPONSE_BYTES:
                    raise WorkerError(resp.status, "body_too_large", "Worker listener response exceeded size limit.")
                try:
                    data = json.loads(raw.decode("utf-8")) if raw else {}
                except ValueError:
                    data = {"error": raw.decode("utf-8", errors="replace")}
                return resp.status, data if isinstance(data, dict) else {}

    def request(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        *,
        bearer: str,
        lease_header: str = "",
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict]:
        payload = json.dumps(body, default=str).encode("utf-8") if body is not None else None
        return self.request_bytes(
            method,
            path,
            payload,
            content_type="application/json",
            bearer=bearer,
            lease_header=lease_header,
            extra_headers=extra_headers,
            timeout=timeout,
        )

    def claim(
        self,
        claim_token: str,
        *,
        engine_sha: str,
        line_shape: str = LINE_SHAPE,
        schema_version: int | None = None,
        pid: int | None = None,
        node: str = "worker",
    ) -> dict:
        body: dict[str, object] = {
            "engine_sha": engine_sha,
            "line_shape": line_shape,
            "node": node,
        }
        if schema_version is not None:
            body["schema_version"] = int(schema_version)
        if pid is not None:
            body["pid"] = int(pid)
        status, data = self.request("POST", "/api/v1/leases", body, bearer=claim_token)
        if status == 410:
            raise foundation.LeaseFenced(
                str(data.get("code") or "lease_fenced"),
                epoch=data.get("epoch"),
            )
        if status not in (200, 201):
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("error") or data))
        return data

    def heartbeat(
        self,
        lease_label: str,
        token: str,
        lease_header: str,
        *,
        hold_seconds: float = 0.0,
        node: str = "worker",
    ) -> tuple[int, dict]:
        timeout = max(5.0, float(hold_seconds) + 10.0)
        return self.request(
            "POST",
            f"/api/v1/leases/{quote(lease_label, safe='')}/heartbeat",
            {"hold_seconds": float(hold_seconds), "node": node},
            bearer=token,
            lease_header=lease_header,
            timeout=timeout,
        )

    def release(
        self,
        lease_label: str,
        token: str,
        lease_header: str,
        *,
        outcome: str = "released",
        node: str = "worker",
        streams: dict[str, int] | None = None,
    ) -> tuple[int, dict]:
        body: dict[str, object] = {"outcome": outcome, "node": node}
        if streams is not None:
            body["streams"] = streams
        return self.request(
            "POST",
            f"/api/v1/leases/{quote(lease_label, safe='')}/release",
            body,
            bearer=token,
            lease_header=lease_header,
        )

    def append_lines(
        self,
        run_id: str,
        token: str,
        lease_header: str,
        *,
        stream: str,
        items: list[dict],
        filename: str = "",
        node: str = "worker",
    ) -> tuple[int, dict]:
        body: dict[str, object] = {"stream": stream, "items": items, "node": node}
        if filename:
            body["filename"] = filename
        return self.request(
            "POST",
            f"/api/v1/runs/{quote(run_id, safe='')}/lines",
            body,
            bearer=token,
            lease_header=lease_header,
        )

    def report_step(
        self,
        run_id: str,
        node: str,
        try_no: int,
        body: dict,
        token: str,
        lease_header: str,
    ) -> tuple[int, dict]:
        return self.request(
            "PUT",
            f"/api/v1/runs/{quote(run_id, safe='')}/steps/{quote(node, safe='')}/{int(try_no)}",
            body,
            bearer=token,
            lease_header=lease_header,
        )

    def place_step(
        self,
        run_id: str,
        node: str,
        try_no: int,
        body: dict,
        token: str,
        lease_header: str,
    ) -> tuple[int, dict]:
        return self.request(
            "POST",
            f"/api/v1/runs/{quote(run_id, safe='')}/steps/{quote(node, safe='')}/{int(try_no)}/place",
            body,
            bearer=token,
            lease_header=lease_header,
            timeout=90.0,
        )

    def note_run(self, run_id: str, body: dict, token: str, lease_header: str) -> tuple[int, dict]:
        return self.request(
            "POST",
            f"/api/v1/runs/{quote(run_id, safe='')}/note",
            body,
            bearer=token,
            lease_header=lease_header,
        )

    def settle_run(self, run_id: str, body: dict, token: str, lease_header: str) -> tuple[int, dict]:
        return self.request(
            "POST",
            f"/api/v1/runs/{quote(run_id, safe='')}/settle",
            body,
            bearer=token,
            lease_header=lease_header,
        )

    def issue_ask_token(
        self,
        run_id: str,
        step: str,
        try_no: int,
        token: str,
        lease_header: str,
    ) -> tuple[int, dict]:
        return self.request(
            "POST",
            f"/api/v1/runs/{quote(run_id, safe='')}/ask-tokens",
            {"step": step, "try": max(1, int(try_no or 1)), "node": step},
            bearer=token,
            lease_header=lease_header,
        )

    def claim_queue(self, item_id: int, token: str, lease_header: str, *, node: str = "worker") -> tuple[int, dict]:
        return self.request(
            "POST",
            f"/api/v1/queue/{int(item_id)}/claim",
            {"node": node},
            bearer=token,
            lease_header=lease_header,
        )

    def post_outbox(self, body: dict, token: str, lease_header: str) -> tuple[int, dict]:
        return self.request(
            "POST",
            "/api/v1/outbox",
            body,
            bearer=token,
            lease_header=lease_header,
        )


class AdoptedLease:
    def __init__(
        self,
        client: WorkerClient,
        *,
        lease_id: int,
        epoch: int,
        run_id: str,
        token: str,
        header: str,
        heartbeat_seconds: float,
    ) -> None:
        self.client = client
        self.lease_id = lease_id
        self.epoch = epoch
        self.run_id = run_id
        self.token = token
        self.header = header
        self.heartbeat_seconds = max(0.05, min(float(leases.RENEW_SECONDS), float(heartbeat_seconds)))
        self.lost = False
        self.closed = False
        self.pause_ref = ""
        self._pause_requested = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.spool = run_streams.SpoolSender(client, run_id, token, header)

    @property
    def pause_requested(self) -> bool:
        return self._pause_requested.is_set()

    @property
    def label(self) -> str:
        return f"L-{self.lease_id}"

    def _retry_http(self, call, *, retry_seconds: float = 120.0) -> tuple[int, dict]:
        deadline = time.monotonic() + retry_seconds
        backoff = 0.05
        while True:
            try:
                status, data = call()
            except (OSError, http.client.HTTPException):
                if self.lost or self._stop.is_set() or time.monotonic() >= deadline:
                    raise
                time.sleep(backoff)
                backoff = min(0.5, backoff * 2)
                continue
            if status == 410:
                self.lost = True
                raise foundation.LeaseFenced(
                    str(data.get("code") or "lease_fenced"),
                    lease_id=self.lease_id,
                    epoch=data.get("epoch") or self.epoch,
                    run_id=self.run_id,
                )
            if status >= 500 and not self.lost and time.monotonic() < deadline:
                time.sleep(backoff)
                backoff = min(0.5, backoff * 2)
                continue
            return status, data

    def start(self) -> None:
        self.spool.start()
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"worker-lease-{self.lease_id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self.spool.stop()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=2)

    def spool_line(self, stream: str, item: dict, *, filename: str = "") -> int:
        return self.spool.enqueue(stream, item, filename=filename)

    def note(self, **payload: object) -> dict:
        status, data = self._retry_http(
            lambda: self.client.note_run(self.run_id, payload, self.token, self.header)
        )
        if status != 200:
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return data

    def report_step(self, node: str, try_no: int, body: dict) -> dict:
        status, data = self._retry_http(
            lambda: self.client.report_step(self.run_id, node, try_no, body, self.token, self.header)
        )
        if status != 200:
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return data

    def place_step(self, node: str, try_no: int, body: dict) -> dict:
        status, data = self._retry_http(
            lambda: self.client.place_step(self.run_id, node, try_no, body, self.token, self.header)
        )
        if status not in (200, 201):
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return data

    def settle(self, status_name: str, **payload: object) -> dict | None:
        self.spool.flush(timeout=120.0)
        body = {"status": status_name, **payload}
        status, data = self._retry_http(
            lambda: self.client.settle_run(self.run_id, body, self.token, self.header)
        )
        if status == 409 and data.get("code") == "invalid_state":
            return None
        if status != 200:
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return data.get("run")

    def issue_ask_token(self, step: str, try_no: int = 1) -> tuple[str, str]:
        status, data = self._retry_http(
            lambda: self.client.issue_ask_token(self.run_id, step, try_no, self.token, self.header)
        )
        if status not in (200, 201):
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        if not data.get("token"):
            raise WorkerError(502, "invalid_input", "Worker listener returned no ask token.")
        return str(data["token"]), self.client.base_url

    def claim_queue(self, item_id: int, *, node: str = "worker") -> bool:
        status, data = self._retry_http(
            lambda: self.client.claim_queue(item_id, self.token, self.header, node=node)
        )
        if status != 200:
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return bool(data.get("claimed"))

    def post_outbox(self, _payload: dict | None = None, /, **fields) -> dict:
        payload = {**(_payload or {}), **fields}
        status, data = self._retry_http(
            lambda: self.client.post_outbox(payload, self.token, self.header)
        )
        if status not in (200, 201):
            raise WorkerError(status, str(data.get("code") or "invalid_input"), str(data.get("detail") or data.get("error") or data))
        return data

    def _heartbeat_loop(self) -> None:
        hold = min(leases.HEARTBEAT_HOLD_SECONDS, self.heartbeat_seconds)
        while not self._stop.is_set() and not self.closed:
            try:
                status, data = self.client.heartbeat(
                    self.label,
                    self.token,
                    self.header,
                    hold_seconds=hold,
                )
            except (OSError, http.client.HTTPException):
                if self._stop.wait(timeout=min(1.0, self.heartbeat_seconds)):
                    return
                continue
            if self._stop.is_set() or self.closed:
                return
            if status == 410:
                self.lost = True
                with suppress(OSError):
                    os.kill(os.getpid(), signal.SIGTERM)
                # If SIGTERM is caught/delayed by cleanup, force termination so a fenced worker never lingers.
                if not self._stop.wait(timeout=2.0):
                    with suppress(OSError):
                        os.kill(os.getpid(), signal.SIGTERM)
                    if not self._stop.wait(timeout=1.0):
                        os._exit(143)
                return
            if status == 200:
                controls = data.get("controls") or ()
                if data.get("stop_asked") or any(ctrl.get("kind") == "stop" for ctrl in controls):
                    with suppress(OSError):
                        os.kill(os.getpid(), signal.SIGTERM)
                    return
                for ctrl in controls:
                    if ctrl.get("kind") == "pause":
                        payload = ctrl.get("payload")
                        self.pause_ref = str(payload.get("ref") or "") if isinstance(payload, dict) else ""
                        self._pause_requested.set()
            if self._stop.wait(timeout=min(1.0, self.heartbeat_seconds)):
                return

    def release(self, outcome: str = "released") -> None:
        if self.closed:
            return
        self.closed = True
        self._stop.set()
        released_ok = False
        if not self.lost:
            self.spool.flush(timeout=120.0)
            streams = self.spool.expected_seqs()
            with suppress(OSError, http.client.HTTPException):
                st, _ = self.client.release(
                    self.label, self.token, self.header, outcome=outcome, streams=streams,
                )
                released_ok = st == 200
        self.stop()
        if released_ok:
            self.spool.cleanup()
        foundation.clear_lease_fence(self.lease_id)


def _read_claim_envelope() -> dict | None:
    if os.environ.pop(CLAIM_STDIN_ENV, None) != "1":
        return None
    try:
        raw = sys.stdin.readline()
    except (OSError, ValueError):
        return None
    if not raw or not raw.strip():
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


@contextmanager
def adopted_envelope(envelope: dict | None) -> Iterator[AdoptedLease | None]:
    global _CURRENT_LEASE
    if envelope is None:
        yield None
        return
    claim_token = str(envelope.get("claim_token") or "").strip()
    worker_url = str(envelope.get("worker_url") or "").strip()
    run_id = str(envelope.get("run_id") or "").strip()
    if not claim_token or not worker_url:
        yield None
        return
    foundation.forbid_writes()
    client = WorkerClient(worker_url)
    claimed = client.claim(
        claim_token,
        engine_sha=codebase.STAMP or codebase.load(),
        line_shape=LINE_SHAPE,
        schema_version=foundation.LATEST,
        pid=os.getpid(),
    )
    lease_doc = claimed["lease"]
    lease_id = leases.parse_id(str(lease_doc["id"]))
    if lease_id is None:
        raise control.Refused(f"invalid lease id from worker listener: {lease_doc.get('id')!r}")
    epoch = int(lease_doc["epoch"])
    resolved_run_id = str(lease_doc.get("run_id") or run_id)
    adopted = AdoptedLease(
        client,
        lease_id=lease_id,
        epoch=epoch,
        run_id=resolved_run_id,
        token=str(claimed["token"]),
        header=str(claimed["header"]),
        heartbeat_seconds=float(claimed.get("heartbeat_seconds") or leases.RENEW_SECONDS),
    )
    if resolved_run_id:
        foundation.register_lease_fence(lease_id, epoch, resolved_run_id)
    with _CURRENT_LOCK:
        _CURRENT_LEASE = adopted
    adopted.start()
    try:
        yield adopted
    finally:
        adopted.release()
        with _CURRENT_LOCK:
            if _CURRENT_LEASE is adopted:
                _CURRENT_LEASE = None


@contextmanager
def adopted_if_present() -> Iterator[AdoptedLease | None]:
    with adopted_envelope(_read_claim_envelope()) as adopted:
        yield adopted
