from __future__ import annotations

import base64
import contextlib
import hashlib
import http.client
import json
import os
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import TextIO
from urllib.parse import quote, urlsplit

BACKOFF = (1.0, 2.0, 4.0, 10.0)
BATCH_LIMIT = 250
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
MAX_MCP_LINE_BYTES = 4 * 1024 * 1024
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
STOP_GRACE_SECONDS = 5.0
ANSWERED_QUIET_SECONDS = 5.0
DEFAULT_HEARTBEAT_SECONDS = 20.0
DEFAULT_ASK_TOOL = "ask_owner"
DEFAULT_ASK_SERVER = "arete"
DEFAULT_ASK_SENT = (
    "Sent to the owner. Finish what does not depend on the answer, then end your turn. "
    "This session resumes with the answers."
)
DEFAULT_ASK_DESCRIPTION = "Ask the owner of this run something only they can answer."
DEFAULT_ASK_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "questions": {"type": "array", "minItems": 1},
        "why": {"type": "string"},
        "tried": {"type": "string"},
    },
    "required": ["questions", "why", "tried"],
}
STRIPPED_CHILD_ENV = frozenset((
    "ARETE_WORKER_URL",
    "ARETE_WORKER_CA",
    "ARETE_CLAIM_TOKEN",
    "ARETE_LEASE_TOKEN",
    "ARETE_ENGINE_SHA",
    "ARETE_ASK_TOKEN",
    "ARETE_ASK_URL",
    "ARETE_ASK_RUN",
    "ARETE_ASK_STEP",
    "ARETE_ASK_TRY",
    "ARETE_ASK_SPEC",
))
_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._:-]+")


def _worker_root() -> Path:
    return Path.home() / ".arete-worker"


def _safe_segment(value: str) -> str:
    cleaned = _SAFE_SEGMENT_RE.sub("_", value.strip())
    while ".." in cleaned:
        cleaned = cleaned.replace("..", "_")
    return cleaned.lstrip(".") or "default"


def _scoped_env(extra: dict[str, str] | None = None, *, drop: frozenset[str] = STRIPPED_CHILD_ENV) -> dict[str, str]:
    env: dict[str, str] = {}
    for key in tuple(os.environ):
        if key in drop:
            continue
        val = os.environ.get(key)
        if val is not None:
            env[key] = val
    if extra:
        for key, val in extra.items():
            if key in drop:
                continue
            env[key] = str(val)
    return env


def _tls_context() -> ssl.SSLContext:
    ca_file = os.environ.get("ARETE_WORKER_CA", "").strip()
    if ca_file and Path(ca_file).is_file():
        return ssl.create_default_context(cafile=ca_file)
    return ssl.create_default_context()


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 30.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def _check_http_token(value: str, label: str) -> str:
    if not isinstance(value, str) or any(ch in value for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"invalid {label}: contains forbidden control characters")
    return value


class Transport:
    def __init__(self, base_url: str, *, timeout: float = 30.0) -> None:
        raw_url = _check_http_token(base_url, "base_url").strip()
        self.base_url = raw_url.rstrip("/")
        self.timeout = timeout
        if self.base_url.startswith("unix:"):
            raw_path = self.base_url[len("unix:"):]
            if raw_path.startswith("///"):
                raw_path = raw_path[2:]
            if not raw_path or "\x00" in raw_path:
                raise ValueError("invalid unix socket worker URL")
            self.scheme = "unix"
            self.socket_path = raw_path
            self.host = "localhost"
            self.port = 0
        else:
            parsed = urlsplit(self.base_url)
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
            self.socket_path = ""
            self.host = parsed.hostname or "127.0.0.1"
            self.port = port

    def _connect(self, timeout: float | None = None) -> http.client.HTTPConnection:
        eff_timeout = self.timeout if timeout is None else timeout
        if self.scheme == "unix":
            return UnixHTTPConnection(self.socket_path, timeout=eff_timeout)
        if self.scheme == "https":
            return http.client.HTTPSConnection(
                self.host,
                self.port,
                timeout=eff_timeout,
                context=_tls_context(),
            )
        if self.scheme == "http":
            return http.client.HTTPConnection(self.host, self.port, timeout=eff_timeout)
        raise ValueError(f"unsupported worker URL scheme: {self.scheme!r}")

    def request_bytes(
        self,
        method: str,
        path: str,
        payload: bytes | None,
        *,
        content_type: str = "application/json",
        bearer: str = "",
        lease_header: str = "",
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict[str, object]]:
        _check_http_token(method, "method")
        _check_http_token(path, "path")
        _check_http_token(content_type, "content_type")
        headers: dict[str, str] = {"Accept": "application/json"}
        if bearer:
            headers["Authorization"] = f"Bearer {_check_http_token(bearer, 'bearer')}"
        if lease_header:
            headers["X-Arete-Lease"] = _check_http_token(lease_header, "lease_header")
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
        with contextlib.closing(conn):
            conn.request(method, path, payload, headers)
            with conn.getresponse() as resp:
                raw = resp.read(MAX_RESPONSE_BYTES + 1)
                if len(raw) > MAX_RESPONSE_BYTES:
                    raise http.client.HTTPException("response exceeded maximum allowed size")
                try:
                    data = json.loads(raw.decode("utf-8")) if raw else {}
                except ValueError:
                    data = {"error": raw.decode("utf-8", errors="replace")}
                return resp.status, data if isinstance(data, dict) else {}

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, object] | None = None,
        *,
        bearer: str = "",
        lease_header: str = "",
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict[str, object]]:
        payload = json.dumps(body, ensure_ascii=False, default=str).encode("utf-8") if body is not None else None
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


class DeviceSpool:
    def __init__(
        self,
        transport: Transport,
        run_id: str,
        token: str,
        lease_header: str,
        *,
        node: str = "device-worker",
        spool_dir: Path | None = None,
    ) -> None:
        self.transport = transport
        self.run_id = run_id
        self.token = token
        self.lease_header = lease_header
        self.node = node
        self.spool_dir = spool_dir or (_worker_root() / _safe_segment(run_id))
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._next_seq: dict[str, int] = {}
        self._acked_seq: dict[str, int] = {}
        self._filenames: dict[str, str] = {}
        self._pending: dict[str, list[dict[str, object]]] = {}
        self._stop = threading.Event()
        self._lost = False
        self._thread: threading.Thread | None = None

    def spool_file(self, stream: str) -> Path:
        digest = hashlib.sha256(stream.encode("utf-8", errors="replace")).hexdigest()[:8]
        return self.spool_dir / f"{_safe_segment(stream)}-{digest}.jsonl"

    def start(self) -> None:
        with self._lock:
            if self._thread is not None:
                return
            self._thread = threading.Thread(target=self._run, name="device-worker-spool", daemon=True)
            self._thread.start()

    def enqueue(self, stream: str, item: dict[str, object], *, filename: str = "") -> int:
        with self._lock:
            seq = self._next_seq.get(stream, 0) + 1
            self._next_seq[stream] = seq
            if filename:
                self._filenames[stream] = filename
            entry: dict[str, object] = {**item, "seq": seq}
            self.spool_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
            path = self.spool_file(stream)
            if path.is_symlink():
                raise OSError(f"refusing symlink spool file: {path}")
            record_line = {"stream": stream, **entry}
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | _O_NOFOLLOW, 0o600)
            try:
                os.write(fd, (json.dumps(record_line, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            finally:
                os.close(fd)
            self._pending.setdefault(stream, []).append(entry)
            self._cond.notify_all()
            return seq

    def expected_seqs(self) -> dict[str, int]:
        with self._lock:
            return dict(self._next_seq)

    def _has_pending_locked(self) -> bool:
        return any(self._pending.get(s) for s in self._pending)

    def flush(self, timeout: float = 120.0) -> bool:
        deadline = time.monotonic() + float(timeout)
        with self._lock:
            self._cond.notify_all()
            while self._has_pending_locked() and not self._lost:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(0.2, remaining))
            return not self._has_pending_locked()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._cond.notify_all()
            th = self._thread
        if th is not None and th is not threading.current_thread():
            th.join(timeout=5.0)

    def _reload_from_spool(self, stream: str, from_seq: int) -> list[dict[str, object]]:
        path = self.spool_file(stream)
        if path.is_symlink() or not path.is_file():
            return []
        reloaded: list[dict[str, object]] = []
        for raw in path.read_text(encoding="utf-8", errors="replace").split("\n"):
            if not raw.strip():
                continue
            with contextlib.suppress(ValueError):
                row = json.loads(raw)
                if (
                    isinstance(row, dict)
                    and row.get("stream") == stream
                    and type(row.get("seq")) is int
                    and int(row["seq"]) >= from_seq
                ):
                    row.pop("stream", None)
                    reloaded.append(row)
        reloaded.sort(key=lambda x: int(x.get("seq") or 0))
        return reloaded

    def _query_last_seq(self, stream: str) -> int | None:
        encoded = quote(self.run_id, safe="")
        try:
            status, data = self.transport.request(
                "POST",
                f"/api/v1/runs/{encoded}/lines",
                {"stream": stream, "items": [], "node": self.node},
                bearer=self.token,
                lease_header=self.lease_header,
                timeout=10.0,
            )
        except (OSError, http.client.HTTPException):
            return None
        if status == 200 and isinstance(data.get("last_seq"), int):
            return int(data["last_seq"])
        return None

    def _send_batch(self, stream: str, batch: list[dict[str, object]], filename: str) -> tuple[int, dict[str, object]]:
        encoded = quote(self.run_id, safe="")
        payload: dict[str, object] = {"stream": stream, "items": batch, "node": self.node}
        if filename:
            payload["filename"] = filename
        return self.transport.request(
            "POST",
            f"/api/v1/runs/{encoded}/lines",
            payload,
            bearer=self.token,
            lease_header=self.lease_header,
            timeout=10.0,
        )

    def _run(self) -> None:
        backoff = 0.05
        had_drop = False
        last_gap: tuple[str, int] | None = None
        gap_repeats = 0
        while True:
            with self._lock:
                while not self._has_pending_locked() and not self._stop.is_set() and not self._lost:
                    self._cond.wait(timeout=0.5)
                if self._lost or (self._stop.is_set() and not self._has_pending_locked()):
                    return
                chosen = next((s for s, items in self._pending.items() if items), None)
                if chosen is None:
                    continue
                batch = list(self._pending[chosen][:BATCH_LIMIT])
                filename = self._filenames.get(chosen, "")

            if had_drop:
                srv_last = self._query_last_seq(chosen)
                if srv_last is not None:
                    reloaded = self._reload_from_spool(chosen, srv_last + 1)
                    with self._lock:
                        self._acked_seq[chosen] = max(self._acked_seq.get(chosen, 0), srv_last)
                        self._pending[chosen] = reloaded
                        batch = list(reloaded[:BATCH_LIMIT])
                        self._cond.notify_all()
                    had_drop = False
                    if not batch:
                        continue

            try:
                status, data = self._send_batch(chosen, batch, filename)
            except (OSError, http.client.HTTPException):
                had_drop = True
                with self._lock:
                    self._cond.wait(timeout=backoff)
                backoff = min(1.0, backoff * 2)
                continue

            if status == 200:
                backoff = 0.05
                had_drop = False
                last_gap = None
                gap_repeats = 0
                acked = int(data.get("last_seq") or batch[-1]["seq"])
                with self._lock:
                    self._acked_seq[chosen] = max(self._acked_seq.get(chosen, 0), acked)
                    self._pending[chosen] = [
                        item for item in self._pending.get(chosen, []) if int(item["seq"]) > acked
                    ]
                    self._cond.notify_all()
            elif status == 409 and data.get("code") == "seq_gap":
                raw_exp = data.get("expected_seq")
                expected = int(raw_exp) if type(raw_exp) is int and raw_exp >= 1 else 1
                reloaded = self._reload_from_spool(chosen, expected)
                gap_key = (chosen, expected)
                if gap_key == last_gap:
                    gap_repeats += 1
                else:
                    last_gap = gap_key
                    gap_repeats = 1
                unrecoverable = not reloaded or int(reloaded[0]["seq"]) > expected
                with self._lock:
                    self._pending[chosen] = [] if (unrecoverable and gap_repeats >= 3) else reloaded
                    self._cond.notify_all()
                if gap_repeats >= 2 or unrecoverable:
                    with self._lock:
                        self._cond.wait(timeout=backoff)
                    backoff = min(1.0, backoff * 2)
            elif status == 410:
                with self._lock:
                    self._lost = True
                    self._cond.notify_all()
                return
            elif status >= 500 or status in (408, 429):
                had_drop = True
                with self._lock:
                    self._cond.wait(timeout=backoff)
                backoff = min(1.0, backoff * 2)
            else:
                with self._lock:
                    max_seq = int(batch[-1]["seq"])
                    self._pending[chosen] = [
                        item for item in self._pending.get(chosen, []) if int(item["seq"]) > max_seq
                    ]
                    self._cond.notify_all()


def _write_private_file(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    if path.is_symlink():
        raise OSError(f"refusing symlink path: {path}")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_NOFOLLOW, 0o600)
    try:
        view = memoryview(data)
        written = 0
        while written < len(data):
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError("short write")
            written += n
    finally:
        os.close(fd)


def _rewrite_mcp_config(
    argv: list[str],
    *,
    worker_url: str,
    ask_spec_path: Path | None,
) -> list[str]:
    updated = list(argv)
    for idx, item in enumerate(updated):
        if item != "--mcp-config" or idx + 1 >= len(updated):
            continue
        raw = updated[idx + 1]
        try:
            parsed = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(parsed, dict):
            continue
        servers = parsed.get("mcpServers")
        if not isinstance(servers, dict):
            continue
        entry = servers.get(DEFAULT_ASK_SERVER)
        if not isinstance(entry, dict):
            continue
        entry = dict(entry)
        raw_args = entry.get("args")
        if isinstance(raw_args, list) and raw_args:
            args_list = list(raw_args)
            if isinstance(args_list[0], str) and args_list[0].startswith("~"):
                args_list[0] = os.path.expanduser(args_list[0])
            entry["args"] = args_list
        if isinstance(entry.get("command"), str) and entry["command"].startswith("~"):
            entry["command"] = os.path.expanduser(entry["command"])
        raw_env = entry.get("env")
        env_map: dict[str, str] = {
            str(k): str(v) for k, v in raw_env.items() if k not in ("ARETE_LEASE_TOKEN", "ARETE_CLAIM_TOKEN")
        } if isinstance(raw_env, dict) else {}
        if worker_url:
            env_map["ARETE_WORKER_URL"] = worker_url
        if ask_spec_path is not None:
            env_map["ARETE_ASK_SPEC"] = str(ask_spec_path)
        entry["env"] = env_map
        servers = dict(servers)
        servers[DEFAULT_ASK_SERVER] = entry
        parsed = {**parsed, "mcpServers": servers}
        updated[idx + 1] = json.dumps(parsed)
    return updated


def _terminate_group(proc: subprocess.Popen[bytes], *, grace: float = STOP_GRACE_SECONDS) -> None:
    if proc.poll() is not None:
        return
    with contextlib.suppress(ProcessLookupError, OSError):
        os.killpg(proc.pid, signal.SIGTERM)
    deadline = time.monotonic() + max(0.0, grace)
    while proc.poll() is None and time.monotonic() < deadline:
        time.sleep(0.05)
    if proc.poll() is None:
        with contextlib.suppress(ProcessLookupError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=2.0)


def _retry_request(
    transport: Transport,
    method: str,
    path: str,
    body: dict[str, object] | None,
    *,
    bearer: str,
    lease_header: str = "",
    retry_seconds: float = 120.0,
    stop_event: threading.Event | None = None,
) -> tuple[int, dict[str, object]]:
    deadline = time.monotonic() + retry_seconds
    attempt = 0
    while True:
        try:
            status, data = transport.request(
                method,
                path,
                body,
                bearer=bearer,
                lease_header=lease_header,
                timeout=15.0,
            )
        except (OSError, http.client.HTTPException):
            if (stop_event and stop_event.is_set()) or time.monotonic() >= deadline:
                raise
            delay = min(0.2 * (2 ** min(attempt, 4)), max(0.05, deadline - time.monotonic()))
            attempt += 1
            time.sleep(delay)
            continue
        if status >= 500 and not (stop_event and stop_event.is_set()) and time.monotonic() < deadline:
            delay = min(0.2 * (2 ** min(attempt, 4)), max(0.05, deadline - time.monotonic()))
            attempt += 1
            time.sleep(delay)
            continue
        return status, data


def _is_result_line(line: str) -> bool:
    stripped = line.strip()
    if not stripped.startswith("{"):
        return False
    try:
        parsed = json.loads(stripped)
    except ValueError:
        return False
    return isinstance(parsed, dict) and parsed.get("type") == "result"


def _detach_session() -> bool:
    """Fork and start a new session with os.setsid(). Returns True in child, False in parent."""
    r_fd, w_fd = os.pipe()
    pid = os.fork()
    if pid > 0:
        os.close(w_fd)
        chunks: list[bytes] = []
        while True:
            part = os.read(r_fd, 64)
            if not part:
                break
            chunks.append(part)
        os.close(r_fd)
        started = b"".join(chunks).decode("utf-8", errors="replace").strip() or str(pid)
        sys.stdout.write(f"started: {started}\n")
        sys.stdout.flush()
        os._exit(0)
    os.close(r_fd)
    os.setsid()
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    devnull = os.open(os.devnull, os.O_RDWR)
    try:
        os.dup2(devnull, 0)
        os.dup2(devnull, 1)
        os.dup2(devnull, 2)
    finally:
        if devnull > 2:
            os.close(devnull)
    with contextlib.suppress(OSError):
        os.write(w_fd, f"{os.getpid()}\n".encode())
    os.close(w_fd)
    return True


def _run_worker(claim_token: str, worker_url: str, engine_sha: str) -> int:
    transport = Transport(worker_url)
    claim_body: dict[str, object] = {
        "engine_sha": engine_sha or "device-worker",
        "line_shape": "v1",
        "pid": os.getpid(),
        "node": "device-worker",
    }
    status, claimed = _retry_request(
        transport,
        "POST",
        "/api/v1/leases",
        claim_body,
        bearer=claim_token,
        retry_seconds=60.0,
    )
    if status not in (200, 201):
        return 1

    lease_doc = claimed.get("lease")
    if not isinstance(lease_doc, dict):
        return 1
    lease_label = str(lease_doc.get("id") or "")
    lease_token = str(claimed.get("token") or "")
    lease_header = str(claimed.get("header") or "")
    heartbeat_seconds = float(claimed.get("heartbeat_seconds") or DEFAULT_HEARTBEAT_SECONDS)
    spec = claimed.get("spec")
    if not isinstance(spec, dict):
        return 1

    run_id = str(spec.get("run_id") or lease_doc.get("run_id") or "")
    node = str(spec.get("node") or "agent")
    try_no = max(1, int(spec.get("try") or 1))
    argv = [str(x) for x in (spec.get("argv") or ())]
    cwd = os.path.expanduser(str(spec.get("cwd") or "~"))
    raw_env = spec.get("env")
    extra_env = {str(k): str(v) for k, v in raw_env.items()} if isinstance(raw_env, dict) else {}
    stdin_b64 = str(spec.get("stdin_b64") or "")
    try:
        stdin_bytes = base64.b64decode(stdin_b64, validate=True) if stdin_b64 else b""
    except ValueError:
        stdin_bytes = b""
    timeout = float(spec.get("timeout") or 1800.0)
    merge_stderr = bool(spec.get("merge_stderr", False))
    settle_answer = bool(spec.get("settle_answer", False))
    stream = str(spec.get("stream") or f"record:{node}-{try_no}")
    filename = str(spec.get("filename") or "")
    retain_turn = bool(spec.get("retain_turn", False))
    turn_dir_raw = str(spec.get("turn_dir") or "")
    if "\x00" in turn_dir_raw:
        return 1
    turn_dir = (
        Path(os.path.expanduser(turn_dir_raw))
        if turn_dir_raw
        else (_worker_root() / _safe_segment(run_id) / "turns" / f"{_safe_segment(node)}-{try_no}")
    )

    ask_spec_path: Path | None = None
    ask_spec = spec.get("ask_spec")
    if isinstance(ask_spec, dict):
        ask_spec_path = _worker_root() / _safe_segment(run_id) / "ask-spec.json"
        _write_private_file(ask_spec_path, json.dumps(ask_spec, ensure_ascii=False).encode("utf-8"))

    argv = _rewrite_mcp_config(argv, worker_url=worker_url, ask_spec_path=ask_spec_path)

    stop_event = threading.Event()
    fenced_event = threading.Event()

    def _on_term(_sig: int, _frame: object) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _on_term)

    def _heartbeat_loop() -> None:
        hold = min(20.0, max(1.0, heartbeat_seconds))
        while not stop_event.is_set() and not fenced_event.is_set():
            try:
                hb_status, hb_data = transport.request(
                    "POST",
                    f"/api/v1/leases/{quote(lease_label, safe='')}/heartbeat",
                    {"hold_seconds": hold, "node": node},
                    bearer=lease_token,
                    lease_header=lease_header,
                    timeout=hold + 10.0,
                )
            except (OSError, http.client.HTTPException):
                if stop_event.wait(timeout=min(1.0, heartbeat_seconds)):
                    return
                continue
            if hb_status == 410:
                fenced_event.set()
                stop_event.set()
                return
            if hb_status == 200:
                controls = hb_data.get("controls")
                stop_ctrl = isinstance(controls, list) and any(
                    isinstance(ctrl, dict) and ctrl.get("kind") == "stop" for ctrl in controls
                )
                if hb_data.get("stop_asked") or stop_ctrl:
                    stop_event.set()
                    return
            if stop_event.wait(timeout=min(1.0, heartbeat_seconds)):
                return

    hb_thread = threading.Thread(target=_heartbeat_loop, name="device-worker-hb", daemon=True)
    hb_thread.start()

    spool = DeviceSpool(transport, run_id, lease_token, lease_header, node=node)
    spool.start()

    turn_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    in_path = turn_dir / "in"
    out_path = turn_dir / "out"
    err_path = turn_dir / "err.log"
    _write_private_file(in_path, stdin_bytes)
    _write_private_file(out_path, b"")
    _write_private_file(err_path, b"")

    child_env = _scoped_env(extra_env)
    returncode = 1
    timed_out = False
    settling = False
    last_seq = 0
    stderr_tail = ""

    try:
        try:
            with (
                in_path.open("rb") as stdin_f,
                out_path.open("ab") as stdout_f,
                (contextlib.nullcontext(stdout_f) if merge_stderr else err_path.open("ab")) as stderr_f,
            ):
                proc = subprocess.Popen(
                    argv,
                    cwd=cwd,
                    stdin=stdin_f,
                    stdout=stdout_f,
                    stderr=stderr_f,
                    env=child_env,
                    start_new_session=True,
                )
                _write_private_file(turn_dir / "pgid", f"{proc.pid}\n".encode())

                deadline = time.monotonic() + max(1.0, timeout)
                read_offset = 0
                pending = b""
                answered_at: float | None = None

                def _emit_line(raw_bytes: bytes) -> None:
                    nonlocal last_seq, answered_at
                    text = raw_bytes.decode("utf-8", errors="replace").rstrip("\r\n")
                    if settle_answer and _is_result_line(text):
                        answered_at = time.monotonic()
                    if stream.startswith("record:"):
                        if text.strip():
                            last_seq = spool.enqueue(stream, {"line": text}, filename=filename)
                    elif stream == "log":
                        last_seq = spool.enqueue(stream, {"kind": "out", "text": text, "raw": text}, filename=filename)
                    else:
                        last_seq = spool.enqueue(stream, {"line": text}, filename=filename)

                def _drain_out(final: bool = False) -> bool:
                    nonlocal read_offset, pending
                    got_data = False
                    with out_path.open("rb") as reader:
                        reader.seek(read_offset)
                        chunk = reader.read(65536)
                        while chunk:
                            got_data = True
                            read_offset += len(chunk)
                            pending += chunk
                            while b"\n" in pending:
                                line_bytes, pending = pending.split(b"\n", 1)
                                while len(line_bytes) > MAX_LINE_BYTES:
                                    _emit_line(line_bytes[:MAX_LINE_BYTES])
                                    line_bytes = line_bytes[MAX_LINE_BYTES:]
                                _emit_line(line_bytes)
                            while len(pending) >= MAX_LINE_BYTES:
                                _emit_line(pending[:MAX_LINE_BYTES])
                                pending = pending[MAX_LINE_BYTES:]
                            chunk = reader.read(65536)
                    if final and pending:
                        while len(pending) > MAX_LINE_BYTES:
                            _emit_line(pending[:MAX_LINE_BYTES])
                            pending = pending[MAX_LINE_BYTES:]
                        if pending:
                            _emit_line(pending)
                        pending = b""
                    return got_data

                while True:
                    got = _drain_out(final=False)
                    if answered_at is not None and got:
                        answered_at = time.monotonic()
                    if proc.poll() is not None:
                        _drain_out(final=True)
                        returncode = int(proc.returncode or 0)
                        break
                    if stop_event.is_set() or fenced_event.is_set():
                        _terminate_group(proc)
                        _drain_out(final=True)
                        returncode = int(proc.returncode if proc.returncode is not None else 143)
                        break
                    now_mono = time.monotonic()
                    if now_mono >= deadline:
                        timed_out = True
                        _terminate_group(proc)
                        _drain_out(final=True)
                        returncode = 124
                        break
                    if settle_answer and answered_at is not None and (now_mono - answered_at) >= ANSWERED_QUIET_SECONDS:
                        settling = True
                        _terminate_group(proc)
                        _drain_out(final=True)
                        returncode = 0
                        break
                    if not got:
                        time.sleep(0.05)
        except OSError as exc:
            returncode = 1
            stderr_tail = f"worker failed to start command: {exc}"

        if settling:
            returncode = 0
        _write_private_file(turn_dir / "exit", f"{returncode}\n".encode())
        _write_private_file(turn_dir / "stopped", b"")
        if not stderr_tail and not merge_stderr and err_path.is_file() and not err_path.is_symlink():
            raw_err = err_path.read_bytes()
            stderr_tail = raw_err[-6000:].decode("utf-8", errors="replace")

        if not fenced_event.is_set():
            spool.flush(timeout=120.0)
            encoded_run = quote(run_id, safe="")
            encoded_node = quote(node, safe="")
            report_body: dict[str, object] = {
                "step": node,
                "status": "done" if (returncode == 0 and not timed_out) else "fault",
                "ok": returncode == 0 and not timed_out,
                "returncode": returncode,
                "timed_out": timed_out,
                "stderr": stderr_tail,
                "last_seq": last_seq,
                "worker_report": True,
            }
            with contextlib.suppress(OSError, http.client.HTTPException):
                _retry_request(
                    transport,
                    "PUT",
                    f"/api/v1/runs/{encoded_run}/steps/{encoded_node}/{try_no}",
                    report_body,
                    bearer=lease_token,
                    lease_header=lease_header,
                    retry_seconds=120.0,
                    stop_event=fenced_event,
                )
            with contextlib.suppress(OSError, http.client.HTTPException):
                _retry_request(
                    transport,
                    "POST",
                    f"/api/v1/leases/{quote(lease_label, safe='')}/release",
                    {
                        "outcome": "released",
                        "node": node,
                        "streams": spool.expected_seqs(),
                    },
                    bearer=lease_token,
                    lease_header=lease_header,
                    retry_seconds=30.0,
                    stop_event=fenced_event,
                )
    finally:
        stop_event.set()
        spool.stop()
        hb_thread.join(timeout=2.0)
        if not retain_turn:
            shutil.rmtree(turn_dir, ignore_errors=True)
    return 0 if returncode == 0 and not timed_out else 1


def _load_ask_spec() -> dict[str, object]:
    spec_path = os.environ.get("ARETE_ASK_SPEC", "").strip()
    if spec_path and Path(spec_path).is_file():
        with contextlib.suppress(OSError, ValueError):
            parsed = json.loads(Path(spec_path).read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                return parsed
    run_id = os.environ.get("ARETE_ASK_RUN", "").strip()
    if run_id:
        fallback = _worker_root() / _safe_segment(run_id) / "ask-spec.json"
        if fallback.is_file():
            with contextlib.suppress(OSError, ValueError):
                parsed = json.loads(fallback.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    return parsed
    return {}


def _post_remote_ask(args: object, sent_text: str) -> tuple[str, str, bool]:
    if not isinstance(args, dict):
        return "Not sent: the input must be an object", "", True
    questions = args.get("questions")
    if not isinstance(questions, list) or not questions:
        return "Not sent: questions must be a non-empty list", "", True
    why = args.get("why")
    if not isinstance(why, str) or not why.strip():
        return "Not sent: why must say why you need the answer", "", True
    tried = args.get("tried", "")
    if not isinstance(tried, str):
        return "Not sent: tried must be a string", "", True

    token = os.environ.get("ARETE_ASK_TOKEN", "").strip()
    worker_url = (os.environ.get("ARETE_WORKER_URL") or os.environ.get("ARETE_ASK_URL") or "").strip()
    if not token or not worker_url:
        return "Not sent: missing ARETE_ASK_TOKEN or ARETE_WORKER_URL", "", True
    run_id = os.environ.get("ARETE_ASK_RUN", "").strip()
    step = os.environ.get("ARETE_ASK_STEP", "").strip() or "ask"
    raw_try = os.environ.get("ARETE_ASK_TRY", "1").strip()
    try_no = int(raw_try) if raw_try.isascii() and raw_try.isdigit() and len(raw_try) <= 10 and int(raw_try) > 0 else 1

    payload: dict[str, object] = {
        "run_id": run_id,
        "ask": {
            "step": step,
            "call": step,
            "try": try_no,
            "questions": questions,
            "why": why.strip(),
            "tried": tried.strip(),
        },
    }
    try:
        transport = Transport(worker_url, timeout=15.0)
        status, data = transport.request(
            "POST",
            "/api/v1/inbox",
            payload,
            bearer=token,
            extra_headers={"X-Arete-Step": step},
            timeout=15.0,
        )
    except (OSError, http.client.HTTPException, ValueError) as exc:
        return f"Not sent: {exc}", "", True

    if status in (200, 201):
        item = data.get("item")
        item_id = str(item.get("id") or "") if isinstance(item, dict) else ""
        text = f"{sent_text}\nitem_id: {item_id}" if item_id else sent_text
        return text, item_id, False
    detail = str(data.get("detail") or data.get("error") or f"HTTP {status}")
    return f"Not sent: {detail}", "", True


def serve_mcp_ask(stdin: TextIO, stdout: TextIO) -> int:
    spec = _load_ask_spec()
    tool_name = str(spec.get("tool") or DEFAULT_ASK_TOOL)
    server_name = str(spec.get("server") or DEFAULT_ASK_SERVER)
    description = str(spec.get("description") or DEFAULT_ASK_DESCRIPTION)
    schema = spec.get("schema") if isinstance(spec.get("schema"), dict) else DEFAULT_ASK_SCHEMA
    sent_text = str(spec.get("sent") or DEFAULT_ASK_SENT)

    while True:
        raw = stdin.readline(MAX_MCP_LINE_BYTES + 1)
        if not raw:
            break
        if len(raw) > MAX_MCP_LINE_BYTES and not raw.endswith("\n"):
            # Drain remainder of oversized line and ignore malformed frame.
            while True:
                tail = stdin.readline(MAX_MCP_LINE_BYTES)
                if not tail or tail.endswith("\n"):
                    break
            continue
        if not raw.strip():
            continue
        try:
            request = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(request, dict) or "id" not in request:
            continue
        method = request.get("method")
        params = request.get("params") if isinstance(request.get("params"), dict) else {}
        body: dict[str, object]
        if method == "initialize":
            body = {
                "result": {
                    "protocolVersion": params.get("protocolVersion") or "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": server_name, "version": "1"},
                },
            }
        elif method == "tools/list":
            body = {
                "result": {
                    "tools": [{"name": tool_name, "description": description, "inputSchema": schema}],
                },
            }
        elif method == "tools/call":
            if params.get("name") != tool_name:
                body = {
                    "result": {
                        "content": [{"type": "text", "text": f"No tool {params.get('name')}"}],
                        "isError": True,
                    },
                }
            else:
                text, item_id, bad = _post_remote_ask(params.get("arguments"), sent_text)
                result_obj: dict[str, object] = {
                    "content": [{"type": "text", "text": text}],
                    "isError": bad,
                }
                if item_id:
                    result_obj["item_id"] = item_id
                body = {"result": result_obj}
        elif method == "ping":
            body = {"result": {}}
        else:
            body = {"error": {"code": -32601, "message": f"no method {method}"}}
        stdout.write(json.dumps({"jsonrpc": "2.0", "id": request["id"], **body}) + "\n")
        stdout.flush()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else list(argv)
    if not args:
        sys.stderr.write("usage: device_worker.py <run|mcp-ask>\n")
        return 2
    mode = args[0]
    if mode == "mcp-ask":
        return serve_mcp_ask(sys.stdin, sys.stdout)
    if mode == "run":
        foreground = "--foreground" in args[1:]
        claim_token = sys.stdin.readline().strip()
        if not claim_token:
            sys.stderr.write("missing claim token on stdin\n")
            return 2
        worker_url = os.environ.get("ARETE_WORKER_URL", "").strip()
        if not worker_url:
            sys.stderr.write("missing ARETE_WORKER_URL\n")
            return 2
        engine_sha = os.environ.get("ARETE_ENGINE_SHA", "").strip()
        if not foreground:
            _detach_session()
        return _run_worker(claim_token, worker_url, engine_sha)
    sys.stderr.write(f"unknown mode: {mode}\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
