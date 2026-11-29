from __future__ import annotations

import atexit
import contextlib
import math
import os
import socket
import socketserver
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from . import api, api_http, contract, inbox, leases, paths, principals, run_streams, tailnet, util
from .store import db as foundation
from .store import devices as device_store
from .store import events as event_store
from .store import tokens as token_store

WORKER_HOST = "127.0.0.1"
MAX_MEMBER_BYTES = 16 * 1024 * 1024
WORKER_SOCKET_TIMEOUT = 30.0
MAX_QUERY_FIELDS = 64
MAX_INT_VALUE = 2**53 - 1
ATTEMPT_ALLOWED_OPERATIONS = frozenset((
    "lease.get",
    "lease.heartbeat",
    "lease.release",
    "run.get",
    "run.append",
    "step.report",
))
WORKER_OPERATIONS = frozenset((
    "lease.claim",
    "lease.heartbeat",
    "lease.release",
    "lease.get",
    "run.get",
    "run.append",
    "step.report",
    "step.place",
    "run.note",
    "run.settle",
    "run.ask_token",
    "inbox.raise",
    "queue.claim",
    "outbox.post",
))
_STATE_LOCK = threading.Lock()
_ACTIVE_SERVER: WorkerServer | None = None
_ACTIVE_URL: str = ""
_ACTIVE_TAILNET_SERVERS: list[TlsWorkerServer] = []
_ACTIVE_TAILNET_URL: str = ""


class WorkerServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64

    def server_bind(self) -> None:
        socketserver.TCPServer.server_bind(self)
        self.server_name = WORKER_HOST
        self.server_port = int(self.server_address[1])


class TlsWorkerServer(WorkerServer):
    def __init__(
        self,
        server_address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        *,
        tls: ssl.SSLContext,
    ) -> None:
        self.address_family = socket.AF_INET6 if ":" in server_address[0] else socket.AF_INET
        self.tls = tls
        super().__init__(server_address, handler)

    def server_bind(self) -> None:
        socketserver.TCPServer.server_bind(self)
        self.server_name = str(self.server_address[0])
        self.server_port = int(self.server_address[1])

    def finish_request(self, request, client_address) -> None:
        request.settimeout(tailnet.HANDSHAKE_SECONDS)
        try:
            secure = self.tls.wrap_socket(request, server_side=True)
        except OSError:
            return
        try:
            secure.settimeout(WORKER_SOCKET_TIMEOUT)
            self.RequestHandlerClass(secure, client_address, self)
        finally:
            with contextlib.suppress(OSError):
                secure.shutdown(socket.SHUT_RDWR)
            secure.close()


def _valid_loopback_http_url(url: str) -> bool:
    if not url or any(ord(c) < 0x20 or ord(c) == 0x7F for c in url):
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.scheme == "http"
        and parsed.hostname == WORKER_HOST
        and not parsed.username
        and not parsed.password
        and parsed.port is not None
        and 1 <= parsed.port <= 65535
        and not parsed.query
        and not parsed.fragment
    )


def _valid_tailnet_https_url(url: str) -> bool:
    if not url or any(ord(c) < 0x20 or ord(c) == 0x7F for c in url):
        return False
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and not parsed.username
        and not parsed.password
        and port is not None
        and 1 <= port <= 65535
        and not parsed.query
        and not parsed.fragment
    )


def _valid_host_label(host: object) -> str:
    text = str(host or "").strip()
    if not text or any(ord(c) < 0x20 or ord(c) == 0x7F or c in "/@?#\\ " for c in text):
        return ""
    return text


def current_url() -> str:
    with _STATE_LOCK:
        if _ACTIVE_URL:
            return _ACTIVE_URL
    data = util.read_json(paths.WORKER_SERVER_FILE, None)
    if not isinstance(data, dict):
        return ""
    pid = data.get("pid")
    url = str(data.get("url") or "").strip()
    if pid and util.pid_alive(pid) and _valid_loopback_http_url(url):
        if {k: data.get(k) for k in ("state", "config")} == paths.state_and_config():
            return url
    return ""


def local_port() -> int:
    with _STATE_LOCK:
        if _ACTIVE_SERVER is not None:
            return int(_ACTIVE_SERVER.server_address[1])
    url = current_url()
    if url:
        parsed = urlsplit(url)
        if parsed.port:
            return int(parsed.port)
    return 0


def tailnet_url() -> str:
    with _STATE_LOCK:
        if _ACTIVE_TAILNET_URL:
            return _ACTIVE_TAILNET_URL
    data = util.read_json(paths.WORKER_SERVER_FILE, None)
    if isinstance(data, dict):
        pid = data.get("pid")
        turl = str(data.get("tailnet_url") or "").strip()
        if pid and util.pid_alive(pid) and _valid_tailnet_https_url(turl):
            if {k: data.get(k) for k in ("state", "config")} == paths.state_and_config():
                return turl
    node = None
    with contextlib.suppress(OSError, RuntimeError):
        node = tailnet.this_node()
    if node is not None and (node_name := _valid_host_label(node.name)):
        return f"https://{node_name}:{paths.WORKER_PORT}"
    srv = util.read_json(paths.SERVER_FILE, None)
    if isinstance(srv, dict) and (srv_host := _valid_host_label(srv.get("host"))):
        if {k: srv.get(k) for k in ("state", "config")} == paths.state_and_config():
            return f"https://{srv_host}:{paths.WORKER_PORT}"
    return ""


def _parse_bearer(headers) -> str:
    auth = headers.get_all("Authorization", [])
    if len(auth) != 1:
        raise token_store.InvalidCredential()
    parts = auth[0].split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise token_store.InvalidCredential()
    return parts[1]


def _parse_lease_epoch(header_val: str | None) -> tuple[int, int]:
    if not isinstance(header_val, str):
        raise token_store.InvalidCredential()
    m = token_store.LEASE_HEADER.fullmatch(header_val.strip())
    if not m:
        raise token_store.InvalidCredential()
    return int(m.group(1)), int(m.group(2))


def _parse_positive_int(raw: object, label: str) -> int:
    if isinstance(raw, bool):
        raise contract.Problem("invalid_input", f"{label} must be a positive integer.")
    text = str(raw if raw is not None else "").strip()
    if not text or len(text) > 16 or not (text.isascii() and text.isdigit()):
        raise contract.Problem("invalid_input", f"{label} must be a positive integer.")
    value = int(text)
    if value < 1 or value > MAX_INT_VALUE:
        raise contract.Problem("invalid_input", f"{label} must be between 1 and {MAX_INT_VALUE}.")
    return value


def _ask_label_step_and_try(cred: token_store.Credential) -> tuple[str, int]:
    prefix = f"ask:{cred.run_id or ''}:"
    if cred.label.startswith(prefix):
        rest = cred.label[len(prefix):]
        step_part, sep, try_part = rest.rpartition(":")
        if sep and try_part.isascii() and try_part.isdigit() and len(try_part) <= 16:
            return step_part, max(1, int(try_part))
        return rest, 1
    return "", 1


def _assert_ask_lease_live(cred: token_store.Credential) -> None:
    if cred.lease_id is None:
        return
    lease_row = device_store.lease_get(int(cred.lease_id))
    if lease_row is None or lease_row["released"] is not None:
        epoch = int(lease_row["epoch"]) if lease_row else 1
        raise foundation.LeaseFenced("lease_fenced", lease_id=int(cred.lease_id), epoch=epoch, run_id=cred.run_id or "")
    if lease_row["expires"] < util.iso():
        raise foundation.LeaseFenced("lease_expired", lease_id=int(cred.lease_id), epoch=int(lease_row["epoch"]), run_id=cred.run_id or "")


MAX_WORKER_BODY_BYTES = 16 * 1024 * 1024


class WorkerHandler(BaseHTTPRequestHandler):
    server_version = "arete-worker"
    sys_version = ""

    def setup(self) -> None:
        super().setup()
        with contextlib.suppress(OSError):
            self.connection.settimeout(WORKER_SOCKET_TIMEOUT)

    def log_message(self, format: str, *args: object) -> None:
        return

    def _send_json(self, status: int, body: dict, *, media: str = "application/json", seq: str | None = None) -> None:
        raw = api_http.json_bytes(body)
        self.send_response(status)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Arete-API", contract.VERSION)
        if seq and not any(ch in str(seq) for ch in ("\r", "\n", "\x00")):
            self.send_header("Arete-Seq", str(seq))
        self.end_headers()
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            self.wfile.write(raw)

    def _send_problem(self, status: int, code: str, message: str, **details: object) -> None:
        payload = api_http.problem(status, {"code": code, "error": message, **details})
        self._send_json(status, payload, media="application/problem+json")

    def _read_json_body(self) -> dict:
        size = api_http.content_length(self.headers, required=False)
        api_http.check_media(self.headers, ("application/json",), size)
        raw = api_http.read_body(self.rfile, size, MAX_WORKER_BODY_BYTES) if size else b"{}"
        return api_http.json_object(raw)

    def _content_media(self) -> str:
        raw = str(self.headers.get("Content-Type") or "")
        return raw.split(";", 1)[0].strip().lower()

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_PUT(self) -> None:
        self._handle("PUT")

    def _handle(self, method: str) -> None:
        started = time.monotonic()
        split = urlsplit(self.path)
        path = split.path
        try:
            query = {
                k: v[-1]
                for k, v in parse_qs(split.query, keep_blank_values=True, max_num_fields=MAX_QUERY_FIELDS).items()
            }
        except ValueError:
            self._send_problem(400, "invalid_input", "Too many query parameters.")
            return
        matched = contract.match(method, path)
        if matched is None:
            self._send_problem(404, "not_found", f"No route {method} {path}.")
            return
        op, path_params = matched
        name = op["name"]
        if name not in WORKER_OPERATIONS:
            self._send_problem(403, "forbidden", f"Operation {name} is not served on the worker listener.")
            return
        if self.headers.get_all("Cookie", []):
            self._send_problem(401, "unauthenticated", "Worker routes require bearer authentication only.")
            return
        try:
            bearer = _parse_bearer(self.headers)
            lease_hdr = self.headers.get("X-Arete-Lease")

            if name == "lease.claim":
                cred = token_store.resolve(bearer, kinds=("claim",))
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                result = leases.http_claim(
                    cred,
                    engine_sha=str(values["engine_sha"]),
                    line_shape=str(values["line_shape"]),
                    schema_version=values.get("schema_version"),
                    pid=values.get("pid"),
                    device=str(values.get("device") or ""),
                    device_version=str(values.get("device_version") or ""),
                    node=str(values.get("node") or "worker"),
                )
                self._send_json(op["success_status"], result, seq=result.get("seq"))
                return

            # Routes that also accept ask tokens (in addition to lease tokens).
            if name in ("run.get", "inbox.raise") and not lease_hdr:
                step_hdr = self.headers.get("X-Arete-Step")
                cred = token_store.resolve(bearer, kinds=("ask",), step=step_hdr)
                _assert_ask_lease_live(cred)
                lbl_step, lbl_try = _ask_label_step_and_try(cred)
                if step_hdr is not None and lbl_step and step_hdr.strip() != lbl_step:
                    self._send_problem(403, "forbidden", "Ask token step header does not match bound step.")
                    return
                if name == "run.get":
                    target = unquote(path_params.get("id", ""))
                    if not cred.run_id or target != cred.run_id:
                        self._send_problem(403, "forbidden", "Ask token may access only its own run.")
                        return
                    via = f"lease:{cred.lease_id}" if cred.lease_id else f"token:{cred.id}"
                    with principals.acting(cred.actor), event_store.request_scope(via):
                        result = api.execute("run.get", {"id": target})
                    self._send_json(200, result, seq=result.get("seq"))
                    return
                body = self._read_json_body()
                contract.validate(body, op["input"])
                if not isinstance(body.get("ask"), dict):
                    self._send_problem(422, "validation", "Ask token may raise only an ask item.")
                    return
                ask_obj = dict(body["ask"])
                if not cred.run_id:
                    self._send_problem(403, "forbidden", "Ask token has no bound run.")
                    return
                if body.get("run_id") and str(body["run_id"]).strip() != cred.run_id:
                    self._send_problem(403, "forbidden", "Ask token may raise asks only for its own run.")
                    return
                if ask_obj.get("run") and str(ask_obj["run"]).strip() != cred.run_id:
                    self._send_problem(403, "forbidden", "Ask token may raise asks only for its own run.")
                    return
                if lbl_step:
                    if ask_obj.get("step") and str(ask_obj["step"]).strip() != lbl_step:
                        self._send_problem(403, "forbidden", "Ask token may raise asks only for its bound step.")
                        return
                    ask_obj["step"] = lbl_step
                if ask_obj.get("try") is not None:
                    req_try = _parse_positive_int(ask_obj["try"], "ask.try")
                    if req_try != lbl_try:
                        self._send_problem(403, "forbidden", "Ask token may raise asks only for its bound attempt.")
                        return
                ask_obj["try"] = lbl_try
                ask_obj["run"] = cred.run_id
                payload = {**body, "run_id": cred.run_id, "ask": ask_obj}
                via = f"lease:{cred.lease_id}" if cred.lease_id else f"token:{cred.id}"
                with principals.acting(cred.actor), event_store.request_scope(via):
                    item = inbox.raise_manual(payload, credential=cred)
                    with foundation.reader() as rc:
                        seq_head = event_store.metadata(rc)["head"]
                self._send_json(op["success_status"], {"seq": seq_head, "item": item}, seq=seq_head)
                return

            cred = token_store.resolve(bearer, kinds=("lease",), lease_header=lease_hdr)
            hdr_lease, hdr_epoch = _parse_lease_epoch(lease_hdr)
            if cred.lease_id != hdr_lease or cred.lease_id is None:
                raise token_store.InvalidCredential()

            from . import remote_worker

            placement = remote_worker.placement_for_lease(cred.lease_id, cred.run_id or "")
            if placement is not None and name not in ATTEMPT_ALLOWED_OPERATIONS:
                self._send_problem(403, "forbidden", f"Operation {name} is not permitted for a step placement lease.")
                return

            if name == "lease.get":
                target = unquote(path_params.get("lease", ""))
                if target not in (f"L-{cred.lease_id}", str(cred.lease_id)):
                    self._send_problem(403, "forbidden", "Lease token may access only its own lease.")
                    return
                with principals.acting(cred.actor), event_store.request_scope(f"lease:{cred.lease_id}"):
                    result = api.execute("lease.get", {"lease": target})
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "run.get":
                target = unquote(path_params.get("id", ""))
                if not cred.run_id or target != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may access only its own run.")
                    return
                with principals.acting(cred.actor), event_store.request_scope(f"lease:{cred.lease_id}"):
                    result = api.execute("run.get", {"id": target})
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "run.append":
                target_run = unquote(path_params.get("run", ""))
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may append only to its own run.")
                    return
                if self._content_media() == run_streams.MEMBER_MEDIA_TYPE:
                    size = api_http.content_length(self.headers, required=True)
                    raw_blob = api_http.read_body(self.rfile, size, MAX_MEMBER_BYTES)
                    stream_name = str(query.get("stream") or self.headers.get("X-Arete-Stream") or "").strip()
                    if placement is not None and placement.get("stream") and stream_name != str(placement["stream"]):
                        self._send_problem(403, "forbidden", "Placement lease may append only to its assigned stream.")
                        return
                    raw_seq = _parse_positive_int(query.get("seq") or self.headers.get("X-Arete-Seq"), "seq")
                    filename = str(query.get("filename") or self.headers.get("X-Arete-Filename") or "").strip()
                    node_name = str(query.get("node") or self.headers.get("X-Arete-Node") or "worker").strip()
                    result = run_streams.http_append(
                        cred.lease_id,
                        hdr_epoch,
                        target_run,
                        stream=stream_name,
                        raw_member=raw_blob,
                        raw_seq=raw_seq,
                        filename=filename,
                        node=node_name,
                    )
                    self._send_json(200, result, seq=result.get("seq"))
                    return
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                stream_name = str(values.get("stream") or "")
                if placement is not None and placement.get("stream") and stream_name != str(placement["stream"]):
                    self._send_problem(403, "forbidden", "Placement lease may append only to its assigned stream.")
                    return
                result = run_streams.http_append(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    stream=stream_name,
                    items=values.get("items") or (),
                    filename=str(values.get("filename") or ""),
                    node=str(values.get("node") or "worker"),
                    expected_seq=values.get("expected_seq"),
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "step.report":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may report steps only for its own run.")
                    return
                try_val = _parse_positive_int(values["try"], "try")
                result = run_streams.http_step_report(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    str(values["node"]),
                    try_val,
                    values,
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "step.place":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may place steps only for its own run.")
                    return
                try_val = _parse_positive_int(values["try"], "try")
                result = remote_worker.http_place_step(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    str(values["node"]),
                    try_val,
                    values,
                )
                self._send_json(op["success_status"], result, seq=result.get("seq"))
                return

            if name == "run.note":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may update only its own run.")
                    return
                result = run_streams.http_run_note(cred.lease_id, hdr_epoch, target_run, values)
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "run.settle":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may settle only its own run.")
                    return
                result = run_streams.http_run_settle(cred.lease_id, hdr_epoch, target_run, values)
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "run.ask_token":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may mint ask tokens only for its own run.")
                    return
                result = run_streams.http_issue_ask_token(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    step=str(values["step"]),
                    try_no=int(values.get("try") or 1),
                    node=str(values.get("node") or values["step"]),
                )
                self._send_json(op["success_status"], result, seq=result.get("seq"))
                return

            if name == "queue.claim":
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                item_val = _parse_positive_int(values["item"], "item")
                if not cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token has no bound run.")
                    return
                result = run_streams.http_queue_claim(
                    cred.lease_id,
                    hdr_epoch,
                    cred.run_id,
                    item_val,
                    node=str(values.get("node") or "worker"),
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "outbox.post":
                body = self._read_json_body()
                contract.validate(body, op["input"])
                if not cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token has no bound run.")
                    return
                if body.get("run_id") and str(body["run_id"]) != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may post outbox items only for its own run.")
                    return
                result = run_streams.http_outbox_post(cred.lease_id, hdr_epoch, cred.run_id, body)
                self._send_json(op["success_status"], result, seq=result.get("seq"))
                return

            if name == "inbox.raise":
                body = self._read_json_body()
                contract.validate(body, op["input"])
                if not cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token has no bound run.")
                    return
                if body.get("run_id") and str(body["run_id"]).strip() != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may raise inbox items only for its own run.")
                    return
                if isinstance(body.get("ask"), dict) and body["ask"].get("run") and str(body["ask"]["run"]).strip() != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may raise asks only for its own run.")
                    return
                actor = f"run:{cred.run_id}/worker"
                with principals.acting(actor), event_store.request_scope(f"lease:{cred.lease_id}"):
                    with foundation.reader() as rc:
                        leases._check_lease_fence_in_tx(rc, cred.lease_id, hdr_epoch, cred.run_id)
                    item = inbox.raise_manual({**body, "run_id": cred.run_id}, credential=cred)
                    with foundation.reader() as rc:
                        seq_head = event_store.metadata(rc)["head"]
                self._send_json(op["success_status"], {"seq": seq_head, "item": item}, seq=seq_head)
                return

            body = self._read_json_body()
            values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
            contract.validate(values, op["input"])
            target = values["lease"]
            if target not in (f"L-{cred.lease_id}", str(cred.lease_id)):
                self._send_problem(403, "forbidden", "Lease token may act only on its own lease.")
                return

            if name == "lease.heartbeat":
                wait_pref = api.prefer_wait(self, default=0.0, maximum=leases.HEARTBEAT_HOLD_SECONDS)
                hold_seconds = values.get("hold_seconds")
                if hold_seconds is not None:
                    eff_val = float(hold_seconds)
                    if not math.isfinite(eff_val) or eff_val < 0:
                        raise contract.Problem("invalid_input", "hold_seconds must be a finite non-negative number.")
                    effective_hold = eff_val
                else:
                    effective_hold = wait_pref
                result = leases.http_heartbeat(
                    cred.lease_id,
                    hdr_epoch,
                    cred.run_id,
                    hold_seconds=effective_hold,
                    node=str(values.get("node") or "worker"),
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "lease.release":
                raw_streams = values.get("streams")
                declared_streams = None
                if isinstance(raw_streams, dict):
                    declared_streams = {}
                    for k, v in raw_streams.items():
                        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                            raise contract.Problem("invalid_input", f"Stream seq for {k!r} must be a non-negative integer.")
                        declared_streams[str(k)] = v
                result = leases.http_release(
                    cred.lease_id,
                    hdr_epoch,
                    cred.run_id,
                    outcome=str(values.get("outcome") or "released"),
                    node=str(values.get("node") or "worker"),
                    streams=declared_streams,
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            self._send_problem(404, "not_found", f"No handler for {name}.")
        except token_store.InvalidCredential as error:
            status = 410 if error.code in ("lease_fenced", "lease_expired") else 401
            desc = next((e["description"] for e in contract.ERRORS if e["code"] == error.code), "Unauthenticated.")
            self._send_problem(status, error.code, desc, **error.details)
        except foundation.LeaseFenced as error:
            desc = next((e["description"] for e in contract.ERRORS if e["code"] == error.code), "Lease fenced.")
            self._send_problem(410, error.code, desc, epoch=error.epoch)
        except contract.Problem as error:
            self._send_problem(error.status, error.code, str(error), **error.details)
        except Exception as error:
            api_http.log_request(method, path, 500, "worker", False, started)
            self._send_problem(500, "internal_error", f"Worker request failed: {type(error).__name__}.")


def _record_file(port: int, *, tailnet_url_str: str = "") -> None:
    payload: dict[str, object] = {
        "pid": os.getpid(),
        "host": WORKER_HOST,
        "port": port,
        "url": f"http://{WORKER_HOST}:{port}",
        **paths.state_and_config(),
        "at": util.iso(),
    }
    if tailnet_url_str:
        payload["tailnet_url"] = tailnet_url_str
    with contextlib.suppress(OSError):
        util.write_json(paths.WORKER_SERVER_FILE, payload)


def _forget_file() -> None:
    found = util.read_json(paths.WORKER_SERVER_FILE, None)
    if isinstance(found, dict) and found.get("pid") == os.getpid():
        paths.WORKER_SERVER_FILE.unlink(missing_ok=True)


def _start_tailnet_listeners(
    port: int,
    *,
    poll_interval: float,
    host: tailnet.Tailscale | None = None,
) -> tuple[list[TlsWorkerServer], str]:
    svc = host or tailnet.host_services()
    try:
        node = tailnet.this_node(svc)
    except (OSError, RuntimeError):
        return [], ""
    if node is None or not node.name or not node.addresses:
        return [], ""
    tls: ssl.SSLContext | None = None
    try:
        if not (paths.TLS_CERT_FILE.is_file() and paths.TLS_KEY_FILE.is_file()):
            tailnet.fetch_certificate(svc, node.name)
        tls = tailnet.tls_context()
    except (tailnet.CertError, ssl.SSLError, OSError):
        return [], ""
    opened: list[TlsWorkerServer] = []
    bound_port = port
    try:
        for addr in node.addresses:
            srv = TlsWorkerServer((addr, bound_port), WorkerHandler, tls=tls)
            if bound_port == 0:
                bound_port = int(srv.server_address[1])
            opened.append(srv)
    except OSError:
        for srv in opened:
            with contextlib.suppress(OSError):
                srv.server_close()
        return [], ""
    for srv in opened:
        threading.Thread(
            target=srv.serve_forever,
            kwargs={"poll_interval": poll_interval},
            name=f"worker-tls-{srv.server_address[0]}-{bound_port}",
            daemon=True,
        ).start()
    return opened, f"https://{node.name}:{bound_port}"


def start(
    port: int | None = None,
    *,
    poll_interval: float = 0.05,
    record_file: bool = True,
    host: tailnet.Tailscale | None = None,
    bind_tailnet: bool | None = None,
    tailnet_port: int | None = None,
) -> tuple[WorkerServer, str]:
    global _ACTIVE_SERVER, _ACTIVE_URL, _ACTIVE_TAILNET_SERVERS, _ACTIVE_TAILNET_URL
    if port is None:
        env_port = os.environ.get("ARETE_WORKER_PORT", "").strip()
        if env_port:
            chosen_port = int(env_port)
        elif paths.ISOLATED:
            chosen_port = 0
        else:
            chosen_port = paths.WORKER_PORT
    else:
        chosen_port = int(port)
    server = WorkerServer((WORKER_HOST, chosen_port), WorkerHandler)
    actual_port = int(server.server_address[1])
    url = f"http://{WORKER_HOST}:{actual_port}"
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": poll_interval},
        name=f"worker-listener-{actual_port}",
        daemon=True,
    )
    thread.start()
    tailnet_servers: list[TlsWorkerServer] = []
    t_url = ""
    should_bind_tailnet = (
        bool(bind_tailnet)
        if bind_tailnet is not None
        else (host is not None or (chosen_port != 0 and not paths.ISOLATED))
    )
    if should_bind_tailnet:
        eff_tailnet_port = actual_port if tailnet_port is None else int(tailnet_port)
        tailnet_servers, t_url = _start_tailnet_listeners(
            eff_tailnet_port,
            poll_interval=poll_interval,
            host=host,
        )
    with _STATE_LOCK:
        _ACTIVE_SERVER = server
        _ACTIVE_URL = url
        _ACTIVE_TAILNET_SERVERS = tailnet_servers
        _ACTIVE_TAILNET_URL = t_url
    if record_file:
        _record_file(actual_port, tailnet_url_str=t_url)
        atexit.register(_forget_file)
    return server, url


def stop(server: WorkerServer | None = None) -> None:
    global _ACTIVE_SERVER, _ACTIVE_URL, _ACTIVE_TAILNET_SERVERS, _ACTIVE_TAILNET_URL
    leases.wake_all()
    run_streams.notify_all()
    tailnet_targets: list[TlsWorkerServer] = []
    with _STATE_LOCK:
        target = server or _ACTIVE_SERVER
        if target is _ACTIVE_SERVER:
            _ACTIVE_SERVER = None
            _ACTIVE_URL = ""
            tailnet_targets = list(_ACTIVE_TAILNET_SERVERS)
            _ACTIVE_TAILNET_SERVERS = []
            _ACTIVE_TAILNET_URL = ""
    if target is not None:
        with contextlib.suppress(OSError):
            target.shutdown()
        with contextlib.suppress(OSError):
            target.server_close()
    for tsrv in tailnet_targets:
        with contextlib.suppress(OSError):
            tsrv.shutdown()
        with contextlib.suppress(OSError):
            tsrv.server_close()
    _forget_file()


def wait_ready(url: str, timeout: float = 2.0) -> bool:
    parsed = urlsplit(url)
    host = parsed.hostname or WORKER_HOST
    port = parsed.port or paths.WORKER_PORT
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.01)
    return False
