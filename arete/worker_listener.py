from __future__ import annotations

import atexit
import contextlib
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
            secure.settimeout(None)
            self.RequestHandlerClass(secure, client_address, self)
        finally:
            with contextlib.suppress(OSError):
                secure.shutdown(socket.SHUT_RDWR)
            secure.close()


def current_url() -> str:
    with _STATE_LOCK:
        if _ACTIVE_URL:
            return _ACTIVE_URL
    data = util.read_json(paths.WORKER_SERVER_FILE, None)
    if not isinstance(data, dict):
        return ""
    pid = data.get("pid")
    url = str(data.get("url") or "").strip()
    if pid and util.pid_alive(pid) and url.startswith("http://127.0.0.1:"):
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
        if pid and util.pid_alive(pid) and turl.startswith("https://"):
            if {k: data.get(k) for k in ("state", "config")} == paths.state_and_config():
                return turl
    node = None
    with contextlib.suppress(OSError, RuntimeError):
        node = tailnet.this_node()
    if node is not None and node.name:
        return f"https://{node.name}:{paths.WORKER_PORT}"
    srv = util.read_json(paths.SERVER_FILE, None)
    if isinstance(srv, dict) and srv.get("host"):
        if {k: srv.get(k) for k in ("state", "config")} == paths.state_and_config():
            return f"https://{srv['host']}:{paths.WORKER_PORT}"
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


def _ask_label_step_and_try(cred: token_store.Credential) -> tuple[str, int]:
    prefix = f"ask:{cred.run_id or ''}:"
    if cred.label.startswith(prefix):
        rest = cred.label[len(prefix):]
        step_part, sep, try_part = rest.rpartition(":")
        if sep and try_part.isdigit():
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

    def log_message(self, format: str, *args: object) -> None:
        return

    def _send_json(self, status: int, body: dict, *, media: str = "application/json", seq: str | None = None) -> None:
        raw = api_http.json_bytes(body)
        self.send_response(status)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Arete-API", contract.VERSION)
        if seq:
            self.send_header("Arete-Seq", seq)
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
        query = {k: v[-1] for k, v in parse_qs(split.query, keep_blank_values=True).items()}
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
                target_run = str(body.get("run_id") or ask_obj.get("run") or cred.run_id or "").strip()
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Ask token may raise asks only for its own run.")
                    return
                lbl_step, lbl_try = _ask_label_step_and_try(cred)
                if lbl_step and not ask_obj.get("step"):
                    ask_obj["step"] = lbl_step
                if not ask_obj.get("try"):
                    ask_obj["try"] = lbl_try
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
            if cred.lease_id != hdr_lease:
                raise token_store.InvalidCredential()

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
                    raw_seq_str = str(query.get("seq") or self.headers.get("X-Arete-Seq") or "").strip()
                    if not raw_seq_str.isdigit():
                        raise contract.Problem("invalid_input", "Record member append requires integer seq.")
                    filename = str(query.get("filename") or self.headers.get("X-Arete-Filename") or "").strip()
                    node_name = str(query.get("node") or self.headers.get("X-Arete-Node") or "worker").strip()
                    result = run_streams.http_append(
                        cred.lease_id,
                        hdr_epoch,
                        target_run,
                        stream=stream_name,
                        raw_member=raw_blob,
                        raw_seq=int(raw_seq_str),
                        filename=filename,
                        node=node_name,
                    )
                    self._send_json(200, result, seq=result.get("seq"))
                    return
                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                result = run_streams.http_append(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    stream=str(values.get("stream") or ""),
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
                raw_try = str(values["try"])
                if not raw_try.isdigit() or int(raw_try) < 1:
                    raise contract.Problem("invalid_input", "try path parameter must be a positive integer.")
                result = run_streams.http_step_report(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    str(values["node"]),
                    int(raw_try),
                    values,
                )
                self._send_json(200, result, seq=result.get("seq"))
                return

            if name == "step.place":
                from . import remote_worker

                body = self._read_json_body()
                values = {**body, **{k: unquote(v) for k, v in path_params.items()}}
                contract.validate(values, op["input"])
                target_run = str(values["run"])
                if not cred.run_id or target_run != cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token may place steps only for its own run.")
                    return
                raw_try = str(values["try"])
                if not raw_try.isdigit() or int(raw_try) < 1:
                    raise contract.Problem("invalid_input", "try path parameter must be a positive integer.")
                result = remote_worker.http_place_step(
                    cred.lease_id,
                    hdr_epoch,
                    target_run,
                    str(values["node"]),
                    int(raw_try),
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
                raw_item = str(values["item"])
                if not raw_item.isdigit():
                    raise contract.Problem("invalid_input", "Queue item id must be an integer.")
                if not cred.run_id:
                    self._send_problem(403, "forbidden", "Lease token has no bound run.")
                    return
                result = run_streams.http_queue_claim(
                    cred.lease_id,
                    hdr_epoch,
                    cred.run_id,
                    int(raw_item),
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
                effective_hold = float(hold_seconds) if hold_seconds is not None else wait_pref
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
                declared_streams = (
                    {str(k): int(v) for k, v in raw_streams.items()}
                    if isinstance(raw_streams, dict)
                    else None
                )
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
