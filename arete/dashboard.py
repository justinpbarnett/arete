from __future__ import annotations

import hashlib
import json
import re
import secrets
import select
import ssl
import sys
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from typing import NoReturn
from urllib.parse import parse_qs, quote, unquote, urlsplit

from . import (
    api,
    api_http,
    board,
    capture,
    chat,
    codebase,
    config,
    contract,
    control,
    credential_http,
    devices,
    event_stream,
    events,
    gh,
    idempotency,
    inbox,
    install_files,
    jira,
    mcp_http,
    mcp_protocol,
    loop_run,
    oncall,
    owner_asks,
    paths,
    pipeline,
    scrub,
    principals,
    refusals,
    research,
    run_lines,
    sessions,
    settings,
    tailnet,
    tasks,
    triage,
    util,
    verify_faults,
    webhooks,
    webpush,
)
from .refusals import Stated as Refusal
from .store import db as foundation
from .store import events as event_store
from .store import idempotency as claims
from .store import inbox as inbox_store
from .store import insights as insights_store
from .store import runs as run_store
from .store import tokens, writes

WEB_DIR = paths.PACKAGE_DIR / "web"
WEB_TYPES = {".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8",
             ".js": "text/javascript; charset=utf-8", ".webmanifest": "application/manifest+json",
             ".png": "image/png"}
CODE_MARK = b'<meta name="arete-code" content="">'
THEME_MARK = b'<meta name="theme-color" content="">'
STEERING = ("dismiss", "retry", "cancel")
EVENT_STREAM_PATHS = ("/api/events", "/api/v1/events")
EVENTS_PATH = re.compile(r"/api(?:/v1)?/runs/([^/]+)/events")
RUN_RESOURCE_PATH = re.compile(r"/api/(?:v1/)?runs/([^/]+)(?:/.*)?")
RUN_READ_ALIAS_PATH = re.compile(r"/api/(?:log|feed)/([^/]+)")
SESSION_RUN_PATH = re.compile(r"/api/sessions/([^/]+)/(?:send|stop)")
CHAT_SESSION_RUN_PATH = re.compile(r"/api/chats/[^/]+/sessions/([^/]+)/(?:report|stop)")
STEP_RESOURCE_PATH = re.compile(r"/api/v1/steps(?:/[^/]+)?")
EVENTS_TYPE = "application/x-ndjson"
EVIDENCE_PATH = "/api/capture/evidence"
EVIDENCE_ITEM = re.compile(r"/api/capture/evidence/([0-9]+)")
EVIDENCE_DROP = re.compile(r"/api/capture/evidence/([0-9]+)/drop")
EVIDENCE_RANGE = re.compile(r"bytes=([0-9]{0,18})-([0-9]{0,18})")
SKIP_CHUNK = 1024 * 1024
RUN_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,199}")
END_GRACE_SECONDS = 5
INSTALL_SECONDS = 120
READY_PATH = "/_arete/ready"
READY_HEADER = "X-Arete-Readiness"
READY_TOKEN = secrets.token_urlsafe(32)
USAGE_KINDS = ("visit", "action")
USAGE_DEVICES = ("desktop", "phone")
USAGE_NEEDS = {"visit": ("view", "via"), "action": ("view", "name")}
USAGE_NAME = re.compile(r"[a-z]{1,20}(?:-[a-z]{1,20}){0,3}")
USAGE_TAB = re.compile(r"[0-9a-f]{16}")
USAGE_MOST_MS = 24 * 60 * 60 * 1000
PAGE_POLICY = ("default-src 'self'; img-src 'self' data:; font-src 'self' data:; style-src 'self'; "
               "frame-ancestors 'none'; base-uri 'none'; form-action 'none'")


def web_files() -> list[Path]:
    return sorted(f for f in WEB_DIR.iterdir() if f.suffix in WEB_TYPES)


def web_snapshot() -> tuple[str, dict[str, tuple[bytes, str]]]:
    bodies = {f: f.read_bytes() for f in web_files()}
    digest = hashlib.sha256()
    for f, body in bodies.items():
        digest.update(f"{f.name}\0{len(body)}\0".encode())
        digest.update(body)
    code = digest.hexdigest()[:12]
    colors = install_files.colors_from_css(next(body for f, body in bodies.items() if f.name == "pattern.css"))
    served = {}
    for f, body in bodies.items():
        if f.name == "index.html":
            for mark in (CODE_MARK, THEME_MARK):
                if mark not in body:
                    raise RuntimeError(f"index.html lost {mark.decode()}, so an open page could not tell when its "
                                       "code is old or take its colours.")
            page = body.replace(CODE_MARK, f'<meta name="arete-code" content="{code}">'.encode())
            served["/"] = (page.replace(THEME_MARK, f'<meta name="theme-color" content="{colors["ground"]}">'.encode()),
                           WEB_TYPES[f.suffix])
        elif f.suffix == ".webmanifest":
            served[f"/{f.name}"] = (install_files.manifest(body, colors), WEB_TYPES[f.suffix])
        elif f.name == "pair.html":
            served["/pair"] = (body, WEB_TYPES[f.suffix])
        else:
            served[f"/{f.name}"] = (body, WEB_TYPES[f.suffix])
    for path, png in install_files.icons(colors).items():
        served[path] = (png, WEB_TYPES[".png"])
    return code, served


WEB_CODE, WEB_BY_PATH = web_snapshot()


@dataclass
class Gauge:
    count: int = 0
    guard: threading.Lock = field(default_factory=threading.Lock)
    closed: bool = False

    def add(self, n: int) -> None:
        with self.guard:
            self.count += n

    def enter(self) -> bool:
        with self.guard:
            if self.closed:
                return False
            self.count += 1
            return True

    def close(self) -> None:
        with self.guard:
            self.closed = True

    def reopen(self) -> None:
        with self.guard:
            self.closed = False

    def draining(self) -> bool:
        with self.guard:
            return self.closed

    def active(self) -> bool:
        with self.guard:
            return self.count > 0


POSTS_IN_FLIGHT = Gauge()


def whole_number(text: str) -> int:
    cleaned = str(text).strip()
    if not cleaned.isascii() or not cleaned.isdecimal() or len(cleaned) > 18:
        raise Refusal(400, f"'{text[:32]}' is not a whole number.")
    return int(cleaned)


RESTART_RETRY_SECONDS = 2
RESTARTING = "Arete is loading new code. Send this again in a few seconds."


class NoRoute(Exception):
    pass


def refusal_status(e: Exception) -> int | None:
    if isinstance(e, refusals.Refusal) and e.status is not None:
        return e.status
    return 502 if isinstance(e, (gh.GhError, jira.JiraError)) else None


def refusal_answer(e: Exception) -> dict:
    status = refusal_status(e)
    if status is None or status == 500:
        return {"error": "The server could not complete the request."}
    if status >= 500 and not isinstance(e, contract.Problem):
        answer = {"error": "The target could not complete the request."}
        if isinstance(e, control.KeptFailure):
            answer["kept"] = True
        return answer
    answer = {"error": as_sentence(str(e))}
    if getattr(e, "code", None):
        answer["code"] = e.code
    if hasattr(e, "current"):
        answer["current"] = api.run_object(e.current) if e.current and "status" in e.current else e.current
    answer.update(getattr(e, "details", {}))
    if isinstance(e, control.KeptFailure):
        answer["kept"] = True
    return answer


def as_sentence(text: str) -> str:
    text = text.strip()
    first_word = text.split(" ", 1)[0]
    if first_word.isalpha() and first_word.islower():
        text = text[0].upper() + text[1:]
    return text if text.endswith((".", "?", "!")) else f"{text}."


def route_rest(template: str, path: str) -> str | None:
    if not template.endswith("/*"):
        return "" if path == template else None
    prefix = template[:-1]
    return path[len(prefix):] if path.startswith(prefix) else None


def request_path(target: str) -> str:
    try:
        return urlsplit(target).path
    except ValueError:
        return ""


def canonical_path(path: str) -> bool:
    return path == "/api/v1" or path.startswith("/api/v1/")


def canonical_methods(path: str) -> tuple[str, ...]:
    if path == mcp_protocol.PATH:
        return ("GET", "POST")
    if (
        path in ("/api/v1/events", "/api/v1/principals")
        or re.fullmatch(r"/api/v1/principals/[^/]+", path)
        or (canonical_path(path) and EVENTS_PATH.fullmatch(path))
    ):
        return ("GET",)
    return tuple(method for method in ("GET", *credential_http.WRITES) if contract.match(method, path))


def fault_run_id(path: str, query: dict[str, str]) -> str | None:
    for route in (RUN_RESOURCE_PATH, RUN_READ_ALIAS_PATH, SESSION_RUN_PATH, CHAT_SESSION_RUN_PATH):
        if match := route.fullmatch(path):
            return unquote(match[1])
    if path == "/api/v1/line-stream" or STEP_RESOURCE_PATH.fullmatch(path):
        return query.get("run")
    if path == "/api/v1/screen" and query.get("view") == "run":
        return query.get("id")
    if path in EVENT_STREAM_PATHS:
        run = query.get("run")
        if not (subject := query.get("subject")):
            return run
        subjects = set(subject.split(","))
        if len(subjects) == 1:
            kind, _, subject_run = subjects.pop().partition(":")
            if kind == "run" and subject_run and run in (None, subject_run):
                return subject_run
    return None


def fault_body(fault: verify_faults.Fault, path: str, query: dict[str, str]) -> bytes:
    if fault.body:
        return fault.body
    problem = next((error for error in contract.ERRORS if error["status"] == fault.status), None)
    if problem is None:
        return b""
    answer = dict(problem["example"])
    if problem["code"] == "version_conflict" and (run_id := fault_run_id(path, query)):
        if current := run_store.run_get(run_id):
            answer["current"] = api.run_object(current)
    return api_http.json_bytes(api_http.problem(fault.status, answer))


@contextmanager
def write_claim(handler, key, sha, route, *, actor=None):
    if actor is None:
        actor = f"session:{handler.credential.id}" if route == "/api/v1/auth/logout" else handler.person
    with idempotency.owning(actor, key, sha, route) as context:
        if route not in (credential_http.PAIRING_START_ROUTE, mcp_protocol.PATH):
            handler.server.logins.credentials.reject_pairing_key(actor, key)
        row = (credential_http.matching_pairing_claim(context)
               if route == credential_http.PAIRING_CLAIM_ROUTE else idempotency.matching_claim(context))
        yield context, row


class Handler(BaseHTTPRequestHandler):
    server_version = "arete"
    sys_version = ""
    restarting = False
    verify_controls: verify_faults.Controls | None = None

    def _hook_port_active(self) -> bool:
        explicit = getattr(self.server, "hook_port", None)
        if explicit is not None:
            return int(explicit) > 0
        return config.load_or_problem()[0].dashboard_hook_port > 0

    def parse_request(self) -> bool:
        self.started = time.monotonic()
        words = self.raw_requestline.decode("iso-8859-1").split(None, 2)
        raw_path = request_path(words[1]) if len(words) > 1 else ""
        self.api_path = raw_path if raw_path == "/api" or raw_path.startswith("/api/") else ""
        self.hook = raw_path.startswith(webhooks.HOOK_PATH) and not self._hook_port_active()
        if self.hook:
            return super().parse_request()
        stream, self.rfile = self.rfile, BytesIO(b"\r\n")
        try:
            parsed = super().parse_request()
        finally:
            self.rfile = stream
        if not parsed:
            return False
        self.api_path = request_path(self.path) if request_path(self.path).startswith("/api/") else self.api_path
        try:
            if self.request_version == "HTTP/0.9":
                raise contract.Problem("unsupported_http_version", "Use HTTP/1.0 or HTTP/1.1.")
            self.headers = api_http.read_headers(stream)
        except contract.Problem as error:
            self.send_error(error.status, str(error), problem_code=error.code)
            return False
        if self.command not in ("GET", *credential_http.WRITES) and canonical_methods(self.api_path):
            self.answer(self.command)
            return False
        return True

    def send_error(self, code, message=None, explain=None, *, problem_code=None):
        self.close_connection = True
        if code == 414 and not hasattr(self, "started"):
            self.started = time.monotonic()
            words = self.raw_requestline.decode("iso-8859-1").split(None, 2)
            self.api_path = request_path(words[1]) if len(words) > 1 else ""
        if getattr(self, "hook", False):
            return super().send_error(code, HTTPStatus(code).phrase)
        if self.request_version == "HTTP/0.9":
            self.request_version = "HTTP/1.0"
        answer = {"error": as_sentence(message if problem_code else HTTPStatus(code).phrase)}
        if problem_code:
            answer["code"] = problem_code
        self.send_json(code, answer)

    def do_GET(self) -> None:
        if (self.path == READY_PATH and self.server.inside_serve
                and tailnet.host_name(self.headers.get("Host", "")) in self.server.node.names
                and secrets.compare_digest(self.headers.get(READY_HEADER, "").encode(), READY_TOKEN.encode())):
            try:
                ready = api.meta()["schema"]["version"] >= foundation.NEEDED
            except Exception:
                ready = False
            self.send(204 if ready else 503, b"", "text/plain", "no-store")
            return
        self.answer("GET")

    def do_POST(self) -> None:
        self.write("POST")

    def do_PATCH(self) -> None:
        self.write("PATCH")

    def do_PUT(self) -> None:
        allowed = canonical_methods(request_path(self.path))
        if "PUT" in allowed:
            self.write("PUT")
        elif allowed:
            self.answer("PUT")
        else:
            self.send_error(501)

    def do_DELETE(self) -> None:
        self.write("DELETE")

    def write(self, method) -> None:
        entered = POSTS_IN_FLIGHT.enter()
        self.restarting = not entered
        try:
            self.answer(method)
        finally:
            if entered:
                POSTS_IN_FLIGHT.add(-1)

    def answer(self, method: str) -> None:
        path = request_path(self.path)
        self.alias = contract.alias_match(method, path)
        self.operation = contract.match(method, path)
        route = (self.alias or (self.operation[0] if self.operation else {})).get("path")
        self.route = route or ("/api/v1/principals/{id}" if path.startswith("/api/v1/principals/") else
                               path if path in ("/api/v1/events", "/api/v1/principals", mcp_protocol.PATH)
                               else "unmatched")
        with principals.acting("hand"), event_store.request_scope(f"{method} {self.route}"):
            self.actor = None
            self.write_receipt = None
            self.keyed_delivery = False
            self.idempotent_replayed = False
            self.read_seq = None
            self.parsed_body = None
            self.credential = None
            self.awaiting_presence = False
            self.set_cookie = None
            self.success_status = 200
            self.location = None
            self.instance_header = None
            self.mcp_session = None
            self.mcp_rotation_accepted = None
            self.stream_check_at = 0
            self.stream_marker = None
            return self.answer_as_person(method)

    def answer_as_person(self, method: str) -> None:
        try:
            parts = urlsplit(self.path)
            path = parts.path
            self.admit(method, path)
            if canonical_path(path) and not self.operation and method not in (allowed := canonical_methods(path)) and allowed:
                self.allowed_methods = allowed
                raise contract.Problem("method_not_allowed", "The route does not accept this method.")
            if path.startswith(webhooks.HOOK_PATH) and not self._hook_port_active():
                if self.restarting:
                    raise contract.Problem("draining", RESTARTING)
                got = webhooks.receive(unquote(path[len(webhooks.HOOK_PATH):]), self.headers, self.hook_body())
                return self.send_json(202 if got["queued"] else 200, got)
            if method in credential_http.WRITES:
                self.check_write_instance()
            self.validate_transport(method, path)
            query = {k: v[-1] for k, v in parse_qs(parts.query).items()}
            if self.verify_controls is not None and (fault := self.verify_controls.poll(path, parts.query)):
                kind = "application/problem+json" if canonical_path(path) and fault.status >= 400 else "application/json"
                body = b"" if fault.status in (204, 205, 304) else fault_body(fault, path, query)
                return self.send(fault.status, body, kind, "no-store")
            if method == "GET" and path in WEB_BY_PATH:
                payload, kind = WEB_BY_PATH[path]
                if path == "/ui.html":
                    writes.activate_grace()
                    if self.verify_controls is not None:
                        payload = payload.replace(b"</head>", b'<meta name="arete-scratch" content="1">\n</head>', 1)
                return self.send(200, payload, kind, "no-cache")
            if method == "POST" and path == "/api/tasks" and "Idempotency-Key" in self.headers:
                return self.keyed_start()
            if method == "GET" and path in EVENT_STREAM_PATHS:
                return event_stream.serve(self, query, WEB_CODE)
            if path == mcp_protocol.PATH:
                return mcp_http.serve(self, method)
            if method == "POST" and path == EVIDENCE_PATH:
                return self.send_json(200, self.stage_evidence(query))
            if method == "GET" and (item := EVIDENCE_ITEM.fullmatch(path)):
                return self.send_evidence(whole_number(item[1]))
            if method == "GET" and (run_events := EVENTS_PATH.fullmatch(path)):
                return self.send_events(unquote(run_events[1]), query)
            if self.operation and (method == "GET" or self.operation[0]["name"] == "batch.run"):
                result = self.api(method, path, query)
                self.read_seq = result["seq"]
            elif method == "GET":
                with foundation.one_read() as conn:
                    self.read_seq = events.metadata(conn)["head"]
                    result = self.api(method, path, query)
                    if isinstance(result, dict) and not path.startswith("/api/v1/principals"):
                        result = {**result, "seq": self.read_seq}
            else:
                result = self.api(method, path, query)
            if method != "GET" and self.write_receipt is None:
                self.write_receipt = event_store.committed_receipt()
                if isinstance(result, dict) and isinstance(result.get("run"), str) and result["run"]:
                    self.write_receipt = writes.receipt(f"run:{result['run']}", kind="run.started") or self.write_receipt
            conditional = method == "GET" and bool(self.read_seq)
            tag = None
            if conditional and self.route == "/api/v1/screen" and query.get("view") == "board":
                tag = api_http.board_etag(result)
            elif (
                method != "GET"
                and self.operation
                and self.operation[0]["name"].startswith(("config.", "draft."))
                and isinstance(result, dict)
                and isinstance(result.get("seq"), str)
            ):
                tag = api_http.etag(api_http.json_bytes(result), "application/json", result["seq"])
            if self.route == "/api/v1/meta" and method == "GET":
                self.instance_header = result["instance"]["id"]
            self.send_json(self.success_status, result, conditional=conditional, tag=tag)
        except Exception as e:
            if self.keyed_delivery:
                raise
            retry = (RESTART_RETRY_SECONDS if getattr(e, "code", None) == "draining" else
                     1 if isinstance(e, idempotency.InFlight) else getattr(e, "retry_after", 0))
            self.send_json(refusal_status(e) or 500, refusal_answer(e), retry_after=retry)

    def check_write_instance(self):
        expected = self.headers.get_all("X-Arete-Instance", [])
        if not expected:
            return
        if len(expected) != 1:
            raise contract.Problem("invalid_framing", "Send at most one X-Arete-Instance.")
        with foundation.reader() as conn:
            instance = foundation.metadata(conn).get("instance_id")
        if expected[0] != instance:
            raise contract.Problem("conflict", "The server instance changed before this write.")

    def event_connection(self):
        return self.verify_controls.stream(self.connection) if self.verify_controls else nullcontext()

    def stream_problem(self):
        if self.credential is None or time.monotonic() < self.stream_check_at:
            return None
        self.stream_check_at = time.monotonic() + .25
        marker = self.stream_marker or (self.credential.generation, self.credential.deadline)
        issue, self.stream_marker = tokens.stream_status(self.credential, marker)
        return issue

    def stream_headers(self):
        self.close_connection = True
        self.end_headers(streaming=self.credential is not None)

    def stream_write(self, block):
        if self.credential is None:
            self.wfile.write(block)
            self.wfile.flush()
            return
        sock = self.connection
        timeout = sock.gettimeout()
        deadline = None if timeout is None else time.monotonic() + timeout
        pending = memoryview(block)
        sock.setblocking(False)
        try:
            while pending:
                if self.stream_problem():
                    raise ConnectionAbortedError()
                wait = .25 if deadline is None else min(.25, deadline - time.monotonic())
                if wait <= 0:
                    raise TimeoutError()
                try:
                    sent = sock.send(pending)
                except ssl.SSLWantReadError:
                    interest = select.POLLIN
                except (BlockingIOError, ssl.SSLWantWriteError):
                    interest = select.POLLOUT
                else:
                    if not sent:
                        raise ConnectionAbortedError()
                    pending = pending[sent:]
                    continue
                ready = select.poll()
                ready.register(sock, interest)
                ready.poll(wait * 1000)
        finally:
            sock.settimeout(timeout)

    def validate_transport(self, method, path):
        if self.api_path and (self.restarting or
                              method == "GET" and path != "/api/meta" and POSTS_IN_FLIGHT.draining()):
            raise contract.Problem("draining", RESTARTING)
        client = self.headers.get("X-Arete-Client", "")
        if found := re.fullmatch(r"(cli|mcp|web)/0+\.[0-9]+(?:\..*)?", client):
            required = contract.OLDEST_CLIENT[found[1]]
            raise contract.Problem("client_too_old", f"This client needs version {required}", required_version=required)
        post = method in credential_http.WRITES
        legacy = bool(self.alias) and "Idempotency-Key" not in self.headers
        self.content_size = api_http.content_length(self.headers, required=post and not legacy and method != "DELETE")
        if not post and self.content_size:
            raise contract.Problem("invalid_framing", "This method does not take a body.")
        if not self.api_path:
            return
        batch = path == "/api/v1/batch" and post
        api_http.RATES.take(self.person, command=post and not batch)
        if post and path == EVIDENCE_PATH:
            if not legacy or "Content-Type" in self.headers:
                api_http.check_media(self.headers, {"application/octet-stream", *capture.EXTENSIONS}, self.content_size)
        elif post:
            media = self.operation[0].get("body_media") if self.operation else None
            if self.operation and self.operation[0]["name"] == "inbox.upload_evidence":
                from . import private_evidence

                api_http.check_media(self.headers, private_evidence.ALLOWED_UPLOAD_MEDIA_TYPES, self.content_size)
            elif not legacy or "Content-Type" in self.headers:
                api_http.check_media(self.headers, {media or "application/json"}, self.content_size)
            if len(self.headers.get_all("Idempotency-Key", [])) > 1:
                raise contract.Problem("invalid_framing", "Send at most one Idempotency-Key.")
            if self.operation and contract.keyed_write(self.operation[0]) and "Idempotency-Key" not in self.headers:
                raise contract.Problem("invalid_input", "Send an Idempotency-Key for a write.")
            if batch:
                requests = self.body().get("requests")
                if self.credential is None and isinstance(requests, list) and any(
                    isinstance(item, dict) and credential_http.registry_operation(item.get("operation"))
                    for item in requests
                ):
                    raise credential_http.problem("unauthenticated")
                if isinstance(requests, list) and 2 <= len(requests) <= 50:
                    api_http.RATES.take(self.person, command=False, cost=len(requests) - 1)
            if self.alias:
                rest = route_rest(self.alias["path"], path) or ""
                contract.reject_unknown(self.body(), contract.alias_input(self.alias["provider"], unquote(rest)))
            elif media is None:
                self.body()
        if self.alias:
            api_http.record_alias(method, self.alias["path"])

    def keyed_start(self):
        body = self.body()
        route = "/api/tasks"
        sha = idempotency.fingerprint("POST", route, {}, body)
        key = self.headers["Idempotency-Key"]
        with write_claim(self, key, sha, route) as (context, row):
            if row and row["status"]:
                self.write_receipt = claims.receipt(row["last_seq"])
                self.idempotent_replayed = True
                self.keyed_delivery = True
                return self.send(row["status"], bytes(row["response"]), "application/json", "no-store")
            try:
                result = (tasks.recover_start(row, body.get("force") is not False) if row else
                          tasks.start(*(str(body.get(k) or "") for k in ("repo", "prompt", "title", "kind", "ticket")),
                                      force=body.get("force") is not False, claim=context))
                status = 200
            except Exception as e:
                status = refusal_status(e)
                status = status or 500
                result = refusal_answer(e)
            self.write_receipt = event_store.committed_receipt()
            if not row and status == 200 and result.get("run"):
                self.write_receipt = writes.receipt(f"run:{result['run']}", kind="run.started") or self.write_receipt
            if not self.write_receipt and (saved := claims.lookup(*context[:2])):
                self.write_receipt = claims.receipt(saved["first_seq"])
            payload = json.dumps(result, default=str).encode()
            seq = int(self.write_receipt["event_seq"].rsplit(".", 1)[1]) if self.write_receipt else None
            saved = claims.complete(context, status, payload, seq)
            if (saved["route"], saved["request_sha"]) != context[2:]:
                raise idempotency.Reused("This key was used with different content")
            self.write_receipt = claims.receipt(saved["last_seq"])
            self.keyed_delivery = True
            return self.send(saved["status"], bytes(saved["response"]), "application/json", "no-store")

    def publish(self, route, parameters, action):
        if "Idempotency-Key" not in self.headers:
            return action()
        sha = idempotency.fingerprint("POST", route, parameters, self.body())
        with write_claim(self, self.headers["Idempotency-Key"], sha, route) as (context, row):
            if row and row["status"]:
                self.idempotent_replayed = True
            else:
                publication = idempotency.Publication(context, row)
                row = publication.complete(api_http.json_bytes(action(publication)))
            self.write_receipt = claims.receipt(row["last_seq"])
            return json.loads(row["response"])

    def keyed_action(self, method, route, parameters, action, *, atomic=False, status=200, redact=False, claim=None,
                     read_only=False, hash_body=None):
        if claim is None:
            key = self.headers.get("Idempotency-Key")
            if key is None:
                return action()
            sha = idempotency.fingerprint(method, route, parameters, self.body() if hash_body is None else hash_body)
            owning = write_claim(self, key, sha, route)
        else:
            actor, key, claim_route, body = claim
            sha = idempotency.fingerprint("POST", claim_route, {}, body)
            owning = write_claim(self, key, sha, claim_route, actor=actor)
        with owning as (context, row):
            if route == credential_http.PAIRING_START_ROUTE:
                self.success_status = status
                return credential_http.start_pairing(self, key)
            if row and row["status"]:
                self.idempotent_replayed = True
                result = json.loads(row["response"])
                if isinstance(result, dict) and "replayed" in result:
                    result["replayed"] = True
                if (row["status"] == 201 and isinstance(result, dict) and isinstance(result.get("run"), dict)
                        and result["run"].get("id")):
                    self.location = f"/api/v1/runs/{quote(str(result['run']['id']), safe='')}"
                if (row["status"] == 202 and isinstance(result, dict) and isinstance(result.get("export"), dict)
                        and result["export"].get("id")):
                    self.location = f"/api/v1/exports/{quote(str(result['export']['id']), safe='')}"
            elif row:
                raise idempotency.Unconfirmed("The earlier request did not record a result. Check its effect before trying again.")
            elif read_only:
                row, result = self.complete_read_action(context, action, status)
            else:
                row, result = self.complete_action(context, action, atomic, status, redact)
            self.success_status = row["status"]
            self.write_receipt = claims.receipt(row["last_seq"])
            return result

    def complete_read_action(self, context, action, status):
        result = action()
        payload = api_http.json_bytes(result)
        with foundation.tx():
            if (row := idempotency.matching_claim(context)) and row["status"]:
                self.idempotent_replayed = True
                return row, json.loads(row["response"])
            return claims.complete(context, status, payload, None), result

    def complete_action(self, context, action, atomic, status, redact):
        if not atomic:
            claims.claim(context, None)
        self.success_status = status
        with (foundation.tx() if atomic else nullcontext()), event_store.collect_receipts() as collected:
            try:
                result = action()
            except Exception as e:
                err_status = refusal_status(e)
                if not atomic and (isinstance(e, NoRoute) or err_status is not None and 400 <= err_status < 500):
                    claims.abandon(context)
                raise
            receipt = self.write_receipt or event_store.committed_receipt()
            seq = int(receipt["event_seq"].rsplit(".", 1)[1]) if receipt else None
            if atomic and collected:
                seq = collected[-1][0]
            payload = {**result, "text": "[shown once]"} if redact else result
            if context[2] == credential_http.PAIRING_CLAIM_ROUTE:
                context = (*context[:3], credential_http.pairing_claim_fingerprint(context[3]))
            final_status = self.success_status
            return claims.complete(context, final_status, api_http.json_bytes(payload), seq), result

    def admit(self, method: str, path: str) -> None:
        node: tailnet.Node = self.server.node
        hosts = self.headers.get_all("Host", [])
        scheme = "https" if getattr(self.server, "tls", None) is not None else "http"
        self.origin = credential_http.origin_of(scheme, hosts[0]) if len(hosts) == 1 else None
        if self.origin is None or self.origin[1] not in node.names:
            raise Refusal(421, "This server answers only to its tailnet name or address.")
        if path.startswith(webhooks.HOOK_PATH):
            if self._hook_port_active():
                raise Refusal(404, "No such route.")
            if method != "POST":
                raise Refusal(405, "A webhook takes POST.")
            return
        credential_http.authenticate(
            self, method, path, browser_asset=path in WEB_BY_PATH,
            mcp=path == mcp_protocol.PATH, scratch=self.verify_controls is not None,
        )

    def api(self, method: str, path: str, query: dict):
        if self.operation:
            return api.dispatch(self, *self.operation, query)
        if method == "GET" and path == "/api/v1/principals":
            return principals.listing(**{k: query[k] for k in ("kind", "role", "status") if k in query})
        if method == "GET" and path.startswith("/api/v1/principals/"):
            principal = unquote(path.removeprefix("/api/v1/principals/"))
            rows = principals.listing(id=principals.current() if principal == "me" else principal)
            if not rows:
                raise Refusal(404, "No such principal.")
            return rows[0]
        for verb, template, route in ROUTES:
            rest = route_rest(template, path) if verb == method else None
            if rest is not None:
                try:
                    if method == "POST" and route in CLI_ALIASES and not (route is post_chat and rest.endswith("/file")):
                        return self.keyed_action(
                            method, template, {"path": rest},
                            lambda route=route, rest=rest: route(self, rest, query),
                            atomic=atomic_alias(route, unquote(rest)),
                        )
                    return route(self, rest, query)
                except NoRoute:
                    break
        raise Refusal(404, "No such route.")

    def loop_action(self, name: str, action: str):
        if action in ("enable", "disable"):
            return control.switch(name, action == "enable", idem=self.headers.get("Idempotency-Key", ""))
        if action == "start":
            return api.mutation("loop.start", {"loop": name}, None)["run"]
        if action == "try":
            return api.mutation("loop.try", {"loop": name}, None)["run"]
        raise Refusal(404, f"Loops take enable, disable, start or try, not {action}.")

    def draft_loop(self) -> dict:
        b = self.body()
        return api.mutation("loop.draft", {
            "sentence": str(b.get("sentence") or ""),
            "name": str(b.get("name") or ""),
            "repo": str(b.get("repo") or ""),
            "model": str(b.get("model") or ""),
        }, None)["run"]

    def launch_session(self) -> dict:
        b = self.body()
        tools = b.get("tools")
        if tools is not None and not (isinstance(tools, list) and all(isinstance(x, str) for x in tools)):
            raise Refusal(400, "tools is a list of tool names.")
        budget = b.get("budget_usd")
        if budget not in (None, "") and (isinstance(budget, bool) or not isinstance(budget, int | float)):
            raise Refusal(400, "budget_usd is a number of dollars.")
        return api.mutation("session.start", {
            "prompt": str(b.get("prompt", "")),
            "device": str(b.get("device") or ""),
            "model": str(b.get("model") or ""),
            "runner": str(b.get("runner") or ""),
            "tools": tools,
            "repo": str(b.get("repo") or ""),
            "budget_usd": None if budget in (None, "") else float(budget),
        }, None)["session"]

    def start_chat_session(self, chat_id: int) -> dict:
        b = self.body()
        budget = b.get("budget_usd")
        if budget not in (None, "") and (isinstance(budget, bool) or not isinstance(budget, int | float)):
            raise Refusal(400, "budget_usd is a number of dollars.")
        repo = b.get("repo")
        return api.mutation("chat.session_start", {
            "chat": str(chat_id),
            "prompt": str(b.get("prompt", "")),
            "repo": None if repo is None else str(repo),
            "device": str(b.get("device") or ""),
            "model": str(b.get("model") or ""),
            "runner": str(b.get("runner") or ""),
            "budget_usd": None if budget in (None, "") else float(budget),
        }, None)["session"]

    def send_ticket(self, ref: str, publication=None) -> dict:
        b = self.body()
        questions, answers = b.get("questions"), b.get("answers")
        if not all(isinstance(x, list) and all(isinstance(t, str) for t in x) for x in (questions, answers)):
            raise Refusal(400, "Questions and answers take lists of text.")
        base_version = b.get("base_version")
        if base_version is not None and (isinstance(base_version, bool) or not isinstance(base_version, int)):
            raise Refusal(400, "base_version must be an integer.")
        said = triage.send(config.load_or_problem()[0], ref, questions, answers, str(b.get("repo") or ""),
                           publication=publication, base_version=base_version)
        return {"ref": ref, "said": f"{said} {start_poll_without_failing_the_send()}"}

    def usage_row(self, b) -> dict:
        kind = b.get("kind")
        if kind not in USAGE_KINDS:
            raise Refusal(400, f"The kind is one of {', '.join(USAGE_KINDS)}.")
        if b.get("device") not in USAGE_DEVICES:
            raise Refusal(400, f"The device is one of {', '.join(USAGE_DEVICES)}.")
        if not isinstance(b.get("tab"), str) or not USAGE_TAB.fullmatch(b["tab"]):
            raise Refusal(400, "The tab is the page's mark of 16 hex digits.")
        names = {k: b.get(k) or "" for k in ("view", "name", "via")}
        if any(not isinstance(v, str) or (v or k in USAGE_NEEDS[kind]) and not USAGE_NAME.fullmatch(v)
               for k, v in names.items()):
            raise Refusal(400, f"The {' and '.join(USAGE_NEEDS[kind])} of each {kind} are lowercase words joined by "
                               "hyphens, so usage keeps names and never ids or text.")
        ms = b.get("ms", 0)
        if isinstance(ms, bool) or not isinstance(ms, int) or not 0 <= ms <= USAGE_MOST_MS:
            raise Refusal(400, "The time is a whole number of milliseconds, at most a day.")
        return {"at": util.iso(), "kind": kind, "device": b["device"], "tab": b["tab"], "ms": ms, **names}

    def chat_text(self) -> str:
        text = str(self.body().get("text", "")).strip()
        if not text:
            raise Refusal(400, "Write a message first.")
        return text

    def stage_evidence(self, query: dict) -> dict:
        size = self.content_size
        if size > capture.MOST_VIDEO_BYTES:
            raise capture.TooLarge(f"An upload is limited to {capture.MOST_VIDEO_BYTES // capture.MB} MB for a video and "
                                   f"{capture.MOST_IMAGE_BYTES // capture.MB} MB for an image, and this one has "
                                   f"{capture.megabytes(size)}.")
        data = api_http.read_body(self.rfile, size, capture.MOST_VIDEO_BYTES)
        return capture.stage(data, query.get("name", ""), query.get("source", ""), query.get("seconds", ""))

    def send_evidence(self, evidence_id: int) -> None:
        with foundation.one_read() as conn:
            self.read_seq = events.metadata(conn)["head"]
            path, row = capture.staged_file(evidence_id)
        total = path.stat().st_size
        first, last, status = 0, total - 1, 200
        wanted = EVIDENCE_RANGE.fullmatch((self.headers.get("Range") or "").strip())
        if total > 0 and wanted and (wanted[1] or wanted[2]):
            if wanted[1]:
                start, end = int(wanted[1]), int(wanted[2] or total - 1)
            else:
                start, end = max(total - int(wanted[2]), 0), total - 1
            end = min(end, total - 1)
            if 0 <= start <= end:
                first, last, status = start, end, 206
        self.head(status, row["type"], "no-store", last - first + 1)
        self.send_header("Accept-Ranges", "bytes")
        if status == 206:
            self.send_header("Content-Range", f"bytes {first}-{last}/{total}")
        try:
            self.end_headers()
            with path.open("rb") as f:
                f.seek(first)
                left = last - first + 1
                while left > 0 and (chunk := f.read(min(SKIP_CHUNK, left))):
                    self.wfile.write(chunk)
                    left -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def hook_body(self) -> bytes:
        size = api_http.content_length(self.headers, required=False)
        return api_http.read_body(self.rfile, size, webhooks.MAX_HOOK_BODY)

    def body(self) -> dict:
        if self.parsed_body is None:
            self.parsed_body = api_http.json_object(api_http.read_body(self.rfile, self.content_size, api_http.MAX_JSON_BYTES))
        return self.parsed_body

    def send_json(self, status: int, data, retry_after: int = 0, *, conditional=False, tag=None) -> None:
        kind = "application/json"
        if status >= 400 and canonical_path(getattr(self, "api_path", "")):
            data = api_http.problem(status, data)
            if self.api_path == mcp_protocol.PATH:
                data = mcp_protocol.protect_problem(data)
            kind = "application/problem+json"
        self.send(status, api_http.json_bytes(data), kind, "private, no-cache" if conditional else "no-store",
                  retry_after, conditional=conditional, tag=tag)

    def send_events(self, run_id: str, query: dict) -> None:
        if not RUN_ID.fullmatch(run_id):
            raise board.NotARunId(f"'{run_id}' is not a run id.")
        with foundation.one_read() as conn:
            self.read_seq = events.metadata(conn)["head"]
            if not run_lines.path(run_id).exists() and not run_store.run_get(run_id, connect=foundation.reader):
                raise control.NotFound(f"nothing has the id {run_id}")
        start = whole_number(query.get("from", "0"))
        if query.get("follow") != "1":
            found = (line for line in run_lines.read(run_id) if run_lines.seq_of(line) > start)
            return self.send(200, b"".join(map(event_line, found)), EVENTS_TYPE, "private, no-cache", conditional=True)
        self.head(200, EVENTS_TYPE, "no-store")
        try:
            with self.event_connection() as dropped:
                self.stream_headers()
                ended = run_ended(run_id)

                def until():
                    return self.stream_problem() or (dropped and dropped()) or ended()

                for line in run_lines.follow(run_id, start, until):
                    cleaned = scrub.text(event_line(line).decode("utf-8", "replace"), "api", f"/api/runs/{run_id}/events")
                    self.stream_write(cleaned.encode("utf-8"))
        except OSError:
            pass

    def end_headers(self, *, streaming=False) -> None:
        self.send_header("X-Arete-Engine", codebase.STAMP)
        if not getattr(self, "hook", False):
            self.send_header("Arete-API", contract.VERSION)
        if getattr(self, "alias", None):
            self.send_header("Deprecation", "true")
        if getattr(self, "read_seq", None):
            self.send_header("Arete-Seq", self.read_seq)
        if getattr(self, "instance_header", None):
            self.send_header("Arete-Instance", self.instance_header)
            credential = getattr(self, "credential", None)
            if credential is not None and credential.kind == "session":
                self.send_header("Arete-Session", "paired")
        if getattr(self, "set_cookie", None):
            self.send_header("Set-Cookie", self.set_cookie)
        if getattr(self, "mcp_session", None):
            self.send_header(mcp_protocol.SESSION_HEADER, self.mcp_session)
        if streaming and self.request_version != "HTTP/0.9":
            self._headers_buffer.append(b"\r\n")
            self.stream_write(b"".join(self._headers_buffer))
            self._headers_buffer.clear()
        else:
            super().end_headers()

    def send_security_headers(self) -> None:
        self.send_header("Content-Security-Policy", PAGE_POLICY)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")

    def head(self, status: int, kind: str, cache: str, length: int | None = None) -> None:
        self.send_response(status)
        if status != 304:
            self.send_header("Content-Type", kind)
        if length is not None:
            self.send_header("Content-Length", str(length))
        if status == 405 and (allowed := getattr(self, "allowed_methods", ())):
            self.send_header("Allow", ", ".join(allowed))
        if status == 409 and (rotation := getattr(self, "mcp_rotation_accepted", None)):
            self.send_header(mcp_protocol.ROTATION_ACCEPTED_HEADER, rotation)
        self.send_header("Cache-Control", cache)
        self.send_header("X-Arete-Code", WEB_CODE)
        if getattr(self, "idempotent_replayed", False):
            self.send_header("Idempotent-Replayed", "true")
        if 200 <= status < 300 and getattr(self, "write_receipt", None):
            self.send_header("Arete-Seq", self.write_receipt["event_seq"])
        if 200 <= status < 300 and getattr(self, "location", None):
            self.send_header("Location", self.location)
        self.send_security_headers()

    def _scrub_payload(self, status: int, payload: bytes, kind: str) -> bytes:
        if not payload:
            return payload
        media = kind.split(";", 1)[0].strip().lower()
        if media not in ("application/json", "application/problem+json", "application/x-ndjson",
                         "text/event-stream", "text/plain"):
            return payload
        subject = getattr(self, "api_path", "") or request_path(getattr(self, "path", ""))
        op = getattr(self, "operation", None)
        op_name = op[0]["name"] if op else ""
        if 200 <= status < 300 and op_name in ("token.issue", "token.rotate", "webhook.rotate") and media == "application/json":
            try:
                parsed = json.loads(payload.decode("utf-8"))
                if isinstance(parsed, dict) and isinstance(parsed.get("text"), str):
                    secret_text = parsed.pop("text")
                    cleaned = scrub.value(parsed, "api", subject)
                    cleaned["text"] = secret_text
                    return api_http.json_bytes(cleaned)
            except (UnicodeDecodeError, ValueError):
                pass
        return scrub.text(payload.decode("utf-8", "replace"), "api", subject).encode("utf-8")

    def send(self, status: int, payload: bytes, kind: str, cache: str, retry_after: int = 0, *, conditional=False, tag=None) -> None:
        payload = self._scrub_payload(status, payload, kind)
        if conditional and tag is None:
            tag = api_http.etag(payload, kind, self.read_seq)
        if conditional and tag and api_http.matches_etag(self.headers, tag):
            status, payload = 304, b""
        self.head(status, kind, cache, None if status in (204, 304) else len(payload))
        if tag:
            self.send_header("ETag", tag)
        if retry_after:
            self.send_header("Retry-After", str(retry_after))
        try:
            self.end_headers()
            if payload and self.command != "HEAD":
                self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def log_request(self, code="-", size="-") -> None:
        if getattr(self, "api_path", ""):
            method = self.command if self.command in ("GET", "POST", "HEAD", "PUT", "PATCH", "DELETE", "OPTIONS") else "other"
            api_http.log_request(method, getattr(self, "route", "unmatched"), code, getattr(self, "actor", None),
                                 bool(getattr(self, "alias", None)), self.started)

    def log_message(self, format: str, *args) -> None:
        if not getattr(self, "raw_requestline", b"").startswith(tailnet.TLS_HANDSHAKE):
            super().log_message(format, *args)


class Redirect(Handler):
    def answer(self, method: str) -> None:
        path = request_path(self.path)
        route = contract.match(method, path)
        if path == mcp_protocol.PATH or credential_http.require_tls(route[0] if route else None):
            error = credential_http.problem("tls_required")
            return self.send_json(error.status, refusal_answer(error))
        node: tailnet.Node = self.server.node
        target = self.path if self.path.startswith("/") and not any(ord(c) < 0x21 or ord(c) == 0x7f for c in self.path) else "/"
        if target.startswith("//"):
            target = "/" + target.lstrip("/")
        self.send_response(308)
        self.send_header("Location", f"https://{node.name}:{self.server.server_port}{target}")
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.send_security_headers()
        self.end_headers()


def event_line(line: dict) -> bytes:
    return json.dumps(line, ensure_ascii=False, default=str).encode() + b"\n"


def run_ended(run_id: str) -> Callable[[], bool]:
    from . import leases

    quiet_since = None

    def ended() -> bool:
        nonlocal quiet_since
        row = run_store.run_get(run_id, connect=foundation.reader) or {}
        if row.get("status") == "running" and leases.is_live(row):
            quiet_since = None
            return False
        quiet_since = quiet_since or time.monotonic()
        return time.monotonic() - quiet_since >= END_GRACE_SECONDS

    return ended


def draft_choices() -> dict:
    cfg = config.load_or_problem()[0]
    return {"repos": [r.name for r in cfg.repos], "models": sessions.known_models(cfg),
            "default_model": cfg.model("loop")}


def research_ticket(ref: str, force: bool) -> dict:
    r = research.ticket(ref)
    if not r:
        raise control.NotFound(f"{ref} is not a research ticket on the triage board")
    return {"ref": r["ref"], "run": loop_run.launch("research", events=[{"ref": r["ref"], "force": force}])["id"]}


def forget_proposal(proposal_id: int) -> dict:
    from . import drafts, miner

    item = inbox_store.get_open_by_subject(f"draft:{proposal_id}")
    if item is not None and item["kind"] == "proposal":
        return inbox.resolve(
            item["id"], base_version=item["version"], verb="accept", allow_legacy_auth=True
        )["result"]
    row = drafts.get(proposal_id)
    if row is None or row["kind"] != "miner" or row["state"] != "valid":
        raise control.NotFound(f"#{proposal_id} is not an open memory fact or harness fix")
    if miner.classify_draft(config.load_or_problem()[0], row) not in ("memory", "hand"):
        raise control.NotFound(f"#{proposal_id} is not an open memory fact or harness fix")
    if not drafts.move(row["numeric_id"], "valid", "discarded"):
        raise control.NotFound(f"#{proposal_id} is not an open memory fact or harness fix")
    return {"id": proposal_id}


def approve_rule(proposal_id: int) -> dict:
    from . import drafts, miner

    row = drafts.get(proposal_id, connect=foundation.reader)
    if (row is None or row["kind"] != "miner" or row["state"] != "valid"
            or miner.classify_draft(config.load_or_problem()[0], row) != "approve"):
        raise control.NotFound(f"#{proposal_id} is not a rule waiting for approval")
    control.detach(["file-rule", str(proposal_id), "--local"])
    return {"id": proposal_id}


def reject_rule(proposal_id: int) -> dict:
    from . import drafts

    row = drafts.get(proposal_id)
    if row is None or row["kind"] != "miner" or row["state"] != "valid":
        raise control.NotFound(f"#{proposal_id} is not a rule waiting for approval")
    if not drafts.move(row["numeric_id"], "valid", "declined", reason="rejected by owner"):
        raise control.NotFound(f"#{proposal_id} is not a rule waiting for approval")
    return {"id": proposal_id}


def install_serve(inside_serve: bool) -> dict:
    if control.serve_beat().get("alive"):
        raise Refusal(409, "Serve is already up, so it needs no install")
    if inside_serve:
        control.detach(["install"], "install.log")
        return {"restarting": True}
    res = util.sh([sys.executable, "-m", "arete.cli", "install"], timeout=INSTALL_SECONDS)
    said = "; ".join(line.strip() for line in (res.stdout + res.stderr).splitlines() if line.strip())
    if res.returncode != 0:
        raise Refusal(500, f"Serve did not install: {util.first_line(said or f'exit {res.returncode}', 400)}")
    return {"restarting": False, "said": util.first_line(said, 400)}


def start_poll_without_failing_the_send() -> str:
    try:
        if not control.find_loop("poll").enabled:
            return "The poll loop is off, so it builds once you turn poll on."
        loop_run.launch("poll")
    except control.Busy:
        return "A poll is running now, so the next one picks it up."
    except Exception as e:
        return f"The poll did not start: {util.first_line(str(e), 200)}."
    return "Started a poll to build it."


def chat_session_parts(rest: str) -> list[str] | None:
    return unquote(rest).split("/") if "/sessions" in f"/{rest}" else None


def get_meta(handler, rest, query):
    return api.meta()


def get_push(handler, rest, query):
    return webpush.subscription_state()


def get_sidebar(handler, rest, query):
    return board.sidebar(chat.pulse())


def get_live(handler, rest, query):
    return board.live_board(chat.pulse()["draft"], include_ticket_progress=handler is None)


def get_runs(handler, rest, query):
    return board.runs_board(query, limit=whole_number(query.get("limit", str(board.RECENT_RUNS))))


def get_run(handler, rest, query):
    return board.run_board(unquote(rest), messages_after=whole_number(query.get("messages_after", "0")),
                           include_ticket_progress=handler is None)


def get_tasks(handler, rest, query):
    return {"tasks": tasks.task_summaries()}


def get_task(handler, rest, query):
    return tasks.view(unquote(rest), query.get("repo", ""))


def get_asks(handler, rest, query):
    return tasks.asks_view(owner_only=query.get("include_recovery") != "1")


def get_health(handler, rest, query):
    return board.health_board(include_held=False)


def get_triage(handler, rest, query):
    return board.panel(board.triage_board)


def get_outcomes(handler, rest, query):
    return board.panel(board.outcomes)


def get_insight(handler, rest, query):
    chart = unquote(rest)
    values = {"chart": chart, **{k: v for k, v in query.items() if k in ("days", "by", "min_seq", "price_version", "run_id", "step")}}
    with foundation.one_read() as conn:
        seq = event_store.metadata(conn)["head"]
        payload, validator = api.read_insight(values, conn=conn)
        if handler is not None:
            api_http.set_etag_context((seq, validator))
        return {"seq": seq, **payload}


def get_find(handler, rest, query):
    return board.find()


def get_usage(handler, rest, query):
    return board.usage_board(whole_number(query.get("days", str(board.USAGE_DAYS))))


def get_settings(handler, rest, query):
    return settings.current()


def get_capture(handler, rest, query):
    return capture.view(connect=foundation.reader)


def get_chats(handler, rest, query):
    return chat.listing()


def get_chat(handler, rest, query):
    parts = chat_session_parts(rest)
    if parts and len(parts) == 2 and parts[1] == "sessions":
        return chat.sessions_of(whole_number(parts[0]))
    if parts and len(parts) == 4 and parts[1] == "sessions" and parts[3] == "report":
        return chat.session_report(whole_number(parts[0]), parts[2])
    return chat.view(whole_number(unquote(rest)))


def get_log(handler, rest, query):
    run_id = unquote(rest)
    return {"id": run_id, "lines": board.run_log(run_id)}


def get_loops(handler, rest, query):
    return {"loops": control.loop_views(connect=foundation.reader), "serve": control.serve_beat(),
            "draft": draft_choices()}


def get_loop(handler, rest, query):
    return control.loop_detail(unquote(rest), connect=foundation.reader)


def get_incidents(handler, rest, query):
    return board.incidents_board()


def get_incident(handler, rest, query):
    return board.incident_board(unquote(rest))


def get_feed(handler, rest, query):
    return control.feed(unquote(rest), whole_number(query.get("after", "0")))


def get_sessions(handler, rest, query):
    return {"sessions": sessions.views(connect=foundation.reader), "choices": sessions.choices()}


def post_usage(handler, rest, query):
    return record_usage(handler, handler.body())


def record_usage(handler, values):
    insights_store.add_usage(handler.usage_row(values), board.KEEP_USAGE_DAYS)
    return {}


def post_capture(handler, rest, query):
    return capture.save(handler.body())


def post_capture_context(handler, rest, query):
    return capture.add_context(handler.body(), WEB_CODE)


def post_capture_submit(handler, rest, query):
    return capture.submit(handler.body())


def post_capture_context_drop(handler, rest, query):
    return capture.drop_context()


def post_capture_discard(handler, rest, query):
    return capture.discard()


def post_capture_evidence(handler, rest, query):
    if drop := EVIDENCE_DROP.fullmatch(f"{EVIDENCE_PATH}/{rest}"):
        return capture.drop_evidence(whole_number(drop[1]))
    raise NoRoute


def post_settings(handler, rest, query):
    body = handler.body()
    base_version = body.get("base_version")
    values = {k: v for k, v in body.items() if k != "base_version"}
    return settings.save(values, base_version=base_version, actor=principals.current(),
                         source="dashboard", idem=handler.headers.get("Idempotency-Key", ""))


def post_chat_new(handler, rest, query):
    created = api.mutation("chat.create", {"project": str(handler.body().get("project") or "")}, None)
    return chat.view(created["chat"]["id"])


def post_chat(handler, rest, query):
    parts = chat_session_parts(rest)
    if parts and len(parts) == 2 and parts[1] == "sessions":
        return handler.start_chat_session(whole_number(parts[0]))
    if parts and len(parts) == 4 and parts[1] == "sessions" and parts[3] == "stop":
        return chat.stop_session(whole_number(parts[0]), parts[2])
    chat_id, _, action = unquote(rest).rpartition("/")
    if action == "send":
        number = whole_number(chat_id)
        api.mutation("chat.send", {"chat": str(number), "text": handler.chat_text()}, None)
        return chat.view(number)
    if action == "file":
        number = whole_number(chat_id)
        body = handler.body()
        draft = body.get("draft")
        if "draft" in body and (not isinstance(draft, str) or not re.fullmatch(r"[0-9a-f]{64}", draft)):
            raise Refusal(400, "The draft fingerprint takes 64 lowercase hex digits.")
        repo = body.get("repo")
        if repo is not None and not isinstance(repo, str):
            raise Refusal(400, "repo must be a string.")
        title = body.get("title")
        if title is not None and not isinstance(title, str):
            raise Refusal(400, "title must be a string.")
        return handler.publish(
            "/api/chats/{n}/file",
            {"n": str(number)},
            lambda publication=None: chat.file_draft(number, publication, draft=draft, repo=repo, title=title),
        )
    if action == "drop":
        return drop_chat(chat_id)
    raise NoRoute


def post_incident_switch(handler, rest, query):
    on = handler.body().get("on")
    if type(on) is not bool:
        raise control.Refused('switch takes {"on": true} or {"on": false}')
    return oncall.switch(on)


def post_incident(handler, rest, query):
    incident_id, _, action = unquote(rest).rpartition("/")
    if action in STEERING:
        return getattr(oncall, action)(board.incident_number(incident_id))
    raise NoRoute


def post_loop_new(handler, rest, query):
    return handler.draft_loop()


def post_loop(handler, rest, query):
    name, _, action = unquote(rest).rpartition("/")
    return handler.loop_action(name, action)


def post_run(handler, rest, query):
    run_id, _, action = unquote(rest).partition("/")
    body = handler.body()
    base_version = body.get("base_version")
    result = None
    if action == "stop":
        return stop_run(handler, run_id, base_version, public=True)
    elif action == "answer":
        text = str(body.get("text") or "")
        from .store import asks as ask_store

        if not ask_store.asks_of(run_id, "open") and (item := inbox_store.get_open_by_subject(f"run:{run_id}")):
            result = inbox.resolve(
                item["id"],
                base_version=item["version"],
                verb="answer",
                answer=text,
                credential=handler.credential,
                allow_legacy_auth=True,
            )["result"]
        else:
            result = tasks.reply(run_id, text)
    elif action == "resume":
        started = api.mutation("run.resume", {
            "run": run_id,
            **({"node": str(body["step"])} if body.get("step") else {}),
            **({"base_version": base_version} if base_version is not None else {}),
        }, None)["run"]
        result = tasks.answer(str(started.get("issue") or ""), started.get("repo") or "", started["id"],
                              started["status"], "started")
    elif action == "repair":
        started = api.mutation("run.repair", {
            "run": run_id,
            **({"base_version": base_version} if base_version is not None else {}),
        }, None)["run"]
        result = tasks.answer(str(started.get("issue") or ""), started.get("repo") or "", started["id"],
                              started["status"], "started")
    elif action.startswith("steps/"):
        started = api.mutation("run.step", {
            "run": run_id,
            "node": action[len("steps/"):],
            "set": body.get("set") or {},
            **({"base_version": base_version} if base_version is not None else {}),
        }, None)["run"]
        result = tasks.answer(str(started.get("issue") or ""), started.get("repo") or "", started["id"],
                              started["status"], "started")
    else:
        raise NoRoute
    if result.get("run") and result["run"] != run_id and action in ("answer", "repair", "resume"):
        from . import cohorts

        cohorts.owner_intervention(result, f"owner {action}")
    handler.write_receipt = event_store.committed_receipt(f"run:{run_id}")
    if result.get("run") and result["run"] != run_id:
        handler.write_receipt = writes.receipt(f"run:{result['run']}", kind="run.started")
    return result


def stop_run(handler, run_id, base_version=None, *, public=False):
    result = control.stop_run(run_id, base_version, public=public)
    handler.write_receipt = event_store.committed_receipt(f"run:{run_id}", first=True)
    return result


def steer_run(run_id, text):
    return sessions.send(run_id, text)


def drop_chat(chat_id):
    return chat.drop_draft(whole_number(chat_id))


def post_push_subscribe(handler, rest, query):
    return webpush.subscribe(handler.body(), principals.contact(handler.person))


def post_push_remove(handler, rest, query):
    return webpush.remove(str(handler.body().get("id") or ""))


def post_push_test(handler, rest, query):
    return webpush.send_test(config.load_or_problem()[0])


def _ask_alias_answers(ask: dict, body: dict) -> list[dict]:
    remaining = owner_asks.unstaged(ask)
    try:
        resolved = owner_asks.answers_for(remaining, body)
    except (ValueError, TypeError) as e:
        raise control.Refused(str(e)) from None
    raw_answers = body.get("answers") if isinstance(body.get("answers"), list) else []
    converted = []
    for i, (q, ans) in enumerate(zip(remaining["questions"], resolved, strict=True)):
        if ans.get("declined"):
            converted.append({"declined": True})
        elif q["kind"] == "secret" and i < len(raw_answers) and isinstance(raw_answers[i], dict) and "secret" in raw_answers[i]:
            converted.append({"secret": raw_answers[i]["secret"]})
        elif "picked" in ans:
            converted.append({"choice": ans["picked"] if q.get("multiple") else ans["picked"][0]})
        elif ans.get("done"):
            converted.append({"done": True})
        else:
            converted.append({"text": ans.get("text", "")})
    return converted


def post_ask(handler, rest, query):
    ask_id, _, action = unquote(rest).partition("/")
    if action != "answer":
        raise NoRoute
    body = handler.body()
    if isinstance(body, dict) and "stop" in body:
        return tasks.answer_ask(ask_id, body)
    item = inbox_store.get_open_by_subject(f"ask:{ask_id}")
    if item is not None:
        from .store import asks as ask_store

        ask = ask_store.ask_get(ask_id)
        if ask is not None and ask["status"] == "open":
            answers = _ask_alias_answers(ask, body)
            verb = "choose" if item["kind"] == "choice" else "answer"
            return inbox.resolve(
                item["id"],
                base_version=item["version"],
                verb=verb,
                answers=answers,
                credential=handler.credential,
                allow_legacy_auth=True,
            )["result"]
    return tasks.answer_ask(ask_id, body)


def post_approval(handler, rest, query):
    number = whole_number(unquote(rest))
    yes = handler.body().get("approve") is True

    def _decide(publication=None):
        from .store import outbox as outbox_store

        item = inbox_store.get_open_by_subject(f"approval:{number}")
        if item is None:
            with foundation.tx() as c:
                ob = outbox_store.get_by_legacy_approval(c, number) if outbox_store.available(c) else None
                if ob is not None:
                    inbox.sync(c, "outbox")
            if ob is not None:
                item = inbox_store.get_open_by_subject(f"outbox:{ob['id']}")
        if item is not None:
            resolved = inbox.resolve(
                item["id"],
                base_version=item["version"],
                verb="approve" if yes else "reject",
                credential=handler.credential,
                publication=publication,
                allow_legacy_auth=True,
            )
            res = resolved["result"]
            if isinstance(res, dict) and "id" in res and "state" in res:
                return {"id": number, "approved": yes, "result": res["id"]}
            return res
        return control.decide(number, yes, publication=publication)

    return handler.publish("/api/approvals/{id}", {"id": str(number)}, _decide)


def post_task(handler, rest, query):
    b = handler.body()
    res = api.mutation("task.create", {
        "repo": str(b.get("repo") or ""),
        "body": str(b.get("prompt") or ""),
        "title": str(b.get("title") or ""),
        "kind": str(b.get("kind") or ""),
        "ticket": str(b.get("ticket") or ""),
        "force": b.get("force") is not False,
        "start": True,
    }, None)
    run = res.get("run") or {}
    return {
        "task": res["task"]["id"],
        "repo": res["task"]["repo"],
        "run": run.get("id", ""),
        "state": res.get("state", ""),
        "why": res.get("why", ""),
    }


def post_sessions(handler, rest, query):
    return handler.launch_session()


def post_session(handler, rest, query):
    session_id, _, action = unquote(rest).rpartition("/")
    if action == "send":
        return steer_run(session_id, str(handler.body().get("text", "")))
    if action == "stop":
        session = run_store.run_get(session_id)
        if not session or session["kind"] != "session":
            raise control.NotFound(f"no session {session_id}")
        return stop_run(handler, session_id)
    raise NoRoute


def post_device(handler, rest, query):
    import concurrent.futures

    name, _, action = unquote(rest).rpartition("/")
    if action == "probe":
        key = handler.headers.get("Idempotency-Key") or secrets.token_hex(12)
        wait_seconds = api.prefer_wait(handler, default=2.0, maximum=10.0)
        future = devices.probe_async(name, idem=key)
        try:
            return future.result(timeout=wait_seconds)
        except concurrent.futures.TimeoutError:
            handler.success_status = 202
            return {
                "accepted": True,
                "watch": f"/api/v1/events?idem={quote(key, safe='')}",
                "device": name,
            }
    raise NoRoute


def post_triage_refresh(handler, rest, query):
    res = api.mutation("triage.refresh", {}, None)
    return {"run": res.get("run") or ""}


def post_triage(handler, rest, query):
    raw_ref, _, action = rest.rpartition("/")
    ref, action = unquote(raw_ref), unquote(action)
    if action == "send":
        return handler.publish("/api/triage/{ref}/send", {"ref": raw_ref},
                               lambda publication=None: handler.send_ticket(ref, publication))
    if action == "research":
        res = api.mutation("triage.research", {"ticket": ref, "force": handler.body().get("force") is True}, None)
        return {"ref": res["ref"], "run": res.get("run") or ""}
    raise NoRoute


def post_checks_run(handler, rest, query):
    res = api.mutation("health.check", {}, None)
    return {"run": "", "ok": res["ok"]}


def post_skipped(handler, rest, query):
    name, _, action = unquote(rest).rpartition("/")
    if action == "run":
        item = inbox_store.get_open_by_subject(f"skipped:{name}")
        if item is not None:
            return inbox.resolve(
                item["id"],
                base_version=item["version"],
                verb="accept",
                credential=handler.credential,
                allow_legacy_auth=True,
            )["result"]
        return pipeline.run_skipped(name)
    raise NoRoute


def post_proposal(handler, rest, query):
    proposal_id, _, action = unquote(rest).rpartition("/")
    if action not in ("done", "approve", "reject"):
        raise NoRoute
    pid = whole_number(proposal_id)
    item = inbox_store.get_open_by_subject(f"draft:{pid}")
    if item is not None and item["kind"] == "proposal":
        verb = "decline" if action == "reject" else "accept"
        return inbox.resolve(
            item["id"],
            base_version=item["version"],
            verb=verb,
            credential=handler.credential,
            allow_legacy_auth=True,
        )["result"]
    if action == "done":
        return forget_proposal(pid)
    if action == "approve":
        return approve_rule(pid)
    return reject_rule(pid)


def post_serve_install(handler, rest, query):
    return install_serve(handler.server.inside_serve)


ROUTES = tuple((entry["method"], entry["path"], globals()[entry["provider"]]) for entry in contract.ALIASES
               if not entry.get("transport"))
CLI_ALIASES = (post_ask, post_chat, post_incident_switch, post_incident, post_loop, post_proposal, post_run,
               post_serve_install, post_session, post_sessions)


def atomic_alias(route, rest):
    return ((route is post_chat and rest.endswith("/drop"))
            or (route is post_session and rest.endswith("/send")))


def handlers() -> tailnet.Handlers:
    state = verify_faults.state_path()
    if state is None or state != paths.STATE_DIR.absolute():
        return tailnet.Handlers(Handler, Redirect)
    try:
        with verify_faults.scratch_state(state):
            pass
    except OSError:
        return tailnet.Handlers(Handler, Redirect)
    controls = verify_faults.Controls(state)

    class ScratchHandler(Handler):
        verify_controls = controls

    return tailnet.Handlers(ScratchHandler, Redirect)


V1_HOOK_PATH = "/api/v1/hooks/"


class HookHandler(BaseHTTPRequestHandler):
    server_version = "http"
    sys_version = ""

    def log_message(self, format: str, *args) -> None:
        return

    def _send_empty(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def _send_alias_json(self, status: int, data: dict) -> None:
        raw = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _route_kind(self, path: str) -> tuple[str, str] | None:
        if path.startswith(V1_HOOK_PATH) and len(path) > len(V1_HOOK_PATH):
            return "v1", unquote(path[len(V1_HOOK_PATH):])
        if path.startswith(webhooks.HOOK_PATH) and len(path) > len(webhooks.HOOK_PATH):
            return "alias", unquote(path[len(webhooks.HOOK_PATH):])
        return None

    def _reject_non_post(self) -> None:
        path = request_path(self.path)
        self._send_empty(405 if self._route_kind(path) is not None else 404)

    def do_GET(self) -> None:
        self._reject_non_post()

    def do_HEAD(self) -> None:
        self._reject_non_post()

    def do_PUT(self) -> None:
        self._reject_non_post()

    def do_PATCH(self) -> None:
        self._reject_non_post()

    def do_DELETE(self) -> None:
        self._reject_non_post()

    def do_OPTIONS(self) -> None:
        self._reject_non_post()

    def do_POST(self) -> None:
        entered = POSTS_IN_FLIGHT.enter()
        try:
            path = request_path(self.path)
            routed = self._route_kind(path)
            if routed is None:
                self._send_empty(404)
                return
            mode, target = routed
            if not entered:
                if mode == "v1":
                    self._send_empty(503)
                else:
                    self._send_alias_json(503, {"error": RESTARTING})
                return
            try:
                size = api_http.content_length(self.headers, required=False)
                body = api_http.read_body(self.rfile, size, webhooks.MAX_HOOK_BODY)
                with principals.acting("hand"), event_store.request_scope(f"POST {path}"):
                    got = webhooks.receive(target, self.headers, body)
            except Exception as err:
                status = refusal_status(err) or 500
                if mode == "v1":
                    self._send_empty(status)
                else:
                    self._send_alias_json(status, refusal_answer(err))
                return
            if mode == "v1":
                self._send_empty(202)
            else:
                self._send_alias_json(202 if got.get("queued") else 200, got)
        finally:
            if entered:
                POSTS_IN_FLIGHT.add(-1)


class HookServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def open_hook_server(port: int) -> HookServer:
    return HookServer(("127.0.0.1", int(port)), HookHandler)


def serve(port: int | None = None, inside_serve: bool = False, host: tailnet.Tailscale | None = None) -> NoReturn:
    cfg = config.load_or_problem()[0]
    port = port or cfg.dashboard_port
    while True:
        try:
            foundation.ensure_schema()
            foundation.migrate_on_demand()
            break
        except foundation.IncompatibleSchema:
            if not inside_serve:
                raise
            time.sleep(RESTART_RETRY_SECONDS)
    from . import factory_control
    from .store import factory

    installed = factory.available()
    if installed:
        factory_control.notify()
    accepting = not installed or factory.view()["phase"] == "on"
    if accepting:
        chat.recover()
        inbox.on_server_start()
    if accepting and inside_serve:
        capture.recover()
    elif accepting:
        from . import serve

        with util.lock(serve.SERVE_LOCK) as free:
            if free and (not installed or factory.view()["phase"] == "on"):
                capture.recover()
    hook_server: HookServer | None = None
    if cfg.dashboard_hook_port > 0:
        hook_server = open_hook_server(cfg.dashboard_hook_port)
        threading.Thread(target=hook_server.serve_forever, name="arete-hook-listener", daemon=True).start()
    try:
        with util.repeating(60, maintain_credentials, "credential-maintenance"):
            tailnet.serve(handlers(), cfg, port, inside_serve, host)
    finally:
        if hook_server is not None:
            hook_server.shutdown()
            hook_server.server_close()


def maintain_credentials():
    try:
        tokens.maintain()
    except Exception as error:
        print(f"Credential maintenance failed ({type(error).__name__})", file=sys.stderr)
