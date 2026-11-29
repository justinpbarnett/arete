from __future__ import annotations

import base64
import contextlib
import dataclasses
import hashlib
import math
import os
import re
import selectors
import shlex
import signal
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path

from . import (
    codebase,
    contract,
    device_turns,
    devices,
    environment,
    leases,
    owner_asks,
    paths,
    principals,
    record,
    run_streams,
    ssh,
    util,
    worker_lease,
    worker_listener,
)
from .store import blobs as blob_store
from .store import db as foundation
from .store import devices as device_store
from .store import events as event_store
from .store import runs as run_store

BACKOFF = (1.0, 2.0, 4.0, 10.0)
FORWARD_OPTIONS = (
    "-N",
    "-o", "ExitOnForwardFailure=yes",
    "-o", "ServerAliveInterval=5",
    "-o", "ServerAliveCountMax=2",
)
TCP_ALLOCATED_RE = re.compile(r"Allocated port\s+(\d+)", re.IGNORECASE)
_SAFE_RUN_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_DEVICE_FIELDS = frozenset(f.name for f in dataclasses.fields(ssh.Device))

_PLACEMENTS_LOCK = threading.Lock()
_PLACEMENTS: dict[int, dict[str, object]] = {}

_SUPERVISOR_LOCK = threading.Lock()
_SUPERVISOR: ForwardSupervisor | None = None


def worker_script_path() -> Path:
    return Path(__file__).resolve().with_name("device_worker.py")


def worker_script_bytes() -> bytes:
    return worker_script_path().read_bytes()


def worker_script_sha256() -> str:
    return hashlib.sha256(worker_script_bytes()).hexdigest()


def remote_worker_path(sha256: str = "") -> str:
    return f"~/.arete-worker/bin/{sha256 or worker_script_sha256()}.py"


def mcp_ask_command() -> list[str]:
    return ["python3", remote_worker_path(), "mcp-ask"]


_MAX_SSH_BANNER_BYTES = 65536


def remote_socket_path(run_id: str) -> str:
    run_id = run_streams.safe_run_id(run_id)
    return f"/tmp/arete-{run_id}.sock"  # noqa: S108


def worker_url_for_device(device: ssh.Device, run_id: str) -> str:
    reach = device.effective_reach
    if reach == "socket":
        return f"unix:{remote_socket_path(run_id)}"
    if reach == "tailnet":
        return worker_listener.tailnet_url()
    return ""


def _device_from_dict(data: object, *, strict: bool = False, _depth: int = 0) -> ssh.Device | None:
    if data is None:
        return None
    if not isinstance(data, dict):
        if strict:
            raise contract.Problem("invalid_input", "device_spec must be an object.")
        return None
    if _depth > 8:
        if strict:
            raise contract.Problem("invalid_input", "device_spec via chain is too deep.")
        return None
    filtered: dict[str, object] = {}
    for key, val in data.items():
        if key not in _DEVICE_FIELDS:
            continue
        if key == "via":
            filtered["via"] = _device_from_dict(val, strict=strict, _depth=_depth + 1) if val is not None else None
        else:
            filtered[key] = val
    if not filtered.get("name") or not isinstance(filtered.get("name"), str):
        if strict:
            raise contract.Problem("invalid_input", "device_spec requires name.")
        return None
    kind = filtered.get("kind", "local")
    if kind not in devices.KINDS:
        if strict:
            raise contract.Problem("invalid_input", f"Unsupported device kind {kind!r}.")
        return None
    try:
        if "port" in filtered:
            filtered["port"] = ssh.validate_port(filtered["port"])
        dev = ssh.Device(**filtered)
        ssh.validate_device(dev)
        return dev
    except (TypeError, ValueError, ssh.DeviceError) as exc:
        if strict:
            raise contract.Problem("invalid_input", str(exc)) from None
        return None


def placements_dir(run_id: str) -> Path:
    return paths.RUNS_DIR / run_streams.safe_run_id(run_id) / "placements"


def placement_meta_file(run_id: str, lease_id: int) -> Path:
    return placements_dir(run_id) / f"L-{int(lease_id)}.json"


def placement_stream_file(run_id: str, lease_id: int) -> Path:
    return placements_dir(run_id) / f"L-{int(lease_id)}{record.RECORD_SUFFIX}"


def placement_report_file(run_id: str, lease_id: int) -> Path:
    return placements_dir(run_id) / f"L-{int(lease_id)}.report.json"


def forward_pid_file(run_id: str) -> Path:
    return paths.RUNS_DIR / run_streams.safe_run_id(run_id) / "forward.pid"


def forward_meta_file(run_id: str) -> Path:
    return paths.RUNS_DIR / run_streams.safe_run_id(run_id) / "forward.json"


def _save_placement(lease_id: int, run_id: str, data: dict[str, object]) -> None:
    path = placement_meta_file(run_id, lease_id)
    util.write_json(path, data)
    with _PLACEMENTS_LOCK:
        _PLACEMENTS[int(lease_id)] = dict(data)


def placement_for_lease(lease_id: int, run_id: str = "") -> dict[str, object] | None:
    lid = int(lease_id)
    with _PLACEMENTS_LOCK:
        cached = _PLACEMENTS.get(lid)
        if cached is not None:
            return dict(cached)
    if run_id:
        candidate = placement_meta_file(run_id, lid)
        loaded = util.read_json(candidate, None)
        if isinstance(loaded, dict):
            with _PLACEMENTS_LOCK:
                _PLACEMENTS[lid] = dict(loaded)
            return dict(loaded)
        return None
    if paths.RUNS_DIR.is_dir():
        for candidate in paths.RUNS_DIR.glob(f"*/placements/L-{lid}.json"):
            loaded = util.read_json(candidate, None)
            if isinstance(loaded, dict):
                with _PLACEMENTS_LOCK:
                    _PLACEMENTS[lid] = dict(loaded)
                return dict(loaded)
    return None


def claim_spec_for_lease(lease_id: int, run_id: str = "") -> dict[str, object] | None:
    placement = placement_for_lease(lease_id, run_id)
    if placement is None:
        return None
    stdin_sha = str(placement.get("stdin_sha256") or "")
    stdin_b64 = ""
    if stdin_sha:
        raw = blob_store.read(stdin_sha)
        if raw is not None:
            stdin_b64 = base64.b64encode(raw).decode("ascii")
    spec: dict[str, object] = {
        "run_id": str(placement.get("run_id") or run_id),
        "node": str(placement.get("node") or "agent"),
        "try": int(placement.get("try") or 1),
        "argv": list(placement.get("argv") or ()),
        "cwd": str(placement.get("cwd") or "~"),
        "env": dict(placement.get("env") or {}),
        "stdin_b64": stdin_b64,
        "timeout": float(placement.get("timeout") or 1800.0),
        "merge_stderr": bool(placement.get("merge_stderr", False)),
        "settle_answer": bool(placement.get("settle_answer", False)),
        "stream": str(placement.get("stream") or ""),
        "filename": str(placement.get("filename") or ""),
        "turn_dir": str(placement.get("turn_dir") or ""),
        "retain_turn": bool(placement.get("retain_turn", False)),
        "step_id": placement.get("step_id"),
    }
    if placement.get("ask_owner"):
        spec["ask_spec"] = {
            "tool": owner_asks.TOOL,
            "server": owner_asks.SERVER,
            "description": owner_asks.DESCRIPTION,
            "schema": owner_asks.SCHEMA,
            "sent": owner_asks.SENT,
        }
    return spec


def record_worker_report(run_id: str, lease_id: int, report: dict[str, object]) -> None:
    util.write_json(placement_report_file(run_id, lease_id), report)


def ensure_worker_installed(device: ssh.Device) -> str:
    data = worker_script_bytes()
    sha = hashlib.sha256(data).hexdigest()
    remote_path = remote_worker_path(sha)
    quoted = ssh.remote_dir(remote_path)
    check = util.sh([*ssh.ssh_argv(device), f"test -f {quoted}"], timeout=30)
    if check.returncode == 0:
        return remote_path
    copy_script = f"umask 077; mkdir -p ~/.arete-worker/bin && cat > {quoted}.tmp.$$ && mv -f {quoted}.tmp.$$ {quoted}"
    copied = util.sh([*ssh.ssh_argv(device), copy_script], input=data.decode("utf-8"), timeout=60)
    if copied.returncode != 0:
        raise ssh.DeviceError(f"{device.name}: failed to copy device worker: {ssh.failure(copied)}")
    return remote_path


def start_remote_worker(
    device: ssh.Device,
    worker_path: str,
    worker_url: str,
    claim_token: str,
    *,
    engine_sha: str = "",
) -> None:
    sha = engine_sha or codebase.STAMP or codebase.load()
    for val, label in ((worker_url, "worker_url"), (sha, "engine_sha"), (claim_token, "claim_token")):
        if "\x00" in val or "\r" in val or "\n" in val:
            raise ssh.DeviceError(f"{device.name}: invalid {label}")
    cmd = (
        f"ARETE_WORKER_URL={shlex.quote(worker_url)} "
        f"ARETE_ENGINE_SHA={shlex.quote(sha)} "
        f"python3 {ssh.remote_dir(worker_path)} run"
    )
    res = util.sh([*ssh.ssh_argv(device), cmd], input=f"{claim_token}\n", timeout=30)
    if res.returncode != 0:
        raise ssh.DeviceError(f"{device.name}: failed to start device worker: {ssh.failure(res)}")


def _kill_pid(pid: int, *, grace: float = 2.0) -> None:
    if pid <= 0 or not util.pid_alive(pid):
        return
    with contextlib.suppress(ProcessLookupError, OSError):
        os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + grace
    while util.pid_alive(pid) and time.monotonic() < deadline:
        with contextlib.suppress(ChildProcessError, OSError):
            os.waitpid(pid, os.WNOHANG)
        if not util.pid_alive(pid):
            return
        time.sleep(0.05)
    if util.pid_alive(pid):
        with contextlib.suppress(ProcessLookupError, OSError):
            os.kill(pid, signal.SIGKILL)
        with contextlib.suppress(ChildProcessError, OSError):
            os.waitpid(pid, 0)


@dataclass
class _ForwardEntry:
    lease_id: int
    run_id: str
    device: ssh.Device
    reach: str
    socket_path: str
    proc: subprocess.Popen[bytes] | None
    pid: int
    worker_url: str
    retry_idx: int = 0
    next_retry_at: float = 0.0


class ForwardSupervisor:
    def __init__(self, *, poll_interval: float = 0.1) -> None:
        self.poll_interval = max(0.02, float(poll_interval))
        self._lock = threading.RLock()
        self._lease_locks: dict[int, threading.Lock] = {}
        self._forwards: dict[int, _ForwardEntry] = {}
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _lock_for_lease(self, lease_id: int) -> threading.Lock:
        with self._lock:
            lock = self._lease_locks.get(lease_id)
            if lock is None:
                lock = threading.Lock()
                self._lease_locks[lease_id] = lock
            return lock

    def start(self, *, kill_existing: bool = True, reopen_live: bool = True) -> None:
        if kill_existing:
            self.kill_recorded_forwards()
        if reopen_live:
            self.reopen_live_leases()
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="arete-forward-supervisor", daemon=True)
            self._thread.start()

    def stop(self, *, kill_forwards: bool = True) -> None:
        self._stop.set()
        self._wake.set()
        with self._lock:
            th = self._thread
            self._thread = None
        if th is not None and th is not threading.current_thread():
            th.join(timeout=3.0)
        if kill_forwards:
            with self._lock:
                entries = list(self._forwards.values())
                self._forwards.clear()
            for entry in entries:
                self._close_forward(entry, remove_socket=True)

    def wake(self) -> None:
        self._wake.set()

    def active_forward(self, lease_id: int) -> dict[str, object] | None:
        with self._lock:
            entry = self._forwards.get(int(lease_id))
            if entry is None:
                return None
            alive = entry.proc is not None and entry.proc.poll() is None
            return {
                "lease_id": entry.lease_id,
                "run_id": entry.run_id,
                "pid": entry.pid,
                "alive": alive,
                "reach": entry.reach,
                "socket_path": entry.socket_path,
                "worker_url": entry.worker_url,
            }

    def kill_recorded_forwards(self) -> list[int]:
        killed: list[int] = []
        if not paths.RUNS_DIR.is_dir():
            return killed
        for pid_file in sorted(paths.RUNS_DIR.glob("*/forward.pid")):
            if pid_file.is_symlink():
                with contextlib.suppress(OSError):
                    pid_file.unlink(missing_ok=True)
                continue
            raw = ""
            with contextlib.suppress(OSError):
                raw = pid_file.read_text(encoding="utf-8").strip()
            if raw.isascii() and raw.isdigit():
                pid = int(raw)
                if pid > 1 and util.pid_alive(pid):
                    _kill_pid(pid)
                    killed.append(pid)
            with contextlib.suppress(OSError):
                pid_file.unlink(missing_ok=True)
        return killed

    def _device_for_lease_row(self, row: dict[str, object]) -> ssh.Device | None:
        lid = int(row["id"])
        run_id = str(row.get("run_id") or "")
        placement = placement_for_lease(lid, run_id)
        if placement is not None:
            dev = _device_from_dict(placement.get("device"))
            if dev is not None:
                return dev
        if run_id:
            meta = util.read_json(forward_meta_file(run_id), None)
            if isinstance(meta, dict) and int(meta.get("lease_id") or 0) == lid:
                dev = _device_from_dict(meta.get("device"))
                if dev is not None:
                    return dev
            saved = util.read_json(paths.RUNS_DIR / run_id / "factory-device.json", None)
            if isinstance(saved, dict):
                dev = _device_from_dict(saved.get("leased"))
                if dev is not None:
                    return dev
        return devices.leased_device(row)

    def reopen_live_leases(self) -> None:
        if not paths.DB_FILE.is_file():
            return
        now_iso = util.iso()
        open_leases = device_store.leases_list(only_open=True)
        for row in open_leases:
            run_id = str(row.get("run_id") or "")
            if not run_id or str(row.get("expires") or "") < now_iso:
                continue
            dev = self._device_for_lease_row(row)
            if dev is None or not dev.remote or dev.effective_reach not in ("socket", "tcp"):
                continue
            lid = int(row["id"])
            with self._lock:
                existing = self._forwards.get(lid)
                if existing is not None and existing.proc is not None and existing.proc.poll() is None:
                    continue
            with contextlib.suppress(ssh.DeviceError, OSError):
                self.ensure_forward(lid, run_id, dev)

    def _remove_remote_socket(self, device: ssh.Device, socket_path: str) -> None:
        if not socket_path:
            return
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            util.sh([*ssh.ssh_argv(device), f"rm -f {shlex.quote(socket_path)}"], timeout=15)

    def _open_forward_proc(
        self,
        run_id: str,
        device: ssh.Device,
        reach: str,
    ) -> tuple[subprocess.Popen[bytes], str, str]:
        local_port = worker_listener.local_port()
        if local_port <= 0:
            raise ssh.DeviceError("worker listener is not running")
        if reach == "socket":
            sock_path = remote_socket_path(run_id)
            self._remove_remote_socket(device, sock_path)
            before = [*FORWARD_OPTIONS, "-R", f"{sock_path}:127.0.0.1:{local_port}"]
            argv = ssh.ssh_argv(device, before_options=before)
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=environment.build(()),
            )
            # Wait briefly to catch immediate forward bind failure (e.g. exit 255).
            deadline = time.monotonic() + 0.15
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    out_b, err_b = proc.communicate(timeout=2)
                    msg = (err_b or out_b).decode("utf-8", errors="replace").strip() or f"exit {proc.returncode}"
                    raise ssh.DeviceError(f"{device.name}: ssh socket forward failed: {msg}")
                time.sleep(0.02)
            return proc, sock_path, f"unix:{sock_path}"

        if reach == "tcp":
            before = [*FORWARD_OPTIONS, "-R", f"0:127.0.0.1:{local_port}"]
            argv = ssh.ssh_argv(device, before_options=before)
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=environment.build(()),
            )
            allocated_port = self._read_allocated_port(proc, timeout=15.0)
            if allocated_port is None:
                if proc.poll() is None:
                    proc.terminate()
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=2)
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=2)
                raise ssh.DeviceError(f"{device.name}: ssh tcp forward did not report an allocated port")
            return proc, "", f"http://127.0.0.1:{allocated_port}"

        raise ssh.DeviceError(f"{device.name}: unsupported forward reach {reach!r}")

    def _read_allocated_port(self, proc: subprocess.Popen[bytes], *, timeout: float) -> int | None:
        deadline = time.monotonic() + timeout
        buf = b""
        pipes = [p for p in (proc.stderr, proc.stdout) if p is not None]
        if not pipes:
            return None
        with selectors.DefaultSelector() as sel:
            for pipe in pipes:
                sel.register(pipe, selectors.EVENT_READ)
            while time.monotonic() < deadline and sel.get_map():
                remaining = max(0.01, deadline - time.monotonic())
                timeout_slice = 0.01 if proc.poll() is not None else min(0.1, remaining)
                events = sel.select(timeout=timeout_slice)
                if not events and proc.poll() is not None:
                    break
                for key, _ in events:
                    chunk = os.read(key.fileobj.fileno(), 4096)
                    if not chunk:
                        sel.unregister(key.fileobj)
                        continue
                    buf = (buf + chunk)[-_MAX_SSH_BANNER_BYTES:]
                    text = buf.decode("utf-8", errors="replace")
                    if m := TCP_ALLOCATED_RE.search(text):
                        port = int(m.group(1))
                        if 1 <= port <= 65535:
                            return port
        return None

    def _write_forward_files(self, entry: _ForwardEntry) -> None:
        pid_path = forward_pid_file(entry.run_id)
        pid_path.parent.mkdir(parents=True, exist_ok=True)
        util.write_durably(pid_path, f"{entry.pid}\n".encode(), 0o600)
        util.write_json(
            forward_meta_file(entry.run_id),
            {
                "lease_id": entry.lease_id,
                "run_id": entry.run_id,
                "pid": entry.pid,
                "reach": entry.reach,
                "socket_path": entry.socket_path,
                "worker_url": entry.worker_url,
                "device": asdict(entry.device),
            },
        )

    def _clear_forward_files(self, entry: _ForwardEntry) -> None:
        pid_path = forward_pid_file(entry.run_id)
        with contextlib.suppress(OSError):
            if pid_path.is_file() and pid_path.read_text(encoding="utf-8").strip() == str(entry.pid):
                pid_path.unlink(missing_ok=True)
        meta_path = forward_meta_file(entry.run_id)
        meta = util.read_json(meta_path, None)
        if isinstance(meta, dict) and int(meta.get("lease_id") or 0) == entry.lease_id:
            with contextlib.suppress(OSError):
                meta_path.unlink(missing_ok=True)

    def _close_forward(self, entry: _ForwardEntry, *, remove_socket: bool = True) -> None:
        proc = entry.proc
        entry.proc = None
        if proc is not None:
            if proc.poll() is None:
                with contextlib.suppress(OSError):
                    proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(OSError):
                        proc.kill()
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=2.0)
            for pipe in (proc.stdout, proc.stderr):
                if pipe is not None:
                    with contextlib.suppress(OSError):
                        pipe.close()
        elif entry.pid > 0 and util.pid_alive(entry.pid):
            _kill_pid(entry.pid)
        self._clear_forward_files(entry)
        if remove_socket and entry.reach == "socket" and entry.socket_path:
            self._remove_remote_socket(entry.device, entry.socket_path)

    def ensure_forward(self, lease_id: int, run_id: str, device: ssh.Device) -> str:
        reach = device.effective_reach
        if reach == "tailnet":
            return worker_listener.tailnet_url()
        lid = int(lease_id)
        with self._lock_for_lease(lid):
            with self._lock:
                existing = self._forwards.get(lid)
                if existing is not None and existing.proc is not None and existing.proc.poll() is None:
                    return existing.worker_url
            proc, sock_path, url = self._open_forward_proc(run_id, device, reach)
            entry = _ForwardEntry(
                lease_id=lid,
                run_id=run_id,
                device=device,
                reach=reach,
                socket_path=sock_path,
                proc=proc,
                pid=int(proc.pid),
                worker_url=url,
            )
            with self._lock:
                old = self._forwards.get(lid)
                self._forwards[lid] = entry
            if old is not None and old is not entry:
                self._close_forward(old, remove_socket=False)
            self._write_forward_files(entry)
            return url

    def reconcile_once(self) -> None:
        with self._lock:
            tracked = list(self._forwards.items())
        now_iso = util.iso()
        now_mono = time.monotonic()

        for lid, entry in tracked:
            with self._lock_for_lease(lid):
                with self._lock:
                    if self._forwards.get(lid) is not entry:
                        continue
                row = device_store.lease_get(lid)
                lease_ended = row is None or row["released"] is not None or str(row["expires"]) < now_iso
                if lease_ended:
                    with self._lock:
                        cur = self._forwards.get(lid)
                        if cur is entry:
                            self._forwards.pop(lid, None)
                        self._lease_locks.pop(lid, None)
                    self._close_forward(entry, remove_socket=True)
                    continue

                proc = entry.proc
                if proc is not None and proc.poll() is None:
                    entry.retry_idx = 0
                    entry.next_retry_at = 0.0
                    continue

                if now_mono < entry.next_retry_at:
                    continue

                if proc is not None:
                    for pipe in (proc.stdout, proc.stderr):
                        if pipe is not None:
                            with contextlib.suppress(OSError):
                                pipe.close()
                    entry.proc = None

                try:
                    new_proc, sock_path, url = self._open_forward_proc(entry.run_id, entry.device, entry.reach)
                except (ssh.DeviceError, OSError):
                    delay = BACKOFF[min(entry.retry_idx, len(BACKOFF) - 1)]
                    entry.retry_idx += 1
                    entry.next_retry_at = time.monotonic() + delay
                    continue

                entry.proc = new_proc
                entry.pid = int(new_proc.pid)
                entry.socket_path = sock_path
                entry.worker_url = url
                entry.retry_idx = 0
                entry.next_retry_at = 0.0
                self._write_forward_files(entry)

    def _loop(self) -> None:
        while not self._stop.is_set():
            with contextlib.suppress(Exception):
                self.reconcile_once()
            self._wake.wait(timeout=self.poll_interval)
            self._wake.clear()


def supervisor() -> ForwardSupervisor:
    global _SUPERVISOR
    with _SUPERVISOR_LOCK:
        if _SUPERVISOR is None:
            _SUPERVISOR = ForwardSupervisor()
        return _SUPERVISOR


def start_supervisor(*, kill_existing: bool = True, reopen_live: bool = True, poll_interval: float = 0.1) -> ForwardSupervisor:
    global _SUPERVISOR
    with _SUPERVISOR_LOCK:
        if _SUPERVISOR is not None:
            _SUPERVISOR.poll_interval = max(0.02, float(poll_interval))
        else:
            _SUPERVISOR = ForwardSupervisor(poll_interval=poll_interval)
        sup = _SUPERVISOR
    sup.start(kill_existing=kill_existing, reopen_live=reopen_live)
    return sup


def stop_supervisor(*, kill_forwards: bool = True) -> None:
    global _SUPERVISOR
    with _SUPERVISOR_LOCK:
        sup = _SUPERVISOR
        _SUPERVISOR = None
    if sup is not None:
        sup.stop(kill_forwards=kill_forwards)


def wake_supervisor() -> None:
    with _SUPERVISOR_LOCK:
        sup = _SUPERVISOR
    if sup is not None:
        sup.wake()


def http_place_step(
    lease_id: int,
    epoch: int,
    run_id: str,
    node: str,
    try_no: int,
    body: dict[str, object],
) -> dict[str, object]:
    run_id = run_streams.safe_run_id(run_id)
    if try_no < 1:
        raise contract.Problem("invalid_input", "try must be >= 1.")
    if "\x00" in node or any(ord(c) < 0x20 or ord(c) == 0x7F for c in node):
        raise contract.Problem("invalid_input", "node contains invalid control characters.")
    argv_raw = body.get("argv")
    if not isinstance(argv_raw, list) or not argv_raw or not all(isinstance(x, str) and "\x00" not in x for x in argv_raw):
        raise contract.Problem("invalid_input", "argv must be a non-empty list of strings without null bytes.")
    argv = list(argv_raw)
    cwd = str(body.get("cwd") or "~")
    if "\x00" in cwd:
        raise contract.Problem("invalid_input", "cwd cannot contain null bytes.")
    raw_env = body.get("env")
    env_map: dict[str, str] = {}
    if isinstance(raw_env, dict):
        for k, v in raw_env.items():
            ks, vs = str(k), str(v)
            if not ks or "=" in ks or "\x00" in ks or "\x00" in vs:
                raise contract.Problem("invalid_input", f"Invalid env entry {ks!r}.")
            env_map[ks] = vs

    device_name = str(body.get("device") or "").strip()
    dev = _device_from_dict(body.get("device_spec"), strict=True)
    if dev is None:
        if not device_name:
            raise contract.Problem("invalid_input", "device is required.")
        try:
            dev = devices.resolve(device_name)
        except devices.DeviceError as exc:
            raise contract.Problem("invalid_input", str(exc)) from None
    if not dev.remote:
        raise contract.Problem("invalid_input", f"Device {dev.name} is not remote.")

    stdin_sha = str(body.get("stdin_sha256") or "").strip()
    stdin_b64 = str(body.get("stdin_b64") or "")
    if stdin_b64:
        try:
            stdin_bytes = base64.b64decode(stdin_b64, validate=True)
        except ValueError:
            raise contract.Problem("invalid_input", "stdin_b64 must be valid base64.") from None
        stdin_sha = blob_store.put(stdin_bytes, "step_stdin")
    elif stdin_sha:
        try:
            blob_store.validate_sha256(stdin_sha)
        except ValueError as exc:
            raise contract.Problem("invalid_input", str(exc)) from None
        if blob_store.read(stdin_sha) is None:
            raise contract.Problem("invalid_input", f"stdin blob {stdin_sha} not found.")

    step_id = int(body["step_id"]) if body.get("step_id") is not None else None
    stream = str(body.get("stream") or (f"record:{step_id}" if step_id is not None else f"record:{record.slug(node)}-{try_no}"))
    filename = str(body.get("filename") or "")
    if "\x00" in filename or "\x00" in stream:
        raise contract.Problem("invalid_input", "stream and filename cannot contain null bytes.")
    leaf = str(body.get("leaf") or f"{record.slug(node)}-{try_no}")
    raw_timeout = body.get("timeout")
    try:
        timeout = float(1800.0 if raw_timeout is None else raw_timeout)
    except (TypeError, ValueError):
        raise contract.Problem("invalid_input", "timeout must be a positive finite number.") from None
    if not math.isfinite(timeout) or timeout <= 0:
        raise contract.Problem("invalid_input", "timeout must be a positive finite number.")
    merge_stderr = bool(body.get("merge_stderr", False))
    settle_answer = bool(body.get("settle_answer", False))
    ask_owner = bool(body.get("ask_owner", False))
    if not ask_owner and "--mcp-config" in argv:
        idx = argv.index("--mcp-config")
        if idx + 1 < len(argv) and f'"{owner_asks.SERVER}"' in argv[idx + 1]:
            ask_owner = True

    base_name = dev.turns or f"{foundation.schema_metadata()['instance_tag']}-{run_id}"
    try:
        turn_dir = f"{dev.dir.rstrip('/')}/.arete/turns/{device_turns.component(base_name)}/{device_turns.component(leaf)}"
        dev_ver = devices.version_of(dev.name)
    except (ValueError, devices.DeviceError) as exc:
        raise contract.Problem("invalid_input", str(exc)) from None
    retain_turn = bool(dev.turns)

    actor = f"run:{run_id}/{node}"
    now = util.now()
    created = util.iso(now)
    expires = util.iso(now + timedelta(seconds=leases.TTL_SECONDS))

    with principals.acting(actor), event_store.request_scope(f"lease:{lease_id}"), foundation.tx(fenced=False) as c:
        leases._check_lease_fence_in_tx(c, lease_id, epoch, run_id)
        run_row = c.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if run_row is None:
            raise contract.Problem("not_found", f"No run {run_id}.")
        if run_row["status"] not in ("running", "queued"):
            raise contract.Problem("invalid_state", f"Run {run_id} is {run_row['status']}, not running.")
        attempt_lease_id = device_store.insert_lease(
            c,
            run_id=run_id,
            device=dev.name,
            device_version=dev_ver,
            created=created,
            expires=expires,
            engine_sha=codebase.STAMP,
            schema_version=foundation.LATEST,
            line_shape=leases.LINE_SHAPE,
        )
        claim_token = leases.issue_claim_token(c, run_id, attempt_lease_id)
        attempt_row = dict(c.execute("SELECT * FROM leases WHERE id = ?", (attempt_lease_id,)).fetchone())
        leases.emit_changed(c, attempt_row)
        seq_head = event_store.metadata(c)["head"]

    sup = supervisor()
    sup.start(kill_existing=False, reopen_live=False)
    try:
        worker_url = sup.ensure_forward(attempt_lease_id, run_id, dev)
        if not worker_url:
            raise ssh.DeviceError(f"{dev.name}: no worker URL available for reach {dev.effective_reach!r}")
        worker_path = ensure_worker_installed(dev)
        placement_data: dict[str, object] = {
            "lease_id": attempt_lease_id,
            "run_id": run_id,
            "node": node,
            "try": try_no,
            "argv": argv,
            "cwd": cwd,
            "env": env_map,
            "stdin_sha256": stdin_sha,
            "timeout": timeout,
            "merge_stderr": merge_stderr,
            "settle_answer": settle_answer,
            "stream": stream,
            "filename": filename,
            "turn_dir": turn_dir,
            "retain_turn": retain_turn,
            "step_id": step_id,
            "device": asdict(dev),
            "reach": dev.effective_reach,
            "socket_path": remote_socket_path(run_id) if dev.effective_reach == "socket" else "",
            "worker_url": worker_url,
            "worker_path": worker_path,
            "ask_owner": ask_owner,
        }
        _save_placement(attempt_lease_id, run_id, placement_data)
        start_remote_worker(dev, worker_path, worker_url, claim_token, engine_sha=codebase.STAMP)
    except Exception as exc:
        with contextlib.suppress(Exception):
            leases.http_revoke(attempt_lease_id, reason=f"placement failed: {util.first_line(str(exc), 200)}")
        sup.wake()
        if isinstance(exc, contract.Problem):
            raise
        raise contract.Problem("invalid_state", str(exc)) from None

    return {
        "seq": seq_head,
        "run": run_id,
        "node": node,
        "try": try_no,
        "lease": leases.view(attempt_row),
        "stream": stream,
        "worker_url": worker_url,
        "worker_path": worker_path,
        "stdin_sha256": stdin_sha,
    }


def can_place(run_id: str) -> bool:
    if not run_id:
        return False
    adopted = worker_lease.current()
    if adopted is not None and adopted.run_id == run_id:
        return True
    if not worker_listener.current_url():
        return False
    if not paths.DB_FILE.is_file():
        return False
    return run_store.run_get(run_id) is not None


def _place_for_caller(
    run_id: str,
    node: str,
    try_no: int,
    body: dict[str, object],
) -> dict[str, object]:
    adopted = worker_lease.current()
    if adopted is not None and adopted.run_id == run_id:
        return adopted.place_step(node, try_no, body)
    run_row = run_store.run_get(run_id)
    if run_row is None:
        raise ssh.DeviceError(f"no run {run_id} for remote placement")
    lease_id = run_row.get("lease_id")
    lease_row = device_store.lease_get(int(lease_id)) if lease_id is not None else device_store.latest_lease_for_run(run_id)
    if lease_row is None or lease_row["released"] is not None:
        with foundation.tx(fenced=False) as c:
            new_lid = leases.ensure_run_lease(c, run_id, device=str(run_row.get("device") or "local"))
            c.execute("UPDATE runs SET lease_id = ? WHERE id = ?", (new_lid, run_id))
            lease_row = device_store.lease_get(new_lid, connect=lambda: contextlib.nullcontext(c))
    assert lease_row is not None
    return http_place_step(
        int(lease_row["id"]),
        int(lease_row["epoch"]),
        run_id,
        node,
        try_no,
        body,
    )


def run_placed(
    device: ssh.Device,
    argv: list[str],
    cwd: Path | str,
    env: dict[str, str],
    stdin: str,
    *,
    timeout: float | None,
    on_line: Callable[[str], None],
    run_id: str,
    node: str,
    try_no: int = 1,
    step_id: int | None = None,
    leaf: str = "",
    merge_stderr: bool = False,
    settle_answer: bool = False,
    ask_owner: bool = False,
) -> subprocess.CompletedProcess[str]:
    eff_timeout = float(timeout) if timeout is not None else 1800.0
    eff_try = max(1, int(try_no or 1))
    stream_name = f"record:{step_id}" if step_id is not None else f"record:{record.slug(node)}-{eff_try}"
    body: dict[str, object] = {
        "argv": list(argv),
        "cwd": str(cwd),
        "env": dict(env),
        "stdin_b64": base64.b64encode(stdin.encode("utf-8")).decode("ascii"),
        "device": device.name,
        "device_spec": asdict(device),
        "timeout": eff_timeout,
        "merge_stderr": merge_stderr,
        "settle_answer": settle_answer,
        "stream": stream_name,
        "leaf": leaf or f"{record.slug(node)}-{eff_try}",
        "step_id": step_id,
        "ask_owner": ask_owner,
    }
    placed = _place_for_caller(run_id, node, eff_try, body)
    lease_doc = placed.get("lease")
    if not isinstance(lease_doc, dict):
        raise ssh.DeviceError("step.place returned no lease")
    attempt_lease_id = leases.parse_id(str(lease_doc.get("id") or ""))
    if attempt_lease_id is None:
        raise ssh.DeviceError(f"step.place returned invalid lease id {lease_doc.get('id')!r}")

    stream_file = placement_stream_file(run_id, attempt_lease_id)
    report_file = placement_report_file(run_id, attempt_lease_id)
    source = record.AppendedLines(stream_file, compressed=True)
    output: list[str] = []
    seen_seq = 0
    byte_offset = 0
    deadline = time.monotonic() + eff_timeout

    def _drain(final: bool = False) -> int:
        nonlocal seen_seq, byte_offset
        added = 0
        for _, _, member_lines in source.read_members(final=final):
            for raw_line in member_lines:
                line_with_nl = raw_line + "\n"
                output.append(line_with_nl)
                byte_offset += len(line_with_nl.encode("utf-8"))
                on_line(line_with_nl)
            seen_seq += 1
            added += 1
        return added

    report: dict[str, object] | None = None
    while True:
        gen = run_streams.generation(run_id)
        _drain(final=False)
        loaded_report = util.read_json(report_file, None)
        if isinstance(loaded_report, dict):
            expected_last = int(loaded_report.get("last_seq") or 0)
            _drain(final=True)
            if seen_seq >= expected_last:
                report = loaded_report
                break
            # Brief drain in case member flush raced report visibility.
            drain_deadline = time.monotonic() + 2.0
            while seen_seq < expected_last and time.monotonic() < drain_deadline:
                time.sleep(0.02)
                _drain(final=True)
            report = loaded_report
            break

        row = device_store.lease_get(attempt_lease_id)
        if row is None or row["released"] is not None or str(row["expires"]) < util.iso():
            _drain(final=True)
            loaded_report = util.read_json(report_file, None)
            if isinstance(loaded_report, dict):
                report = loaded_report
                break
            err = device_turns.Lost(byte_offset, "remote device worker lease ended before reporting", started=True)
            err.output = "".join(output)
            raise err

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            with contextlib.suppress(Exception):
                if foundation.is_writer():
                    leases.http_revoke(attempt_lease_id, reason="step timed out")
            raise subprocess.TimeoutExpired(argv, eff_timeout, output="".join(output))

        run_streams.wait(run_id, gen, min(0.1, remaining))

    stderr = str(report.get("stderr") or "")
    if report.get("timed_out"):
        raise subprocess.TimeoutExpired(argv, eff_timeout, output="".join(output), stderr=stderr)
    returncode = int(report.get("returncode") or 0)
    completed = subprocess.CompletedProcess(argv, returncode, "".join(output), stderr)
    completed.started = True  # type: ignore[attr-defined]
    return completed
