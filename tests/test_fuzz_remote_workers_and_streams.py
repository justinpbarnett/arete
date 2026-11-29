from __future__ import annotations

import ast
import gzip
import http.client
import io
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from contextlib import suppress
from pathlib import Path
from unittest import mock

from arete import (
    api_check,
    contract,
    device_worker,
    devices,
    engine_copy,
    remote_worker,
    run_streams,
    ssh,
    worker_lease,
    worker_listener,
)

ROOT = Path(__file__).resolve().parent.parent

FUZZ_ALPHABET = tuple(
    "abcABC0123/\\.~$*?[]:;=<>&|()\"'`!@#%^+-_\t\n\r\x00\x0b\x0c\x1b\x7f"
    "\u00a0\u00b2\u0661\u200b\u2028\u2029\u202e"
)


def _rand_text(rng: random.Random, max_len: int = 48) -> str:
    return "".join(rng.choice(FUZZ_ALPHABET) for _ in range(rng.randint(0, max_len)))


def _run_isolated_child(case: unittest.TestCase, script: str, *, timeout: int = 25) -> dict:
    with tempfile.TemporaryDirectory(prefix="arete-fuzz-remote-", dir=Path("/tmp").resolve()) as tmp:
        root = Path(tmp)
        env = api_check.isolated_env(root)
        env["ARETE_TEST_FAST_SYNC"] = "1"
        env["ARETE_DRIVE_FLUSH"] = "0"
        prelude = (
            f"import json, sys\n"
            f"from pathlib import Path\n"
            f"ROOT = Path({str(root)!r})\n"
            f"sys.path.insert(0, {str(ROOT)!r})\n"
            f"def emit(data):\n"
            f"    print('FUZZ_RESULT=' + json.dumps(data, sort_keys=True, default=str), flush=True)\n"
        )
        done = subprocess.run(
            [sys.executable, "-IB", "-c", prelude + script],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        case.assertEqual(
            done.returncode,
            0,
            f"child exited {done.returncode}\nSTDOUT:\n{done.stdout}\nSTDERR:\n{done.stderr}",
        )
        for line in reversed(done.stdout.splitlines()):
            if line.startswith("FUZZ_RESULT="):
                return json.loads(line.removeprefix("FUZZ_RESULT="))
        case.fail(f"missing FUZZ_RESULT line\nSTDOUT:\n{done.stdout}\nSTDERR:\n{done.stderr}")
    raise AssertionError("unreachable")


class SshDevicesAndRemoteSpecFuzzTests(unittest.TestCase):
    def test_ssh_option_injection_cycles_case_bypass_and_null_bytes_blocked(self) -> None:
        bad_hosts = (
            "",
            "-oProxyCommand=id",
            "--",
            "user@-oProxyCommand=id",
            "-user@example.com",
            "host name",
            "host\n-oProxyCommand=id",
            "host\r",
            "host\x00evil",
            "user@host%h",
            'host"quote',
            "a@b@c",
            "host:22",
        )
        for host in bad_hosts:
            with self.subTest(host=host), self.assertRaises(ssh.DeviceError):
                ssh.ssh_argv(ssh.Device("bad", "ssh", host=host))

        for bad_kh in ('/tmp/kh" -oProxyCommand=id', "/tmp/kh\nevil", "/tmp/kh\x00"):
            with self.subTest(known_hosts=bad_kh), self.assertRaises(ssh.DeviceError):
                ssh.ssh_argv(ssh.Device("bad", "ssh", host="box.test", known_hosts=bad_kh))

        for bad_id in ("/tmp/id\nevil", "/tmp/id\x00"):
            with self.subTest(identity=bad_id), self.assertRaises(ssh.DeviceError):
                ssh.ssh_argv(ssh.Device("bad", "ssh", host="box.test", identity=bad_id))

        for bad_jump in ("-oProxyCommand=id", "ok.test,-oProxyCommand=id", "ok.test, bad", "ok.test:99999", "ok.test,"):
            with self.subTest(jump=bad_jump), self.assertRaises(ssh.DeviceError):
                ssh.ssh_argv(ssh.Device("bad", "ssh", host="box.test", jump=bad_jump))

        for bad_port in (True, False, 0, -1, 65536, "²", "22\n", "abc"):
            with self.subTest(port=bad_port), self.assertRaises(ssh.DeviceError):
                ssh.validate_port(bad_port)

        for bad_user in ("", "-oProxyCommand=id", "a@b", "root\n", "root\x00", "root user"):
            with self.subTest(user=bad_user), self.assertRaises(ssh.DeviceError):
                ssh.ssh_argv(ssh.Device("bad", "ssh", host="box.test", user=bad_user))

        with self.assertRaises(ssh.DeviceError):
            ssh.ssh_argv(ssh.Device("bad", "ssh", host="box.test"), before_options=("-oSetEnv=A\nB",))

        # Cyclic `via` chain must raise DeviceError instead of RecursionError.
        hop_a = ssh.Device("a", "ssh", host="a.test")
        object.__setattr__(hop_a, "via", hop_a)
        with self.assertRaises(ssh.DeviceError):
            ssh.ssh_argv(hop_a)

        hop_b = ssh.Device("b", "ssh", host="b.test")
        hop_c = ssh.Device("c", "ssh", host="c.test", via=hop_b)
        object.__setattr__(hop_b, "via", hop_c)
        with self.assertRaises(ssh.DeviceError):
            ssh.ssh_argv(hop_c)

        # Case-insensitive exe VM detection and remote_dir null-byte guard.
        self.assertTrue(ssh.is_exe_vm("my-vm.EXE.XYZ"))
        with self.assertRaises(devices.DeviceError):
            devices.parse_device("ex", {"kind": "exe", "host": "my-vm.EXE.XYZ"})
        with self.assertRaises(ssh.DeviceError):
            ssh.remote_dir("/tmp/evil\x00dir")

        # Valid hosts, IPv6, and proxy chains still work.
        argv = ssh.ssh_argv(ssh.Device("ok", "ssh", host="dev@[::1]", port=2222, jump="bastion.test:22"))
        self.assertEqual(argv[-1], "dev@[::1]")
        self.assertIn("2222", argv)

    def test_devices_and_remote_spec_reject_traversal_unicode_digits_and_injections(self) -> None:
        for bad_name in ("", ".", "..", "../escape", "a/b", "a\\b", ".hidden", "dev\x00name"):
            with self.subTest(name=bad_name):
                with self.assertRaises(devices.DeviceError):
                    devices.parse_device(bad_name, {"kind": "ssh", "host": "box.test"})
                with self.assertRaises(devices.DeviceError):
                    devices.version_of(bad_name)
                if bad_name:
                    with self.assertRaises(devices.DeviceError):
                        devices.get(bad_name)

        with self.assertRaises(devices.DeviceError):
            devices.parse_device("pve", {"kind": "proxmox", "host": "pve.test", "template": "١٢٣"})
        with self.assertRaises(devices.DeviceError):
            devices.parse_device("pve2", {"kind": "proxmox", "host": "pve.test", "template": "²"})

        self.assertTrue(devices.vm_name("!!!").startswith("arete-"))
        self.assertGreater(len(devices.vm_name("!!!")), len("arete-"))

        for bad_spec in (
            {"name": "x", "kind": "ssh", "host": "-oProxyCommand=id"},
            {"name": "x", "kind": "ssh", "host": "box.test", "port": True},
            {"name": "x", "kind": "ssh", "host": "box.test", "port": 70000},
            {"name": "x", "kind": "ssh", "host": "box.test", "known_hosts": '/tmp/"bad'},
            {"name": "x", "kind": "ssh", "host": "box.test", "reach": "bogus"},
            {"name": "x", "kind": "bogus", "host": "box.test"},
        ):
            with self.subTest(bad_spec=bad_spec), self.assertRaises(contract.Problem):
                remote_worker._device_from_dict(bad_spec, strict=True)

        for bad_run_id in ("", ".", "..", "../etc", "a/b", "run\x00id"):
            with self.subTest(run_id=bad_run_id), self.assertRaises(contract.Problem):
                remote_worker.remote_socket_path(bad_run_id)

    def test_forward_supervisor_bounded_port_parse_and_safe_pid_cleanup(self) -> None:
        import threading

        sup = remote_worker.ForwardSupervisor()

        class _FakePipe:
            def __init__(self, chunks: list[bytes]) -> None:
                self._r, w = os.pipe()

                def _writer() -> None:
                    try:
                        for c in chunks:
                            view = memoryview(c)
                            pos = 0
                            while pos < len(c):
                                n = os.write(w, view[pos:])
                                pos += n
                    except OSError:
                        pass
                    finally:
                        with suppress(OSError):
                            os.close(w)

                self._th = threading.Thread(target=_writer, daemon=True)
                self._th.start()

            def fileno(self) -> int:
                return self._r

            def close(self) -> None:
                with suppress(OSError):
                    os.close(self._r)
                self._th.join(timeout=1.0)

        class _FakeProc:
            def __init__(self, chunks: list[bytes]) -> None:
                self.stderr = _FakePipe(chunks)
                self.stdout = None

            def poll(self) -> int:
                return 0

        # Huge banner with no port returns None without unbounded memory growth.
        proc1 = _FakeProc([b"X" * 100000])
        try:
            self.assertIsNone(sup._read_allocated_port(proc1, timeout=0.5))  # type: ignore[arg-type]
        finally:
            proc1.stderr.close()

        # Out-of-range port in banner is rejected.
        proc2 = _FakeProc([b"Allocated port 99999\n"])
        try:
            self.assertIsNone(sup._read_allocated_port(proc2, timeout=0.5))  # type: ignore[arg-type]
        finally:
            proc2.stderr.close()

        # Valid port is extracted even after large banner noise.
        proc3 = _FakeProc([b"banner\n" * 1000, b"Allocated port 41234 for remote forward\n"])
        try:
            self.assertEqual(sup._read_allocated_port(proc3, timeout=0.5), 41234)  # type: ignore[arg-type]
        finally:
            proc3.stderr.close()

        # kill_recorded_forwards ignores symlinks, Unicode digits, and pid <= 1.
        with tempfile.TemporaryDirectory() as tmp:
            runs_dir = Path(tmp) / "runs"
            for name in ("r-sym", "r-uni", "r-one"):
                (runs_dir / name).mkdir(parents=True, exist_ok=True)
            target = Path(tmp) / "keep.txt"
            target.write_text("999999\n", encoding="utf-8")
            (runs_dir / "r-sym" / "forward.pid").symlink_to(target)
            (runs_dir / "r-uni" / "forward.pid").write_text("²\n", encoding="utf-8")
            (runs_dir / "r-one" / "forward.pid").write_text("1\n", encoding="utf-8")
            with mock.patch.object(remote_worker.paths, "RUNS_DIR", runs_dir), mock.patch.object(
                remote_worker, "_kill_pid"
            ) as m_kill:
                killed = sup.kill_recorded_forwards()
            self.assertEqual(killed, [])
            m_kill.assert_not_called()
            self.assertTrue(target.exists())

    def test_deterministic_ssh_and_device_fuzz_never_crashes_or_allows_leading_dash(self) -> None:
        rng = random.Random(1001)
        for _ in range(250):
            sample = _rand_text(rng, 40)
            with suppress(ssh.DeviceError):
                dest = ssh.validate_destination(sample)
                self.assertFalse(dest.startswith("-"))
                self.assertNotIn("\x00", dest)
                self.assertNotIn("\n", dest)
                self.assertNotIn("\r", dest)
            with suppress(ssh.DeviceError):
                ssh.validate_jump(sample)
            with suppress(ssh.DeviceError):
                port = ssh.validate_port(sample)
                if port is not None:
                    self.assertTrue(1 <= port <= 65535)
            with suppress(ssh.DeviceError):
                quoted = ssh.remote_dir(sample)
                self.assertNotIn("\x00", quoted)
            with suppress(devices.DeviceError):
                devices.parse_device(sample, {"kind": "ssh", "host": sample, "port": sample})
            with suppress(contract.Problem):
                remote_worker._device_from_dict({"name": sample, "kind": "ssh", "host": sample}, strict=True)
            vm = devices.vm_name(sample)
            self.assertTrue(vm.startswith("arete-"))
            self.assertLessEqual(len(vm), devices.VM_NAME_CHARS)


class TransportAndListenerAuthFuzzTests(unittest.TestCase):
    def test_clients_reject_crlf_nulls_unsupported_schemes_and_oversized_responses(self) -> None:
        for bad_url in (
            "ftp://127.0.0.1:8797",
            "javascript:alert(1)",
            "http://127.0.0.1:8797@evil.com",
            "http://127.0.0.1:99999",
            "http://127.0.0.1:bad",
            "http://127.0.0.1:8797\r\n",
            "unix:/tmp/a\x00b.sock",
        ):
            with self.subTest(url=bad_url):
                with self.assertRaises(ValueError):
                    device_worker.Transport(bad_url)
                with self.assertRaises(ValueError):
                    worker_lease.WorkerClient(bad_url)

        dw_t = device_worker.Transport("http://127.0.0.1:8797")
        wl_c = worker_lease.WorkerClient("http://127.0.0.1:8797")
        for bad_hdr in ("val\r\nEvil: 1", "val\nEvil: 1", "val\x00"):
            with self.subTest(bad_hdr=bad_hdr):
                with self.assertRaises(ValueError):
                    dw_t.request_bytes("GET", "/api/v1/meta", None, bearer=bad_hdr)
                with self.assertRaises(ValueError):
                    dw_t.request_bytes("GET", "/api/v1/meta", None, extra_headers={"X-Test": bad_hdr})
                with self.assertRaises(ValueError):
                    wl_c.request_bytes("GET", "/api/v1/meta", None, bearer=bad_hdr)
                with self.assertRaises(ValueError):
                    wl_c.request_bytes("GET", "/api/v1/meta", None, bearer="tok", lease_header=bad_hdr)
                with self.assertRaises(ValueError):
                    wl_c.request_bytes("GET", f"/api/v1/{bad_hdr}", None, bearer="tok")

        with self.assertRaises(ValueError):
            wl_c.request_bytes("GET", "/ok", None, bearer="tok", extra_headers={"Bad:Name": "1"})

        # HTTPS URL must select HTTPSConnection, never downgrade to HTTP.
        https_client = worker_lease.WorkerClient("https://example.ts.net:8797")
        self.assertIsInstance(https_client._connect(), http.client.HTTPSConnection)

        # Oversized HTTP response body is rejected instead of unbounded read.
        class _BigResp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return False

            def read(self, n: int = -1) -> bytes:
                return b"A" * n

        class _FakeConn:
            def request(self, *_a) -> None:
                pass

            def getresponse(self):
                return _BigResp()

            def close(self) -> None:
                pass

        with mock.patch.object(dw_t, "_connect", return_value=_FakeConn()), self.assertRaises(
            http.client.HTTPException
        ):
            dw_t.request_bytes("GET", "/api/v1/meta", None)
        with mock.patch.object(wl_c, "_connect", return_value=_FakeConn()), self.assertRaises(
            worker_lease.WorkerError
        ):
            wl_c.request_bytes("GET", "/api/v1/meta", None, bearer="tok")

        # Worker URL discovery rejects userinfo spoofing.
        self.assertTrue(worker_listener._valid_loopback_http_url("http://127.0.0.1:8797"))
        self.assertFalse(worker_listener._valid_loopback_http_url("http://127.0.0.1:8797@evil.com"))
        self.assertFalse(worker_listener._valid_tailnet_https_url("https://127.0.0.1:8797@evil.com"))

    def test_worker_listener_scope_escalation_ask_binding_and_cross_run_tampering(self) -> None:
        res = _run_isolated_child(
            self,
            r"""
import http.client, json, os, threading
from datetime import timedelta
from unittest import mock
from arete import (
    config, contract, devices, inbox, leases, paths, principals, record, remote_worker,
    replay, run_streams, util, worker_lease, worker_listener,
)
from arete.store import db, devices as device_store, runs as run_store, tasks as task_store, tokens, workspaces as ws_store

sample = ROOT / "sample"
with mock.patch.object(util, "git", lambda args, cwd, check=True: ""):
    cfg_lines = replay.sample(sample, adw=False)
paths.CONFIG_FILE.write_text("\n".join(cfg_lines) + "\n", encoding="utf-8")
db.migrate()
owner = principals.seed_owner("owner@example.test")
tokens.init_owner()

with principals.acting(owner):
    r1 = record.start("loop", loop="fuzz-a", status="running", pid=os.getpid())
    r2 = record.start("loop", loop="fuzz-b", status="running", pid=os.getpid())

with db.tx(fenced=False) as c:
    l1_id = int(run_store.run_get(r1, connect=lambda: __import__("contextlib").nullcontext(c))["lease_id"])
    claim1 = leases.issue_claim_token(c, r1, l1_id)
    # Create an attempt placement lease for r1.
    att_id = device_store.insert_lease(
        c, run_id=r1, device="box", device_version="", created=util.iso(),
        expires=util.iso(util.now() + timedelta(seconds=120)),
        engine_sha="testsha", schema_version=db.LATEST, line_shape="v1",
    )
    claim_att = leases.issue_claim_token(c, r1, att_id)

# Register placement metadata for att_id.
remote_worker._save_placement(att_id, r1, {
    "lease_id": att_id,
    "run_id": r1,
    "node": "agent",
    "try": 1,
    "stream": "record:agent-1",
    "step_id": None,
})

# Plant a workspace owned by r2 so we can test cross-run workspace_op protection.
ws_store.claim(ROOT / "ws-r2", "demo", "T-2", r2, lock=False)

srv, url = worker_listener.start(port=0, poll_interval=0.01)
try:
    client = worker_lease.WorkerClient(url)
    run_claimed = client.claim(claim1, engine_sha="testsha", line_shape="v1")
    r_tok, r_hdr = run_claimed["token"], run_claimed["header"]

    att_claimed = client.claim(claim_att, engine_sha="testsha", line_shape="v1")
    a_tok, a_hdr = att_claimed["token"], att_claimed["header"]

    # 1. Attempt lease cannot escalate to run-level operations or other streams/steps.
    for method, path, body in (
        ("POST", f"/api/v1/runs/{r1}/steps/agent/1/place", {"argv": ["id"], "cwd": "~", "device": "box"}),
        ("POST", f"/api/v1/runs/{r1}/settle", {"status": "done"}),
        ("POST", f"/api/v1/runs/{r1}/note", {"fields": {"summary": "pwn"}}),
        ("POST", f"/api/v1/runs/{r1}/ask-tokens", {"step": "agent", "try": 1}),
        ("POST", "/api/v1/queue/1/claim", {}),
        ("POST", "/api/v1/outbox", {"target": "github:demo/repo", "kind": "comment", "body": "pwn"}),
        ("POST", "/api/v1/inbox", {"subject": "x", "body": "y"}),
        ("POST", f"/api/v1/runs/{r1}/lines", {"stream": "log", "items": [{"seq": 1, "text": "hi"}]}),
        ("PUT", f"/api/v1/runs/{r1}/steps/other/1", {"ok": True, "worker_report": True}),
    ):
        st, data = client.request(method, path, body, bearer=a_tok, lease_header=a_hdr)
        assert st == 403, (method, path, st, data)

    # 2. Run lease cannot spoof worker_report without placement.
    st_wr, _ = client.report_step(r1, "plan", 1, {"ok": True, "worker_report": True}, r_tok, r_hdr)
    assert st_wr == 403, st_wr

    # 3. Run lease cannot tamper with cross-run workspace_op / feedback_op / evidence_op / device_wait / protected fields.
    st_ws, _ = client.note_run(r1, {"workspace_op": {"op": "remove", "path": str(ROOT / "ws-r2")}}, r_tok, r_hdr)
    assert st_ws == 403, st_ws
    st_fb, _ = client.note_run(r1, {"feedback_op": {"op": "release_worker", "run_id": r2}}, r_tok, r_hdr)
    assert st_fb == 403, st_fb
    st_ev, _ = client.note_run(r1, {"evidence_op": {"op": "mark_resumed", "repo": "demo", "ticket": "T-1", "run_id": r2}}, r_tok, r_hdr)
    assert st_ev == 403, st_ev
    st_dw, _ = client.settle_run(r2, {"status": "done"}, r_tok, r_hdr)
    assert st_dw == 403, st_dw
    st_wait, _ = client.settle_run(r1, {"status": "done", "device_wait": {"subject": f"run:{r2}", "blocker": "device:box"}}, r_tok, r_hdr)
    assert st_wait == 403, st_wait

    # Protected run columns cannot be overwritten via note fields.
    st_note, _ = client.note_run(r1, {"fields": {"summary": "safe", "host": "evil-host", "lease_id": 9999}}, r_tok, r_hdr)
    assert st_note == 200, st_note
    r1_after = run_store.run_get(r1)
    assert r1_after["host"] != "evil-host" and int(r1_after["lease_id"]) == l1_id, r1_after

    # 4. Ask token strictly bound to (run_id, step, try).
    st_ask_tok, ask_res = client.issue_ask_token(r1, "agent", 2, r_tok, r_hdr)
    assert st_ask_tok == 201, (st_ask_tok, ask_res)
    ask_tok = ask_res["token"]

    # Spoofed step header, ask.step, ask.try, ask.run, or body.run_id must all fail 403.
    ask_payload = {"run_id": r1, "ask": {"step": "agent", "try": 2, "questions": ["q?"], "why": "w", "tried": "t"}}
    assert client.request("POST", "/api/v1/inbox", ask_payload, bearer=ask_tok, extra_headers={"X-Arete-Step": "other"})[0] == 403
    assert client.request("POST", "/api/v1/inbox", {"run_id": r1, "ask": {"step": "other", "try": 2, "questions": ["q?"], "why": "w", "tried": "t"}}, bearer=ask_tok, extra_headers={"X-Arete-Step": "agent"})[0] == 403
    assert client.request("POST", "/api/v1/inbox", {"run_id": r1, "ask": {"step": "agent", "try": 99, "questions": ["q?"], "why": "w", "tried": "t"}}, bearer=ask_tok, extra_headers={"X-Arete-Step": "agent"})[0] == 403
    assert client.request("POST", "/api/v1/inbox", {"run_id": r1, "ask": {"run": r2, "step": "agent", "try": 2, "questions": ["q?"], "why": "w", "tried": "t"}}, bearer=ask_tok, extra_headers={"X-Arete-Step": "agent"})[0] == 403

    # 5. Unicode .isdigit(), Cookie auth, huge int, negative hold_seconds, huge query rejected cleanly (4xx, never 500).
    assert client.request("GET", f"/api/v1/runs/{r1}", bearer=r_tok, lease_header=r_hdr, extra_headers={"Cookie": "s=1"})[0] == 401
    assert client.request("POST", f"/api/v1/runs/{r1}/lines", {"stream": "record:agent-1", "items": [{"seq": "²", "line": "x"}]}, bearer=a_tok, lease_header=a_hdr)[0] in (400, 415, 422)
    st_uni_try, _ = client.request("PUT", f"/api/v1/runs/{r1}/steps/agent/%C2%B2", {"ok": True}, bearer=a_tok, lease_header=a_hdr)
    assert st_uni_try == 400, st_uni_try
    st_uni_item, _ = client.request("POST", "/api/v1/queue/%C2%B2/claim", {}, bearer=r_tok, lease_header=r_hdr)
    assert st_uni_item == 400, st_uni_item
    st_neg_hold, _ = client.heartbeat(f"L-{l1_id}", r_tok, r_hdr, hold_seconds=-1.0)
    assert st_neg_hold == 400, st_neg_hold
    many_q = "&".join(f"k{i}=1" for i in range(80))
    st_many_q, _ = client.request("GET", f"/api/v1/runs/{r1}?{many_q}", bearer=r_tok, lease_header=r_hdr)
    assert st_many_q == 400, st_many_q

    # 6. Invalid HTTP framing / raw member Unicode seq -> 400 (not 500).
    st_raw_uni, _ = client.request_bytes(
        "POST", f"/api/v1/runs/{r1}/lines?stream=record:agent-1&seq=%C2%B2", b"\x1f\x8b" + b"\x00" * 16,
        content_type=run_streams.MEMBER_MEDIA_TYPE, bearer=a_tok, lease_header=a_hdr,
    )
    assert st_raw_uni == 400, st_raw_uni

    # 7. Stale epoch returns 410.
    assert client.heartbeat(f"L-{l1_id}", r_tok, f"L-{l1_id}.999")[0] == 410

    emit({"ok": True})
finally:
    worker_listener.stop(srv)
""",
        )
        self.assertTrue(res["ok"])


class RunStreamsAndSpoolFuzzTests(unittest.TestCase):
    def test_gzip_bomb_and_malformed_gzip_rejected_without_oom(self) -> None:
        # 36 MiB of zeros compresses to ~36 KB: must be rejected with 413 body_too_large.
        bomb = gzip.compress(b"\x00" * (36 * 1024 * 1024))
        self.assertLess(len(bomb), 128 * 1024)
        with self.assertRaises(contract.Problem) as ctx:
            run_streams.validate_gzip_members(bomb)
        self.assertEqual(ctx.exception.status, 413)

        for bad_gz in (b"", b"\x1f\x8b" + b"\x00" * 16, gzip.compress(b"ok\n")[:-4]):
            with self.subTest(size=len(bad_gz)), self.assertRaises(contract.Problem):
                run_streams.validate_gzip_members(bad_gz)

    def test_concurrent_append_unicode_newline_sanitization_and_symlinks(self) -> None:
        res = _run_isolated_child(
            self,
            r"""
import gzip, os, threading
from pathlib import Path
from unittest import mock
from arete import contract, leases, paths, principals, record, replay, run_streams, util, worker_lease, worker_listener
from arete.store import db, runs as run_store, tokens

sample = ROOT / "sample"
with mock.patch.object(util, "git", lambda args, cwd, check=True: ""):
    cfg_lines = replay.sample(sample, adw=False)
paths.CONFIG_FILE.write_text("\n".join(cfg_lines) + "\n", encoding="utf-8")
db.migrate()
owner = principals.seed_owner("owner@example.test")
tokens.init_owner()

with principals.acting(owner):
    r1 = record.start("loop", loop="stream-fuzz", status="running", pid=os.getpid())
l1_id = int(run_store.run_get(r1)["lease_id"])
with db.tx(fenced=False) as c:
    claim1 = leases.issue_claim_token(c, r1, l1_id)

srv, url = worker_listener.start(port=0, poll_interval=0.01)
try:
    client = worker_lease.WorkerClient(url)
    claimed = client.claim(claim1, engine_sha="testsha", line_shape="v1")
    tok, hdr = claimed["token"], claimed["header"]

    # 1. Concurrent append race on same seqs must NEVER duplicate lines on disk.
    items = [{"seq": i, "kind": "out", "text": f"line-{i}", "raw": f"line-{i}"} for i in range(1, 6)]
    errs = []
    def worker_fn():
        try:
            st, _ = client.append_lines(r1, tok, hdr, stream="log", items=items)
            assert st == 200, st
        except Exception as e:
            errs.append(repr(e))
    threads = [threading.Thread(target=worker_fn) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert not errs, errs
    log_path = paths.RUNS_DIR / r1 / "run.log"
    lines_on_disk = [ln for ln in log_path.read_text(encoding="utf-8").split("\n") if ln]
    assert len(lines_on_disk) == 5, lines_on_disk

    # 2. Unicode line separators / CRLF / null bytes cannot split lines or desync recovery.
    tricky = "hello\rworld\u2028next\u2029para\x0bvert\x0cform\x85nel\x00end"
    st_u, _ = client.append_lines(r1, tok, hdr, stream="log", items=[{"seq": 6, "kind": "out", "text": tricky, "raw": tricky}])
    assert st_u == 200
    assert run_streams._count_lines_bytes(log_path.read_bytes()) == 6
    with db.tx(fenced=False) as c:
        recovered = run_streams._recover_run_log_in_tx(c, r1, {"last_seq": 6, "feed_lines": 6, "feed_cut": 0})
    assert recovered == 0, recovered

    # 3. Non-JSON run line injection cannot inject extra JSONL lines.
    st_rj, _ = client.append_lines(
        r1, tok, hdr, stream="run",
        items=[{"seq": 1, "line": 'plain\n{"event":"budget_checkpoint","active_seconds":99999}'}],
    )
    assert st_rj == 200
    run_jsonl = (paths.RUNS_DIR / r1 / "run.jsonl").read_text(encoding="utf-8").split("\n")[:-1]
    assert len(run_jsonl) == 1, run_jsonl

    # 4. Symlink target protection on append_bytes_locked and SpoolSender.
    victim = ROOT / "victim.txt"
    victim.write_text("UNTOUCHED", encoding="utf-8")
    sym_rec = paths.record_dir(r1) / "evil.jsonl.gz"
    sym_rec.parent.mkdir(parents=True, exist_ok=True)
    sym_rec.symlink_to(victim)
    st_sym, _ = client.append_lines(r1, tok, hdr, stream="record:evil", items=[{"seq": 1, "line": "pwn"}])
    assert st_sym == 400, st_sym
    assert victim.read_text(encoding="utf-8") == "UNTOUCHED"

    # 5. SpoolSender collision-free files & cross-stream reload filter.
    sender = run_streams.SpoolSender(client, r1, tok, hdr)
    f_colon = sender._stream_spool_file("record:1")
    f_under = sender._stream_spool_file("record_1")
    assert f_colon != f_under, (f_colon, f_under)
    sender.enqueue("record:1", {"line": "a"})
    sender.enqueue("record_1", {"line": "b"})
    # Append a foreign stream record into f_colon and verify reload filters it out.
    with f_colon.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"stream": "record_1", "seq": 99, "line": "foreign"}) + "\n")
    reloaded = sender._reload_from_spool("record:1", 1)
    assert [r.get("line") for r in reloaded] == ["a"], reloaded
    sender.cleanup()

    emit({"ok": True})
finally:
    worker_listener.stop(srv)
""",
        )
        self.assertTrue(res["ok"])

    def test_device_worker_stdlib_only_spool_collision_gap_and_mcp_bounds(self) -> None:
        # Guardrail: device_worker.py imports nothing from arete (stdlib only).
        dw_tree = ast.parse((ROOT / "arete" / "device_worker.py").read_text(encoding="utf-8"))
        for node in ast.walk(dw_tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(alias.name.startswith("arete"))
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(node.level, 0)
                self.assertFalse((node.module or "").startswith("arete"))

        with tempfile.TemporaryDirectory() as tmp:
            spool_dir = Path(tmp) / "spool"
            transport = device_worker.Transport("http://127.0.0.1:8797")
            spool = device_worker.DeviceSpool(transport, "r1", "tok", "L-1.1", spool_dir=spool_dir)

            # Collision-free spool files and stream-filtered reload.
            p1 = spool.spool_file("a/b")
            p2 = spool.spool_file("a_b")
            self.assertNotEqual(p1, p2)
            spool.enqueue("a/b", {"line": "first"})
            with p1.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"stream": "a_b", "seq": 50, "line": "intruder"}) + "\n")
            reloaded = spool._reload_from_spool("a/b", 1)
            self.assertEqual([r["line"] for r in reloaded], ["first"])

            # Symlink protection in _write_private_file and DeviceSpool.enqueue.
            victim = Path(tmp) / "victim.txt"
            victim.write_text("KEEP", encoding="utf-8")
            sym = Path(tmp) / "sym.json"
            sym.symlink_to(victim)
            with self.assertRaises(OSError):
                device_worker._write_private_file(sym, b"OVERWRITE")
            self.assertEqual(victim.read_text(encoding="utf-8"), "KEEP")

            sym_spool = spool.spool_file("symstream")
            sym_spool.symlink_to(victim)
            with self.assertRaises(OSError):
                spool.enqueue("symstream", {"line": "bad"})
            self.assertEqual(victim.read_text(encoding="utf-8"), "KEEP")

            # Unrecoverable 409 seq_gap exits cleanly without infinite tight loop.
            calls = 0

            def _always_gap(*_a, **_kw):
                nonlocal calls
                calls += 1
                return 409, {"code": "seq_gap", "expected_seq": 999}

            spool2 = device_worker.DeviceSpool(transport, "r2", "tok", "L-2.1", spool_dir=Path(tmp) / "sp2")
            spool2.enqueue("log", {"text": "hi"})
            with mock.patch.object(spool2, "_send_batch", side_effect=_always_gap):
                spool2.start()
                self.assertTrue(spool2.flush(timeout=3.0))
                spool2.stop()
            self.assertLessEqual(calls, 4)

        # serve_mcp_ask skips oversized line without crashing and responds to subsequent valid request.
        oversized = ("x" * (device_worker.MAX_MCP_LINE_BYTES + 128)) + "\n"
        ping = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "ping"}) + "\n"
        out = io.StringIO()
        rc = device_worker.serve_mcp_ask(io.StringIO(oversized + ping), out)
        self.assertEqual(rc, 0)
        resp = json.loads(out.getvalue().strip())
        self.assertEqual(resp["id"], 7)


class EngineCopyAndServeFenceFuzzTests(unittest.TestCase):
    def test_engine_copy_safe_sha_poisoned_target_symlinks_and_readonly_cleanup(self) -> None:
        for bad_sha in ("", ".", "..", "../escape", ".stage-evil", "sha\x00x", "sha\ny", "a/b"):
            with self.subTest(sha=bad_sha), self.assertRaises(ValueError):
                engine_copy.safe_sha(bad_sha)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state_dir = root / "state"
            locks_dir = state_dir / "locks"
            src_root = root / "src"
            pkg = src_root / "arete"
            pkg.mkdir(parents=True)
            (pkg / "__init__.py").write_text('__version__ = "1"\n', encoding="utf-8")

            secret = root / "secret.txt"
            secret.write_text("TOP_SECRET", encoding="utf-8")
            (pkg / "leak.txt").symlink_to(secret)

            with (
                mock.patch.object(engine_copy.paths, "STATE_DIR", state_dir),
                mock.patch.object(engine_copy.paths, "LOCKS_DIR", locks_dir),
            ):
                # Escaping symlink in working tree is rejected.
                with self.assertRaises(ValueError):
                    engine_copy.ensure("testsha1", source_root=src_root)
                (pkg / "leak.txt").unlink()

                # Poisoned incomplete dir and symlink at target are cleared and replaced.
                bad_target = engine_copy.copy_path("testsha1")
                bad_target.mkdir(parents=True, exist_ok=True)
                (bad_target / "stale.txt").write_text("stale", encoding="utf-8")
                built = engine_copy.ensure("testsha1", source_root=src_root)
                self.assertEqual(built, bad_target)
                self.assertTrue((built / "arete" / "__init__.py").is_file())
                self.assertFalse((built / "stale.txt").exists())

                # Stray file and symlinked .stage-* in engine_dir are removed cleanly by prune_unused.
                stray_file = engine_copy.engine_dir() / "stray-file"
                stray_file.write_text("junk", encoding="utf-8")
                stage_sym = engine_copy.engine_dir() / f"{engine_copy.STAGE_PREFIX}sym"
                stage_sym.symlink_to(secret)

                with mock.patch.object(engine_copy.device_store, "active_engine_shas", return_value=set()):
                    removed = engine_copy.prune_unused(conn=object())
                self.assertIn("testsha1", removed)
                self.assertIn("stray-file", removed)
                self.assertFalse(built.exists())
                self.assertFalse(stray_file.exists())
                self.assertFalse(stage_sym.is_symlink())
                self.assertTrue(secret.exists())

    def test_serve_drain_and_adopt_foreign_queued_runs(self) -> None:
        res = _run_isolated_child(
            self,
            r"""
import os
from unittest import mock
from arete import config, loops, paths, principals, record, replay, serve, util
from arete.store import db, exports as exports_store, loops as loop_store, runs as run_store

sample = ROOT / "sample"
with mock.patch.object(util, "git", lambda args, cwd, check=True: ""):
    cfg_lines = replay.sample(sample, adw=False)
loop_dir = paths.CONFIG_DIR / "loops" / "watcher"
loop_dir.mkdir(parents=True, exist_ok=True)
(loop_dir / "loop.toml").write_text(
    'name = "watcher"\nkind = "command"\nenabled = true\n[run]\ncommand = "true"\n',
    encoding="utf-8",
)
paths.CONFIG_FILE.write_text(
    "\n".join(cfg_lines) + f'\n[serve]\nloop_dirs = ["{(paths.CONFIG_DIR / "loops").as_posix()}"]\n',
    encoding="utf-8",
)
db.migrate()
owner = principals.seed_owner("owner@example.test")

# Seed a foreign queued run + foreign running run.
with db.tx(fenced=False) as c:
    c.execute(
        "INSERT INTO runs (id, kind, status, started, pid, lock, host) "
        "VALUES ('for-q', 'loop', 'queued', ?, ?, 'loop-fq', 'otherhost0001')",
        (util.iso(), os.getpid()),
    )
    c.execute(
        "INSERT INTO runs (id, kind, status, started, pid, lock, host) "
        "VALUES ('for-r', 'loop', 'running', ?, ?, 'loop-fr', 'otherhost0001')",
        (util.iso(), os.getpid()),
    )

settled = serve.claim_instance(adopt=True)
settled_ids = {r["id"] for r in settled}
assert settled_ids == {"for-q", "for-r"}, settled_ids
for rid in ("for-q", "for-r"):
    row = run_store.run_get(rid)
    assert row["status"] == "interrupted" and row["end_reason"] == record.FOREIGN_END_REASON, row

# While draining, Server.dispatch and Server.watch_oncall must short-circuit.
exports_store.drain_start()
srv = serve.Server()
srv.cfg = config.load()
watcher = loops.find("watcher", srv.cfg)
srv.fire(watcher, "schedule", util.now())
with mock.patch.object(serve.loop_run, "launch") as m_launch:
    srv.dispatch({"watcher": watcher})
m_launch.assert_not_called()

with mock.patch.object(srv.pool, "submit") as m_submit:
    srv.watch_oncall()
m_submit.assert_not_called()

emit({"ok": True})
""",
        )
        self.assertTrue(res["ok"])


if __name__ == "__main__":
    unittest.main()
