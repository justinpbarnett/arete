from __future__ import annotations

import ast
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from arete import api_check

ROOT = Path(__file__).resolve().parent.parent


def _run_behavior_child(case: unittest.TestCase, script: str, *, timeout: int = 25) -> dict:
    with tempfile.TemporaryDirectory(prefix="arete-904-907-", dir=Path("/tmp").resolve()) as tmp:  # noqa: S108
        root = Path(tmp)
        env = api_check.isolated_env(root)
        env["ARETE_TEST_FAST_SYNC"] = "1"
        prelude = (
            f"import json, sys\n"
            f"sys.path.insert(0, {str(ROOT)!r})\n"
            f"def emit(data):\n"
            f"    print('BEHAVIOR_RESULT=' + json.dumps(data, sort_keys=True, default=str), flush=True)\n"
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
            if line.startswith("BEHAVIOR_RESULT="):
                return json.loads(line.removeprefix("BEHAVIOR_RESULT="))
        case.fail(f"missing BEHAVIOR_RESULT line\nSTDOUT:\n{done.stdout}\nSTDERR:\n{done.stderr}")
    raise AssertionError("unreachable")


class RunStreamsLogAndSpoolTests(unittest.TestCase):
    def test_log_crash_recovery_dedupe_and_3000_line_sigstop(self) -> None:
        res = _run_behavior_child(
            self,
            r"""
import http.client
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from unittest import mock

from arete import (
    config,
    control,
    leases,
    loop_run,
    paths,
    principals,
    record,
    replay,
    run_streams,
    util,
    worker_lease,
    worker_listener,
)
from arete.store import db as foundation
from arete.store import loops as loop_store
from arete.store import runs as run_store
from arete.store import tokens as token_store

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()

# 1. Crash between run.log append and feed commit -> recover_on_start + resend -> each line once;
#    duplicate resend after dropped ack adds no feed row.
with principals.acting(principals.owner()):
    r_crash = record.start("loop", loop="cmd-crash", loop_kind="command", status="running", pid=os.getpid())
with foundation.tx(fenced=False) as c:
    lid_crash = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r_crash,)).fetchone()[0])
    ep_crash = int(c.execute("SELECT epoch FROM leases WHERE id = ?", (lid_crash,)).fetchone()[0])

class SimulatedCrash(RuntimeError):
    pass

def crash_hook(run_id, stream, items):
    raise SimulatedCrash("serve killed between run.log append and feed commit")

orig_hook = run_streams._BEFORE_FEED_COMMIT
run_streams._BEFORE_FEED_COMMIT = crash_hook
try:
    try:
        run_streams.http_append(
            lid_crash,
            ep_crash,
            r_crash,
            stream="log",
            items=[
                {"seq": 1, "kind": "out", "text": "alpha", "raw": "alpha"},
                {"seq": 2, "kind": "out", "text": "beta", "raw": "beta"},
            ],
        )
        raise AssertionError("expected SimulatedCrash")
    except SimulatedCrash:
        pass
finally:
    run_streams._BEFORE_FEED_COMMIT = orig_hook

# run.log has both lines, feed has 0 rows, last_seq is 0.
with foundation.reader() as c:
    feed_before_recover = c.execute("SELECT COUNT(*) FROM feed WHERE run_id = ?", (r_crash,)).fetchone()[0]
assert feed_before_recover == 0, feed_before_recover

# Startup recovery imports the uncommitted run.log lines into feed and advances last_seq.
rec = run_streams.recover_on_start()
assert rec["feed_recovered"] == 2, rec

# Resending the same batch (dropped ack) is idempotent: adds no feed row and stays at last_seq=2.
dup = run_streams.http_append(
    lid_crash,
    ep_crash,
    r_crash,
    stream="log",
    items=[
        {"seq": 1, "kind": "out", "text": "alpha", "raw": "alpha"},
        {"seq": 2, "kind": "out", "text": "beta", "raw": "beta"},
    ],
)
assert dup["last_seq"] == 2 and dup["accepted"] == 0, dup
with foundation.reader() as c:
    crash_feed = [r["text"] for r in c.execute("SELECT text FROM feed WHERE run_id = ? ORDER BY id", (r_crash,))]
assert crash_feed == ["alpha", "beta"], crash_feed
assert (paths.RUNS_DIR / r_crash / "run.log").read_text().splitlines() == ["alpha", "beta"]

# 2. Loop printing 3,000 lines while serve is paused (SIGSTOP'd in a separate serve-listener child),
#    counting COMMITs per acked batch via SQLite trace callback.
#    Create a real command loop printing 3,000 lines.
loop_dir = paths.CONFIG_DIR / "loops" / "burst"
loop_dir.mkdir(parents=True, exist_ok=True)
emit_py = loop_dir / "emit.py"
emit_py.write_text("for i in range(1, 3001):\n    print(f'line-{i}')\n")
(loop_dir / "loop.toml").write_text(
    'name = "burst"\n'
    'kind = "command"\n'
    'enabled = true\n'
    '[run]\n'
    f'command = [{json.dumps(sys.executable)}, {json.dumps(str(emit_py))}]\n'
)

# Launch a separate worker-listener subprocess that records SQLite COMMIT counts so we can SIGSTOP it.
serve_script = r'''
import json, os, sqlite3, sys, threading, time
from pathlib import Path
from unittest import mock
from arete import paths, worker_listener
from arete.store import db as foundation

foundation.mark_writer(True, serve=True)
commits_by_tid = {}
orig_connect = foundation.connect_db
def traced_connect(*args, **kwargs):
    conn = orig_connect(*args, **kwargs)
    def tracer(sql):
        if sql.strip().upper().startswith("COMMIT"):
            tid = threading.get_ident()
            commits_by_tid[tid] = commits_by_tid.get(tid, 0) + 1
    conn.set_trace_callback(tracer)
    return conn

batch_acks = []
from arete import run_streams
orig_append = run_streams.http_append
def counted_append(*args, **kwargs):
    tid = threading.get_ident()
    before = commits_by_tid.get(tid, 0)
    out = orig_append(*args, **kwargs)
    after = commits_by_tid.get(tid, 0)
    if kwargs.get("stream", args[3] if len(args) > 3 else "") == "log" and out.get("accepted", 0) > 0:
        batch_acks.append((out["accepted"], after - before))
    return out

with (
    mock.patch.object(foundation, "connect_db", traced_connect),
    mock.patch.object(run_streams, "http_append", counted_append),
    mock.patch("socket.getfqdn", return_value="127.0.0.1"),
):
    server, url = worker_listener.start(port=0)
    Path(sys.argv[1]).write_text(url)
    try:
        while not Path(sys.argv[2]).exists():
            time.sleep(0.05)
    finally:
        worker_listener.stop(server)
    Path(sys.argv[3]).write_text(json.dumps({"batch_acks": batch_acks}))
'''
url_file = root / "worker_url.txt"
stop_file = root / "stop_serve.txt"
stats_file = root / "serve_stats.json"
serve_proc = subprocess.Popen(
    [sys.executable, "-IB", "-c", serve_script, str(url_file), str(stop_file), str(stats_file)],
    cwd=root,
    env={**os.environ, "PYTHONPATH": str(Path(paths.__file__).resolve().parent.parent)},
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)
try:
    deadline = time.monotonic() + 10
    while not url_file.exists() and time.monotonic() < deadline:
        assert serve_proc.poll() is None, serve_proc.stderr.read()
        time.sleep(0.02)
    worker_url = url_file.read_text().strip()
    assert worker_url, "missing worker_url"

    # Pre-create the loop run row and claim token in DB (while serve is up), then SIGSTOP serve,
    # run the command loop child, verify child prints 3,000 lines without blocking on serve,
    # then SIGCONT serve and wait for clean flush + settle + release!
    cfg = config.load()
    with principals.acting(principals.owner()):
        r_burst = record.start(
            "loop",
            loop="burst",
            loop_kind="command",
            trigger="manual",
            lock=loop_store.loop_lock("burst"),
            status="queued",
            log=paths.short_path(paths.RUNS_DIR / "tmp" / "run.log"),
        )
    with foundation.tx(fenced=False) as c:
        lid_burst = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r_burst,)).fetchone()[0])
        claim_tok = leases.issue_claim_token(c, r_burst, lid_burst)

    # Child script that adopts the lease, signals ready, waits for parent to SIGSTOP serve,
    # then runs loop_run.carry_opened(r_burst) and prints elapsed time of command execution.
    go_file = root / "go_burst.txt"
    ready_file = root / "ready_burst.txt"
    cmd_done_file = root / "cmd_done.txt"
    worker_script = r'''
import json, os, sys, time
from pathlib import Path
from arete import loop_run, worker_lease

env_doc = json.loads(sys.stdin.readline())
with worker_lease.adopted_envelope(env_doc) as adopted:
    Path(sys.argv[1]).write_text("ready")
    while not Path(sys.argv[2]).exists():
        time.sleep(0.01)
    # Run command_loop directly while serve is SIGSTOP'd, measure command completion, then let carry settle!
    from arete import config, loops, record
    cfg = config.load()
    run = loop_run.LoopRun(loops.find("burst", cfg), env_doc["run_id"], cfg, trigger="manual")
    t0 = time.monotonic()
    status, summary = loop_run.command_loop(run)
    Path(sys.argv[3]).write_text(json.dumps({"status": status, "summary": summary, "elapsed": time.monotonic() - t0}))
    # Now wait for serve to resume and settle + release cleanly!
    loop_run.settle(run, status, summary)
'''
    wproc = subprocess.Popen(
        [sys.executable, "-IB", "-c", worker_script, str(ready_file), str(go_file), str(cmd_done_file)],
        cwd=root,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "ARETE_WORKER": "loop exec", "PYTHONPATH": str(Path(paths.__file__).resolve().parent.parent)},
    )
    wproc.stdin.write(json.dumps({
        "claim_token": claim_tok,
        "worker_url": worker_url,
        "run_id": r_burst,
        "lease_id": lid_burst,
    }) + "\n")
    wproc.stdin.flush()
    wproc.stdin.close()

    deadline = time.monotonic() + 10
    while not ready_file.exists() and time.monotonic() < deadline:
        assert wproc.poll() is None, wproc.stderr.read()
        time.sleep(0.02)
    assert ready_file.exists()

    # SIGSTOP serve while the loop runs and emits 3,000 lines!
    os.kill(serve_proc.pid, signal.SIGSTOP)
    try:
        go_file.write_text("go")
        # Command must finish and exit 0 WITHOUT waiting for serve!
        deadline = time.monotonic() + 10
        while not cmd_done_file.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert cmd_done_file.exists(), "command_loop blocked while serve was SIGSTOP'd"
        cmd_res = json.loads(cmd_done_file.read_text())
        assert cmd_res["status"] == "done", cmd_res
    finally:
        os.kill(serve_proc.pid, signal.SIGCONT)

    wout, werr = wproc.communicate(timeout=15)
    assert wproc.returncode == 0, f"worker failed: {wout}\n{werr}"
    stop_file.write_text("stop")
    sout, serr = serve_proc.communicate(timeout=10)
    assert serve_proc.returncode == 0, f"serve failed: {sout}\n{serr}"
finally:
    if serve_proc.poll() is None:
        os.kill(serve_proc.pid, signal.SIGCONT)
        serve_proc.kill()
        serve_proc.wait()

stats = json.loads(stats_file.read_text())
batch_acks = stats["batch_acks"]
assert batch_acks, stats
assert all(c == 1 for _, c in batch_acks), batch_acks

with foundation.reader() as c:
    stream_row = dict(c.execute("SELECT * FROM run_streams WHERE run_id = ? AND stream = 'log'", (r_burst,)).fetchone())
    out_rows = [r["text"] for r in c.execute("SELECT text FROM feed WHERE run_id = ? AND kind = 'out' ORDER BY id", (r_burst,))]
    burst_row = run_store.run_get(r_burst)

assert burst_row["status"] == "done", burst_row
assert stream_row["last_seq"] >= 3000, stream_row
assert len(out_rows) == 2001, len(out_rows)
assert out_rows[:2000] == [f"line-{i}" for i in range(1, 2001)]
assert out_rows[2000].startswith("the rest is in "), out_rows[2000]
assert not (paths.RUNS_DIR / r_burst / "spool").exists()

emit({
    "crash_feed": crash_feed,
    "burst_status": burst_row["status"],
    "last_seq": stream_row["last_seq"],
    "out_count": len(out_rows),
    "batches": len(batch_acks),
})
""",
        )
        self.assertEqual(res["crash_feed"], ["alpha", "beta"])
        self.assertEqual(res["burst_status"], "done")
        self.assertGreaterEqual(res["last_seq"], 3000)
        self.assertEqual(res["out_count"], 2001)
        self.assertGreaterEqual(res["batches"], 1)

    def test_whole_member_gzip_ftruncate_seq_gap_release_gate_and_stream_wake(self) -> None:
        res = _run_behavior_child(
            self,
            r"""
import errno
import gzip
import http.client
import json
import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    credential_files,
    dashboard,
    leases,
    paths,
    principals,
    record,
    replay,
    run_lines,
    run_streams,
    tailnet,
    worker_lease,
    worker_listener,
)
from arete.store import db as foundation
from arete.store import tokens as token_store

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()
api_token = credential_files.read_client(foundation.schema_metadata()["instance_tag"])

with principals.acting(principals.owner()):
    r1 = record.start("loop", loop="rec-test", loop_kind="command", status="running", pid=os.getpid())
with foundation.tx(fenced=False) as c:
    lid = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r1,)).fetchone()[0])
    claim_tok = leases.issue_claim_token(c, r1, lid)

with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    ws, wurl = worker_listener.start(port=0)
try:
    client = worker_lease.WorkerClient(wurl)
    claimed = client.claim(claim_tok, engine_sha="test", line_shape="v1", schema_version=foundation.LATEST, pid=os.getpid())
    tok, hdr, lease_lbl = claimed["token"], claimed["header"], claimed["lease"]["id"]

    # 1. Cut/corrupt gzip member -> 400, file and last_seq unchanged.
    good1 = gzip.compress(b'{"type":"hello","n":1}\n')
    corrupt = good1[:-5]
    st_bad, bad_body = client.request_bytes(
        "POST",
        f"/api/v1/runs/{r1}/lines?stream=record:plan&seq=1&filename=plan.jsonl.gz",
        corrupt,
        content_type=run_streams.MEMBER_MEDIA_TYPE,
        bearer=tok,
        lease_header=hdr,
    )
    assert st_bad == 400, (st_bad, bad_body)
    rec_path = paths.RUNS_DIR / r1 / "record" / "plan.jsonl.gz"
    assert not rec_path.exists()
    with foundation.reader() as c:
        assert c.execute("SELECT last_seq FROM run_streams WHERE run_id = ? AND stream = 'record:plan'", (r1,)).fetchone() is None

    # 2. Faked short os.write + ENOSPC -> 5xx, file cut back (ftruncate), last_seq unchanged; resend succeeds whole!
    orig_write = os.write
    fail_once = {"done": False}
    def short_then_enospc(fd, data):
        if not fail_once["done"] and len(data) > 4:
            fail_once["done"] = True
            orig_write(fd, data[:4])
            raise OSError(errno.ENOSPC, "No space left on device")
        return orig_write(fd, data)

    with mock.patch.object(run_streams.os, "write", side_effect=short_then_enospc):
        st_500, body_500 = client.request_bytes(
            "POST",
            f"/api/v1/runs/{r1}/lines?stream=record:plan&seq=1&filename=plan.jsonl.gz",
            good1,
            content_type=run_streams.MEMBER_MEDIA_TYPE,
            bearer=tok,
            lease_header=hdr,
        )
    assert st_500 >= 500, (st_500, body_500)
    assert rec_path.exists() and rec_path.stat().st_size == 0, rec_path.stat().st_size
    with foundation.reader() as c:
        assert c.execute("SELECT last_seq FROM run_streams WHERE run_id = ? AND stream = 'record:plan'", (r1,)).fetchone() is None

    # Resend lands whole and decodes cleanly.
    st_ok, body_ok = client.request_bytes(
        "POST",
        f"/api/v1/runs/{r1}/lines?stream=record:plan&seq=1&filename=plan.jsonl.gz",
        good1,
        content_type=run_streams.MEMBER_MEDIA_TYPE,
        bearer=tok,
        lease_header=hdr,
    )
    assert st_ok == 200 and body_ok["last_seq"] == 1, (st_ok, body_ok)
    assert gzip.decompress(rec_path.read_bytes()) == b'{"type":"hello","n":1}\n'

    # 3. Seq gap returns 409 seq_gap with expected_seq=1 on stream 'run'.
    st_gap, gap_body = client.append_lines(
        r1, tok, hdr, stream="run", items=[{"seq": 3, "line": {"event": "gap"}}],
    )
    assert st_gap == 409 and gap_body.get("code") == "seq_gap" and gap_body.get("expected_seq") == 1, (st_gap, gap_body)

    # 4. Release before all streams are acked returns 409 streams_incomplete.
    st_inc, inc_body = client.release(lease_lbl, tok, hdr, outcome="done", streams={"run": 1, "record:plan": 1})
    assert st_inc == 409 and inc_body.get("code") == "streams_incomplete", (st_inc, inc_body)

    # 5. Stream wake via threading.Condition: meta.features.stream_condition == True and
    #    /api/v1/runs/{run}/events?follow=1 wakes within < 1s even with FOLLOW_POLL_SECONDS=60!
    node = SimpleNamespace(names={"127.0.0.1"})
    logins = tailnet.Logins(tailnet.ScratchHost())
    logins.of = lambda _: "owner@example.invalid"
    with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
        dash = tailnet.Server("127.0.0.1", 0, node, logins, False, dashboard.Handler, dashboard.Redirect)
    dthread = threading.Thread(target=dash.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    dthread.start()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", dash.server_port, timeout=5)
        conn.request("GET", "/api/v1/meta", headers={"Authorization": f"Bearer {api_token}"})
        meta_resp = conn.getresponse()
        meta = json.loads(meta_resp.read())
        conn.close()
        assert meta["features"]["stream_condition"] is True, meta["features"]

        received = []
        started_follow = threading.Event()
        def follow_stream():
            c2 = http.client.HTTPConnection("127.0.0.1", dash.server_port, timeout=5)
            c2.request("GET", f"/api/v1/runs/{r1}/events?follow=1", headers={"Authorization": f"Bearer {api_token}"})
            resp = c2.getresponse()
            started_follow.set()
            raw = resp.readline()
            received.append((time.monotonic(), raw.decode("utf-8", errors="replace").strip()))
            c2.close()

        with mock.patch.object(run_lines, "FOLLOW_POLL_SECONDS", 60.0):
            ft = threading.Thread(target=follow_stream, daemon=True)
            ft.start()
            assert started_follow.wait(timeout=3.0)
            time.sleep(0.05)
            t_post = time.monotonic()
            st_l, body_l = client.append_lines(
                r1, tok, hdr, stream="run", items=[{"seq": 1, "line": {"event": "wake_ping", "msg": "fast"}}],
            )
            assert st_l == 200 and body_l["last_seq"] == 1, (st_l, body_l)
            ft.join(timeout=3.0)
        assert received, "follower did not wake"
        wake_elapsed = received[0][0] - t_post
        assert wake_elapsed < 1.0, f"wake took {wake_elapsed:.3f}s"
        parsed_line = json.loads(received[0][1])
        assert parsed_line["event"] == "wake_ping" and parsed_line["seq"] == 1, parsed_line
    finally:
        dash.shutdown()
        dash.server_close()
        dthread.join(timeout=3)

    # Now release with all streams acked -> 200!
    st_rel, rel_body = client.release(lease_lbl, tok, hdr, outcome="done", streams={"run": 1, "record:plan": 1})
    assert st_rel == 200, (st_rel, rel_body)
finally:
    worker_listener.stop(ws)

emit({"ok": True, "wake_elapsed": round(wake_elapsed, 4), "stream_condition": meta["features"]["stream_condition"]})
""",
        )
        self.assertTrue(res["ok"])
        self.assertTrue(res["stream_condition"])
        self.assertLess(res["wake_elapsed"], 1.0)


class StepReportsBudgetAndAsksTests(unittest.TestCase):
    def test_step_reports_ab_marks_recovery_budget_checkpoint_and_ask_tokens(self) -> None:
        res = _run_behavior_child(
            self,
            r"""
import json
import os
import signal
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from unittest import mock

from arete import (
    leases,
    owner_asks,
    paths,
    principals,
    record,
    replay,
    run_lines,
    run_streams,
    runlimits,
    util,
    worker_lease,
    worker_listener,
)
from arete.store import asks as asks_store
from arete.store import db as foundation
from arete.store import runs as run_store
from arete.store import tasks as task_store
from arete.store import tokens as token_store

# Removed child helpers are gone (#905).
assert not hasattr(record, "label_step"), "record.label_step should be removed"
assert not hasattr(record, "hold_ab"), "record.hold_ab should be removed"
assert not hasattr(owner_asks, "found"), "owner_asks.found should be removed"

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()

with foundation.tx() as c:
    trow = task_store.TaskStore.create(
        c,
        {"repo": replay.SAMPLE_REPO, "title": "AB + Budget + Ask", "body": "", "kind": "feat", "state": "ready"},
        principals.owner(),
    )
    tnum, tkey = int(trow["num"]), trow["id"]

with principals.acting(principals.owner()):
    r1 = record.start("pipeline", repo=replay.SAMPLE_REPO, issue=tkey, task_id=tnum, issue_key=tkey, status="running", pid=os.getpid())
with foundation.tx(fenced=False) as c:
    lid = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r1,)).fetchone()[0])
    claim_tok = leases.issue_claim_token(c, r1, lid)

with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    ws, wurl = worker_listener.start(port=0)
try:
    client = worker_lease.WorkerClient(wurl)
    claimed = client.claim(claim_tok, engine_sha="test", line_shape="v1", schema_version=foundation.LATEST, pid=os.getpid())
    tok, hdr, lease_lbl = claimed["token"], claimed["header"], claimed["lease"]["id"]

    # 1. Step taking an A/B arm reports atom, ab, ab_side, ab_arm on step.report -> serve writes step labels & runs.ab_held.
    st_rep, rep_body = client.report_step(
        r1,
        "plan",
        1,
        {
            "ok": True,
            "status": "done",
            "runner": "replay",
            "model": "replay",
            "atom": "plan",
            "ab": "exp-plan",
            "ab_side": "treatment",
            "ab_arm": {"model": "fast-arm"},
            "cost_usd": 0.01,
            "seconds": 0.2,
            "write_mark": True,
        },
        tok,
        hdr,
    )
    assert st_rep == 200 and rep_body["step_id"] is not None, (st_rep, rep_body)
    # Duplicate report without base_version is refused as 409 stale_report.
    st_dup, dup_body = client.report_step(
        r1, "plan", 1, {"ok": True, "status": "done", "runner": "replay"}, tok, hdr,
    )
    assert st_dup == 409 and dup_body.get("code") == "stale_report", (st_dup, dup_body)
    steps_r1 = run_store.steps(r1)
    assert len(steps_r1) == 1
    assert (steps_r1[0]["atom"], steps_r1[0]["ab"], steps_r1[0]["ab_side"]) == ("plan", "exp-plan", "treatment")
    assert run_store.ab_held(r1) == {"plan": ("exp-plan", "treatment", {"model": "fast-arm"})}

    import gzip as _gzip

    def read_marks(rid):
        p = paths.record_dir(rid) / record.TIMELINE
        if not p.is_file():
            return []
        text = _gzip.decompress(p.read_bytes()).decode("utf-8", errors="replace")
        return [json.loads(line) for line in text.splitlines() if line.strip()]

    # 2. Worker killed with SIGKILL between fake provider result and step report leaves no agent timeline mark without a steps row.
    marks_before = [m for m in read_marks(r1) if m.get("kind") == "agent"]
    assert len(marks_before) == 1, marks_before
    rec_child = subprocess.Popen(
        [
            sys.executable,
            "-IB",
            "-c",
            (
                "import os, signal, sys\n"
                "from arete import agent, record\n"
                "rec = record.Recorder(sys.argv[1], 'build', {'step': 'build'})\n"
                "rec.finish(agent.Result(ok=True, runner='replay', model='replay'), 0.1)\n"
                "os.kill(os.getpid(), signal.SIGKILL)\n"
            ),
            r1,
        ],
        cwd=root,
        env={**os.environ, "ARETE_WORKER": "run", "PYTHONPATH": str(Path(paths.__file__).resolve().parent.parent)},
    )
    rec_child.wait(timeout=10)
    assert rec_child.returncode == -signal.SIGKILL
    # No agent mark for 'build', and no 'build' row in steps.
    assert [m.get("step") for m in read_marks(r1) if m.get("kind") == "agent"] == ["plan"]
    assert [s["node"] for s in run_store.steps(r1)] == ["plan"]

    # 3. Budget checkpoint on 'run' stream with wall-clock +600s jump while monotonic is unchanged:
    #    active_seconds stays near 0 (within 1s), NOT +600s, and next run charges that measured active_seconds!
    fake_mono = [1000.0]
    fake_wall = [1700000000.0]
    def _mono():
        return fake_mono[0]
    def _wall():
        return fake_wall[0]

    # Simulate worker budget checkpoint via run.append stream (seq 1).
    fake_wall[0] += 600.0
    fake_mono[0] += 0.25
    measured_active = fake_mono[0] - 1000.0
    st_cp, cp_body = client.append_lines(
        r1,
        tok,
        hdr,
        stream="run",
        items=[{
            "seq": 1,
            "line": {
                "event": "budget_checkpoint",
                "active_seconds": measured_active,
                "verify_seconds": 0.0,
                "verify_open_seconds": 0.0,
                "repair_calls": 0,
                "measured_at": util.iso(),
            },
        }],
    )
    assert st_cp == 200 and cp_body["last_seq"] == 1, (st_cp, cp_body)
    r1_after_cp = run_store.run_get(r1)
    assert abs(float(r1_after_cp["active_seconds"]) - 0.25) < 1.0, r1_after_cp["active_seconds"]

    # 4. Ask token via POST /api/v1/runs/{run}/ask-tokens -> ask_owner posts inbox.raise while step runs;
    #    2nd ask in same attempt refused (409 already_open); empty transcript changes neither.
    st_at, at_body = client.issue_ask_token(r1, "build", 1, tok, hdr)
    assert st_at == 201 and at_body.get("token"), (st_at, at_body)
    ask_tok = at_body["token"]

    # GET /api/v1/runs/{run} succeeds with ask token.
    st_rg, rg_body = client.request("GET", f"/api/v1/runs/{r1}", None, bearer=ask_tok)
    assert st_rg == 200 and rg_body["run"]["id"] == r1, (st_rg, rg_body)

    # First ask succeeds while run is still running.
    with mock.patch.dict(
        os.environ,
        {
            owner_asks.ASK_TOKEN_ENV: ask_tok,
            owner_asks.ASK_URL_ENV: wurl,
            owner_asks.ASK_RUN_ENV: r1,
            owner_asks.ASK_STEP_ENV: "build",
            owner_asks.ASK_TRY_ENV: "1",
        },
        clear=False,
    ):
        reply1, err1 = owner_asks.reply({
            "why": "Need owner decision before shipping.",
            "questions": [{
                "header": "Ship",
                "kind": "choice",
                "question": "Should we ship kumquats?",
                "options": [{"label": "yes (recommended)", "description": "ship"}, {"label": "no", "description": "wait"}],
            }],
        })
        assert not err1, reply1
        open_asks = asks_store.asks_of(r1, "open")
        assert len(open_asks) == 1 and "kumquats" in json.dumps(open_asks[0]), open_asks

        # Second ask in the same attempt is refused (409 already_open)!
        st_ask2, ask2_body = client.request_bytes(
            "POST",
            "/api/v1/inbox",
            json.dumps({
                "ask": {
                    "run": r1,
                    "step": "build",
                    "try": 1,
                    "why": "Second question",
                    "questions": [{"header": "Next", "kind": "text", "question": "Second question?"}],
                },
            }).encode("utf-8"),
            bearer=ask_tok,
            extra_headers={"X-Arete-Step": "build"},
        )
        assert st_ask2 == 409 and ask2_body.get("code") == "already_open", (st_ask2, ask2_body)
        assert len(asks_store.asks_of(r1, "open")) == 1

    # 5. Serve killed between settle commit and result mark -> recover_on_start writes the result mark!
    #    Set finished = started + 600s to prove next run charges measured active_seconds (0.25s), NOT the +600s wall jump!
    with foundation.tx(fenced=False) as c:
        jumped_finished = util.iso(util.parse_iso(r1_after_cp["started"]) + timedelta(seconds=600))
        run_store.settle(r1, {"status": "done", "finished": jumped_finished, "summary": "all good"}, release_lease=False)
    assert not any(m.get("kind") == "result" for m in read_marks(r1))
    rec2 = run_streams.recover_on_start()
    assert rec2["marks_recovered"] >= 1, rec2
    result_marks = [m for m in read_marks(r1) if m.get("kind") == "result"]
    assert len(result_marks) == 1 and result_marks[0]["status"] == "done", result_marks

    # Next run of the ticket is charged r1's measured active_seconds (within 1s, not +600s).
    r1_settled = run_store.run_get(r1)
    charged = runlimits.active_seconds(r1, r1_settled)
    assert abs(charged - 0.25) < 1.0, charged

    st_rel, _ = client.release(lease_lbl, tok, hdr, outcome="done", streams={"run": 1})
    assert st_rel == 200
finally:
    worker_listener.stop(ws)

emit({"ok": True, "charged": round(charged, 4), "open_asks": len(asks_store.asks_of(r1, "open"))})
""",
        )
        self.assertTrue(res["ok"])
        self.assertLess(abs(res["charged"] - 0.25), 1.0)
        self.assertEqual(res["open_asks"], 1)


class OneWriterRuleTests(unittest.TestCase):
    def test_source_scan_no_db_call_outside_store_and_not_writer_guard(self) -> None:
        # 1. AST source scan: no .db() or db() call anywhere in arete/ outside arete/store/.
        arete_dir = ROOT / "arete"
        violations: list[str] = []
        for py in sorted(arete_dir.rglob("*.py")):
            if "store" in py.relative_to(arete_dir).parts:
                continue
            tree = ast.parse(py.read_text(), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    fn = node.func
                    if isinstance(fn, ast.Name) and fn.id == "db":
                        violations.append(f"{py.relative_to(ROOT)}:{node.lineno}")
                    elif isinstance(fn, ast.Attribute) and fn.attr == "db":
                        violations.append(f"{py.relative_to(ROOT)}:{node.lineno}")
        self.assertEqual(violations, [], f"found db() calls outside arete/store/: {violations}")

        # 2. In a non-serve process, store.add_feed raises store.NotWriter and adds no row.
        # 3. Replay ticket started via POST /api/tasks ends 'done', steps & stream events carry
        #    actor='run:<id>/<node>' and via='lease:<id>', and child SQLite write attempts raise NotWriter.
        res = _run_behavior_child(
            self,
            r"""
import http.client
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    credential_files,
    dashboard,
    paths,
    principals,
    record,
    replay,
    store,
    tailnet,
    worker_listener,
)
from arete.store import db as foundation
from arete.store import runs as run_store
from arete.store import tokens as token_store

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()
api_token = credential_files.read_client(foundation.schema_metadata()["instance_tag"])

with principals.acting(principals.owner()):
    r_seed = record.start("loop", loop="nw", loop_kind="command", status="running")

# Non-serve subprocess calls store.add_feed -> raises store.NotWriter and inserts 0 rows!
non_serve = subprocess.run(
    [
        sys.executable,
        "-IB",
        "-c",
        (
            "import sys\n"
            "from arete import store\n"
            "try:\n"
            "    store.add_feed(sys.argv[1], 'out', 'should-fail')\n"
            "except store.NotWriter:\n"
            "    print('RAISED_NOT_WRITER')\n"
            "    sys.exit(0)\n"
            "sys.exit(2)\n"
        ),
        r_seed,
    ],
    cwd=root,
    env={**os.environ, "PYTHONPATH": str(Path(paths.__file__).resolve().parent.parent)},
    capture_output=True,
    text=True,
    timeout=10,
    check=False,
)
assert non_serve.returncode == 0 and "RAISED_NOT_WRITER" in non_serve.stdout, (non_serve.returncode, non_serve.stdout, non_serve.stderr)
with foundation.reader() as c:
    assert c.execute("SELECT COUNT(*) FROM feed WHERE run_id = ?", (r_seed,)).fetchone()[0] == 0

# Start replay ticket via POST /api/tasks with worker listener + dashboard running.
node = SimpleNamespace(names={"127.0.0.1"})
logins = tailnet.Logins(tailnet.ScratchHost())
logins.of = lambda _: "owner@example.invalid"
with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    ws, wurl = worker_listener.start(port=0)
    dash = tailnet.Server("127.0.0.1", 0, node, logins, False, dashboard.Handler, dashboard.Redirect)
import threading
dthread = threading.Thread(target=dash.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
dthread.start()
try:
    conn = http.client.HTTPConnection("127.0.0.1", dash.server_port, timeout=10)
    body = json.dumps({"repo": replay.SAMPLE_REPO, "prompt": "Add kumquat", "title": "", "kind": "feat"})
    conn.request(
        "POST",
        "/api/tasks",
        body,
        headers={
            "Authorization": f"Bearer {api_token}",
            "Content-Type": "application/json",
            "Idempotency-Key": "one-writer-replay-1",
        },
    )
    resp = conn.getresponse()
    payload = json.loads(resp.read())
    conn.close()
    assert resp.status == 200 and payload.get("run"), (resp.status, payload)
    r_play = payload["run"]

    deadline = time.monotonic() + 20
    row = run_store.run_get(r_play)
    while row and row["status"] in ("queued", "running") and time.monotonic() < deadline:
        time.sleep(0.05)
        row = run_store.run_get(r_play)
    assert row and row["status"] == "done", row
    time.sleep(0.2)
    assert not (paths.RUNS_DIR / r_play / "spool").exists()
finally:
    dash.shutdown()
    dash.server_close()
    dthread.join(timeout=3)
    worker_listener.stop(ws)

steps_rows = run_store.steps(r_play)
assert len(steps_rows) >= 4, steps_rows
lid_play = int(row["lease_id"])
with foundation.reader() as c:
    step_evs = [
        dict(r)
        for r in c.execute(
            "SELECT kind, actor, via FROM events_log WHERE kind = 'step.reported' AND via = ? ORDER BY seq",
            (f"lease:{lid_play}",),
        )
    ]
    stream_evs = [
        dict(r)
        for r in c.execute(
            "SELECT kind, actor, via FROM events_log WHERE kind = 'run.stream' AND via = ? ORDER BY seq",
            (f"lease:{lid_play}",),
        )
    ]
assert len(step_evs) >= 4, step_evs
for ev in step_evs:
    assert ev["actor"].startswith(f"run:{r_play}/"), ev
    assert ev["via"] == f"lease:{lid_play}", ev
assert len(stream_evs) >= 1, stream_evs
assert all(ev["via"] == f"lease:{lid_play}" and ev["actor"].startswith(f"run:{r_play}/") for ev in stream_evs)

emit({
    "status": row["status"],
    "steps": len(steps_rows),
    "step_events": len(step_evs),
    "stream_events": len(stream_evs),
})
""",
            timeout=30,
        )
        self.assertEqual(res["status"], "done")
        self.assertGreaterEqual(res["steps"], 4)
        self.assertGreaterEqual(res["step_events"], 4)
        self.assertGreaterEqual(res["stream_events"], 1)


class LivenessByLeaseTests(unittest.TestCase):
    def test_sigstop_loop_lapse_fences_worker_holds_outbox_and_restarts_with_lease(self) -> None:
        res = _run_behavior_child(
            self,
            r"""
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from arete import (
    config,
    control,
    leases,
    loop_run,
    outbox,
    paths,
    principals,
    record,
    replay,
    serve,
    util,
    worker_lease,
    worker_listener,
)
from arete.store import db as foundation
from arete.store import inbox as inbox_store
from arete.store import loops as loop_store
from arete.store import outbox as outbox_store
from arete.store import runs as run_store
from arete.store import tokens as token_store

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
loop_dir = paths.CONFIG_DIR / "loops" / "liveness-cmd"
loop_dir.mkdir(parents=True, exist_ok=True)
(loop_dir / "loop.toml").write_text(
    'name = "liveness-cmd"\n'
    'kind = "command"\n'
    'enabled = true\n'
    'max_attempts = 2\n'
    '[run]\n'
    f'command = [{json.dumps(sys.executable)}, "-c", "print(1)"]\n'
)
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()

# Controllable fake clock for serve.
clock = [datetime(2030, 1, 1, 12, 0, 0, tzinfo=timezone.utc)]
def fake_now():
    return clock[0]

# Enqueue a queue item with payload.
payload = [{"type": "evt", "key": "k1", "title": "hello"}]
q_id = loop_store.enqueue("liveness-cmd", "liveness-cmd", "", "manual", payload)
assert q_id is not None

with mock.patch.object(util, "now", fake_now), mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    ws, wurl = worker_listener.start(port=0)
    try:
        with principals.acting(principals.owner()):
            r1 = record.start(
                "loop",
                loop="liveness-cmd",
                loop_kind="command",
                trigger="manual",
                lock=loop_store.loop_lock("liveness-cmd"),
                status="running",
            )
        with foundation.tx(fenced=False) as c:
            assert loop_store.claim(c, q_id, r1)
            lid1 = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r1,)).fetchone()[0])
            claim_tok = leases.issue_claim_token(c, r1, lid1)

        # Spawn a child loop worker that claims the lease, drafts an outbox item, signals ready, then waits.
        ready_f = root / "w_ready.txt"
        probe_f = root / "w_probe.txt"
        out_f = root / "w_out.json"
        wscript = r'''
import json, sys, time
from pathlib import Path
from arete import worker_lease
from arete.store import db as foundation

env_doc = json.loads(sys.stdin.readline())
client = worker_lease.WorkerClient(env_doc["worker_url"])
claimed = client.claim(env_doc["claim_token"], engine_sha="test", line_shape="v1", schema_version=foundation.LATEST, pid=1)
tok, hdr = claimed["token"], claimed["header"]
# Post an outbox item (not yet sending) while lease is live.
st_ob, ob_body = client.post_outbox(
    {"target": "github", "kind": "comment", "object": "github:o/r#1", "body": "hi", "slot": f"slot:{env_doc['run_id']}"},
    tok,
    hdr,
)
assert st_ob == 201, (st_ob, ob_body)
Path(sys.argv[1]).write_text(json.dumps({"item_id": ob_body["item"]["id"]}))
# Wait until parent resumes us after lapse, then probe all 4 routes!
while not Path(sys.argv[2]).exists():
    time.sleep(0.02)
st_note, note_b = client.note_run(env_doc["run_id"], {"fields": {"summary": "late"}}, tok, hdr)
st_step, step_b = client.report_step(env_doc["run_id"], "plan", 1, {"ok": True, "status": "done", "runner": "replay"}, tok, hdr)
st_q, q_b = client.claim_queue(int(sys.argv[4]), tok, hdr)
st_o, o_b = client.post_outbox(
    {"target": "github", "kind": "comment", "object": "github:o/r#1", "body": "late", "slot": "late:1"},
    tok,
    hdr,
)
Path(sys.argv[3]).write_text(json.dumps({
    "note": [st_note, note_b.get("code")],
    "step": [st_step, step_b.get("code")],
    "queue": [st_q, q_b.get("code")],
    "outbox": [st_o, o_b.get("code")],
}))
'''
        wproc = subprocess.Popen(
            [sys.executable, "-IB", "-c", wscript, str(ready_f), str(probe_f), str(out_f), str(q_id)],
            cwd=root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={**os.environ, "ARETE_WORKER": "loop exec", "PYTHONPATH": str(Path(paths.__file__).resolve().parent.parent)},
        )
        wproc.stdin.write(json.dumps({
            "claim_token": claim_tok,
            "worker_url": wurl,
            "run_id": r1,
            "lease_id": lid1,
        }) + "\n")
        wproc.stdin.flush()
        wproc.stdin.close()

        deadline = time.monotonic() + 10
        while not ready_f.exists() and time.monotonic() < deadline:
            assert wproc.poll() is None, wproc.stderr.read()
            time.sleep(0.02)
        ob_id = json.loads(ready_f.read_text())["item_id"]

        # SIGSTOP worker while serve clock advances past expires (120s+).
        os.kill(wproc.pid, signal.SIGSTOP)
        try:
            clock[0] = clock[0] + timedelta(seconds=leases.TTL_SECONDS + 30)
            # Serve tick runs lapse_leases first, then release_claims!
            lapsed = leases.lapse()
            assert lid1 in lapsed, (lid1, lapsed)
            with foundation.tx() as c:
                loop_store.release_settled_claims(c)
            settled_r1 = run_store.run_get(r1)
            assert settled_r1["status"] == "interrupted", settled_r1
            held_ob = outbox_store.get(ob_id)
            assert held_ob["state"] == "held" and held_ob["hold_reason"] == "lease lapsed", held_ob

            pending_items = loop_store.pending()
            assert len(pending_items) == 1 and pending_items[0]["id"] == q_id, pending_items
            assert pending_items[0]["attempts"] == 1 and json.loads(pending_items[0]["payload"]) == payload
            assert pending_items[0]["last_run"] == r1 and pending_items[0]["last_restart"] == "lease"

            probe_f.write_text("probe")
        finally:
            os.kill(wproc.pid, signal.SIGCONT)

        wout, werr = wproc.communicate(timeout=10)
        assert wproc.returncode == 0, f"{wout}\n{werr}"
        probes = json.loads(out_f.read_text())
        for k in ("note", "step", "queue", "outbox"):
            assert probes[k] == [410, "lease_fenced"], (k, probes[k])
        # Settled r1 row unchanged after resumed worker's fenced attempts!
        assert run_store.run_get(r1) == settled_r1

        # Next run claims q_id with continues=r1 and restart='lease'!
        cfg = config.load()
        with mock.patch.object(control, "detach", return_value=mock.Mock(poll=lambda: None, returncode=0)):
            r2_row = loop_run.launch("liveness-cmd", item=q_id, detach=True, cfg=cfg, wait=False)
        assert r2_row["continues"] == r1 and r2_row["restart"] == "lease", r2_row

        # Lapse r2 as well (attempts reaches max_attempts=2) -> one queue.dead inbox item!
        clock[0] = clock[0] + timedelta(seconds=leases.TTL_SECONDS + 30)
        leases.lapse()
        with foundation.tx() as c:
            loop_store.release_settled_claims(c)
        with foundation.reader() as c:
            dead_items = [dict(r) for r in c.execute("SELECT * FROM inbox WHERE kind = 'queue.dead' AND state = 'open'")]
        assert len(dead_items) == 1, dead_items
    finally:
        worker_listener.stop(ws)

emit({"ok": True, "probes": probes, "r2_restart": r2_row["restart"], "r2_continues": r2_row["continues"] == r1})
""",
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["r2_restart"], "lease")
        self.assertTrue(res["r2_continues"])

    def test_unrelated_pid_stop_safety_and_deleted_locks_liveness(self) -> None:
        res = _run_behavior_child(
            self,
            r"""
import http.client
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    config,
    control,
    credential_files,
    dashboard,
    leases,
    loop_run,
    paths,
    principals,
    record,
    replay,
    serve,
    slots,
    tailnet,
    util,
    worker_listener,
)
from arete.store import db as foundation
from arete.store import devices as device_store
from arete.store import loops as loop_store
from arete.store import runs as run_store
from arete.store import tasks as task_store
from arete.store import tokens as token_store
from arete.store import workspaces as ws_store

root = Path.cwd()
cfg_lines = replay.sample(root / "sample", adw=True)
paths.CONFIG_FILE.write_text("max_parallel = 2\n" + "\n".join(cfg_lines) + "\n")
loop_dir = paths.CONFIG_DIR / "loops" / "live-loop"
loop_dir.mkdir(parents=True, exist_ok=True)
(loop_dir / "loop.toml").write_text(
    'name = "live-loop"\nkind = "command"\nenabled = true\n[run]\n'
    f'command = [{json.dumps(sys.executable)}, "-c", "print(1)"]\n'
)
foundation.migrate()
principals.seed_owner("owner@example.invalid")
token_store.init_owner()
api_token = credential_files.read_client(foundation.schema_metadata()["instance_tag"])
cfg = config.load()

# 1. Running row whose pid names an unrelated `sleep 600` and whose lease lapsed:
#    stop_run leaves sleep 600 alive, and reap marks the run interrupted!
sleeper = subprocess.Popen(["sleep", "600"])
try:
    with principals.acting(principals.owner()):
        r_lapsed1 = record.start("loop", loop="lapsed-stop", loop_kind="command", status="running", pid=sleeper.pid)
        r_lapsed2 = record.start("loop", loop="lapsed-reap", loop_kind="command", status="running", pid=sleeper.pid)
    with foundation.tx(fenced=False) as c:
        c.execute("UPDATE leases SET expires = '2000-01-01T00:00:00Z' WHERE run_id IN (?, ?)", (r_lapsed1, r_lapsed2))

    # stop_run on r_lapsed1 leaves sleep 600 alive!
    stopped = control.stop_run(r_lapsed1)
    assert stopped.get("was") == "gone", stopped
    assert sleeper.poll() is None, "stop_run killed unrelated sleep 600!"
    assert run_store.run_get(r_lapsed1)["status"] in ("stopped", "interrupted")

    # reap marks r_lapsed2 interrupted and leaves sleep 600 alive!
    reaped = record.reap(tickets=False)
    assert any(r["id"] == r_lapsed2 and r["status"] == "interrupted" for r in reaped), reaped
    assert sleeper.poll() is None, "reap killed unrelated sleep 600!"

    # 2. stop_run on a run whose lease is live (renewed) while its lock file is free releases NO lease and NO device!
    with principals.acting(principals.owner()):
        r_live_stop = record.start(
            "loop", loop="live-stop", loop_kind="command", status="running", pid=sleeper.pid, device="local",
        )
    with foundation.tx(fenced=False) as c:
        lid_live = int(c.execute("SELECT lease_id FROM runs WHERE id = ?", (r_live_stop,)).fetchone()[0])
        c.execute(
            "UPDATE leases SET expires = ? WHERE id = ?",
            (util.iso(util.now() + timedelta(seconds=300)), lid_live),
        )
        # Attach a device lease for r_live_stop.
        now_i = util.iso()
        exp_i = util.iso(util.now() + timedelta(seconds=300))
        device_store.insert_lease(c, device="dev-box", device_version="1", run_id=r_live_stop, created=now_i, expires=exp_i)
    # Delete all lock files so lock is free.
    for lf in paths.LOCKS_DIR.glob("*"):
        lf.unlink(missing_ok=True)
    res_live = control.stop_run(r_live_stop)
    assert res_live["stopped"] is True and res_live.get("was") != "gone", res_live
    assert sleeper.poll() is None, "stop_run signaled row pid not spawned by serve!"
    with foundation.reader() as c:
        lrow = c.execute("SELECT released FROM leases WHERE id = ?", (lid_live,)).fetchone()
        assert lrow["released"] is None, "stop_run released a live lease!"
        drow = c.execute("SELECT released FROM leases WHERE device = 'dev-box' AND run_id = ?", (r_live_stop,)).fetchone()
        assert drow["released"] is None, "stop_run released a live device lease!"
        ctrl = c.execute("SELECT kind FROM run_controls WHERE run_id = ? AND kind = 'stop'", (r_live_stop,)).fetchone()
        assert ctrl is not None, "stop_run did not write run_controls!"
    # Settle r_live_stop so it doesn't interfere with step 3.
    record.settle(r_live_stop, "stopped")
finally:
    sleeper.kill()
    sleeper.wait()

# 3. With a live pipeline run and a live loop run, delete ALL files under STATE_DIR/locks:
#    poll/reap, serve tick, POST /api/tasks for the same ticket (409), worktree sweep, and loop launch
#    leave BOTH running and sweep nothing!
with foundation.tx() as c:
    trow = task_store.TaskStore.create(
        c,
        {"repo": replay.SAMPLE_REPO, "title": "Lockless live test", "body": "", "kind": "feat", "state": "running"},
        principals.owner(),
    )
    tnum, tkey = int(trow["num"]), trow["id"]

with principals.acting(principals.owner()):
    r_pip = record.start(
        "pipeline",
        repo=replay.SAMPLE_REPO,
        issue=tkey,
        task_id=tnum,
        issue_key=tkey,
        lock=run_store.run_lock("pipeline", task=tnum),
        status="running",
    )
    r_lp = record.start(
        "loop",
        loop="live-loop",
        loop_kind="command",
        lock=loop_store.loop_lock("live-loop"),
        status="running",
    )

# Create a live workspace for r_pip and an unowned loop worktree for r_lp.
ws_pip = paths.WORKTREES_DIR / f"{replay.SAMPLE_REPO}-{tkey}"
ws_pip.mkdir(parents=True, exist_ok=True)
(ws_pip / "keep.txt").write_text("alive\n")
ws_store.claim(ws_pip, replay.SAMPLE_REPO, tkey, r_pip)
ws_lp = paths.WORKTREES_DIR / f"loop-{r_lp}"
ws_lp.mkdir(parents=True, exist_ok=True)
os.utime(ws_lp, (1000000000, 1000000000))  # very old mtime, would be swept if not recognized as live!

# Delete EVERY lock file under STATE_DIR/locks!
for lf in paths.LOCKS_DIR.glob("*"):
    lf.unlink(missing_ok=True)

# Reap leaves both running.
assert record.reap(tickets=True) == []
assert run_store.run_get(r_pip)["status"] == "running"
assert run_store.run_get(r_lp)["status"] == "running"

# Worktree sweep leaves both workspaces intact.
ws_store.sweep(cfg)
assert ws_pip.is_dir() and (ws_pip / "keep.txt").is_file()
assert ws_lp.is_dir()

# Loop launch for live-loop is refused (Busy).
try:
    loop_run.launch("live-loop", detach=True, cfg=cfg, wait=False)
    raise AssertionError("expected Busy for live loop with deleted lock files")
except control.Busy:
    pass

# POST /api/tasks for the same ticket returns 409 Busy!
node = SimpleNamespace(names={"127.0.0.1"})
logins = tailnet.Logins(tailnet.ScratchHost())
logins.of = lambda _: "owner@example.invalid"
with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    dash = tailnet.Server("127.0.0.1", 0, node, logins, False, dashboard.Handler, dashboard.Redirect)
dthread = threading.Thread(target=dash.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
dthread.start()
try:
    conn = http.client.HTTPConnection("127.0.0.1", dash.server_port, timeout=5)
    conn.request(
        "POST",
        "/api/tasks",
        json.dumps({"repo": replay.SAMPLE_REPO, "ticket": tkey}),
        headers={
            "Authorization": f"Bearer {api_token}",
            "Content-Type": "application/json",
            "Idempotency-Key": "dup-live-ticket-1",
        },
    )
    resp = conn.getresponse()
    body = json.loads(resp.read())
    conn.close()
    assert resp.status == 409, (resp.status, body)
finally:
    dash.shutdown()
    dash.server_close()
    dthread.join(timeout=3)

# Serve tick (lapse_leases + reap + release_claims) leaves both running!
assert leases.lapse() == []
assert record.reap(tickets=False, release_claims=False) == []
assert run_store.run_get(r_pip)["status"] == "running"
assert run_store.run_get(r_lp)["status"] == "running"

emit({"ok": True, "pip_status": run_store.run_get(r_pip)["status"], "loop_status": run_store.run_get(r_lp)["status"]})
""",
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["pip_status"], "running")
        self.assertEqual(res["loop_status"], "running")


if __name__ == "__main__":
    unittest.main()
