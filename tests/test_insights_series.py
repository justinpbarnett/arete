from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from arete import api_check
from tests.subprocess_helpers import CHILD_HANG_TIMEOUT

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_isolated(script: str) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="arete-insights-377-") as tmp:
        root = Path(tmp).resolve()
        env = api_check.isolated_env(root)
        cmd = api_check.child_command(REPO_ROOT, script)
        proc = subprocess.run(
            cmd,
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=CHILD_HANG_TIMEOUT,
            check=False,
        )
        if proc.returncode != 0:
            raise AssertionError(
                f"child failed ({proc.returncode})\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        for line in reversed(proc.stdout.splitlines()):
            if line.startswith("INSIGHTS_RESULT="):
                return json.loads(line.removeprefix("INSIGHTS_RESULT="))
        raise AssertionError(f"missing INSIGHTS_RESULT\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")


class InsightsSeriesTests(unittest.TestCase):
    def test_shipped_by_line_cycle_faults_cost_by_model_and_floor_series(self) -> None:
        script = r"""
import io
import json
import threading
from contextlib import redirect_stdout
from datetime import UTC, datetime, time, timedelta
from types import SimpleNamespace
from unittest import mock

from arete import api_check, api_http, cli, configrepo, credential_files, dashboard, lines as lines_mod, paths, tailnet, util
from arete.store import db as foundation
from arete.store import principals, tasks as task_store, tokens

root = paths.CONFIG_DIR.resolve()
cfg_lines, _ = api_check.prepare_replay(root)
paths.CONFIG_FILE.write_text("\n".join(cfg_lines) + "\n", encoding="utf-8")
foundation.migrate()
configrepo.init()
principals.seed_owner(api_check.LOGIN)
tokens.init_owner()
token = credential_files.read_client(foundation.schema_metadata()["instance_tag"])

p1 = lines_mod.create_project({"id": "alpha", "name": "alpha", "repo": "replay-sample"})["data"]
p2 = lines_mod.create_project({"id": "beta", "name": "beta", "repo": "replay-sample"})["data"]
l1 = lines_mod.create_line({"id": "alpha-main", "project": p1["id"], "name": "alpha-main", "kind": "pipeline", "repo": "replay-sample"})["data"]
l2 = lines_mod.create_line({"id": "beta-main", "project": p2["id"], "name": "beta-main", "kind": "pipeline", "repo": "replay-sample"})["data"]
lid1, lid2 = l1["id"], l2["id"]

today_local = datetime.now().astimezone().date()
def utc_at(days_ago: int, hour: int) -> str:
    d = today_local - timedelta(days=days_ago)
    dt = datetime.combine(d, time(hour, 0)).astimezone().astimezone(UTC)
    return util.iso(dt)

t1_label = task_store.task_add("alpha", "Done task 1", title="Done task 1")
t2_label = task_store.task_add("alpha", "Done task 2", title="Done task 2")
t3_label = task_store.task_add("beta", "Done task 3", title="Done task 3")
t1_num = int(task_store.task_get(t1_label)["num"])
t2_num = int(task_store.task_get(t2_label)["num"])
t3_num = int(task_store.task_get(t3_label)["num"])

with foundation.tx() as c:
    c.execute("UPDATE tasks SET line = ?, state = 'done', updated = ? WHERE id = ?", (lid1, utc_at(1, 14), t1_num))
    c.execute("UPDATE tasks SET line = ?, state = 'done', updated = ? WHERE id = ?", (lid1, utc_at(0, 12), t2_num))
    c.execute("UPDATE tasks SET line = ?, state = 'done', updated = ? WHERE id = ?", (lid2, utc_at(2, 16), t3_num))
    c.execute("DELETE FROM events_log WHERE subject IN (?, ?, ?)", (f"task:{t1_num}", f"task:{t2_num}", f"task:{t3_num}"))
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 1, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(1, 8), f"task:{t1_num}", f"T-{t1_num}", json.dumps({"fields": {"state": {"old": "intake", "new": "ready"}}})),
    )
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 2, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(1, 14), f"task:{t1_num}", f"T-{t1_num}", json.dumps({"fields": {"state": {"old": "running", "new": "done"}}})),
    )
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 1, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(0, 10), f"task:{t2_num}", f"T-{t2_num}", json.dumps({"fields": {"state": {"old": "intake", "new": "ready"}}})),
    )
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 2, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(0, 12), f"task:{t2_num}", f"T-{t2_num}", json.dumps({"fields": {"state": {"old": "running", "new": "done"}}})),
    )
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 1, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(2, 12), f"task:{t3_num}", f"T-{t3_num}", json.dumps({"fields": {"state": {"old": "intake", "new": "ready"}}})),
    )
    c.execute(
        "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) VALUES (?, 'task.changed', ?, 2, ?, 'durable', 'full', 'owner', ?)",
        (utc_at(2, 16), f"task:{t3_num}", f"T-{t3_num}", json.dumps({"fields": {"state": {"old": "running", "new": "done"}}})),
    )

    c.execute(
        "INSERT INTO runs (id, kind, repo, line, adw, status, started, finished, task_id) VALUES ('r-a1', 'pipeline', 'alpha', ?, 'feature', 'done', ?, ?, ?)",
        (lid1, utc_at(1, 9), utc_at(1, 13), t1_num),
    )
    c.execute(
        "INSERT INTO runs (id, kind, repo, line, adw, status, started, finished, task_id) VALUES ('r-b1', 'pipeline', 'beta', ?, 'feature', 'failed', ?, ?, ?)",
        (lid2, utc_at(0, 9), utc_at(0, 10), t3_num),
    )
    c.execute(
        "INSERT INTO steps (run_id, step, node, status, ok, runner, model, auth_mode, cost_usd, cost_nusd, paid_nusd, tokens_in, tokens_out, ts) "
        "VALUES ('r-a1', 'plan', 'plan', 'done', 1, 'claude', 'claude-sonnet-4-6', 'api_key', 1.25, 1250000000, 1250000000, 100000, 20000, ?)",
        (utc_at(1, 10),),
    )
    c.execute(
        "INSERT INTO steps (run_id, step, node, status, ok, runner, model, auth_mode, cost_usd, cost_nusd, paid_nusd, tokens_in, tokens_out, ts) "
        "VALUES ('r-a1', 'checks', 'checks', 'fault', 0, 'claude', 'claude-opus-4-6', 'api_key', 2.50, 2500000000, 2500000000, 50000, 10000, ?)",
        (utc_at(1, 11),),
    )
    c.execute(
        "INSERT INTO steps (run_id, step, node, status, ok, runner, model, auth_mode, cost_usd, cost_nusd, paid_nusd, tokens_in, tokens_out, ts) "
        "VALUES ('r-b1', 'checks', 'checks', 'fault', 0, 'claude', 'claude-sonnet-4-6', 'api_key', 0.75, 750000000, 750000000, 30000, 5000, ?)",
        (utc_at(0, 9),),
    )

snap = {
    "schema": 1,
    "source": "ref-test",
    "observed": "2026-11-20T00:00:00Z",
    "routes": [
        {
            "route": "anthropic/claude-sonnet-4-6",
            "kind": "native",
            "provider": "anthropic",
            "model": "claude-sonnet-4-6",
            "currency": "USD",
            "unit": "per_million_tokens",
            "rates": [{"input": 10.0, "output": 20.0}],
        },
        {
            "route": "anthropic/claude-opus-4-6",
            "kind": "native",
            "provider": "anthropic",
            "model": "claude-opus-4-6",
            "currency": "USD",
            "unit": "per_million_tokens",
            "rates": [{"input": 20.0, "output": 40.0}],
        },
    ],
}
snap_path = root / "snap.json"
snap_path.write_text(json.dumps(snap), encoding="utf-8")
buf = io.StringIO()
with redirect_stdout(buf):
    assert cli.main(["prices", "import", str(snap_path)]) == 0
pv = json.loads(buf.getvalue().strip().splitlines()[-1])["content_version"]

node = SimpleNamespace(names={api_check.ADDRESS})
logins = tailnet.Logins(tailnet.ScratchHost())
logins.of = lambda _: api_check.LOGIN
handler = type("InsightsSeriesHandler", (dashboard.handlers().open,), {"disable_nagle_algorithm": True})
with mock.patch.object(api_http, "log_request"), mock.patch("socket.getfqdn", return_value=api_check.ADDRESS):
    server = tailnet.Server(api_check.ADDRESS, 0, node, logins, False, handler, dashboard.Redirect)
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            api = api_check.Check(server.server_port, root, [], token)

            sh_h, sh_raw = api.request("GET", "/api/v1/insights/shipped?by=line&days=14")
            sh = json.loads(sh_raw)
            sh_series = sh["series"]
            assert len(sh_series["dates"]) == 14
            assert len(sh_series["lines"][lid1]["counts"]) == 14
            assert len(sh_series["lines"][lid2]["counts"]) == 14
            assert sum(sh_series["lines"][lid1]["counts"]) == 2
            assert sh_series["lines"][lid1]["counts"][-1] == 1
            assert sh_series["lines"][lid1]["counts"][-2] == 1
            assert sh_series["lines"][lid2]["counts"][-3] == 1
            assert set(sh_series["lines"][lid1]["band"]) == {"median", "p10", "p90"}
            api.request("GET", "/api/v1/insights/shipped?by=line&days=14", headers={"If-None-Match": sh_h["ETag"]}, status=304)

            cyc = api.read("/api/v1/insights/cycle?by=line&days=14")["series"]
            assert len(cyc["dates"]) == 14
            assert cyc["lines"][lid1]["median"][-2] == 6.0
            assert cyc["lines"][lid1]["p90"][-2] == 6.0
            assert cyc["lines"][lid1]["median"][-1] == 2.0
            assert cyc["lines"][lid2]["median"][-3] == 4.0
            assert cyc["lines"][lid1]["median"][0] is None
            cyc_all = api.read("/api/v1/insights/cycle?days=14")["series"]
            assert cyc_all["median"][-2] == 6.0

            flt = api.read("/api/v1/insights/faults?by=line&days=14")["series"]
            assert len(flt["dates"]) == 14
            assert flt["lines"][lid1]["counts"][-2] == 1
            assert flt["lines"][lid1]["counts"][-1] == 0
            assert flt["lines"][lid2]["counts"][-1] == 1
            assert flt["total"] == 2

            cm = api.read("/api/v1/insights/cost?by=model&days=7")["series"]
            cost_plain = api.read("/api/v1/insights/cost?days=7")["series"]
            model_sum_nusd = sum(d["cost_nusd"] for m in cm["models"] for d in m["days"])
            model_sum_dollars = round(sum(d["dollars"] for m in cm["models"] for d in m["days"]), 2)
            assert model_sum_nusd == cost_plain["cost_nusd"] == 4_500_000_000
            assert model_sum_dollars == round(cost_plain["cost_usd"], 2) == 4.5
            cm_rp = api.read(f"/api/v1/insights/cost?by=model&days=7&price_version={pv}")["series"]
            rp_sum_nusd = sum(d["cost_nusd"] for m in cm_rp["models"] for d in m["days"])
            assert rp_sum_nusd == cm_rp["cost_nusd"]
            assert rp_sum_nusd != model_sum_nusd

            _, bad_cost = api.request("GET", "/api/v1/insights/cost?by=bogus", status=422)
            assert json.loads(bad_cost)["code"] == "validation"
            _, bad_ship = api.request("GET", "/api/v1/insights/shipped?by=bogus", status=422)
            assert json.loads(bad_ship)["code"] == "validation"
            _, bad_cyc = api.request("GET", "/api/v1/insights/cycle?by=bogus", status=422)
            assert json.loads(bad_cyc)["code"] == "validation"
            _, bad_flt = api.request("GET", "/api/v1/insights/faults?by=bogus", status=422)
            assert json.loads(bad_flt)["code"] == "validation"

            fl_h, fl_raw = api.request("GET", "/api/v1/screens/floor")
            fl = json.loads(fl_raw)
            assert fl["series"] == sh_series
            api.request("GET", "/api/v1/screens/floor", headers={"If-None-Match": fl_h["ETag"]}, status=304)

            ins_h, ins_raw = api.request("GET", "/api/v1/screens/insights?days=14")
            ins = json.loads(ins_raw)
            assert len(ins["dates"]) == 14
            assert ins["monthToDateUsd"] >= 0
            assert len(ins["flow"]) == 5
            api.request("GET", "/api/v1/screens/insights?days=14", headers={"If-None-Match": ins_h["ETag"]}, status=304)

            sg = api.read("/api/v1/insights/grid?adw=feature")["series"]
            assert sg["adw"] == "feature"
            assert len(sg["runs"]) == 2
            plain_grid = api.read("/api/v1/insights/grid")["series"]
            assert "cells" in plain_grid
        finally:
            server.shutdown()
            thread.join(timeout=5)

print("INSIGHTS_RESULT=" + json.dumps({"ok": True, "lines": [lid1, lid2]}))
"""
        res = _run_isolated(script)
        self.assertTrue(res["ok"])
