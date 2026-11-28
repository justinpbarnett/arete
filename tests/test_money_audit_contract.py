from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from arete import api_check
from tests.subprocess_helpers import CHILD_HANG_TIMEOUT

REPO_ROOT = Path(__file__).resolve().parents[1]


_PREAMBLE = r"""
import shutil as _shutil

def _setup_replay(extra_lines=()):
    from arete import api_check as _ac, paths as _p
    root = _p.CONFIG_DIR.parent.resolve()
    lines, _ = _ac.prepare_replay(root)
    layer_dst = _p.CONFIG_DIR / "layers" / "replay-sample"
    layer_dst.parent.mkdir(parents=True, exist_ok=True)
    if (root / "sample" / "layer").exists():
        _shutil.copytree(root / "sample" / "layer", layer_dst, dirs_exist_ok=True)
    fixed = [
        f'layer = "{layer_dst}"' if ln.strip().startswith("layer = ") else ln
        for ln in lines
    ]
    fixed.extend(extra_lines)
    _p.CONFIG_FILE.write_text("\n".join(fixed) + "\n", encoding="utf-8")
    return root
"""


def _run_isolated(script: str) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="arete-money-audit-") as tmp:
        root = Path(tmp).resolve()
        env = api_check.isolated_env(root)
        cmd = api_check.child_command(REPO_ROOT, _PREAMBLE + "\n" + script)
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
            if line.startswith("AUDIT_RESULT="):
                return json.loads(line.removeprefix("AUDIT_RESULT="))
        raise AssertionError(f"missing AUDIT_RESULT\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")


class DerivedAuditAndDoctorTests(unittest.TestCase):
    def test_derived_checks_drift_audit_alerts_and_timeline_marks(self) -> None:
        script = r"""
import io
import json
from contextlib import redirect_stdout
from unittest import mock

from arete import (
    accounts,
    alerts,
    api_check,
    auditor,
    cli,
    config,
    configrepo,
    derived,
    doctor,
    gh,
    jev,
    paths,
    principals,
    record,
    runner,
    sync,
    util,
)
from arete.store import chats as chats_store
from arete.store import db as foundation
from arete.store import derived as derived_store
from arete.store import outbox as outbox_store
from arete.store import runs as run_store
from arete.store import tasks as task_store

root = _setup_replay()
foundation.migrate()
configrepo.init()
principals.seed_owner(api_check.LOGIN)
owner = principals.owner()
cfg = config.load()
repo = cfg.repo("replay-sample")
replay_dir = paths.expand(cfg.replay.dir)
(replay_dir / "plan.json").write_text(
    json.dumps({
        "ok": True,
        "text": "planned",
        "stream": [
            {"tokens_in": 100, "tokens_out": 40, "cost_usd": 0.002},
            {"tokens_in": 120, "tokens_out": 50, "cost_usd": 0.003},
        ],
    }),
    encoding="utf-8",
)

tid_label = task_store.task_add("replay-sample", "Derived audit task", title="Derived audit task")
tid_num = int(task_store.task_get(tid_label)["num"])

with principals.acting(owner):
    rid = record.start("pipeline", repo="replay-sample", issue_key=tid_label, task_id=tid_num)
    plan_res = runner.run("plan", repo.path, trace=(rid, "plan"), cfg=cfg, repo=repo)
    assert plan_res.ok, plan_res.error
    jev_reply = jev.parse_usage({"model": "jev-m", "usage": {"input_tokens": 348}})
    record.step(rid, "jev-check", jev.result([jev_reply]), 0.1)
    record.settle(rid, "done", summary="ok")

chat_id = chats_store.chat_add("replay-sample")
chats_store.chat_say(chat_id, "arete", "hello", 0.05, paid_usd=0.05)

with foundation.tx() as c:
    ref_dict, _ = task_store.TaskStore.ensure_ref(c, "github", "org/repo#42", title="Ref", url="https://example.test/42", actor=owner)
    ref_num = int(ref_dict["num"])
    c.execute("UPDATE refs SET fetched_at = ?, sync = 'synced' WHERE id = ?", (util.iso(), ref_num))

# Fail closed on external adapters; record alerts.
raised_alerts = []
with (
    mock.patch("urllib.request.urlopen", side_effect=AssertionError("unexpected urlopen")),
    mock.patch.object(accounts, "read", side_effect=AssertionError("unexpected accounts.read")),
    mock.patch.object(gh, "gh", side_effect=AssertionError("unexpected gh.gh")),
    mock.patch.object(alerts, "notify", side_effect=lambda *a, **kw: raised_alerts.append((a, kw))),
    mock.patch.object(doctor, "check_backup", return_value=doctor.Result("backup", "fail", 0, [], "ok")),
):
    # Clean audit writes checked + diff_rows=0 for every core derived provider.
    assert auditor.run() == 0
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = cli.main(["doctor"])
    assert rc == 0, buf.getvalue()
    doc_out = buf.getvalue()
    assert "\ncost " not in doc_out and not doc_out.startswith("OK   cost ")
    for name in ("runs.cost_nusd", "runs.tokens_in", "runs.tokens_out", "chats.spent_nusd", "turn_index", "config_index", "refs.sync"):
        assert f"derived:{name}" in doc_out, doc_out
        row = derived_store.get(name)
        assert row is not None and row["diff_rows"] == 0 and row["checked"] is not None, (name, row)

    # 1. Hand UPDATE adding 1 nUSD to runs.cost_nusd -> doctor prints 1 diff row & exits 1; audit writes diff_rows=1 & raises alert.
    with foundation.tx() as c:
        c.execute("UPDATE runs SET cost_nusd = COALESCE(cost_nusd, 0) + 1 WHERE id = ?", (rid,))

    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = cli.main(["doctor", "derived:runs.cost_nusd"])
    assert rc == 1
    assert "derived:runs.cost_nusd" in buf.getvalue() and rid in buf.getvalue()

    assert auditor.run() == 0
    row_cost = derived_store.get("runs.cost_nusd")
    assert row_cost["diff_rows"] == 1
    with foundation.reader() as c:
        alert_keys = {r[0] for r in c.execute("SELECT key FROM alerts")}
    assert "audit:doctor:derived:runs.cost_nusd" in alert_keys

    # 2. Hand edits of steps.turns, one turn_index row, and runs.cost_nusd -> doctor exits 1 naming all three.
    step_id = run_store.steps(rid)[0]["id"]
    with foundation.tx() as c:
        c.execute("UPDATE steps SET turns = turns + 1 WHERE id = ?", (step_id,))
        c.execute("UPDATE turn_index SET tokens_in = tokens_in + 1 WHERE step_id = ? AND n = 1", (step_id,))
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = cli.main(["doctor"])
    assert rc == 1
    out_three = buf.getvalue()
    assert "derived:runs.cost_nusd" in out_three, out_three
    assert "derived:turn_index" in out_three, out_three
    assert "turn_index" in out_three and "steps.turns" in out_three, out_three

    # Restore steps.turns and rebuild derived stores; verify tokens_in, tokens_out, chats.spent_nusd, config_index, refs.sync drift detection.
    with foundation.tx() as c:
        c.execute("UPDATE steps SET turns = 2 WHERE id = ?", (step_id,))
        c.execute("UPDATE runs SET tokens_in = tokens_in + 5, tokens_out = tokens_out + 3 WHERE id = ?", (rid,))
        c.execute("UPDATE chats SET spent_nusd = spent_nusd + 1 WHERE id = ?", (chat_id,))
        c.execute("UPDATE refs SET sync = 'conflict' WHERE id = ?", (ref_num,))
        c.execute("UPDATE config_index SET note = 'tampered' WHERE live = 1")
    for drifted in ("runs.tokens_in", "runs.tokens_out", "chats.spent_nusd", "refs.sync", "config_index"):
        res = doctor.run([f"derived:{drifted}"])[0]
        assert res.failing and res.count >= 1, (drifted, res)
        derived.rebuild_store(drifted)
        res_ok = doctor.run([f"derived:{drifted}"])[0]
        assert not res_ok.failing and res_ok.count == 0, (drifted, res_ok)

    derived.rebuild_store("runs.cost_nusd")
    derived.rebuild_store("turn_index")
    assert not doctor.run(["derived:runs.cost_nusd"])[0].failing
    assert not doctor.run(["derived:turn_index"])[0].failing

    # 3. Paid timeline agent mark with no steps row is caught by derived:runs.cost_nusd.
    record.mark(rid, "agent", step="ghost-step", runner="pi", model="openrouter/m", ok=True, paid_usd=0.02, cost_usd=0.02)
    ghost_res = doctor.run(["derived:runs.cost_nusd"])[0]
    assert ghost_res.failing and ghost_res.count == 1
    assert any("ghost-step" in sid for sid in ghost_res.ids)

print("AUDIT_RESULT=" + json.dumps({"ok": True}))
"""
        self.assertTrue(_run_isolated(script)["ok"])

    def test_serve_rebuilds_turn_index_on_code_version_bump(self) -> None:
        script = r"""
import json
from dataclasses import replace

from arete import api_check, config, configrepo, derived, derived_stores, paths, principals, record, runner, serve
from arete.store import db as foundation
from arete.store import derived as derived_store
from arete.store import runs as run_store
from arete.store import tasks as task_store

root = _setup_replay()
foundation.migrate()
configrepo.init()
principals.seed_owner(api_check.LOGIN)
owner = principals.owner()
cfg = config.load()
repo = cfg.repo("replay-sample")
replay_dir = paths.expand(cfg.replay.dir)
(replay_dir / "plan.json").write_text(
    json.dumps({
        "ok": True,
        "text": "planned",
        "stream": [{"tokens_in": 100, "tokens_out": 40, "cost_usd": 0.002}],
    }),
    encoding="utf-8",
)
tid_label = task_store.task_add("replay-sample", "Rebuild test", title="Rebuild test")
tid_num = int(task_store.task_get(tid_label)["num"])
with principals.acting(owner):
    rid = record.start("pipeline", repo="replay-sample", issue_key=tid_label, task_id=tid_num)
    plan_res = runner.run("plan", repo.path, trace=(rid, "plan"), cfg=cfg, repo=repo)
    assert plan_res.ok, plan_res.error
    record.settle(rid, "done", summary="ok")

# Seed derived row at v1 and corrupt turn_index.
derived.rebuild_store("turn_index")
with foundation.tx() as c:
    c.execute("DELETE FROM turn_index")
    before_resets = c.execute(
        "SELECT COUNT(*) FROM events_log WHERE kind = 'reset' AND subject = 'derived:turn_index'"
    ).fetchone()[0]
assert before_resets == 0

# Bump turn_index provider code_version from 1 -> 2 and run serve.start_derived().
orig = derived.resolve("turn_index")
bumped = replace(orig, code_version=orig.code_version + 1)
with derived.registered(bumped, replace=True):
    srv = serve.Server()
    rebuilt = srv.start_derived()

assert len(rebuilt) == 1 and rebuilt[0]["name"] == "turn_index"
row = derived_store.get("turn_index")
assert row is not None and row["code_version"] == 2 and row["rebuilt"] is not None
with foundation.reader() as c:
    turns_count = c.execute("SELECT COUNT(*) FROM turn_index WHERE run_id = ?", (rid,)).fetchone()[0]
    reset_rows = c.execute(
        "SELECT kind, subject, ver, class FROM events_log WHERE kind = 'reset' AND subject = 'derived:turn_index'"
    ).fetchall()
assert turns_count == 1
assert len(reset_rows) == 1 and tuple(reset_rows[0]) == ("reset", "derived:turn_index", 2, "durable")

print("AUDIT_RESULT=" + json.dumps({"ok": True}))
"""
        self.assertTrue(_run_isolated(script)["ok"])

    def test_payer_vocabulary_and_removed_cost_checks(self) -> None:
        script = r"""
import io
import json
from contextlib import redirect_stdout
from unittest import mock

from arete import (
    accounts,
    alerts,
    api_check,
    auditor,
    cli,
    config,
    configrepo,
    doctor,
    gh,
    heartbeat,
    paths,
    principals,
    record,
    runner,
    util,
)
from arete.store import db as foundation
from arete.store import runs as run_store
from arete.store import tasks as task_store

root = _setup_replay()
foundation.migrate()
configrepo.init()
principals.seed_owner(api_check.LOGIN)
owner = principals.owner()
cfg = config.load()
repo = cfg.repo("replay-sample")
tid_label = task_store.task_add("replay-sample", "Vocab task", title="Vocab task")
tid_num = int(task_store.task_get(tid_label)["num"])

with principals.acting(owner):
    rid = record.start("pipeline", repo="replay-sample", issue_key=tid_label, task_id=tid_num)
    plan_res = runner.run("plan", repo.path, trace=(rid, "plan"), cfg=cfg, repo=repo)
    assert plan_res.ok, plan_res.error
    record.settle(rid, "done", summary="ok")

# Old cost checks are removed completely.
assert "cost" not in doctor.NAMES
assert not hasattr(doctor, "check_cost")
assert not hasattr(heartbeat, "check_costs")
assert not hasattr(run_store, "cost_drift")

def _empty(*_a, **_kw):
    return []

# Verify heartbeat.run emits no costs:drift Check.
with (
    mock.patch.object(heartbeat, "network_up_or_skip", return_value=True),
    mock.patch.object(heartbeat, "check_jobs", _empty),
    mock.patch.object(heartbeat, "check_probes", _empty),
    mock.patch.object(heartbeat, "check_claude_auth", _empty),
    mock.patch.object(heartbeat, "check_codex_auth", _empty),
    mock.patch.object(heartbeat, "check_codex_cleanup", _empty),
    mock.patch.object(heartbeat, "check_pi_auth", _empty),
    mock.patch.object(heartbeat, "check_hook", _empty),
    mock.patch.object(heartbeat, "check_disk", _empty),
    mock.patch.object(heartbeat, "check_serve", _empty),
    mock.patch.object(heartbeat, "check_db_slow", _empty),
    mock.patch.object(heartbeat, "check_db_size", _empty),
    mock.patch.object(heartbeat, "check_runs_size", _empty),
    mock.patch.object(heartbeat, "check_backups", _empty),
    mock.patch.object(heartbeat, "check_legacy_accounts", _empty),
    mock.patch.object(heartbeat, "check_loops", _empty),
    mock.patch.object(heartbeat, "check_oncall", _empty),
    mock.patch.object(heartbeat, "check_workspaces", _empty),
    mock.patch.object(heartbeat, "check_scratch", _empty),
):
    buf = io.StringIO()
    with redirect_stdout(buf):
        heartbeat.run(dry_run=True)
    assert "costs:drift" not in buf.getvalue()

# Replay run words raise no vocabulary or payer alerts.
with (
    mock.patch("urllib.request.urlopen", side_effect=AssertionError("unexpected urlopen")),
    mock.patch.object(accounts, "read", side_effect=AssertionError("unexpected accounts.read")),
    mock.patch.object(gh, "gh", side_effect=AssertionError("unexpected gh.gh")),
    mock.patch.object(alerts, "notify"),
    mock.patch.object(doctor, "check_backup", return_value=doctor.Result("backup", "fail", 0, [], "ok")),
):
    assert auditor.run() == 0
    with foundation.reader() as c:
        keys = {r[0] for r in c.execute("SELECT key FROM alerts")}
    assert "audit:doctor:vocabulary" not in keys
    assert "audit:doctor:payer" not in keys

    # 1. Plant runs.status = 'merge' -> audit raises audit:doctor:vocabulary naming runs.status and 'merge'.
    with foundation.tx() as c:
        c.execute("UPDATE runs SET status = 'merge' WHERE id = ?", (rid,))
    notified = []
    with mock.patch.object(alerts, "notify", side_effect=lambda *a, **kw: notified.append((a, kw))):
        assert auditor.run() == 0
    with foundation.reader() as c:
        vocab_alert = c.execute("SELECT key FROM alerts WHERE key = 'audit:doctor:vocabulary'").fetchone()
    assert vocab_alert is not None
    assert any("runs.status='merge'" in str(item) for item in notified), notified
    vocab_res = doctor.run(["vocabulary"])[0]
    assert vocab_res.failing and any("runs.status='merge'" in x for x in vocab_res.ids), vocab_res

    # User vocabularies.toml override merges over engine defaults and clears the word when allowed.
    (paths.CONFIG_DIR / "vocabularies.toml").write_text(
        '[stored]\nruns_status = ["merge"]\n',
        encoding="utf-8",
    )
    assert not doctor.run(["vocabulary"])[0].failing
    (paths.CONFIG_DIR / "vocabularies.toml").unlink()
    with foundation.tx() as c:
        c.execute("UPDATE runs SET status = 'done' WHERE id = ?", (rid,))
    assert not doctor.run(["vocabulary"])[0].failing

    # 2. Drop steps_payer_floor trigger, insert step on personal account whose holder != run payer -> audit:doctor:payer.
    with foundation.tx() as c:
        c.execute("DROP TRIGGER IF EXISTS steps_payer_floor")
        c.execute("DROP TRIGGER IF EXISTS steps_payer_floor_update")
        c.execute(
            "INSERT INTO accounts (id, provider, identity, mode, holder, usage, fingerprint, created) "
            "VALUES ('acct-other-personal', 'anthropic', 'other-id', 'subscription', 'u:other', 'personal', 'fp-1', ?)",
            (util.iso(),),
        )
        c.execute(
            "INSERT INTO steps (run_id, step, node, runner, ok, status, account_id, cost_nusd, paid_nusd, price_version, ts) "
            "VALUES (?, 'bad-payer', 'bad-payer', 'claude', 1, 'done', 'acct-other-personal', 0, 0, 'provider', ?)",
            (rid, util.iso()),
        )
    payer1 = doctor.run(["payer"])[0]
    assert payer1.failing and payer1.count == 1, payer1
    assert auditor.run() == 0
    with foundation.reader() as c:
        payer_alert = c.execute("SELECT key FROM alerts WHERE key = 'audit:doctor:payer'").fetchone()
    assert payer_alert is not None

    # Adding durable events_log row with actor 'owner' adds a second payer violation.
    with foundation.tx() as c:
        c.execute(
            "INSERT INTO events_log (at, kind, subject, ver, task, class, shape, actor, data) "
            "VALUES (?, 'test.ev', 'test:1', 1, NULL, 'durable', 1, 'owner', '{}')",
            (util.iso(),),
        )
    payer2 = doctor.run(["payer"])[0]
    assert payer2.failing and payer2.count == 2, payer2
    assert any("step#" in x for x in payer2.ids) and any("event#" in x and "owner" in x for x in payer2.ids)

print("AUDIT_RESULT=" + json.dumps({"ok": True}))
"""
        self.assertTrue(_run_isolated(script)["ok"])


class MoneyContractAndCoverageTests(unittest.TestCase):
    def test_contract_fence_defers_for_a_only_process_then_drops_real_columns_and_snapshot(self) -> None:
        script = r"""
import io
import json
import os
import re
from contextlib import redirect_stdout
from datetime import timedelta
from pathlib import Path
from unittest import mock

from arete import agent, api_check, auditor, cli, config, configrepo, doctor, paths, prices, principals, util
from arete.store import db as foundation
from arete.store import derived as derived_store
from arete.store import runs as run_store
from arete.store import tasks as task_store

root = _setup_replay(extra_lines=["", "[pricing]", 'local_providers = ["ollama"]'])

# Seed pre-72 database with legacy rows and a legacy price-snapshot.json file.
foundation.migrate(through=foundation.MONEY_EXPAND_SCHEMA - 1)
configrepo.init()
principals.seed_owner(api_check.LOGIN)
owner = principals.owner()
tid_label = task_store.task_add("replay-sample", "Legacy task", title="Legacy task")
tid_num = int(task_store.task_get(tid_label)["num"])

now = util.now()
ts_recent = util.iso(now - timedelta(hours=2))
ts_legacy = util.iso(now - timedelta(days=3))
with foundation.tx() as c:
    c.execute(
        "INSERT INTO runs (id, kind, repo, issue_key, status, started, finished, cost_usd, task_id) "
        "VALUES ('r-cur', 'pipeline', 'replay-sample', ?, 'done', ?, ?, 0.5, ?)",
        (tid_label, ts_recent, ts_recent, tid_num),
    )
    c.execute(
        "INSERT INTO steps (run_id, step, node, runner, provider, model, auth_mode, ok, status, cost_usd, ts) "
        "VALUES ('r-cur', 'build', 'build', 'pi', 'openrouter', 'openrouter/m', '', 1, 'done', 0.5, ?)",
        (ts_recent,),
    )
    c.execute(
        "INSERT INTO runs (id, kind, repo, issue_key, status, started, finished, cost_usd, task_id) "
        "VALUES ('r-old', 'pipeline', 'replay-sample', ?, 'done', ?, ?, 2.0, ?)",
        (tid_label, ts_legacy, ts_legacy, tid_num),
    )
    pre_sum_nusd = int(
        c.execute("SELECT SUM(CAST(round(cost_usd * 1e9) AS INTEGER)) FROM runs").fetchone()[0]
    )

snap_path = paths.STATE_DIR / "price-snapshot.json"
snap_path.write_text('{"schema":1}', encoding="utf-8")

# Migrate through #588 backfill (m0073) first, then up to MONEY_CONTRACT_SCHEMA - 1 (m0076).
foundation.migrate(through=foundation.MONEY_BACKFILL_SCHEMA)
with foundation.reader() as c:
    assert c.execute("PRAGMA user_version").fetchone()[0] == foundation.MONEY_BACKFILL_SCHEMA
    post_sum_nusd = int(c.execute("SELECT SUM(cost_nusd) FROM runs").fetchone()[0])
    assert post_sum_nusd == pre_sum_nusd
    assert c.execute("SELECT COUNT(*) FROM steps WHERE paid_nusd IS NULL OR price_version IS NULL").fetchone()[0] == 0
foundation.migrate(through=foundation.MONEY_CONTRACT_SCHEMA - 1)

# Keep an A-only process live (holding the serve lock, schema < 77 and lacking money_integer_readers_v1) -> contract MUST remain deferred!
with util.lock("serve"):
    util.write_json(
        paths.SERVE_BEAT_FILE,
        {"pid": os.getpid(), "schema": foundation.MONEY_CONTRACT_SCHEMA - 1, "capabilities": ["task_admission_v1"]},
    )
    waiting = foundation.migrate()
    assert waiting is True
    with foundation.reader() as c:
        assert c.execute("PRAGMA user_version").fetchone()[0] == foundation.MONEY_CONTRACT_SCHEMA - 1
        assert "cost_usd" in {r[1] for r in c.execute("PRAGMA table_info(runs)")}
    assert snap_path.exists()

    # Also prove a queued claimant lacking money_integer_readers_v1 blocks contract even after serve upgrades!
    util.write_json(
        paths.SERVE_BEAT_FILE,
        {"pid": os.getpid(), "schema": foundation.MONEY_CONTRACT_SCHEMA, "capabilities": list(foundation.PROCESS_CAPABILITIES)},
    )
    with foundation.tx() as c:
        c.execute(
            "INSERT INTO runs (id, kind, repo, issue_key, status, started, schema_version, capabilities, task_id) "
            "VALUES ('r-queued-old', 'pipeline', 'replay-sample', ?, 'queued', ?, ?, '[]', ?)",
            (tid_label, ts_recent, foundation.MONEY_EXPAND_SCHEMA, tid_num),
        )
    waiting2 = foundation.migrate()
    assert waiting2 is True
    with foundation.reader() as c:
        assert c.execute("PRAGMA user_version").fetchone()[0] == foundation.MONEY_CONTRACT_SCHEMA - 1

    # Drain/settle the old queued claimant -> contract proceeds cleanly!
    with foundation.tx() as c:
        c.execute("UPDATE runs SET status = 'stopped' WHERE id = 'r-queued-old'")
    waiting3 = foundation.migrate()
    assert waiting3 is False
with foundation.reader() as c:
    assert c.execute("PRAGMA user_version").fetchone()[0] == foundation.LATEST
    mig_row = c.execute(
        "SELECT name, phase FROM schema_migrations WHERE n = ?",
        (foundation.MONEY_CONTRACT_SCHEMA,),
    ).fetchone()
    assert tuple(mig_row) == ("m0080_runs_money_contract.py", "contract")

    # No REAL money columns anywhere except chat_sessions.budget_usd!
    bad_real_cols = []
    for trow in c.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"):
        tname = trow[0]
        for col in c.execute(f"PRAGMA table_info({foundation.quoted(tname)})"):
            cname = str(col["name"])
            ctype = str(col["type"] or "").upper()
            if ctype == "REAL" and any(tok in cname.lower() for tok in ("usd", "cost", "spent", "paid")):
                if (tname, cname) != ("chat_sessions", "budget_usd"):
                    bad_real_cols.append((tname, cname))
    assert bad_real_cols == [], bad_real_cols

    # chat_sessions.budget_usd stays REAL.
    cs_cols = {col["name"]: str(col["type"]).upper() for col in c.execute("PRAGMA table_info(chat_sessions)")}
    assert cs_cols["budget_usd"] == "REAL"

    # Zero mirror triggers remain.
    mirrors = c.execute(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%_mirror_%'"
    ).fetchall()
    assert mirrors == [], [r[0] for r in mirrors]

# price-snapshot.json was unlinked and snapshot APIs are deleted.
assert not snap_path.exists()
assert not hasattr(prices, "SNAPSHOT_FILE")
assert not hasattr(prices, "store")

# After contract, prices import/diff/recompute never recreate price-snapshot.json, and billing vs reference resolve separately.
snap1 = {
    "schema": 1,
    "source": "cat-1",
    "observed": "2026-11-20T00:00:00Z",
    "routes": [{
        "route": "openrouter/m",
        "kind": "marketplace",
        "provider": "openrouter",
        "model": "m",
        "currency": "USD",
        "unit": "per_million_tokens",
        "rates": [{"input": 1.0, "output": 2.0}],
    }],
}
p1 = root / "cat1.json"
p1.write_text(json.dumps(snap1), encoding="utf-8")
buf = io.StringIO()
with redirect_stdout(buf):
    assert cli.main(["prices", "import", str(p1)]) == 0
pv_models = json.loads(buf.getvalue().strip().splitlines()[-1])["content_version"]
assert pv_models.startswith("prices/models@")
assert not snap_path.exists()

billing_toml = prices.render_billing_toml({"openrouter/m": (10.0, 20.0)}, local_providers=["ollama"])
with configrepo.writer_lock() as fence:
    _, base_blob = configrepo.read(prices.BILLING_REL_PATH)
    configrepo.commit(
        {prices.BILLING_REL_PATH: billing_toml},
        {prices.BILLING_REL_PATH: base_blob},
        actor=owner,
        source="hand",
        note="seed billing",
        fence=fence,
    )
pv_billing = prices.load_billing().content_version
assert pv_billing.startswith("prices/billing@")
assert prices.load_version(pv_models)[0] == "models"
assert prices.load_version(pv_billing)[0] == "billing"
assert not snap_path.exists()

# Grep check over arete/store/*.py, control.py, board.py for forbidden legacy symbols.
repo_root = Path(paths.PACKAGE_DIR).parent
forbidden = re.compile(r"\b(PAID_STEP|SUBSCRIPTION_RUNNERS|KEY_PROVIDERS|local_providers)\b|subscription\(")
checked_files = [*sorted((repo_root / "arete" / "store").glob("*.py")),
                 repo_root / "arete" / "control.py",
                 repo_root / "arete" / "board.py"]
hits = []
for f in checked_files:
    for idx, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
        if forbidden.search(line):
            hits.append(f"{f.name}:{idx}:{line.strip()}")
assert hits == [], hits

# Clean audit after contract -> every derived row has 0 diff rows and vocabulary passes!
with mock.patch.object(doctor, "check_backup", return_value=doctor.Result("backup", "fail", 0, [], "ok")):
    assert auditor.run() == 0
    for row in derived_store.all_rows():
        assert row["diff_rows"] == 0, row
    assert not doctor.run(["vocabulary"])[0].failing

print("AUDIT_RESULT=" + json.dumps({"ok": True}))
"""
        self.assertTrue(_run_isolated(script)["ok"])

    def test_manifest_coverage_staleness_and_all_eight_insight_charts_clean(self) -> None:
        script = r"""
import json
import threading
from types import SimpleNamespace
from unittest import mock

from arete import (
    api_check,
    api_http,
    auditor,
    codebase,
    config,
    configrepo,
    credential_files,
    dashboard,
    derived,
    derived_stores,
    doctor,
    insights,
    jev,
    jev_verdicts,
    paths,
    principals,
    record,
    runner,
    tailnet,
)
from arete.store import db as foundation
from arete.store import derived as derived_store
from arete.store import insights as insights_store
from arete.store import tasks as task_store
from arete.store import tokens

root = _setup_replay()
foundation.migrate()
configrepo.init()
principals.seed_owner(api_check.LOGIN)
owner = principals.owner()
tokens.init_owner()
token = credential_files.read_client(foundation.schema_metadata()["instance_tag"])
codebase.load()
cfg = config.load()
repo = cfg.repo("replay-sample")
replay_dir = paths.expand(cfg.replay.dir)
(replay_dir / "plan.json").write_text(
    json.dumps({
        "ok": True,
        "text": "planned",
        "stream": [{"tokens_in": 100, "tokens_out": 40, "cost_usd": 0.002}],
    }),
    encoding="utf-8",
)

tid_label = task_store.task_add("replay-sample", "Chart task", title="Chart task")
tid_num = int(task_store.task_get(tid_label)["num"])

with principals.acting(owner):
    rid = record.start("pipeline", repo="replay-sample", issue_key=tid_label, task_id=tid_num)
    plan_res = runner.run("plan", repo.path, trace=(rid, "plan"), cfg=cfg, repo=repo)
    assert plan_res.ok, plan_res.error
    jev_reply = jev.parse_usage({"model": "jev-m", "usage": {"input_tokens": 348}})
    record.step(rid, "jev-check", jev.result([jev_reply]), 0.1)
    jev_verdicts.record(rid, "push", "main", "push check", {"safe": {"p": 0.9, "line": 0.5, "over": False}}, "", "landed")
    insights_store.add_eval(rid, "replay-sample", "eval-task-1", True, 1.5, 0.01, source="worktree")
    record.settle(rid, "done", summary="ok")

# Run clean audit -> all derived rows checked with 0 diffs.
with mock.patch.object(doctor, "check_backup", return_value=doctor.Result("backup", "fail", 0, [], "ok")):
    assert auditor.run() == 0
    doc_results = doctor.run()
    derived_results = [r for r in doc_results if r.name.startswith("derived:")]
    assert len(derived_results) >= len(derived_stores.CORE_PROVIDERS)
    assert all(r.count == 0 for r in derived_results), derived_results

node = SimpleNamespace(names={api_check.ADDRESS})
logins = tailnet.Logins(tailnet.ScratchHost())
logins.of = lambda _: api_check.LOGIN
handler = type("ChartHandler", (dashboard.handlers().open,), {"disable_nagle_algorithm": True})
with mock.patch.object(api_http, "log_request"), mock.patch("socket.getfqdn", return_value=api_check.ADDRESS):
    server = tailnet.Server(api_check.ADDRESS, 0, node, logins, False, handler, dashboard.Redirect)
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            api = api_check.Check(server.server_port, root, [], token)

            # All 8 charts answer 200 with chart, nonempty series, coherent derived_seq, and stale=False!
            seqs = set()
            for chart in insights.CHARTS:
                _, raw = api.request("GET", f"/api/v1/insights/{chart}")
                data = json.loads(raw)
                assert data["chart"] == chart
                assert isinstance(data["series"], dict) and len(data["series"]) > 0
                assert isinstance(data["derived_seq"], int) and data["derived_seq"] > 0
                assert data["stale"] is False, (chart, data)
                seqs.add(data["derived_seq"])
            assert len(seqs) == 1

            # GET /api/insights/cost answers the same body.
            v1_cost = json.loads(api.request("GET", "/api/v1/insights/cost")[1])
            alias_cost = json.loads(api.request("GET", "/api/insights/cost")[1])
            assert v1_cost["chart"] == alias_cost["chart"] == "cost"
            assert v1_cost["series"]["cost_nusd"] == alias_cost["series"]["cost_nusd"]
            assert v1_cost["derived_seq"] == alias_cost["derived_seq"]
            assert v1_cost["stale"] is False and alias_cost["stale"] is False

            # Remove one named provider -> full coverage fails, doctor fails, and affected chart reports stale=True!
            saved = derived.unregister("runs.tokens_in")
            try:
                with foundation.reader() as c:
                    assert derived_stores.full_coverage(c).complete is False
                missing_doc = doctor.run(["derived:runs.tokens_in"])[0]
                assert missing_doc.failing
                cost_stale = json.loads(api.request("GET", "/api/v1/insights/cost")[1])
                assert cost_stale["stale"] is True
            finally:
                derived.register(saved, replace=True)

            # Clear checked marker on runs.cost_nusd -> chart cannot report stale=False!
            with foundation.tx() as c:
                c.execute("UPDATE derived SET checked = NULL WHERE name = 'runs.cost_nusd'")
            shipped_stale = json.loads(api.request("GET", "/api/v1/insights/shipped")[1])
            assert shipped_stale["stale"] is True

            # Restore via clean audit -> all 8 charts report stale=False again!
            with mock.patch.object(doctor, "check_backup", return_value=doctor.Result("backup", "fail", 0, [], "ok")):
                assert auditor.run() == 0
            for chart in insights.CHARTS:
                data = json.loads(api.request("GET", f"/api/v1/insights/{chart}")[1])
                assert data["stale"] is False, (chart, data)
        finally:
            server.shutdown()
            thread.join(timeout=5)

print("AUDIT_RESULT=" + json.dumps({"ok": True}))
"""
        self.assertTrue(_run_isolated(script)["ok"])


if __name__ == "__main__":
    unittest.main()
