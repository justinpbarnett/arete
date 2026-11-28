from __future__ import annotations

import contextlib
import json
import math
import os
import signal
import subprocess
import threading
from collections import Counter, defaultdict
from datetime import timedelta

from . import (
    config,
    configrepo,
    delivery,
    devices,
    events,
    launch_lease,
    loops,
    paths,
    principals,
    record,
    refusals,
    run_lines,
    sources,
    util,
    webhooks,
)
from . import agent
from .loops import Loop
from .store import db as foundation
from .store import loops as loop_store
from .store import runs as run_store
from .store import writes

AB_DAYS = 30
AB_MIN_TICKETS = 20
REPAIRS = tuple(r for r, b in config.INHERITS.items() if b == "build")
BEAT_FILE = paths.SERVE_BEAT_FILE
BEAT_STALE_SECONDS = 120
STUCK_TICKS = 3


def serious_failure(key: str) -> bool:
    return key in ("tick", "tick:load") or key.startswith(("stage:", "loop:"))
DETACHED_LOG = "loops.log"
WORKER_ENV = "ARETE_WORKER"
COST_DAYS = 7
COST_GROUPS = ("step", "kind", "model", "route")
STEP_FIELD_OF = {"step": "step", "kind": "task_kind", "model": "model"}
TOKEN_FIELDS = ("tokens_in", "cache_read", "cache_write", "tokens_out")
_SPAWNED_LOCK = threading.Lock()
_SPAWNED_PROCS: dict[str, subprocess.Popen] = {}


def register_spawned(run_id: str, proc: subprocess.Popen) -> None:
    if run_id:
        with _SPAWNED_LOCK:
            _SPAWNED_PROCS[run_id] = proc


def spawned_proc(run_id: str) -> subprocess.Popen | None:
    if not run_id:
        return None
    with _SPAWNED_LOCK:
        proc = _SPAWNED_PROCS.get(run_id)
    if proc is not None and proc.poll() is not None:
        with _SPAWNED_LOCK:
            if _SPAWNED_PROCS.get(run_id) is proc:
                _SPAWNED_PROCS.pop(run_id, None)
        return None
    return proc


class NotFound(refusals.NotFound, LookupError):
    pass


class Busy(refusals.Conflict, RuntimeError):
    def __init__(self, name: str, *, run_id: str = "", message: str = "") -> None:
        self.run_id = run_id
        self.details = {"run": run_id} if run_id else {}
        super().__init__(message or f"{name} is already running; stop it or wait")


class Refused(refusals.Invalid, ValueError):
    pass


class Draining(Refused):
    status = 409
    code = "invalid_state"

    def __init__(self, message: str = "the instance is draining") -> None:
        self.details = {"state": "draining"}
        super().__init__(message)


class KeptFailure(Refused):
    pass


class KeptUpstreamFailure(KeptFailure):
    status = 502


def session_report(run_id: str, connect=foundation.reader) -> dict:
    row = run_store.run_get(run_id, connect)
    if not row or row["kind"] != "session":
        raise NotFound(f"no session {run_id}")
    report = run_store.report(run_id, connect)
    if report is None:
        why = "it is still running" if row["status"] == "running" else f"it ended {row['status']} without one"
        raise Refused(f"session {run_id} has no report: {why}")
    return {"id": run_id, "status": row["status"], "finished": row["finished"], "pr_url": row["pr_url"] or "",
            "report": report}


def command(args: list[str]) -> list[str]:
    return paths.cli_command(*args)


def worker_kind(args):
    match args:
        case ["run", *options] if "--local" in options:
            return "run"
        case ["file-rule", _, "--local"]:
            return "file-rule"
        case ["loop", "new", *options] if "--run-id" in options:
            return "loop new"
        case ["config", "ask-run", *options] if "--run-id" in options:
            return "config ask-run"
        case ["loop", "exec", "--run-id", _]:
            return "loop exec"
        case ["session", "exec", _]:
            return "session exec"
    return ""


def require_worker(kind, *, development=False):
    if os.getenv(WORKER_ENV) == kind or development and os.getenv("ARETE_DEVELOPMENT") == "1":
        return
    raise Refused(f"{kind} in this form is started by Arete")


def _command_run_id(args: list[str]) -> str:
    for i, item in enumerate(args):
        if item == "--run-id" and i + 1 < len(args):
            return args[i + 1]
        if item.startswith("--run-id="):
            return item.partition("=")[2]
    if len(args) >= 3 and args[0] == "session" and args[1] == "exec":
        return args[2]
    return ""


def detach(args: list[str], log_name: str = DETACHED_LOG, keep: tuple[int, ...] = (), *,
           run_id: str = "") -> subprocess.Popen:
    return launch(command(args), log_name, keep, run_id=run_id)


def launch(command: list[str], log_name: str = DETACHED_LOG, keep: tuple[int, ...] = (), *,
           start_new_session: bool = True, run_id: str = "") -> subprocess.Popen:
    paths.ensure_dirs()
    if configrepo.is_repo():
        configrepo.commit_hand_edits()
    from . import codebase, engine_copy, factory_control, leases, worker_lease, worker_listener
    from .store import factory

    version = factory.admit()
    keep, env = launch_lease.child_environment(keep)
    if factory.available():
        env[factory.LAUNCH_VERSION] = str(version)
    env.pop(factory.CONTINUATION, None)
    if parent := factory_control.continuation.get():
        env[factory.CONTINUATION] = parent
    cli_prefix = paths.cli_command()
    env.pop(WORKER_ENV, None)
    env.pop(worker_lease.CLAIM_STDIN_ENV, None)
    claim_payload = b""
    kind = ""
    worker_args: list[str] = []
    if command[:len(cli_prefix)] == cli_prefix:
        worker_args = command[len(cli_prefix):]
        kind = worker_kind(worker_args)
    elif engine_copy.is_adw_command(command):
        worker_args = command[4:]
        kind = "adw"
    effective_run_id = run_id
    if kind:
        env[WORKER_ENV] = kind
        effective_run_id = run_id or _command_run_id(worker_args)
        if kind == "file-rule":
            effective_run_id = effective_run_id or record.new_id(kind)
            env["ARETE_RUN_ID"] = effective_run_id
        run_row = None
        if effective_run_id and paths.DB_FILE.is_file():
            try:
                run_row = run_store.run_get(effective_run_id)
            except (OSError, foundation.NoDatabase, foundation.IncompatibleSchema):
                run_row = None
        engine_sha = str((run_row or {}).get("engine_sha") or codebase.STAMP or "").strip()
        if not engine_sha:
            engine_sha = codebase.load()
        if engine_sha and run_row is not None:
            try:
                command, copy_root = engine_copy.rewrite_cli_command(command, engine_sha)
                if copy_root is not None:
                    env["ARETE_ENGINE_COPY"] = str(copy_root)
                    env["ARETE_ENGINE_SHA"] = engine_sha
                    env["PYTHONDONTWRITEBYTECODE"] = "1"
            except (OSError, ValueError):
                pass
        worker_url = worker_listener.current_url()
        if worker_url and effective_run_id and run_row is not None:
            with foundation.tx(fenced=False) as c:
                lease_id = run_row.get("lease_id")
                if lease_id is None and c.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'leases'"
                ).fetchone():
                    lease_id = leases.ensure_run_lease(
                        c,
                        effective_run_id,
                        device=str(run_row.get("device") or "local"),
                        engine_sha=engine_sha,
                        schema_version=run_row.get("schema_version"),
                    )
                    c.execute("UPDATE runs SET lease_id = ? WHERE id = ?", (lease_id, effective_run_id))
                if lease_id is not None:
                    claim_token = leases.issue_claim_token(c, effective_run_id, int(lease_id))
                    claim_payload = (
                        json.dumps({
                            "claim_token": claim_token,
                            "worker_url": worker_url,
                            "run_id": effective_run_id,
                            "lease_id": int(lease_id),
                        }) + "\n"
                    ).encode("utf-8")
                    env[worker_lease.CLAIM_STDIN_ENV] = "1"
    stdin_arg = subprocess.PIPE if claim_payload else subprocess.DEVNULL
    with open(paths.LOG_DIR / log_name, "a") as log:
        key, proc = factory_control.spawn(subprocess.Popen, command, stdin=stdin_arg, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=start_new_session, pass_fds=keep,
                                env={**env, "ARETE_ACTOR": principals.current(),
                                     "ARETE_VIA": events.provenance() or ""})
    if claim_payload and proc.stdin is not None:
        try:
            proc.stdin.write(claim_payload)
            proc.stdin.flush()
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                proc.stdin.close()
    if effective_run_id:
        register_spawned(effective_run_id, proc)
    launch_lease.passed()

    def reap():
        proc.wait()
        if effective_run_id:
            with _SPAWNED_LOCK:
                if _SPAWNED_PROCS.get(effective_run_id) is proc:
                    _SPAWNED_PROCS.pop(effective_run_id, None)
        factory.forget(key)

    threading.Thread(target=reap, name=f"reap-{proc.pid}", daemon=True).start()
    return proc


def find_loop(name: str, cfg: config.Config | None = None) -> Loop:
    try:
        return loops.find(name, cfg)
    except loops.LoopError as e:
        raise NotFound(str(e)) from e


def working_loop(name: str, cfg: config.Config | None = None) -> Loop:
    loop = find_loop(name, cfg)
    if loop.error:
        raise Refused(f"{loop.name} is broken: {loop.error}")
    return loop


def stop_run(run_id: str, base_version=None, *, public=False) -> dict:
    r = writes.check_run(run_id, base_version, public=public, for_stop=True)
    if not r:
        raise NotFound(f"no run {run_id}")
    from .store import factory

    with foundation.tx() as c:
        if factory.retained(run_id):
            writes.check_run(run_id, base_version, public=public, for_stop=True)
            c.execute("UPDATE factory_targets SET cancelled=1 WHERE id=?", (run_id,))
            c.execute("UPDATE factory_targets SET phase='done', reason='Cancelled by operator' WHERE id=? "
                      "AND phase IN ('paused','starting','held')", (run_id,))
            record.move(run_id, "stopped", ("interrupted",), summary="Cancelled by operator", stop_asked=util.iso())
            events.emit("factory.cancelled", f"run:{run_id}", cls="durable", data={"cancelled": True})
            return {"id": run_id, "stopped": True}
    if r["status"] != "running":
        raise Refused(f"{run_id} is not running; it ended {r['status']}")
    from . import leases
    from .store import devices as device_store

    gone = not leases.is_live(r)
    if gone:
        if not (r := record.ask_stop(run_id, base_version)):
            raise NotFound(f"no run {run_id}")
        if r["status"] != "running":
            raise Refused(f"{run_id} is not running; it ended {r['status']}")
        devices.release(run_id, lambda text: run_store.add_feed(run_id, "device", text))
        if r["kind"] in record.TICKET_KINDS:
            return {"id": run_id, "stopped": True, "was": "gone", "ticket": "told by the next pipeline poll"}
        record.interrupt(r, devices.left_up(run_id))
        return {"id": run_id, "stopped": True, "was": "gone"}
    r = record.ask_stop(run_id, base_version) or r
    if r["status"] != "running":
        raise Refused(f"{run_id} is not running; it ended {r['status']}")
    if r.get("lease_id") is not None:
        with foundation.tx(fenced=False) as c:
            device_store.insert_run_control(c, run_id, int(r["lease_id"]), "stop", {"run_id": run_id})
        leases.wake(int(r["lease_id"]))
    proc = spawned_proc(run_id)
    if proc is not None:
        for kill in (os.killpg, os.kill):
            try:
                kill(proc.pid, signal.SIGTERM)
                break
            except (ProcessLookupError, PermissionError):
                continue
        return {"id": run_id, "stopped": True, "pid": proc.pid}
    return {"id": run_id, "stopped": True}


def database_beat() -> dict:
    return util.read_json(paths.DB_FILE.with_name(BEAT_FILE.name), {})


def serve_beat() -> dict:
    data = util.read_json(BEAT_FILE, {})
    if data.get("at"):
        data["age_seconds"] = round((util.now() - util.parse_iso(data["at"])).total_seconds())
        data["process_gone"] = not util.pid_alive(data.get("pid"))
        data["alive"] = not data["process_gone"] and data["age_seconds"] < BEAT_STALE_SECONDS
        data["stuck"] = any(f.get("ticks", 0) >= STUCK_TICKS for f in (data.get("failing") or {}).values())
    return data


def day_ago() -> str:
    return util.iso(util.now() - timedelta(days=1))


def billing_of(step: dict) -> str:
    which = step.get("runner") or ""
    if which == agent.REPLAY:
        return "replay"
    mode = step.get("auth_mode") or ""
    if mode:
        return mode
    if step.get("paid_nusd") is not None and int(step["paid_nusd"]) != 0:
        return "api_key"
    return ""


def _step_cost_nusd(step: dict) -> int:
    return int(step.get("cost_nusd") or 0)


def _step_paid_nusd(step: dict) -> int:
    if step.get("paid_nusd") is not None:
        return int(step["paid_nusd"])
    return 0


def loop_views(cfg: config.Config | None = None, connect=foundation.reader) -> list[dict]:
    cfg = cfg or config.load_or_problem()[0]
    every_loop = loops.load_all(cfg)
    states = loop_store.loop_states(connect)
    running = {r["loop"]: r["id"] for r in run_store.runs_marked_running(connect) if r["kind"] == "loop"}
    waiting = Counter(item["loop"] for item in loop_store.pending(connect))
    dead = Counter(item["loop"] for item in loop_store.dead_items(connect))
    spent_nusd: dict[str, int] = defaultdict(int)
    for s in run_store.steps_since(day_ago(), connect, paid_only=True):
        paid = _step_paid_nusd(s)
        if paid:
            spent_nusd[s.get("loop") or ""] += paid
    out = []
    for loop in every_loop:
        last = next(iter(run_store.runs(kind="loop", loop=loop.name, limit=1, firings=True, connect=connect)), None)
        st = states.get(loop.name) or {}
        out.append({**loop.view(), "running": running.get(loop.name, ""), "pending": waiting[loop.name],
                    "dead": dead[loop.name],
                    "next_due": st.get("next_due") if loop.enabled else None, "last_fire": st.get("last_fire"),
                    "spent_24h": spent_nusd[loop.name] / 1_000_000_000,
                    "last": {k: last[k] for k in ("id", "status", "started", "finished", "summary", "cost_usd",
                                                  "trigger")} if last else None})
    return out


def loop_detail(name: str, connect=foundation.reader) -> dict:
    cfg = config.load_or_problem()[0]
    loop = find_loop(name, cfg)
    view = next(v for v in loop_views(cfg, connect) if v["name"] == loop.name)
    runs = run_store.runs(kind="loop", loop=loop.name, limit=25, firings=True, connect=connect)
    paid = run_store.paid_by_run([r["id"] for r in runs], connect)
    return {**view, "prompt": loops.prompt_text(loop), "state": loop_store.loop_state(loop.name, connect)["data"],
            "runs": [{**r, "paid": paid.get(r["id"], 0)} for r in runs],
            "findings": loop_store.findings(loop.name, 40, connect),
            "waiting": [i for i in loop_store.pending(connect) if i["loop"] == loop.name],
            "dead": [{k: v for k, v in i.items() if k != "loop"}
                     for i in loop_store.dead_items(connect) if i["loop"] == loop.name],
            "sources": sources.views_for_loop(cfg, loop, connect=connect),
            "webhook_path": webhooks.hook_path(loop.name) if loop.trigger.webhook else "",
            "hook_port": cfg.dashboard_hook_port if (loop.trigger.webhook and cfg.dashboard_hook_port > 0) else 0,
            "secret_present": bool(loop.trigger.webhook and webhooks.present(loop.name)),
            "model": loop.model_for(cfg) if loop.agent and not loop.error else "",
            "metered": loop.meters_spend(cfg) if loop.agent else None, "held": loop.usage_hold(cfg, connect)}


def switch(name: str, enabled: bool, *, idem: str = "") -> dict:
    loop = working_loop(name) if enabled else find_loop(name)
    cfg_root = paths.CONFIG_DIR.resolve()
    loop_file = loop.file.resolve()
    if loop_file.is_relative_to(cfg_root):
        rel = loop_file.relative_to(cfg_root).as_posix()
        text, blob = configrepo.read(rel)
        updated = configrepo._set_enabled_toml(text, enabled)
    else:
        rel = f"loops/{loop.name}/loop.toml"
        text, blob = configrepo.read(rel)
        updated = (f"enabled = {'true' if enabled else 'false'}\n" if blob == configrepo.ABSENT
                   else configrepo._set_enabled_toml(text, enabled))
    configrepo.ensure_repo()
    configrepo.commit(
        {rel: updated},
        {rel: blob},
        actor=principals.current(),
        source="dashboard",
        idem=idem,
        note=f"loop {loop.name}: {'enable' if enabled else 'disable'}",
    )
    return {"name": loop.name, "enabled": enabled, "serve_up": bool(serve_beat().get("alive"))}


def feed(run_id: str, after: int = 0) -> dict:
    with foundation.one_read() as conn:
        epoch = foundation.restore_epoch(conn)
        lines = run_store.feed(run_id, after, connect=foundation.reader)
        run_read_after_its_lines = run_store.run_get(run_id, connect=foundation.reader)
    if not run_read_after_its_lines:
        raise NotFound(f"no run {run_id}")
    return {"run": run_read_after_its_lines, "lines": lines, "restore_epoch": epoch}


def decide(approval_id: int, yes: bool, *, publication=None) -> dict:
    from .store import factory

    if yes:
        factory.admit()
    try:
        result = delivery.decide(approval_id, yes, publication=publication)
        return {"id": approval_id, "approved": yes, "result": result}
    except LookupError as e:
        raise NotFound(str(e)) from e
    except delivery.KeptFailure as e:
        failure = KeptUpstreamFailure if e.upstream else KeptFailure
        raise failure(str(e)) from e
    except (ValueError, delivery.Failed) as e:
        raise Refused(str(e)) from e


def fleet() -> list[dict]:
    try:
        return devices.views()
    except devices.DeviceError as e:
        return [{**devices.LOCAL.view(), "probe": None, "error": str(e)}]


def cost_window(days: float | None) -> tuple[float, str]:
    days = COST_DAYS if days is None else days
    if days < 0:
        raise Refused("--days must be 0 or more")
    try:
        return days, util.iso(util.now() - timedelta(days=days))
    except (OverflowError, ValueError) as e:
        raise Refused(f"cannot look back {days:g} days: {e}") from e


def costs(days: float | None = None, connect=foundation.reader, cfg: config.Config | None = None) -> dict:
    days, since = cost_window(days)
    by_route = step_costs("route", days, connect, cfg, since=since)["groups"]
    return {"days": days, **paid_since(since, connect, cfg), "by_route": by_route}


def route_of(step: dict, cfg: config.Config | None = None) -> dict:
    which, model = step.get("runner") or "", step.get("model") or ""
    billing = billing_of(step)
    fallback = {"claude": "anthropic", "codex": "openai" if step.get("auth_mode") == "api_key" else "chatgpt",
                "pi": model.partition("/")[0] if "/" in model else ""}.get(which, "")
    provider = step.get("provider") or fallback
    return {"runner": which, "provider": provider, "model": model, "billing": billing,
            "name": f"{which or 'no runner'}/{provider or '-'}/{model or 'no model'}/{billing}"}


def step_costs(by: str, days: float | None = None, connect=foundation.reader, cfg: config.Config | None = None, *,
               since: str | None = None) -> dict:
    if by not in COST_GROUPS:
        raise Refused(f"cannot group costs by {by}; pick one of {', '.join(COST_GROUPS)}")
    if since is None:
        days, since = cost_window(days)
    groups: dict[str, dict] = {}
    paid_nusd = 0
    subscribed_nusd = 0
    for s in run_store.steps_since(since, connect):
        route = route_of(s, cfg)
        name = route["name"] if by == "route" else s[STEP_FIELD_OF[by]] or f"no {by}"
        row = groups.setdefault(name, {"by": by, "name": name, "runs": set(), "calls": 0, "cost_nusd": 0,
                                       "paid_nusd": 0, "subscription_nusd": 0,
                                       **({k: route[k] for k in ("runner", "provider", "model", "billing")}
                                          if by == "route" else {}),
                                       **dict.fromkeys(TOKEN_FIELDS, 0), "minutes": 0.0, "api_minutes": 0.0})
        billing = route["billing"]
        step_cost = 0 if billing in ("local", "replay") else _step_cost_nusd(s)
        step_paid = _step_paid_nusd(s)
        step_sub = step_cost if billing == "subscription" else 0
        row["runs"].add(s["run_id"])
        row["calls"] += 1
        row["cost_nusd"] += step_cost
        row["paid_nusd"] += step_paid
        row["subscription_nusd"] += step_sub
        paid_nusd += step_paid
        subscribed_nusd += step_sub
        for f in TOKEN_FIELDS:
            row[f] += s.get(f) or 0
        row["minutes"] += (s["seconds"] or 0) / 60
        row["api_minutes"] += (s.get("api_seconds") or 0) / 60
    out = [
        {
            **{k: v for k, v in r.items() if k not in ("cost_nusd", "paid_nusd", "subscription_nusd")},
            "runs": len(r["runs"]),
            "cost_usd": r["cost_nusd"] / 1_000_000_000,
            "paid_usd": r["paid_nusd"] / 1_000_000_000,
            "subscription_usd": r["subscription_nusd"] / 1_000_000_000,
            "minutes": round(r["minutes"], 2),
            "api_minutes": round(r["api_minutes"], 2),
        }
        for r in groups.values()
    ]
    waits = dict.fromkeys(run_lines.WAIT_CAUSES, 0.0)
    for r in run_store.runs_since(since, connect):
        try:
            recorded = json.loads(r.get("wait_minutes") or "{}")
        except ValueError:
            continue
        if not isinstance(recorded, dict):
            continue
        for cause in waits:
            if type(recorded.get(cause)) in (int, float):
                waits[cause] += recorded[cause]
    return {"days": days, "since": since, "by": by, "paid_usd": paid_nusd / 1_000_000_000,
            "subscription_usd": subscribed_nusd / 1_000_000_000,
            "groups": sorted(out, key=lambda r: (-r["cost_usd"], -r["calls"], r["name"])),
            "wait_minutes": {cause: round(minutes, 2) for cause, minutes in waits.items()}}


def wilson(hits: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if not n:
        return 0.0, 1.0
    p = hits / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, centre - half), min(1.0, centre + half)


def rate_difference(arm: tuple[int, int], base: tuple[int, int]) -> tuple[float, float, float]:
    p1, p2 = arm[0] / arm[1] if arm[1] else 0.0, base[0] / base[1] if base[1] else 0.0
    (l1, u1), (l2, u2) = wilson(*arm), wilson(*base)
    d = p1 - p2
    return d, d - math.sqrt((p1 - l1) ** 2 + (u2 - p2) ** 2), d + math.sqrt((u1 - p1) ** 2 + (p2 - l2) ** 2)


def ab_side(tickets: set, steps_by_run: dict[str, list[dict]], since: str, connect,
            cfg: config.Config | None = None) -> dict:
    runs = [r for repo, issue in tickets for r in run_store.ticket_runs_since(repo, issue, since, connect)]
    merged = {(r["repo"], r["issue"]) for r in runs if r["status"] == "merged"}
    rows = [(r["id"], s) for r in runs for s in steps_by_run.get(r["id"], ())]
    paid_nusd = 0
    sub_nusd = 0
    for _, s in rows:
        billing = billing_of(s)
        paid_nusd += _step_paid_nusd(s)
        if billing == "subscription":
            sub_nusd += _step_cost_nusd(s)

    def counted(atoms: tuple[str, ...]) -> int:
        return len({(run_id, s["step"], s["try"]) for run_id, s in rows if s.get("atom") in atoms})

    def per(total_nusd: int) -> float | None:
        return round((total_nusd / 1_000_000_000) / len(merged), 4) if merged else None

    return {"tickets": len(tickets), "runs": len(runs), "merged": len(merged),
            "no_pr": sum(1 for r in runs if r["status"] != "running" and not r["pr_url"]),
            "repairs": counted(REPAIRS), "review_rounds": counted(("review",)),
            "paid_usd": paid_nusd / 1_000_000_000, "subscription_usd": sub_nusd / 1_000_000_000,
            "paid_per_merged": per(paid_nusd), "subscription_per_merged": per(sub_nusd),
            "merge_rate": round(len(merged) / len(tickets), 4) if tickets else 0.0}


def ab_report(name: str = "", days: float | None = None, connect=foundation.reader, cfg: config.Config | None = None) -> list[dict]:
    days, since = cost_window(AB_DAYS if days is None else days)
    placed: dict[str, dict] = {}
    for p in run_store.ab_placements(since, name, connect):
        test = placed.setdefault(p["ab"], {"step": p["atom"], "arm": set(), "baseline": set()})
        if p["ab_side"] in ("arm", "baseline"):
            test[p["ab_side"]].add((p["repo"], p["issue"]))
    steps_by_run: dict[str, list[dict]] = defaultdict(list)
    for s in run_store.steps_since(since, connect):
        steps_by_run[s["run_id"]].append(s)
    report = []
    for ab, test in sorted(placed.items()):
        sides = {side: ab_side(test[side], steps_by_run, since, connect, cfg) for side in ("arm", "baseline")}
        d, lo, hi = rate_difference(*((sides[s]["merged"], sides[s]["tickets"]) for s in ("arm", "baseline")))
        report.append({"ab": ab, "step": test["step"], "days": days, "since": since, "sides": sides,
                       "merge_rate_difference": round(d, 4), "interval": [round(lo, 4), round(hi, 4)],
                       "too_few": min(s["tickets"] for s in sides.values()) < AB_MIN_TICKETS})
    return report


def paid_since(since: str, connect=foundation.reader, cfg: config.Config | None = None) -> dict:
    groups: dict[str, dict[str, dict]] = {"model": {}, "runner": {}, "loop": {}, "day": {}}
    total_nusd = 0
    for s in run_store.steps_since(since, connect, paid_only=True):
        cost_n = _step_paid_nusd(s)
        if not cost_n:
            continue
        total_nusd += cost_n
        keys = {"model": s["model"] or "no model", "runner": s["runner"] or "no runner",
                "loop": s.get("loop") or s.get("kind") or s.get("run_id") or "no loop",
                "day": util.parse_iso(s["ts"]).astimezone().strftime("%Y-%m-%d")}
        for group, key in keys.items():
            row = groups[group].setdefault(key, {"name": key, "cost_nusd": 0, "steps": 0, "tokens_in": 0,
                                                 "tokens_out": 0})
            row["cost_nusd"] += cost_n
            row["steps"] += 1
            row["tokens_in"] += s["tokens_in"] or 0
            row["tokens_out"] += s["tokens_out"] or 0
    return {
        "since": since,
        "total_usd": total_nusd / 1_000_000_000,
        **{
            f"by_{group}": sorted(
                (
                    {
                        "name": r["name"],
                        "cost_usd": r["cost_nusd"] / 1_000_000_000,
                        "steps": r["steps"],
                        "tokens_in": r["tokens_in"],
                        "tokens_out": r["tokens_out"],
                    }
                    for r in rows.values()
                ),
                key=lambda r: (-r["cost_usd"], r["name"]),
            )
            for group, rows in groups.items()
        },
    }
