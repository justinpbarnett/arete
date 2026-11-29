from __future__ import annotations

import hmac
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from collections.abc import Callable
from contextlib import ExitStack
from contextvars import ContextVar
from datetime import timedelta
from pathlib import Path
from threading import Lock

from . import accounts, background, child, device_turns, devices, environment, jev, paths, sandbox, ssh, tool_events, util
from .agent import (
    NO_SESSION,
    Result,
    Session,
    UsageLimit,
    claude_tokens,
    credit_limit,
    json_from_text,
    model_scope,
    overload_limit,
    provider_reset,
    rate_limit_type,
    streamed_turn,
    unreachable_limit,
)

PARENT_SESSION_VARS = ("CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "ANTHROPIC_API_KEY")
LOGIN_VARS = ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN")
AGENT_SETS = {"ARETE_AGENT": "1", "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1"}
PATH_RULE_OF = {"Read": "Read", "Glob": "Read", "Grep": "Read", "LS": "Read", "Edit": "Edit", "MultiEdit": "Edit",
                "Write": "Edit", "NotebookEdit": "Edit"}
GIT_WRITES_TO_ANY_PATH = "Bash(git * --output*)"
NO_MCP_SERVERS = json.dumps({"mcpServers": {}})
USAGE_LIMIT_TEXT = re.compile(r"(?:hit|reached) your [^.\n]{0,60}limit|usage limit reached", re.IGNORECASE)
LEGACY_LIMIT_RESET = re.compile(r"usage limit reached\|(\d{10,13})", re.IGNORECASE)
LIMIT_SCOPES = {"seven_day_opus": "opus", "seven_day_sonnet": "sonnet"}
EVERY_MODEL = "claude"
LIMIT_SLACK_SECONDS = 60
LIMIT_RECHECK_SECONDS = 1800
SETTING_SOURCES = {"user": ("user",), "repo": ("project", "local")}
OPENROUTER_BASE_URL = "https://openrouter.ai/api"
MODEL_VARS = ("ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_FABLE_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL",
              "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_HAIKU_MODEL", "CLAUDE_CODE_SUBAGENT_MODEL")
OPENROUTER_WITHHELD = frozenset({
    "CLAUDE_CODE_OAUTH_TOKEN", "OPENROUTER_API_KEY", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY", "CLAUDE_CODE_USE_ANTHROPIC_AWS", "CLAUDE_CODE_USE_ANTHROPIC_GOOGLE_CLOUD",
    "CLAUDE_CODE_USE_MANTLE", "CLAUDE_CODE_USE_GATEWAY",
})
UNRECOGNIZED_MODEL = "[claude-code:unrecognized_model]"
SESSION_CHECKOUT: ContextVar[tuple[Path, Path] | None] = ContextVar("claude_session_checkout", default=None)


_VERSION: str | None = None


def binary() -> str:
    return shutil.which("claude") or str(Path.home() / ".local" / "bin" / "claude")


def version() -> str:
    global _VERSION
    if _VERSION is not None:
        return _VERSION
    try:
        found = util.sh([binary(), "--version"], timeout=10, env=agent_env([]))
    except OSError:
        _VERSION = ""
        return _VERSION
    if found.returncode != 0:
        _VERSION = ""
        return _VERSION
    words = found.stdout.strip().split()
    _VERSION = next((w for w in words if w and w[0].isdigit()), words[0] if words else "")
    return _VERSION


def agent_env(passing: list[str] | None = None, extra: dict[str, str] | None = None, source=None, *,
              api_key: str = "", openrouter_config: Path | None = None, model: str = "") -> dict[str, str]:
    if passing is None:
        from . import pins

        passing = environment.passed(pins.active_config())
    env = {k: v for k, v in environment.build(["CLAUDE_CONFIG_DIR", *passing], {**AGENT_SETS, **(extra or {})},
                                             role="runner:claude", never=PARENT_SESSION_VARS, source=source).items()
           if k not in PARENT_SESSION_VARS}
    if openrouter_config is not None:
        env = {k: v for k, v in env.items() if k not in OPENROUTER_WITHHELD and not k.startswith("ANTHROPIC_")}
        env.update(ANTHROPIC_BASE_URL=OPENROUTER_BASE_URL, ANTHROPIC_AUTH_TOKEN=api_key, ANTHROPIC_API_KEY="",
                   CLAUDE_CONFIG_DIR=str(openrouter_config), CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST="1",
                   CLAUDE_CODE_SUBPROCESS_ENV_SCRUB="1")
        env.update(dict.fromkeys(MODEL_VARS, model))
    elif api_key:
        env.pop("CLAUDE_CODE_OAUTH_TOKEN", None)
        env.update(ANTHROPIC_API_KEY=api_key, CLAUDE_CODE_SUBPROCESS_ENV_SCRUB="1")
    if sys.platform == "linux":
        env.pop(jev.KEY_NAME, None)
    return env


def command(
    cwd: Path | str,
    *,
    model: str = "",
    effort: str = "",
    tools: list[str] | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    permission_mode: str = "dontAsk",
    json_schema: dict | None = None,
    resume: Session = NO_SESSION,
    fresh_session: str = "",
    system: str = "",
    max_budget_usd: float | None = None,
    persist: bool = True,
    add_dirs: list[Path] | None = None,
    mcp_config: str = "",
    remote: devices.Device | None = None,
    settings: dict | None = None,
    instructions: list[str] | None = None,
) -> list[str]:
    add_dirs = [Path(d).absolute() for d in add_dirs or []]
    cmd = ["claude" if remote else binary(), "-p", "--output-format", "stream-json", "--verbose",
           "--permission-mode", permission_mode]
    if model:
        cmd += ["--model", model]
    if effort:
        cmd += ["--effort", effort]
    tool_names = tool_set(tools, allowed_tools or [])
    cmd += ["--tools", ",".join(tool_names)]
    if allowed_tools:
        roots = [remote_root(cwd)] if remote else local_roots([cwd, *add_dirs])
        cmd += ["--allowedTools", *scoped_to(roots, allowed_tools)]
    cmd += ["--disallowedTools", GIT_WRITES_TO_ANY_PATH, *(disallowed_tools or [])]
    if json_schema:
        cmd += ["--json-schema", json.dumps(json_schema)]
    if resume.id:
        cmd += ["--resume", resume.id]
    if fresh_session:
        cmd += ["--session-id", fresh_session]
    if "Bash" in tool_names:
        system = "\n\n".join(filter(None, [system, background.NOTE]))
        if not remote:
            settings = background.with_stop_hook(settings)
    if system:
        cmd += ["--append-system-prompt", system]
    if max_budget_usd:
        cmd += ["--max-budget-usd", str(max_budget_usd)]
    if not persist:
        cmd += ["--no-session-persistence"]
    if add_dirs:
        cmd += ["--add-dir", *map(str, add_dirs)]
    cmd += ["--strict-mcp-config", "--mcp-config", mcp_config or NO_MCP_SERVERS]
    if instructions is not None and set(instructions) != set(SETTING_SOURCES):
        cmd += ["--setting-sources", ",".join(s for kind, sources in SETTING_SOURCES.items() if kind in instructions
                                              for s in sources)]
    if settings:
        cmd += ["--settings", json.dumps(settings)]
    return cmd


def auth_status(env: dict | None = None) -> dict:
    if paths.ISOLATED:
        return {}
    try:
        res = util.sh([binary(), "auth", "status"], timeout=10, env=env if env is not None else agent_env())
        return accounts.mapping(json.loads(res.stdout)) if res.returncode == 0 else {}
    except (OSError, ValueError, subprocess.SubprocessError):
        return {}


def authentication(passing=None, extra=None, remote=None) -> accounts.Auth:
    if remote:
        return accounts.Auth("subscription", "claude")
    if paths.ISOLATED:
        return accounts.Auth()
    env = agent_env(passing, extra)
    folder = Path(env.get("CLAUDE_CONFIG_DIR") or Path(env.get("HOME", str(paths.HOME))) / ".claude")
    if token := env.get("CLAUDE_CODE_OAUTH_TOKEN"):
        return accounts.claude(token=token, source=str(folder))
    status = auth_status(env)
    account_file = folder / ".claude.json" if env.get("CLAUDE_CONFIG_DIR") else folder.parent / ".claude.json"
    account = accounts.mapping(accounts.read(account_file).get("oauthAccount"))
    credential = accounts.mapping(accounts.read(folder / ".credentials.json").get("claudeAiOauth"))
    return accounts.claude(status, account, credential.get("accessToken", ""), str(folder))


def run(*args, auth: accounts.Auth | None = None, **kw) -> Result:
    auth = auth or authentication(kw.get("passing"), kw.get("extra_env"), kw.get("remote"))
    result = _run(*args, auth=auth, **kw)
    result.auth_mode = auth.mode
    if auth.mode not in ("subscription", "api_key"):
        result.usage_limit = None
    return result


def _run(
    prompt: str,
    cwd: Path | str,
    *,
    model: str = "",
    effort: str = "",
    tools: list[str] | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    permission_mode: str = "dontAsk",
    json_schema: dict | None = None,
    resume: Session = NO_SESSION,
    system: str = "",
    max_budget_usd: float | None = None,
    timeout: float = 1800,
    persist: bool = True,
    add_dirs: list[Path] | None = None,
    mcp_config: str = "",
    remote: devices.Device | None = None,
    settings: dict | None = None,
    instructions: list[str] | None = None,
    extra_env: dict[str, str] | None = None,
    passing: list[str] | None = None,
    on_line: Callable[[str], None] = lambda line: None,
    auth: accounts.Auth | None = None,
    api_key: str = "",
    openrouter_config: Path | None = None,
    leaf: str = "",
    worker_jev: jev.WorkerPolicy | None = None,
    run_id: str = "",
    node: str = "",
    try_no: int = 1,
    step_id: int | None = None,
    ask_owner_remote: bool = False,
) -> Result:
    openrouter = openrouter_config is not None
    fresh_session = "" if resume.id or not persist else str(uuid.uuid4())
    if not remote and sys.platform == "linux" and add_dirs:
        try:
            add_dirs = [Path(root).resolve() for root in add_dirs]
        except (OSError, RuntimeError, ValueError):
            return Result(ok=False, session=resume, error="Claude could not resolve Linux additional workspace paths")
    cmd = command(cwd, model=model, effort=effort, tools=tools, allowed_tools=allowed_tools,
                  disallowed_tools=disallowed_tools, permission_mode=permission_mode, json_schema=json_schema,
                  resume=resume, fresh_session=fresh_session, system=system,
                  max_budget_usd=None if openrouter else max_budget_usd,
                  persist=persist, add_dirs=add_dirs, mcp_config=mcp_config, remote=remote, settings=settings,
                  instructions=instructions)
    if remote:
        extra = {k: v for k, v in (extra_env or {}).items() if k not in PARENT_SESSION_VARS}
        env = {**AGENT_SETS, **extra}
        cmd = ["env", "-u", "ANTHROPIC_API_KEY", *cmd]
    else:
        env = agent_env(passing, extra_env, api_key=api_key, openrouter_config=openrouter_config, model=model)
        if openrouter_config is not None:
            try:
                if openrouter_config.parent.is_symlink() or openrouter_config.is_symlink():
                    raise OSError("expected a private config folder without symlinks")
                openrouter_config.mkdir(parents=True, mode=0o700, exist_ok=True)
                login = openrouter_config / ".credentials.json"
                if login.is_symlink() or login.exists():
                    raise OSError("expected a private config folder without credentials")
            except OSError as e:
                return Result(ok=False, session=resume, error=f"OpenRouter Claude config: {e}")
    try:
        if remote:
            from . import owner_asks, remote_worker, worker_lease

            adopted = worker_lease.current()
            effective_run = run_id or (adopted.run_id if adopted else "") or os.environ.get("ARETE_RUN_ID", "")
            if remote_worker.can_place(effective_run):
                proc = remote_worker.run_placed(
                    remote,
                    cmd,
                    cwd,
                    env,
                    prompt,
                    timeout=timeout,
                    on_line=on_line,
                    run_id=effective_run,
                    node=node or "agent",
                    try_no=max(1, int(try_no or 1)),
                    step_id=step_id,
                    leaf=leaf or f"agent-{os.getpid()}-{uuid.uuid4().hex}",
                    merge_stderr=False,
                    settle_answer=True,
                    ask_owner=ask_owner_remote or bool(mcp_config and f'"{owner_asks.SERVER}"' in mcp_config),
                )
            else:
                proc = device_turns.run(remote, cmd, cwd, env, prompt, timeout=timeout, on_line=on_line,
                                        on_mark=lambda kind, n: on_line(json.dumps({"arete": kind, "offset": n}) + "\n"),
                                        leaf=leaf or f"agent-{os.getpid()}-{uuid.uuid4().hex}", settle_answer=True)
        else:
            profile = Path(env.get("CLAUDE_CONFIG_DIR") or Path(env.get("HOME") or paths.HOME) / ".claude")
            mounts = ExitStack()
            release_lock = Lock()

            def release_mount_lease() -> None:
                with release_lock:
                    mounts.close()

            def after_mounts(line: str) -> None:
                release_mount_lease()
                on_line(line)

            judge = None
            if sys.platform == "linux":
                token = jev.worker_key() if worker_jev or openrouter else ""
                token_bytes = token.encode("utf-8")
                if token and hmac.compare_digest((api_key or "").encode("utf-8"), token_bytes):
                    return Result(ok=False, session=resume,
                                  error="Confined Claude requires a provider credential separate from the JEV credential")
                if token:
                    env = {
                        name: value for name, value in env.items()
                        if not hmac.compare_digest(value.encode("utf-8"), token_bytes)
                    }
                if token and worker_jev:
                    try:
                        roots = (Path(cwd).resolve(), *(Path(root).resolve() for root in add_dirs or ()))
                        checkout_repo = worker_jev.cfg.repo_for_work_dir(roots[0])
                    except (OSError, RuntimeError, ValueError):
                        raise sandbox.ConfinementUnavailable("Claude could not resolve JEV workspace paths") from None
                    if worker_jev.cfg.jev_allowed([worker_jev.repo, checkout_repo]):
                        judge = jev.WorkerJudge(worker_jev, token, env.get("ARETE_RUN_ID", ""), roots)
            with sandbox.WorkerLease() as activation, tool_events.worker_hook_sink(env, judge) as temporary:
                try:
                    confined = sandbox.claude_confinement(
                        cmd, cwd, tuple(add_dirs or ()), profile=profile, mount_lease=mounts,
                        activation_lease=activation, run_id=env.get("ARETE_RUN_ID", ""), temporary=temporary,
                        managed_profile=openrouter_config is not None, session_checkout=SESSION_CHECKOUT.get())
                    try:
                        proc = child.stream(activation.command(confined), str(cwd), prompt, env, timeout, after_mounts)
                    except OSError as e:
                        if confined is cmd:
                            raise
                        raise sandbox.ConfinementUnavailable(
                            f"Claude could not start Linux secret confinement: {e.strerror or e}") from e
                finally:
                    release_mount_lease()
    except sandbox.ConfinementUnavailable as e:
        return Result(ok=False, session=resume, error=str(e))
    except device_turns.Lost as e:
        session = Session(fresh_session, 0.0, "claude") if e.started and fresh_session else resume
        result = parse(subprocess.CompletedProcess(cmd, 1, e.output, ""), session, model, json_schema)
        result.error = e.why
        return result
    except subprocess.TimeoutExpired as e:
        session = Session(fresh_session, 0.0, "claude") if fresh_session else resume
        out = e.output or ""
        err = e.stderr or ""
        result = parse(subprocess.CompletedProcess(cmd, 1, out.decode(errors="replace") if isinstance(out, bytes) else out,
                                                  err.decode(errors="replace") if isinstance(err, bytes) else err),
                       session, model, json_schema, openrouter=openrouter)
        result.error = f"timed out after {timeout}s"
        return result
    except FileNotFoundError as e:
        return Result(ok=False, session=resume, error=f"claude not found: {e}")
    fallback = Session(fresh_session, 0.0, "claude") if remote and proc.started and fresh_session else resume
    result = parse(proc, fallback, model, json_schema, openrouter=openrouter)
    if not result.ok and auth and auth.mode == "api_key" and not openrouter:
        limit = result.usage_limit
        model_limit = limit if limit and limit.kind in ("overloaded", "unreachable") else None
        result.usage_limit = credit_limit([result.error, failure_reason(result.raw), proc.stderr]) or model_limit
    return result


def parse(proc: subprocess.CompletedProcess, resume: Session, model: str, json_schema: dict | None, *,
          openrouter: bool = False) -> Result:
    out = proc.stdout.strip()
    stderr = proc.stderr or ""
    if openrouter:
        stderr = "".join(line for line in stderr.splitlines(keepends=True) if not line.startswith(UNRECOGNIZED_MODEL))
    if not (data := result_event(out)):
        error = util.tail(stderr or out or f"exit {proc.returncode}", 1500)
        limit = usage_limit({}, f"{stderr}\n{out}", model) or unreachable_limit(stderr, model)
        result = Result(ok=False, session=resume, error=error, usage_limit=limit)
        seen = {}
        for line in out.splitlines():
            if turn := streamed_turn(line, seen):
                for key in ("turns", "cost_usd", "tokens_in", "tokens_out", "cache_read", "cache_write"):
                    setattr(result, key, getattr(result, key) + turn.get(key, 0))
        return result

    structured = data.get("structured_output")
    if structured is None and json_schema:
        structured = json_from_text(data.get("result", ""))
    is_error = (bool(data.get("is_error") or data.get("api_error") or data.get("errors"))
                or data.get("subtype", "success") != "success")
    ok = not is_error and proc.returncode == 0
    reason = failure_reason(data) if not ok else ""
    limit = None
    if not ok:
        limit = usage_limit(data, f"{reason}\n{stderr}", model)
        if limit is None:
            failures = [stderr, data.get("api_error_status")]
            if is_error:
                failures.append(data.get("api_error"))
                if data.get("subtype", "success") in ("success", "error_during_execution"):
                    if data.get("stop_reason") != "refusal":
                        failures.append(data.get("result"))
                    failures.extend(data.get("errors") or [])
            limit = unreachable_limit(failures, model)
    session = resume
    if data.get("session_id"):
        spent = resume.spent_usd if openrouter else float(data.get("total_cost_usd") or 0)
        session = Session(data["session_id"], spent, "claude")
    return Result(
        ok=ok,
        text=data.get("result", "") or "",
        session=session,
        structured=structured,
        cost_usd=max(0.0, session.spent_usd - resume.spent_usd),
        turns=int(data.get("num_turns") or 0),
        error=(reason if is_error else "") or (stderr.strip()[:1500] if proc.returncode else ""),
        connection_failed=data.get("api_error") == "connection_failed",
        usage_limit=limit,
        raw=data,
        **claude_tokens(data.get("usage") or {}),
        api_seconds=round(float(data.get("duration_api_ms") or 0) / 1000, 2),
        first_context_tokens=first_context_tokens(out),
        model=next(iter(data.get("modelUsage") or {}), model),
        provider="anthropic",
    )


def result_event(out: str) -> dict:
    for line in reversed(out.splitlines()):
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict) and event.get("type") == "result":
            return event
    return {}


def first_context_tokens(stream: str) -> int:
    for line in stream.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict) and event.get("type") == "assistant" and not event.get("parent_tool_use_id"):
            return claude_tokens((event.get("message") or {}).get("usage") or {})["tokens_in"]
    return 0


def failure_reason(data: dict) -> str:
    if data.get("result"):
        return data["result"]
    subtype = "" if data.get("subtype", "success") == "success" else data["subtype"]
    return ": ".join(filter(None, [subtype, "; ".join(map(str, data.get("errors") or []))]))


def tool_set(tools: list[str] | None, rules: list[str]) -> list[str]:
    names = [rule.split("(", 1)[0] for rule in (rules if tools is None else tools)]
    built_in = [name for name in names if not name.startswith("mcp__")]
    if "Bash" in built_in:
        built_in.append("TaskStop")
    if any(rule.startswith("mcp__") for rule in rules):
        built_in.append("ToolSearch")
    return list(dict.fromkeys(built_in))


def usage_limit(data: dict | list | str, text: str, model: str = "") -> UsageLimit | None:
    text = text + "\n" + json.dumps(data, default=str)
    model_only = bool(re.search(r"\bmodel[_ ]requires[_ ]usage[_ ]credits\b|"
                                r"(?:^|\n)You've reached your Fable limit\. Switch to another model", text, re.IGNORECASE))
    if not model_only and "usage_limit_reached" not in text and not USAGE_LIMIT_TEXT.search(text):
        return overload_limit(text, model)
    legacy = LEGACY_LIMIT_RESET.search(text)
    resets = provider_reset(data) or provider_reset(text)
    if resets is None and legacy:
        resets = provider_reset({"reset": legacy[1]})
    soonest = util.now() + timedelta(seconds=LIMIT_SLACK_SECONDS)
    if resets:
        until = max(soonest, resets + timedelta(seconds=LIMIT_SLACK_SECONDS))
    else:
        until = util.now() + timedelta(seconds=LIMIT_RECHECK_SECONDS)
    kind = rate_limit_type(data) or rate_limit_type(text) or next((k for k in LIMIT_SCOPES if k in text), "")
    scope = LIMIT_SCOPES.get(kind, model_scope(model) if model_only and not kind else EVERY_MODEL)
    return UsageLimit(util.iso(until), scope, kind.replace("_", " "))


def local_roots(folders: list[Path | str]) -> list[str]:
    return list(dict.fromkeys(f"/{p}" for f in folders for p in (Path(f).absolute(), Path(f).resolve())))


def remote_root(folder: Path | str) -> str:
    text = str(folder).rstrip("/") or "/"
    if text.startswith("/"):
        return f"/{text}"
    if text == "~" or text.startswith("~/"):
        return text
    return "." if ssh.HOME_DIR.fullmatch(text.partition("/")[0]) else f"~/{text}"


def scoped_to(roots: list[str], rules: list[str]) -> list[str]:
    scoped = []
    for rule in rules:
        family = PATH_RULE_OF.get(rule)
        scoped += [f"{family}({root}/**)" for root in roots] if family else [rule]
    return list(dict.fromkeys(scoped))


def context_tokens(session_id: str) -> int:
    for f in paths.CLAUDE_PROJECTS_DIR.glob(f"*/{session_id}.jsonl"):
        for line in reversed(f.read_text(errors="replace").splitlines()):
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("type") != "assistant" or not (usage := (entry.get("message") or {}).get("usage")):
                continue
            if tokens := sum(int(usage.get(k) or 0) for k in ("input_tokens", "cache_read_input_tokens",
                                                               "cache_creation_input_tokens")):
                return tokens
    return 0
