import hashlib
import json
import os
import re
import subprocess
import sys
import tomllib
from functools import lru_cache
from pathlib import Path

from . import local_paths
from .local_paths import SCRATCH_ENV as SCRATCH_ENV
from .local_paths import SCRATCH_PREFIX as SCRATCH_PREFIX
from .local_paths import SCRATCH_SUFFIX as SCRATCH_SUFFIX
from .local_paths import confined as confined
from .local_paths import directory_fd as directory_fd
from .local_paths import inside_scratch as inside_scratch
from .local_paths import read_scratch_file as read_scratch_file
from .local_paths import scratch_root as scratch_root

HOME = Path.home()
ON_MAC = sys.platform == "darwin"
NOWHERE = Path("/var/empty/arete-isolated")
CREDENTIAL_NAME = re.compile(r"TOKEN|SECRET|PASSW|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIAL|^access$|^refresh$", re.IGNORECASE)
ISOLATED_LOGINS = "scratch config and state never use this machine's logins, keys or price lookups"


def read_confined(p: Path, limit: int | None = None) -> bytes:
    return local_paths.read_confined(p, limit, isolated=ISOLATED)


def drop_credentials() -> None:
    for name in [n for n in os.environ if CREDENTIAL_NAME.search(n)]:
        del os.environ[name]


CLIENT_DIR = Path(os.environ.get("XDG_STATE_HOME") or HOME / ".local/state") / "arete-client"
DEFAULT_TOKEN_CLIENT_DIR = HOME / ".local/state/arete/client"
GUARD_HOOK = sys.argv[1:2] in (["guard"], ["codex-guard"])
CONFIG_DIR, STATE_DIR, ISOLATED = local_paths.local_dirs(HOME, guard_hook=GUARD_HOOK)
if ISOLATED:
    drop_credentials()
SCRATCH_CONFIG = confined(CONFIG_DIR) is not None
SCRATCH_STATE = confined(STATE_DIR) is not None
TOKEN_CLIENT_DIR = (STATE_DIR if SCRATCH_STATE or STATE_DIR.parent.name == local_paths.VERIFY_SCRATCH_ROOT.name
                    else CLIENT_DIR.with_name("arete")) / "client"
LOG_DIR = local_paths.log_dir(HOME, STATE_DIR, ISOLATED)

CONFIG_FILE = CONFIG_DIR / "config.toml"
PI_KEYS_FILE = (CONFIG_DIR if SCRATCH_CONFIG or not ISOLATED else NOWHERE) / "pi.env"
EVENTS_FILE = STATE_DIR / "events.jsonl"
DB_FILE = STATE_DIR / "arete.db"


def backups_dir() -> Path:
    return DB_FILE.parent / "backups"


RUNS_DIR = STATE_DIR / "runs"
ENGINE_DIR = STATE_DIR / "engine"
WORKTREES_DIR = Path(os.environ.get("ARETE_WORKTREES_DIR", HOME / "Library" / "Developer" / "arete" / "worktrees"
                                    if ON_MAC and not ISOLATED else STATE_DIR / "worktrees"))
HEARTBEAT_FILE = STATE_DIR / "heartbeat.json"
SERVE_BEAT_FILE = STATE_DIR / local_paths.SERVE_BEAT_NAME
SERVER_FILE = STATE_DIR / "server.json"
WORKER_SERVER_FILE = STATE_DIR / "worker-server.json"
DASHBOARD_CONTEXT_FILE = STATE_DIR / "dashboard.json"
OLD_CHAT_FILE = STATE_DIR / "chat.json"
OPENROUTER_PRICES_FILE = STATE_DIR / "openrouter-prices.json"
DEVICES_FILE = STATE_DIR / "devices.json"
CODEX_CLEANUP_FILE = STATE_DIR / "codex-cleanup.json"
PRICE_SNAPSHOT_FILE = STATE_DIR / "price-snapshot.json"
API_ALIASES_FILE = STATE_DIR / "api-aliases.json"
SECRET_MOVE_FILE = STATE_DIR / "secret-move.json"
HOOK_SOURCE_FILE = STATE_DIR / "hook-source.json"
HOOK_INGEST_FILE = STATE_DIR / "hook-ingest.json"
HOOK_STREAMS_FILE = STATE_DIR / "hook-streams.json"
HOST_ID_FILE = STATE_DIR / "host-id"
DASHBOARD_PORT = 8796
WORKER_PORT = 8797
TLS_CERT_FILE = STATE_DIR / "dashboard.crt"
TLS_KEY_FILE = STATE_DIR / "dashboard.key"
PUSH_KEY_FILE = STATE_DIR / "webpush.key"
FINGERPRINT_KEY_FILE = STATE_DIR / "fingerprint.key"
LOCKS_DIR = STATE_DIR / "locks"
CHECK_LOCKS_DIR = Path("/tmp").resolve() / f"arete-check-slots-{os.getuid()}"  # noqa: S108
ZTE_AUTHORITY = CONFIG_DIR / "zte-authority"
ZTE_STOP = STATE_DIR / "zte-paused.json"
ZTE_REHEARSAL_INSTALL = STATE_DIR / "zte-managed"
ZTE_LIVE_INSTALL = HOME / "Library/Developer/arete/zte-managed"

STATE_JSON_FILES: tuple[str, ...] = (
    HEARTBEAT_FILE.name,
    SERVE_BEAT_FILE.name,
    SERVER_FILE.name,
    WORKER_SERVER_FILE.name,
    DASHBOARD_CONTEXT_FILE.name,
    OLD_CHAT_FILE.name,
    OPENROUTER_PRICES_FILE.name,
    DEVICES_FILE.name,
    CODEX_CLEANUP_FILE.name,
    PRICE_SNAPSHOT_FILE.name,
    API_ALIASES_FILE.name,
    SECRET_MOVE_FILE.name,
    HOOK_SOURCE_FILE.name,
    HOOK_INGEST_FILE.name,
    HOOK_STREAMS_FILE.name,
    ZTE_STOP.name,
)
LEGACY_STATE_JSON_FILES: tuple[str, ...] = (
    "loops.json",
    "skipped.json",
    "pr_seen.json",
    "triage.json",
)


def state_path(default: Path) -> Path:
    return STATE_DIR / default.name


def proxy_file(port: int) -> Path:
    return STATE_DIR / f"dashboard-proxy-{port}.json"


def legacy_state_file(name: str) -> Path:
    return STATE_DIR / name

PACKAGE_DIR = Path(__file__).resolve().parent
PROMPTS_DIR = PACKAGE_DIR / "prompts"
SCHEMAS_DIR = PACKAGE_DIR / "schemas"
DEFAULTS_DIR = PACKAGE_DIR / "defaults"
CONFIG_SCHEMAS_DIR = PACKAGE_DIR / "config_schemas"
ENGINE_ADWS_DIR = PACKAGE_DIR / "adws"
ENGINE_ROUTES_DIR = PACKAGE_DIR / "routes"
CLAUDE_PROJECTS_DIR = HOME / ".claude" / "projects"
CLAUDE_SETTINGS = HOME / ".claude" / "settings.json"


PER_CALL_HOOKS = ("hook", "guard", "codex-guard", "background")


def cli_command(*args: str, flags: tuple[str, ...] = (), engine_root: Path | None = None) -> list[str]:
    pinned_env = os.environ.get("ARETE_ENGINE_COPY", "").strip()
    root = engine_root if engine_root is not None else (Path(pinned_env) if pinned_env else PACKAGE_DIR.parent)
    using_copy = (
        engine_root is not None
        or bool(pinned_env)
        or (PACKAGE_DIR.parent / ".engine_sha").is_file()
    )
    extra_flags = (*flags, "-B") if using_copy and "-B" not in flags else flags
    pinned = "" if args and args[0] in (*PER_CALL_HOOKS, "status", "serve") else "from arete import codebase; codebase.load(); "
    entrypoint = (f"import sys; sys.path.insert(0, {str(root)!r}); {pinned}"
                  "from arete.cli import main; raise SystemExit(main())")
    return [sys.executable, "-I", *extra_flags, "-c", entrypoint, *args]


def expand(p: str | Path) -> Path:
    return Path(os.path.expandvars(os.path.expanduser(str(p))))


@lru_cache(maxsize=16)
def parse_toml_bytes(raw: bytes) -> dict:
    return tomllib.loads(raw.decode())


def dashboard_ports() -> frozenset[int]:
    found = {DASHBOARD_PORT}
    try:
        data = parse_toml_bytes(read_confined(CONFIG_FILE))
        found.add(int(data.get("dashboard", {}).get("port", DASHBOARD_PORT)))
    except (OSError, ValueError, TypeError):
        pass
    try:
        record = json.loads(SERVER_FILE.read_text())
    except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
        record = None
    if isinstance(record, dict) and isinstance(record.get("port"), int):
        found.add(record["port"])
    return frozenset(found)


def state_and_config() -> dict:
    return {"state": str(STATE_DIR.resolve()), "config": str(CONFIG_FILE.resolve())}


def short_path(p: str | Path) -> str:
    s, home = str(p), str(HOME)
    if s == home:
        return "~"
    below_home = home.rstrip(os.sep) + os.sep
    return "~/" + s[len(below_home):] if s.startswith(below_home) else s


def state_relative(p: str | Path) -> str:
    """Return a POSIX path relative to STATE_DIR when inside STATE_DIR, else str(p)."""
    raw = str(p)
    if not raw:
        return ""
    candidate = Path(raw)
    if not raw.startswith("~") and not candidate.is_absolute():
        return candidate.as_posix()
    expanded = expand(raw).resolve(strict=False)
    root = STATE_DIR.resolve(strict=False)
    if expanded.is_relative_to(root):
        return expanded.relative_to(root).as_posix()
    return raw


def scratch_dir(run_id: str) -> Path:
    return RUNS_DIR / run_id / "scratch"


def record_dir(run_id: str) -> Path:
    return RUNS_DIR / run_id / "record"


def draft_dir(run_id: str) -> Path:
    return RUNS_DIR / run_id / "draft"


_IO_PLATFORM_UUID = re.compile(r'"IOPlatformUUID"\s*=\s*"([^"]+)"')


@lru_cache(maxsize=1)
def _machine_id() -> str:
    if ON_MAC:
        try:
            res = subprocess.run(
                ["/usr/sbin/ioreg", "-rd1", "-c", "IOPlatformExpertDevice"],
                check=False,
                capture_output=True,
                text=True,
                timeout=5,
                env={"PATH": "/usr/sbin:/usr/bin:/bin"},
            )
            if res.returncode == 0 and (match := _IO_PLATFORM_UUID.search(res.stdout)):
                return match.group(1).strip()
        except (OSError, subprocess.SubprocessError):
            pass
    for candidate in (Path("/etc/machine-id"), Path("/var/lib/dbus/machine-id")):
        try:
            text = candidate.read_text(encoding="utf-8").strip()
            if text:
                return text
        except OSError:
            continue
    return ""


@lru_cache(maxsize=64)
def _host_id_for(resolved_state: str) -> str:
    payload = f"{_machine_id()}\n{resolved_state}".encode()
    return hashlib.sha256(payload).hexdigest()[:16]


def host_id() -> str:
    """Return a 16-hex host identifier derived from the machine id and resolved STATE_DIR."""
    return _host_id_for(str(STATE_DIR.resolve()))


def ensure_dirs() -> None:
    for d in (STATE_DIR, RUNS_DIR, WORKTREES_DIR, LOCKS_DIR, LOG_DIR):
        if ISOLATED:
            root = scratch_root(STATE_DIR)
            if root is None:
                raise PermissionError("isolated state directory unavailable")
            with directory_fd(root) as parent, directory_fd(d.absolute().relative_to(root), parent, create=True):
                pass
        else:
            d.mkdir(parents=True, exist_ok=True)
