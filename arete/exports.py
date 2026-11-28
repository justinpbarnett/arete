"""Scrubbed instance export jobs and offline new-host bundle import."""
from __future__ import annotations

import concurrent.futures
import gzip
import hashlib
import io
import json
import os
import secrets as py_secrets
import shutil
import socket
import sqlite3
import subprocess
import tarfile
import tempfile
import threading
from contextlib import suppress
from pathlib import Path
from urllib.parse import urlsplit

from . import backup, codebase, config, configrepo, contract, environment, paths, principals, secretstore, util
from .store import blobs as blob_store
from .store import db as foundation
from .store import exports as exports_store

BUNDLE_FORMAT = 1
PART_NAMES = ("arete.db", "runs.tar", "sessions.tar", "blobs.tar", "config.bundle")
REQUIRED_MANIFEST_KEYS = frozenset({
    "format", "instance_id", "instance_tag", "engine_sha", "schema_version",
    "parts", "counts", "principals", "secrets", "moved_to",
})
SCAN_CHUNK_BYTES = 256 * 1024

_POOL_LOCK = threading.Lock()
_POOL: concurrent.futures.ThreadPoolExecutor | None = None


class ImportRefused(RuntimeError):
    pass


def _pool() -> concurrent.futures.ThreadPoolExecutor:
    global _POOL
    with _POOL_LOCK:
        if _POOL is None:
            _POOL = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="export")
        return _POOL


def _origin_key(url: str) -> tuple[str, str, int] | None:
    if not isinstance(url, str):
        return None
    cleaned = url.strip()
    if not cleaned or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in cleaned):
        return None
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https") or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port == 0:
        return None
    effective_port = port if port is not None else (443 if scheme == "https" else 80)
    return scheme, parsed.hostname.lower().rstrip("."), effective_port


def _own_origins(handler=None) -> set[tuple[str, str, int]]:
    origins: set[tuple[str, str, int]] = set()
    if handler is not None:
        if origin := getattr(handler, "origin", None):
            origins.add((str(origin[0]).lower(), str(origin[1]).lower().rstrip("."), int(origin[2])))
        server = getattr(handler, "server", None)
        node = getattr(server, "node", None) if server is not None else None
        port = getattr(server, "server_port", None) if server is not None else None
        scheme = "https" if getattr(server, "tls", None) is not None else "http"
        if node is not None and isinstance(port, int):
            for name in getattr(node, "names", ()):
                if isinstance(name, str) and name:
                    origins.add((scheme, name.lower().rstrip("."), port))
    record = util.read_json(paths.SERVER_FILE, None)
    if isinstance(record, dict) and isinstance(record.get("port"), int):
        rec_scheme = str(record.get("scheme") or "http").lower()
        rec_port = int(record["port"])
        for host in (*(record.get("addresses") or []), record.get("host") or ""):
            if isinstance(host, str) and host:
                origins.add((rec_scheme, host.lower().rstrip("."), rec_port))
    return origins


def validate_create(values: dict, *, handler=None) -> tuple[str, str | None, str | None]:
    raw_label = values.get("label")
    label = "" if raw_label is None else str(raw_label).strip()
    if len(label) > 200:
        raise contract.Problem("validation", "Export label may be at most 200 characters.")

    raw_since = values.get("runs_since")
    runs_since: str | None = None
    if raw_since is not None:
        if not isinstance(raw_since, str) or not raw_since.strip():
            raise contract.Problem("validation", "runs_since must be an ISO-8601 timestamp.")
        try:
            util.parse_iso(raw_since.strip())
        except ValueError:
            raise contract.Problem("validation", "runs_since must be a valid ISO-8601 timestamp.") from None
        runs_since = raw_since.strip()

    raw_moved = values.get("moved_to")
    moved_to: str | None = None
    if raw_moved is not None:
        if not isinstance(raw_moved, str) or not raw_moved.strip():
            raise contract.Problem("validation", "moved_to must be an http or https URL.")
        moved_to = raw_moved.strip()
        key = _origin_key(moved_to)
        if key is None:
            raise contract.Problem("validation", "moved_to must be a valid http or https URL.")
        if key in _own_origins(handler):
            raise contract.Problem("validation", "moved_to must not name this serve's own URL.")

    if runs_since is not None and moved_to is not None:
        raise contract.Problem("validation", "runs_since cannot be combined with moved_to.")

    return label, runs_since, moved_to


def create_and_start(values: dict, *, actor: str, handler=None) -> dict:
    label, runs_since, moved_to = validate_create(values, handler=handler)
    if moved := foundation.read_moved_to():
        raise contract.Problem("invalid_state", f"Cannot export: instance already moved to {moved}")
    try:
        with foundation.tx() as c:
            if not exports_store.available(c):
                raise contract.Problem("invalid_state", "Export table is not migrated yet.")
            blockers = exports_store.preflight_blockers(c)
            if blockers:
                raise contract.Problem(
                    "invalid_state",
                    "Cannot export: " + "; ".join(blockers),
                    blockers=blockers,
                )
            row = exports_store.create_row(
                c,
                label=label,
                runs_since=runs_since,
                moved_to=moved_to,
                created_by=actor,
            )
            num = int(row["id"])
            foundation.after_commit(lambda n=num: submit_export(n))
            return exports_store.public(row)
    except foundation.Moved as err:
        raise contract.Problem("invalid_state", f"Cannot export: instance already moved to {err.url}") from None


def submit_export(export_num: int) -> concurrent.futures.Future:
    return _pool().submit(run_export, export_num)


def _sha256_and_size(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while chunk := f.read(SCAN_CHUNK_BYTES):
            h.update(chunk)
            total += len(chunk)
    return h.hexdigest(), total


def _stream_contains(stream: io.BufferedIOBase | io.RawIOBase, needle: bytes) -> bool:
    if not needle:
        return False
    overlap = len(needle) - 1
    tail = b""
    while chunk := stream.read(SCAN_CHUNK_BYTES):
        buf = tail + chunk
        if needle in buf:
            return True
        tail = buf[-overlap:] if overlap else b""
    return False


def _part_contains_needle(path: Path, needle: bytes, *, inspect_tar: bool = False) -> bool:
    with path.open("rb") as f:
        if _stream_contains(f, needle):
            return True
    if not inspect_tar:
        return False
    try:
        with tarfile.open(path, "r") as tf:
            for member in tf.getmembers():
                if not member.isfile() or not member.name.endswith(".gz"):
                    continue
                extracted = tf.extractfile(member)
                if extracted is None:
                    continue
                with suppress(OSError, EOFError, ValueError), gzip.GzipFile(fileobj=extracted) as gz:
                    if _stream_contains(gz, needle):
                        return True
    except tarfile.TarError:
        pass
    return False


def _add_directory_to_tar(
    tar_path: Path,
    source_dir: Path,
    *,
    skip_top_dirs: set[str] | None = None,
    skip_file_predicate=None,
) -> int:
    """Pack regular files and directories from source_dir into tar_path. Returns top-level dir count."""
    skip_top = skip_top_dirs or set()
    top_dirs = 0
    with tarfile.open(tar_path, "w") as tf:
        if not source_dir.is_dir():
            return 0
        for entry in sorted(source_dir.iterdir(), key=lambda p: p.name):
            if entry.is_symlink() or entry.name in skip_top:
                continue
            if entry.is_dir():
                top_dirs += 1
                _add_tree(tf, entry, entry.name, skip_file_predicate=skip_file_predicate)
            elif entry.is_file():
                if skip_file_predicate and skip_file_predicate(entry):
                    continue
                _add_file(tf, entry, entry.name)
    return top_dirs


def _add_file(tf: tarfile.TarFile, path: Path, arcname: str) -> None:
    st = path.lstat()
    info = tarfile.TarInfo(name=arcname)
    info.size = st.st_size
    info.mtime = int(st.st_mtime)
    info.mode = st.st_mode & 0o777
    info.type = tarfile.REGTYPE
    with path.open("rb") as f:
        tf.addfile(info, f)


def _add_tree(tf: tarfile.TarFile, folder: Path, prefix: str, *, skip_file_predicate=None) -> None:
    st = folder.lstat()
    dir_info = tarfile.TarInfo(name=prefix)
    dir_info.type = tarfile.DIRTYPE
    dir_info.mtime = int(st.st_mtime)
    dir_info.mode = (st.st_mode & 0o777) or 0o755
    tf.addfile(dir_info)
    for child in sorted(folder.iterdir(), key=lambda p: p.name):
        if child.is_symlink():
            continue
        rel = f"{prefix}/{child.name}"
        if child.is_dir():
            _add_tree(tf, child, rel, skip_file_predicate=skip_file_predicate)
        elif child.is_file():
            if skip_file_predicate and skip_file_predicate(child):
                continue
            _add_file(tf, child, rel)


def _user_table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    names = [
        str(r[0])
        for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
    ]
    return {
        name: int(conn.execute(f"SELECT COUNT(*) FROM {foundation.quoted(name)}").fetchone()[0])  # noqa: S608
        for name in names
    }


def _scrub_snapshot(
    staged_db: Path,
    *,
    runs_since: str | None,
) -> dict:
    """Scrub secrets/tokens/host-bound rows from staged_db and return manifest inputs."""
    conn = foundation.connect_db(staged_db)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA secure_delete = ON")
        tables = {
            str(r[0])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        now = util.iso()
        conn.execute("BEGIN IMMEDIATE")
        try:
            if "tokens" in tables:
                conn.execute(
                    "UPDATE tokens SET "
                    "hash = 'exported:' || id, "
                    "revoked_at = COALESCE(revoked_at, ?), "
                    "revoke_reason = CASE WHEN revoked_at IS NULL THEN 'export' ELSE revoke_reason END",
                    (now,),
                )
            if "leases" in tables:
                lease_info = {r[1]: r for r in conn.execute("PRAGMA table_info(leases)")}
                if "token_hash" in lease_info:
                    clear_val = "" if lease_info["token_hash"][3] else None
                    conn.execute("UPDATE leases SET token_hash = ?", (clear_val,))
            for table in ("lease_tokens", "idempotency", "pending_commands", "push_subscriptions"):
                if table in tables:
                    conn.execute(f"DELETE FROM {foundation.quoted(table)}")  # noqa: S608
            active_humans = 0
            if "principals" in tables:
                active_humans = int(conn.execute(
                    "SELECT COUNT(*) FROM principals WHERE kind = 'human' AND status = 'active'"
                ).fetchone()[0])
            drop_chats = active_humans > 1
            if drop_chats:
                if "steps" in tables:
                    step_cols = {r[1] for r in conn.execute("PRAGMA table_info(steps)")}
                    if "chat_id" in step_cols:
                        conn.execute("UPDATE steps SET chat_id = NULL WHERE chat_id IS NOT NULL")
                for chat_table in ("chat_sessions", "chat_messages", "chats"):
                    if chat_table in tables:
                        conn.execute(f"DELETE FROM {foundation.quoted(chat_table)}")  # noqa: S608
            conn.execute("COMMIT")
        except BaseException:
            with suppress(BaseException):
                conn.execute("ROLLBACK")
            raise
        conn.execute("VACUUM")

        meta = foundation.metadata(conn)
        schema_version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        counts = _user_table_counts(conn)
        principals_list = [
            {"id": str(r["id"]), "kind": str(r["kind"]), "role": r["role"]}
            for r in conn.execute("SELECT id, kind, role FROM principals ORDER BY id")
        ] if "principals" in tables else []
        secrets_list = [
            {"name": str(r["name"]), "scope": str(r["scope"]), "fingerprint": r["fingerprint"]}
            for r in conn.execute("SELECT name, scope, fingerprint FROM secrets ORDER BY scope, name")
        ] if "secrets" in tables else []
        excluded_runs: set[str] = set()
        if runs_since and "runs" in tables:
            excluded_runs = {
                str(r[0])
                for r in conn.execute("SELECT id FROM runs WHERE started < ?", (runs_since,))
            }
        chat_run_ids: set[str] = set()
        if drop_chats:
            chat_run_ids.add("chat")
            if "runs" in tables:
                chat_run_ids.update(
                    str(r[0])
                    for r in conn.execute("SELECT id FROM runs WHERE kind = 'chat'")
                )
        export_blobs = exports_store.export_blob_shas(conn)
        return {
            "instance_id": str(meta.get("instance_id") or ""),
            "instance_tag": str(meta.get("instance_tag") or ""),
            "schema_version": schema_version,
            "counts": counts,
            "principals": principals_list,
            "secrets": secrets_list,
            "drop_chats": drop_chats,
            "excluded_runs": excluded_runs,
            "chat_run_ids": chat_run_ids,
            "export_blobs": export_blobs,
        }
    finally:
        conn.close()


def _create_config_bundle(target: Path) -> None:
    root = paths.CONFIG_DIR.resolve()
    if not configrepo.is_repo(root):
        with foundation.export_write_scope():
            configrepo.ensure_repo()
    backup._check_config_history(root)
    env = environment.build(())
    res = subprocess.run(
        ["git", "bundle", "create", str(target), "--all"],
        check=False,
        cwd=root,
        capture_output=True,
        timeout=300,
        env=env,
    )
    if res.returncode != 0 or not target.is_file() or target.stat().st_size == 0:
        raise RuntimeError(
            f"git bundle create failed ({res.returncode}): "
            f"{util.first_line(res.stderr.decode(errors='replace'), 200)}"
        )
    verified = subprocess.run(
        ["git", "bundle", "verify", str(target)],
        check=False,
        cwd=root,
        capture_output=True,
        timeout=300,
        env=env,
    )
    if verified.returncode != 0:
        raise RuntimeError(
            f"git bundle verify failed ({verified.returncode}): "
            f"{util.first_line(verified.stderr.decode(errors='replace'), 200)}"
        )


def run_export(export_num: int) -> dict | None:
    """Execute one queued export job in the background export pool."""
    with principals.acting("hand"):
        with foundation.export_write_scope(), foundation.tx() as c:
            row = exports_store.mark_running(c, export_num)
        if row is None:
            return None

        runs_since = row.get("runs_since")
        moved_to = row.get("moved_to")
        exports_root = paths.STATE_DIR / "exports"
        exports_root.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=f"EX-{export_num}-", dir=exports_root))
        try:
            staged_db = staging / "arete.db"
            taken = backup.snapshot("export", target=staged_db)
            if taken is None or not taken.is_file():
                raise RuntimeError("backup.snapshot produced no database copy")
            if taken != staged_db:
                shutil.copyfile(taken, staged_db)

            info = _scrub_snapshot(staged_db, runs_since=runs_since)
            instance_tag = info["instance_tag"]

            skip_runs = set(info["excluded_runs"]) | set(info["chat_run_ids"])
            runs_tar = staging / "runs.tar"
            run_folders = _add_directory_to_tar(runs_tar, paths.RUNS_DIR, skip_top_dirs=skip_runs)

            sessions_tar = staging / "sessions.tar"
            _add_directory_to_tar(sessions_tar, paths.STATE_DIR / "sessions")

            export_blobs = set(info["export_blobs"])

            def _skip_export_blob(file_path: Path) -> bool:
                name = file_path.name
                if name.endswith(".gz"):
                    return name[:-3] in export_blobs
                return False

            blobs_tar = staging / "blobs.tar"
            _add_directory_to_tar(blobs_tar, blob_store.blobs_dir(), skip_file_predicate=_skip_export_blob)

            config_bundle = staging / "config.bundle"
            _create_config_bundle(config_bundle)

            parts_map = {
                "arete.db": staged_db,
                "runs.tar": runs_tar,
                "sessions.tar": sessions_tar,
                "blobs.tar": blobs_tar,
                "config.bundle": config_bundle,
            }

            needle = f"ar_{instance_tag}_".encode("ascii") if instance_tag else b""
            part_entries: list[dict[str, str | int]] = []
            for part_name in PART_NAMES:
                part_path = parts_map[part_name]
                if needle and _part_contains_needle(part_path, needle, inspect_tar=part_name.endswith(".tar")):
                    raise RuntimeError(f"part {part_name} holds a token prefix ({needle.decode('ascii')})")
                digest, size = _sha256_and_size(part_path)
                part_entries.append({"name": part_name, "sha256": digest, "bytes": size})

            manifest = {
                "format": BUNDLE_FORMAT,
                "instance_id": info["instance_id"],
                "instance_tag": instance_tag,
                "engine_sha": codebase.STAMP or codebase.load(),
                "schema_version": info["schema_version"],
                "parts": part_entries,
                "counts": {**info["counts"], "run_folders": run_folders},
                "principals": info["principals"],
                "secrets": info["secrets"],
                "moved_to": moved_to,
            }
            manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8") + b"\n"
            if needle and needle in manifest_bytes:
                raise RuntimeError(f"part manifest.json holds a token prefix ({needle.decode('ascii')})")
            manifest_path = staging / "manifest.json"
            manifest_path.write_bytes(manifest_bytes)

            bundle_path = staging / "bundle.tar"
            with tarfile.open(bundle_path, "w") as tf:
                _add_file(tf, manifest_path, "manifest.json")
                for part_name in PART_NAMES:
                    _add_file(tf, parts_map[part_name], part_name)

            bundle_bytes = bundle_path.read_bytes()
            with blob_store.lock():
                blob_sha, _ = blob_store.write_file(bundle_bytes)
                with foundation.export_write_scope(), foundation.tx() as c:
                    blob_store.record_row(c, blob_sha, "export", len(bundle_bytes))
                    done = exports_store.mark_done(
                        c,
                        export_num,
                        blob=blob_sha,
                        size=len(bundle_bytes),
                        manifest=manifest,
                        moved_to=moved_to,
                    )
            return exports_store.public(done)
        except BaseException as exc:
            error_text = util.first_line(str(exc) or type(exc).__name__, 500)
            with suppress(BaseException), foundation.export_write_scope(), foundation.tx() as c:
                exports_store.mark_failed(c, export_num, error_text)
            return None
        finally:
            shutil.rmtree(staging, ignore_errors=True)


def _validate_tar_member(member: tarfile.TarInfo, dest: Path) -> Path:
    raw_name = member.name
    if not raw_name or raw_name.startswith(("/", "\\", "~")) or "\x00" in raw_name:
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    if member.issym() or member.islnk() or member.isfifo() or member.isdev():
        raise ImportRefused(f"unsupported archive member type for {raw_name!r}")
    if not (member.isfile() or member.isdir()):
        raise ImportRefused(f"unsupported archive member type for {raw_name!r}")
    rel = Path(raw_name)
    if rel.is_absolute() or any(part in ("", ".", "..") for part in rel.parts):
        raise ImportRefused(f"unsafe archive member path: {raw_name!r}")
    root = dest.resolve()
    target = (root / rel).resolve(strict=False)
    if target != root and not target.is_relative_to(root):
        raise ImportRefused(f"archive member escapes destination: {raw_name!r}")
    return target


def _validate_tar_archive(tar_path: Path, *, count_top_dirs: bool = False) -> int:
    top_dirs: set[str] = set()
    try:
        with tempfile.TemporaryDirectory(prefix="arete-tarcheck-") as dummy, tarfile.open(tar_path, "r") as tf:
            dummy_root = Path(dummy)
            for member in tf.getmembers():
                _validate_tar_member(member, dummy_root)
                if count_top_dirs:
                    parts = Path(member.name).parts
                    if parts and (member.isdir() or len(parts) > 1):
                        top_dirs.add(parts[0])
    except tarfile.TarError as err:
        raise ImportRefused(f"invalid archive {tar_path.name}: {err}") from None
    return len(top_dirs)


def _safe_extract_tar(tar_path: Path, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(tar_path, "r") as tf:
            for member in tf.getmembers():
                target = _validate_tar_member(member, dest)
                if member.isdir():
                    target.mkdir(parents=True, exist_ok=True)
                elif member.isfile():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    src = tf.extractfile(member)
                    if src is None:
                        raise ImportRefused(f"cannot read archive member {member.name!r}")
                    with src, target.open("wb") as out:
                        shutil.copyfileobj(src, out, length=SCAN_CHUNK_BYTES)
                    mode = (member.mode & 0o777) or 0o600
                    with suppress(OSError):
                        os.chmod(target, mode)
    except tarfile.TarError as err:
        raise ImportRefused(f"invalid archive {tar_path.name}: {err}") from None


def _rewrite_tag_prefix(reference: str, old_tag: str, new_tag: str) -> str:
    old_marker = f":arete/{old_tag}/"
    new_marker = f":arete/{new_tag}/"
    if old_marker in reference:
        return reference.replace(old_marker, new_marker, 1)
    return reference


def _clone_config_bundle(bundle_file: Path, config_dir: Path) -> None:
    env = environment.build(())
    config_dir.parent.mkdir(parents=True, exist_ok=True)
    res = subprocess.run(
        ["git", "clone", "-q", str(bundle_file), str(config_dir)],
        check=False,
        capture_output=True,
        timeout=300,
        env=env,
    )
    if res.returncode != 0:
        raise ImportRefused(
            f"git clone of config.bundle failed ({res.returncode}): "
            f"{util.first_line(res.stderr.decode(errors='replace'), 200)}"
        )
    root = config_dir.resolve()
    subprocess.run(["git", "remote", "remove", "origin"], cwd=root, check=False, capture_output=True, timeout=30, env=env)
    # Ensure expected branch is checked out and repo matches #291 layout.
    branch_check = subprocess.run(
        ["git", "show-ref", "--verify", "--quiet", f"refs/heads/{configrepo.BRANCH}"],
        cwd=root,
        check=False,
        capture_output=True,
        timeout=30,
        env=env,
    )
    if branch_check.returncode == 0:
        subprocess.run(
            ["git", "checkout", "-q", configrepo.BRANCH],
            cwd=root,
            check=False,
            capture_output=True,
            timeout=30,
            env=env,
        )
    for key, val in (
        ("core.fsync", "committed,reference,index"),
        ("core.fsyncMethod", "fsync"),
        ("commit.gpgsign", "false"),
    ):
        subprocess.run(["git", "config", key, val], cwd=root, check=True, capture_output=True, timeout=30, env=env)
    backup._check_config_history(root)
    configrepo._install_hook(root)


def _check_manifest_counts(actual_counts: dict[str, int], manifest_counts: dict[str, int], *, deltas: dict[str, int] | None = None) -> None:
    adj = deltas or {}
    for table, expected in manifest_counts.items():
        if table == "run_folders":
            continue
        wanted = int(expected) + int(adj.get(table, 0))
        got = actual_counts.get(table)
        if got is None or got != wanted:
            raise ImportRefused(f"table {table} row count mismatch (expected {wanted}, got {got})")


def _cleanup_written(
    state_dir: Path,
    config_dir: Path,
    *,
    state_existed: bool,
    config_existed: bool,
    pre_state: set[str],
    pre_config: set[str],
) -> None:
    for folder, existed, prior in ((state_dir, state_existed, pre_state), (config_dir, config_existed, pre_config)):
        if not folder.exists():
            continue
        if not existed:
            shutil.rmtree(folder, ignore_errors=True)
            continue
        for entry in list(folder.iterdir()):
            if entry.name in prior:
                continue
            if entry.is_dir() and not entry.is_symlink():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                with suppress(OSError):
                    entry.unlink()


def import_bundle(bundle_path: Path, *, mode: str) -> dict:
    """Import an exported bundle into an empty STATE_DIR and CONFIG_DIR (never through serve)."""
    if mode not in ("move", "copy"):
        raise ImportRefused(f"import mode must be 'move' or 'copy', not {mode!r}")

    serve_lock = paths.LOCKS_DIR / "serve.lock"
    if serve_lock.exists() and util.lock_is_held("serve"):
        raise ImportRefused("arete serve holds serve.lock; stop serve before importing")
    if paths.DB_FILE.exists():
        raise ImportRefused(f"{paths.DB_FILE} already exists; import requires an empty state directory")
    if paths.CONFIG_DIR.exists() and any(paths.CONFIG_DIR.iterdir()):
        raise ImportRefused(f"{paths.CONFIG_DIR} is not empty; import requires an empty config directory")
    if not bundle_path.is_file():
        raise ImportRefused(f"bundle {bundle_path} does not exist or is not a regular file")

    with tempfile.TemporaryDirectory(prefix="arete-import-") as tmp_root:
        staging = Path(tmp_root) / "bundle"
        _safe_extract_tar(bundle_path, staging)

        manifest_file = staging / "manifest.json"
        if not manifest_file.is_file():
            raise ImportRefused("bundle is missing manifest.json")
        try:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        except (OSError, ValueError) as err:
            raise ImportRefused(f"manifest.json is unreadable: {err}") from None
        if not isinstance(manifest, dict):
            raise ImportRefused("manifest.json is not a JSON object")
        missing_keys = REQUIRED_MANIFEST_KEYS - set(manifest)
        if missing_keys:
            raise ImportRefused(f"manifest.json is missing fields: {', '.join(sorted(missing_keys))}")
        if manifest.get("format") != BUNDLE_FORMAT:
            raise ImportRefused(f"unsupported bundle format {manifest.get('format')!r}; expected {BUNDLE_FORMAT}")

        schema_version = manifest.get("schema_version")
        if not isinstance(schema_version, int) or isinstance(schema_version, bool):
            raise ImportRefused(f"invalid manifest schema_version {schema_version!r}")
        if schema_version > foundation.LATEST:
            raise ImportRefused(
                f"bundle schema_version {schema_version} is newer than this engine's latest migration {foundation.LATEST}"
            )
        if mode == "move" and not manifest.get("moved_to"):
            raise ImportRefused("bundle has no moved_to in manifest; refusing --move to avoid splitting the instance")

        parts = manifest.get("parts")
        if not isinstance(parts, list) or not parts:
            raise ImportRefused("manifest.json has no parts list")
        seen_parts: set[str] = set()
        for entry in parts:
            if not isinstance(entry, dict) or not {"name", "sha256", "bytes"} <= set(entry):
                raise ImportRefused(f"invalid part entry in manifest: {entry!r}")
            part_name = str(entry["name"])
            if part_name not in PART_NAMES or part_name in seen_parts:
                raise ImportRefused(f"unexpected or duplicate part {part_name!r} in manifest")
            seen_parts.add(part_name)
            part_file = staging / part_name
            if not part_file.is_file():
                raise ImportRefused(f"bundle is missing part {part_name}")
            actual_sha, actual_bytes = _sha256_and_size(part_file)
            if actual_bytes != entry["bytes"] or actual_sha != entry["sha256"]:
                raise ImportRefused(
                    f"part {part_name} failed integrity check "
                    f"(expected {entry['bytes']} bytes / {entry['sha256']}, got {actual_bytes} bytes / {actual_sha})"
                )
        missing_parts = set(PART_NAMES) - seen_parts
        if missing_parts:
            raise ImportRefused(f"manifest is missing parts: {', '.join(sorted(missing_parts))}")

        manifest_counts = manifest.get("counts")
        if not isinstance(manifest_counts, dict):
            raise ImportRefused("manifest.json counts is not an object")

        staged_db = staging / "arete.db"
        check = backup.inspect(staged_db)
        if check["quick_check"] != "ok":
            raise ImportRefused(f"bundle arete.db failed quick_check: {check['quick_check']}")

        run_folders_in_tar = _validate_tar_archive(staging / "runs.tar", count_top_dirs=True)
        _validate_tar_archive(staging / "sessions.tar")
        _validate_tar_archive(staging / "blobs.tar")

        if "run_folders" in manifest_counts and int(manifest_counts["run_folders"]) != run_folders_in_tar:
            raise ImportRefused(
                f"run_folders count mismatch (expected {manifest_counts['run_folders']}, got {run_folders_in_tar})"
            )

        check_conn = foundation.connect_db(staged_db, readonly=True)
        try:
            staged_counts = _user_table_counts(check_conn)
        finally:
            check_conn.close()
        _check_manifest_counts(staged_counts, manifest_counts)

        state_existed = paths.STATE_DIR.exists()
        config_existed = paths.CONFIG_DIR.exists()
        pre_state = {p.name for p in paths.STATE_DIR.iterdir()} if state_existed else set()
        pre_config = {p.name for p in paths.CONFIG_DIR.iterdir()} if config_existed else set()

        try:
            paths.STATE_DIR.mkdir(parents=True, exist_ok=True)
            with util.lock("serve") as mine:
                if not mine:
                    raise ImportRefused("arete serve holds serve.lock; stop serve before importing")

                util.write_durably(paths.DB_FILE, staged_db.read_bytes(), 0o600)
                _safe_extract_tar(staging / "runs.tar", paths.RUNS_DIR)
                _safe_extract_tar(staging / "sessions.tar", paths.STATE_DIR / "sessions")
                _safe_extract_tar(staging / "blobs.tar", blob_store.blobs_dir())
                _clone_config_bundle(staging / "config.bundle", paths.CONFIG_DIR)

                foundation.mark_writer(True)
                now = util.iso()
                added_secret_events = 0
                secrets_marked_missing = 0
                new_instance_id = ""
                new_instance_tag = ""

                # If bundle predates m0084 and mode == 'copy', ensure accounts.fingerprint is nullable first.
                conn = foundation.connect_db(paths.DB_FILE)
                conn.row_factory = sqlite3.Row
                try:
                    meta_before = len(foundation.metadata(conn))
                    migrations_before = int(conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0])
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        meta = foundation.metadata(conn)
                        old_tag = str(meta["instance_tag"])
                        new_instance_id = str(meta["instance_id"])
                        new_instance_tag = old_tag
                        conn.execute(
                            "DELETE FROM schema_meta WHERE key IN ('moving', 'moved_to', 'token_key_ref', 'draining')"
                        )
                        for k, v in (("serve_host", paths.host_id()), ("serve_host_name", socket.gethostname())):
                            conn.execute(
                                "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                (k, v),
                            )
                        tables = {
                            str(r[0])
                            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
                        }
                        if mode == "copy":
                            new_instance_id = py_secrets.token_hex(16)
                            new_instance_tag = new_instance_id[:8]
                            for k, v in (
                                ("instance_id", new_instance_id),
                                ("instance_tag", new_instance_tag),
                                ("instance_created", now),
                            ):
                                conn.execute(
                                    "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (k, v),
                                )
                            if old_fp_ref := meta.get(secretstore.KEY_REF):
                                rewritten_fp = _rewrite_tag_prefix(old_fp_ref, old_tag, new_instance_tag)
                                conn.execute(
                                    "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (secretstore.KEY_REF, rewritten_fp),
                                )
                            conn.execute(
                                "DELETE FROM schema_meta WHERE key IN (?, ?, ?)",
                                (secretstore.KEY_PROOF, secretstore.KEY_STORE_DIR, secretstore.KEY_LOCAL),
                            )
                            if "secrets" in tables:
                                rows = conn.execute("SELECT * FROM secrets ORDER BY id").fetchall()
                                for row in rows:
                                    new_ref = _rewrite_tag_prefix(str(row["reference"]), old_tag, new_instance_tag)
                                    conn.execute(
                                        "UPDATE secrets SET reference = ?, status = 'missing', "
                                        "missing_since = ?, fingerprint = NULL, version = version + 1 "
                                        "WHERE id = ?",
                                        (new_ref, now, row["id"]),
                                    )
                                    conn.execute(
                                        "INSERT INTO secret_events "
                                        "(secret_id, event, actor, ok, fingerprint_after, reference_after, detail, at) "
                                        "VALUES (?, 'imported', 'hand', 0, NULL, ?, ?, ?)",
                                        (row["id"], new_ref, json.dumps({"mode": "copy"}), now),
                                    )
                                    added_secret_events += 1
                                    secrets_marked_missing += 1
                            if "accounts" in tables:
                                fp_col = next(
                                    (r for r in conn.execute("PRAGMA table_info(accounts)") if r[1] == "fingerprint"),
                                    None,
                                )
                                if fp_col is not None and not fp_col[3]:
                                    conn.execute(
                                        "UPDATE accounts SET fingerprint = NULL, version = version + 1 "
                                        "WHERE fingerprint IS NOT NULL"
                                    )
                        else:
                            settings = config.secret_settings()
                            if "secrets" in tables:
                                rows = conn.execute("SELECT * FROM secrets ORDER BY id").fetchall()
                                for row in rows:
                                    found = False
                                    try:
                                        ref = secretstore.parse_reference(str(row["reference"]), old_tag)
                                        found = secretstore.item_exists(ref, settings)
                                    except (ValueError, secretstore.StoreError, secretstore.StoreMissing):
                                        found = False
                                    if not found:
                                        conn.execute(
                                            "UPDATE secrets SET status = 'missing', "
                                            "missing_since = COALESCE(missing_since, ?), version = version + 1 "
                                            "WHERE id = ?",
                                            (now, row["id"]),
                                        )
                                        conn.execute(
                                            "INSERT INTO secret_events "
                                            "(secret_id, event, actor, ok, fingerprint_after, reference_after, detail, at) "
                                            "VALUES (?, 'imported', 'hand', 0, ?, ?, ?, ?)",
                                            (
                                                row["id"],
                                                row["fingerprint"],
                                                row["reference"],
                                                json.dumps({"mode": "move"}),
                                                now,
                                            ),
                                        )
                                        added_secret_events += 1
                                        secrets_marked_missing += 1
                        conn.execute("COMMIT")
                    except BaseException:
                        with suppress(BaseException):
                            conn.execute("ROLLBACK")
                        raise
                finally:
                    conn.close()

                foundation.migrate()

                # If bundle predated m0084 and mode == 'copy', clear accounts.fingerprint now that m0084 ran.
                if mode == "copy":
                    with foundation.tx() as c:
                        if c.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'accounts'").fetchone():
                            c.execute(
                                "UPDATE accounts SET fingerprint = NULL, version = version + 1 "
                                "WHERE fingerprint IS NOT NULL"
                            )

                with principals.acting("hand"):
                    configrepo.rebuild_index()

                verify_conn = foundation.connect_db(paths.DB_FILE, readonly=True)
                try:
                    final_counts = _user_table_counts(verify_conn)
                    migrations_after = int(verify_conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0])
                    final_meta_count = len(foundation.metadata(verify_conn))
                finally:
                    verify_conn.close()

                deltas = {
                    "schema_meta": final_meta_count - meta_before,
                    "secret_events": added_secret_events,
                    "schema_migrations": migrations_after - migrations_before,
                }
                _check_manifest_counts(final_counts, manifest_counts, deltas=deltas)

                actual_run_folders = (
                    sum(1 for p in paths.RUNS_DIR.iterdir() if p.is_dir() and not p.is_symlink())
                    if paths.RUNS_DIR.is_dir()
                    else 0
                )
                if "run_folders" in manifest_counts and actual_run_folders != int(manifest_counts["run_folders"]):
                    raise ImportRefused(
                        f"run_folders count mismatch (expected {manifest_counts['run_folders']}, got {actual_run_folders})"
                    )

                return {
                    "mode": mode,
                    "instance_id": new_instance_id,
                    "instance_tag": new_instance_tag,
                    "secrets_marked_missing": secrets_marked_missing,
                    "counts": final_counts,
                }
        except BaseException:
            _cleanup_written(
                paths.STATE_DIR,
                paths.CONFIG_DIR,
                state_existed=state_existed,
                config_existed=config_existed,
                pre_state=pre_state,
                pre_config=pre_config,
            )
            raise
