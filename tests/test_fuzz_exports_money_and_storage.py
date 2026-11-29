"""Deterministic adversarial & property-based fuzz tests for exports, backup, money math, and storage SQL."""
from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import math
import os
import random
import shutil
import sqlite3
import subprocess
import tarfile
import tempfile
import unittest
import contextlib
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    backup,
    bands,
    configrepo,
    derived,
    derived_stores,
    exports,
    floor,
    insights,
    paths,
    prices,
    principals,
    replay,
    stats,
    util,
)
from arete.commands import exports as export_cmd
from arete.store import blobs as blob_store
from arete.store import db as foundation
from arete.store import exports as exports_store
from arete.store import projects as projects_store
from arete.store import tokens as token_store
from tests.subprocess_helpers import CHILD_HANG_TIMEOUT


def _make_isolated_env(root: Path) -> tuple[dict[str, Path], ExitStack]:
    home = root / "Users" / "alice_fuzz"
    state = root / "state"
    cfg = root / "config"
    runs = state / "runs"
    locks = state / "locks"
    wt = root / "worktrees"
    logs = root / "logs"
    eng = state / "engine"
    for d in (home, state, cfg, runs, locks, wt, logs):
        d.mkdir(parents=True, exist_ok=True)
    patches = {
        "HOME": home,
        "STATE_DIR": state,
        "CONFIG_DIR": cfg,
        "CONFIG_FILE": cfg / "config.toml",
        "DB_FILE": state / "arete.db",
        "RUNS_DIR": runs,
        "LOCKS_DIR": locks,
        "WORKTREES_DIR": wt,
        "LOG_DIR": logs,
        "ENGINE_DIR": eng,
        "PI_KEYS_FILE": cfg / "pi.env",
        "PUSH_KEY_FILE": state / "webpush.key",
        "TLS_KEY_FILE": state / "dashboard.key",
        "TLS_CERT_FILE": state / "dashboard.crt",
        "FINGERPRINT_KEY_FILE": state / "fingerprint.key",
        "ZTE_AUTHORITY": cfg / "zte-authority",
        "TOKEN_CLIENT_DIR": state / "client",
        "SERVER_FILE": state / "server.json",
    }
    stack = ExitStack()
    stack.enter_context(mock.patch.multiple(paths, **patches))
    stack.enter_context(mock.patch.dict(os.environ, {"HOME": str(home), "ARETE_DRIVE_FLUSH": "0"}))
    return patches, stack


def _seed_minimal_migrated_db(db_path: Path) -> None:
    """Create a realistic migrated DB once so test methods can clone it in <1ms."""
    with tempfile.TemporaryDirectory(prefix="arete-fuzz-seed-") as td:
        root = Path(td).resolve()
        patches, stack = _make_isolated_env(root)
        with stack:
            repo_dir = root / "repos" / "sample"
            replay.sample(repo_dir)
            patches["CONFIG_FILE"].write_text(
                f'[replay]\nall = true\n[[repo]]\nname = "sample"\npath = "{repo_dir.as_posix()}"\n',
                encoding="utf-8",
            )
            foundation.mark_writer(True)
            foundation.migrate(contracts=True)
            shutil.copyfile(patches["DB_FILE"], db_path)


def _create_tar_bytes(entries: list[tuple[str, bytes, int]]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, data, mtime in entries:
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            info.mtime = mtime
            info.mode = 0o600
            info.type = tarfile.REGTYPE
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _create_empty_tar(path: Path) -> None:
    with tarfile.open(path, "w"):
        pass


def _build_valid_bundle(
    dest_bundle: Path,
    db_path: Path,
    config_dir: Path,
    *,
    instance_id: str = "a" * 32,
    instance_tag: str = "aaaaaaaa",
    schema_version: int = 1,
    moved_to: str | None = "https://new.example.test:8796",
    extra_bundle_members: list[tuple[str, bytes]] = (),
    manifest_overrides: dict[str, object] | None = None,
) -> dict[str, object]:
    work = dest_bundle.parent / f"build-{dest_bundle.stem}"
    work.mkdir(parents=True, exist_ok=True)
    runs_tar = work / "runs.tar"
    sessions_tar = work / "sessions.tar"
    blobs_tar = work / "blobs.tar"
    _create_empty_tar(runs_tar)
    _create_empty_tar(sessions_tar)
    _create_empty_tar(blobs_tar)

    cfg_bundle = work / "config.bundle"
    if not (config_dir / ".git").is_dir():
        config_dir.mkdir(parents=True, exist_ok=True)
        (config_dir / "config.toml").write_text("[replay]\nall = true\n", encoding="utf-8")
        env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "GIT_AUTHOR_NAME": "arete",
            "GIT_AUTHOR_EMAIL": "arete@local",
            "GIT_COMMITTER_NAME": "arete",
            "GIT_COMMITTER_EMAIL": "arete@local",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
        }
        subprocess.run(
            ["git", "init", "-q", "-b", configrepo.BRANCH],
            cwd=config_dir,
            env=env,
            check=True,
            timeout=CHILD_HANG_TIMEOUT,
        )
        subprocess.run(
            ["git", "add", "config.toml"], cwd=config_dir, env=env, check=True, timeout=CHILD_HANG_TIMEOUT
        )
        subprocess.run(
            ["git", "commit", "-q", "-m", "init"], cwd=config_dir, env=env, check=True, timeout=CHILD_HANG_TIMEOUT
        )
    env = {"PATH": os.environ.get("PATH", os.defpath), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
    subprocess.run(
        ["git", "bundle", "create", str(cfg_bundle), "--all"],
        cwd=config_dir,
        env=env,
        check=True,
        timeout=CHILD_HANG_TIMEOUT,
    )

    conn = sqlite3.connect(db_path)
    try:
        counts = exports._user_table_counts(conn)
    finally:
        conn.close()

    parts_map = {
        "arete.db": db_path,
        "runs.tar": runs_tar,
        "sessions.tar": sessions_tar,
        "blobs.tar": blobs_tar,
        "config.bundle": cfg_bundle,
    }
    part_entries = []
    for pname in exports.PART_NAMES:
        raw = parts_map[pname].read_bytes()
        part_entries.append({
            "name": pname,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "bytes": len(raw),
        })

    manifest: dict[str, object] = {
        "format": exports.BUNDLE_FORMAT,
        "instance_id": instance_id,
        "instance_tag": instance_tag,
        "engine_sha": "test",
        "schema_version": schema_version,
        "parts": part_entries,
        "counts": {**counts, "run_folders": 0},
        "principals": [],
        "secrets": [],
        "moved_to": moved_to,
    }
    if manifest_overrides:
        manifest.update(manifest_overrides)
    manifest_path = work / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with tarfile.open(dest_bundle, "w") as tf:
        for arc, src in [("manifest.json", manifest_path), *[(n, parts_map[n]) for n in exports.PART_NAMES]]:
            info = tarfile.TarInfo(name=arc)
            data = src.read_bytes()
            info.size = len(data)
            info.mode = 0o600
            tf.addfile(info, io.BytesIO(data))
        for extra_name, extra_bytes in extra_bundle_members:
            info = tarfile.TarInfo(name=extra_name)
            info.size = len(extra_bytes)
            info.mode = 0o600
            tf.addfile(info, io.BytesIO(extra_bytes))
    return manifest


class ExportScrubbingFuzzTests(unittest.TestCase):
    """Fuzz secret & home-path injection across every exported artifact surface."""

    _tmp: tempfile.TemporaryDirectory[str]
    _seed_db: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory(prefix="arete-fuzz-exp-cls-")
        cls._seed_db = Path(cls._tmp.name) / "seed.db"
        _seed_minimal_migrated_db(cls._seed_db)

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def test_zero_secret_or_home_leakage_across_all_bundle_parts(self) -> None:
        rng = random.Random(20261128)
        api_key = "sk-proj-" + "".join(rng.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789abcdefghijk", k=28))
        gh_token = "ghp_" + "".join(rng.choices("0123456789abcdefghijklmnopqrstuvwxyz", k=24))
        bearer_tok = "Bearer " + "".join(rng.choices("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", k=20))
        ask_tok = "ar_deadbeef_12345678_SecretAskTokenPayload99"
        cookie_val = "arete_session=SuperSecretSessionCookieValue887766"
        webhook_sec = "whsec_WebhookSecretPayloadXYZ123456"
        repo_sec = "RepoSecretValue9988776655"
        vapid_pem = (
            "-----BEGIN EC PRIVATE KEY-----\n"
            "MHcCAQEEIPuzzFuzzFakeVapidPrivateKeyMaterial1234567890ABCDEF\n"
            "oAoGCCqGSM49AwEHoUQDQgAEFakePublicPointMaterial1234567890==\n"
            "-----END EC PRIVATE KEY-----\n"
        )
        home_alice = "/Users/alice_target"
        home_bob = "/home/bob_remote"

        with tempfile.TemporaryDirectory(prefix="arete-fuzz-scrub-") as td:
            root = Path(td)
            patches, stack = _make_isolated_env(root)
            with stack:
                cfg_dir = patches["CONFIG_DIR"]
                state_dir = patches["STATE_DIR"]
                runs_dir = patches["RUNS_DIR"]

                shutil.copyfile(self._seed_db, patches["DB_FILE"])
                # Put config.toml with home paths & an inline provider key into git history
                loops_dir = cfg_dir / "loops" / "watcher"
                loops_dir.mkdir(parents=True, exist_ok=True)
                (loops_dir / "loop.toml").write_text(
                    f'name = "watcher"\nkind = "command"\nenabled = true\n'
                    f'[trigger]\nevery = "1m"\n[run]\ncommand = "echo {home_bob}/work"\n',
                    encoding="utf-8",
                )
                patches["CONFIG_FILE"].write_text(
                    f'[replay]\nall = true\n\n'
                    f'[serve]\nloop_dirs = ["{(cfg_dir / "loops").as_posix()}"]\n\n'
                    f'[[repo]]\nname = "sample"\npath = "{home_alice}/dev/sample"\n'
                    f'note = "{gh_token}"\n',
                    encoding="utf-8",
                )
                (cfg_dir / "notes.txt").write_text(
                    f"owner_home={home_alice}\npeer_home={home_bob}\ntoken={gh_token}\n",
                    encoding="utf-8",
                )
                foundation.mark_writer(True)
                configrepo.init()

                # Create secret files on disk after configrepo.init (ignored by .gitignore)
                patches["PUSH_KEY_FILE"].write_text(vapid_pem, encoding="utf-8")
                patches["PI_KEYS_FILE"].write_text(f"OPENAI_API_KEY={api_key}\n", encoding="utf-8")
                (cfg_dir / ".env").write_text(f"REPO_SECRET={repo_sec}\n", encoding="utf-8")
                hooks_dir = cfg_dir / "hooks"
                hooks_dir.mkdir(parents=True, exist_ok=True)
                (hooks_dir / "watch.secret").write_text(f"{webhook_sec}\n", encoding="utf-8")
                (state_dir / "token-signing-00112233445566778899aabbccddeeff").write_text(
                    "signing-key-material-0011223344", encoding="utf-8"
                )

                owner = principals.seed_owner("owner@example.test")
                with foundation.tx() as c:
                    token_store.ensure_key(c)
                    _, live_tok = token_store.insert(c, owner, f"cli-{api_key}", ["*"])
                    now = util.iso()
                    # Inject secrets into runs, steps, feed, events_log, tasks, task_comments, inbox,
                    # outbox, device_probes, chats, chat_messages, reports, principal_logins
                    c.execute(
                        "INSERT INTO runs (id, kind, status, started, finished, log, summary) "
                        "VALUES ('run-fuzz-1', 'loop', 'done', ?, ?, 'runs/run-fuzz-1/run.log', ?)",
                        (now, now, f"auth={bearer_tok} home={home_alice}/x {cookie_val}"),
                    )
                    c.execute(
                        "INSERT INTO steps (run_id, step, status, ok, ts, error) "
                        "VALUES ('run-fuzz-1', 'plan', 'done', 1, ?, ?)",
                        (now, f"err={gh_token} ask={ask_tok}"),
                    )
                    c.execute(
                        "INSERT INTO feed (run_id, ts, kind, text) VALUES ('run-fuzz-1', ?, 'log', ?)",
                        (now, f"vapid={vapid_pem} webhook={webhook_sec}"),
                    )
                    c.execute(
                        "INSERT INTO events_log (at, kind, subject, actor, class, shape, data) "
                        "VALUES (?, 'secret.set', 'secret:global/KEY', 'hand', 'durable', 'snapshot', ?)",
                        (now, json.dumps({"api": api_key, "cookie": cookie_val, "home": f"{home_alice}/k"})),
                    )
                    c.execute(
                        "INSERT INTO device_probes (device, at, ok, home, detail) "
                        "VALUES ('mac', ?, 1, ?, ?)",
                        (now, home_alice, f"token={ask_tok}"),
                    )
                    c.execute(
                        "INSERT INTO reports (run_id, saved, report) VALUES ('run-fuzz-1', ?, ?)",
                        (now, json.dumps({"repo_sec": repo_sec, "path": f"{home_bob}/rep"})),
                    )
                    c.execute(
                        "INSERT INTO push_subscriptions (endpoint, p256dh, auth, label, contact, created) "
                        "VALUES ('https://push.test/sub1', 'pub', 'auth-sec', 'lbl', 'c', ?)",
                        (now,),
                    )
                    c.execute(
                        "INSERT INTO chats (title, created, updated) VALUES (?, ?, ?)",
                        (f"chat {home_alice}", now, now),
                    )
                    cid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
                    c.execute(
                        "INSERT INTO chat_messages (chat_id, sender, text, ts) VALUES (?, 'user', ?, ?)",
                        (cid, f"{bearer_tok} {repo_sec}", now),
                    )
                    c.execute(
                        "INSERT INTO principal_logins (id, principal, method, subject, created) "
                        "VALUES ('login-1', ?, 'tailnet', 'owner@tailnet.test', ?)",
                        (owner, now),
                    )
                    c.execute(
                        "INSERT INTO schema_meta (key, value) VALUES (?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        ("fingerprint_key_store_dir", f"{home_alice}/.arete-secrets"),
                    )

                # Run files (plain + gzipped record)
                rdir = runs_dir / "run-fuzz-1"
                (rdir / "record").mkdir(parents=True, exist_ok=True)
                (rdir / "run.log").write_text(
                    f"line1 {api_key}\nline2 {bearer_tok}\nline3 {home_alice}/secret\n{cookie_val}\n",
                    encoding="utf-8",
                )
                (rdir / "record" / "steps.jsonl.gz").write_bytes(
                    gzip.compress(
                        (json.dumps({"token": ask_tok, "pem": vapid_pem, "wh": webhook_sec}) + "\n").encode("utf-8"),
                        mtime=0,
                    )
                )
                # Session files
                sdir = state_dir / "sessions" / "sess-1"
                sdir.mkdir(parents=True, exist_ok=True)
                (sdir / "spec.json").write_text(
                    json.dumps({"cwd": f"{home_alice}/repo", "secret": repo_sec}),
                    encoding="utf-8",
                )
                # Blob containing secret + home path
                blob_store.put(
                    json.dumps({"key": gh_token, "home": f"{home_bob}/b", "cookie": cookie_val}).encode("utf-8"),
                    "artifact",
                )

                with foundation.tx() as c:
                    exp_row = exports_store.create_row(c, label="fuzz-scrub", created_by=owner)
                done = exports.run_export(int(exp_row["id"]))
                self.assertIsNotNone(done, "export failed unexpectedly")
                assert done is not None
                self.assertEqual(done["state"], "done", done.get("error"))

                bundle_bytes = blob_store.read(done["blob"])
                self.assertIsNotNone(bundle_bytes)
                assert bundle_bytes is not None

                forbidden_needles = [
                    api_key.encode(),
                    gh_token.encode(),
                    bearer_tok.encode(),
                    ask_tok.encode(),
                    live_tok.encode(),
                    b"SuperSecretSessionCookieValue887766",
                    webhook_sec.encode(),
                    repo_sec.encode(),
                    b"MHcCAQEEIPuzzFuzzFakeVapidPrivateKeyMaterial1234567890ABCDEF",
                    b"signing-key-material-0011223344",
                    home_alice.encode(),
                    home_bob.encode(),
                    str(patches["HOME"]).encode(),
                ]

                unpack = root / "unpacked"
                bundle_tar = root / "bundle.tar"
                bundle_tar.write_bytes(bundle_bytes)
                exports._safe_extract_tar(bundle_tar, unpack)

                # Check raw bytes of arete.db and manifest.json
                for fname in ("arete.db", "manifest.json"):
                    raw = (unpack / fname).read_bytes()
                    for needle in forbidden_needles:
                        self.assertNotIn(needle, raw, f"leaked {needle!r} in {fname}")

                # Check runs.tar, sessions.tar, blobs.tar (and inner .gz!)
                for tname in ("runs.tar", "sessions.tar", "blobs.tar"):
                    with tarfile.open(unpack / tname, "r") as tf:
                        for m in tf.getmembers():
                            if not m.isfile():
                                continue
                            data = tf.extractfile(m).read()
                            for needle in forbidden_needles:
                                self.assertNotIn(needle, data, f"leaked {needle!r} in {tname}:{m.name}")
                            if m.name.endswith(".gz"):
                                plain = gzip.decompress(data)
                                for needle in forbidden_needles:
                                    self.assertNotIn(needle, plain, f"leaked {needle!r} in {tname}:{m.name} (gz)")

                # Check unpacked git objects inside config.bundle
                cfg_check = root / "cfg-check.git"
                env = {
                    "PATH": os.environ.get("PATH", os.defpath),
                    "GIT_CONFIG_NOSYSTEM": "1",
                    "GIT_CONFIG_GLOBAL": os.devnull,
                }
                subprocess.run(
                    ["git", "clone", "--bare", "-q", str(unpack / "config.bundle"), str(cfg_check)],
                    env=env,
                    check=True,
                    timeout=CHILD_HANG_TIMEOUT,
                )
                objs = subprocess.run(
                    ["git", "rev-list", "--objects", "--all"],
                    cwd=cfg_check,
                    env=env,
                    capture_output=True,
                    text=True,
                    check=True,
                    timeout=CHILD_HANG_TIMEOUT,
                ).stdout.splitlines()
                for line in objs:
                    sha = line.split(" ", 1)[0].strip()
                    if not sha:
                        continue
                    otype = subprocess.run(
                        ["git", "cat-file", "-t", sha],
                        cwd=cfg_check,
                        env=env,
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=CHILD_HANG_TIMEOUT,
                    ).stdout.strip()
                    if otype in ("blob", "commit"):
                        raw_obj = subprocess.run(
                            ["git", "cat-file", otype, sha],
                            cwd=cfg_check,
                            env=env,
                            capture_output=True,
                            check=True,
                            timeout=CHILD_HANG_TIMEOUT,
                        ).stdout
                        for needle in forbidden_needles:
                            self.assertNotIn(needle, raw_obj, f"leaked {needle!r} in config.bundle {otype} {sha}")

                # Verify principal_logins and push_subscriptions cleared and token_key_ref stripped
                conn = foundation.connect_db(unpack / "arete.db", readonly=True)
                try:
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM principal_logins").fetchone()[0], 0)
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM push_subscriptions").fetchone()[0], 0)
                    meta = foundation.metadata(conn)
                    self.assertNotIn("token_key_ref", meta)
                    self.assertNotIn("moving", meta)
                finally:
                    conn.close()

    def test_fail_closed_on_binary_blob_with_secret_and_cli_path_traversal(self) -> None:
        with tempfile.TemporaryDirectory(prefix="arete-fuzz-bin-") as td:
            root = Path(td)
            patches, stack = _make_isolated_env(root)
            with stack:
                shutil.copyfile(self._seed_db, patches["DB_FILE"])
                patches["CONFIG_FILE"].write_text("[replay]\nall = true\n", encoding="utf-8")
                foundation.mark_writer(True)
                configrepo.init()
                owner = principals.seed_owner("owner@example.test")
                # Non-UTF8 binary blob holding a raw secret prefix
                blob_store.put(b"\xff\xfe\x00\x01sk-proj-BinarySecretValue1234567890", "artifact")
                with foundation.tx() as c:
                    exp_row = exports_store.create_row(c, label="bin-fail", created_by=owner)
                res = exports.run_export(int(exp_row["id"]))
                self.assertIsNone(res)
                stored = exports_store.get(exp_row["id"])
                self.assertIsNotNone(stored)
                assert stored is not None
                self.assertEqual(stored["state"], "failed")

                # Test commands/exports.py rejects path traversal in manifest instance_tag and bad base64
                payload = b"hello"
                sha = hashlib.sha256(payload).hexdigest()
                fake_server = SimpleNamespace(scheme="http", host="127.0.0.1", port=9999)
                calls = iter([
                    {"export": {"id": "EX-1", "subject": "export:1", "version": 1}, "seq": 1},
                    {"export": {
                        "id": "EX-1", "state": "done", "blob": sha,
                        "manifest": {"instance_tag": "../../evil", "parts": []},
                    }},
                    {"blob": {"data": base64.b64encode(payload).decode(), "encoding": "base64"}},
                ])
                old_cwd = Path.cwd()
                os.chdir(root)
                try:
                    with (
                        mock.patch.object(export_cmd.client, "call", side_effect=lambda *_a, **_kw: next(calls)),
                        mock.patch.object(export_cmd.client, "local_server", return_value=(fake_server, None)),
                    ):
                        args = SimpleNamespace(move=None, label="", runs_since="", out="")
                        rc = export_cmd.cmd_export(args)
                        self.assertEqual(rc, 0)
                        # Must have sanitized tag to "instance" in CWD, never "../../evil"
                        self.assertTrue((root / "arete-instance-EX-1.tar").is_file())
                        self.assertFalse((root.parent / "evil").exists())
                finally:
                    os.chdir(old_cwd)


class ArchiveAndBackupSecurityFuzzTests(unittest.TestCase):
    """Fuzz malicious tar/tar.gz archives, SQLite trigger/view/identifier attacks, and restore/move races."""

    _tmp: tempfile.TemporaryDirectory[str]
    _seed_db: Path

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory(prefix="arete-fuzz-arch-cls-")
        cls._seed_db = Path(cls._tmp.name) / "seed.db"
        _seed_minimal_migrated_db(cls._seed_db)

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def test_tar_traversal_special_entries_bombs_and_truncation(self) -> None:
        rng = random.Random(9001)
        bad_names = [
            "../escape.txt",
            "a/../../escape.txt",
            "/etc/passwd",
            "~/secret",
            "\\windows\\system32",
            "C:drive.txt",
            "./dot.txt",
            "a/./b.txt",
            "a//b.txt",
            "bad\x00name.txt",
            "ctrl\x07char.txt",
            "a/b/",
        ]
        with tempfile.TemporaryDirectory(prefix="arete-fuzz-tar-") as td:
            root = Path(td)
            for idx, bad_name in enumerate(bad_names):
                tar_p = root / f"bad-{idx}.tar"
                with tarfile.open(tar_p, "w", format=tarfile.PAX_FORMAT) as tf:
                    info = tarfile.TarInfo(name=bad_name)
                    if "\x00" in bad_name:
                        info.name = "safe_placeholder"
                        info.pax_headers = {"path": bad_name}
                    info.size = 3
                    info.type = tarfile.REGTYPE
                    tf.addfile(info, io.BytesIO(b"pwn"))
                with self.subTest(bad_name=bad_name):
                    with self.assertRaises(exports.ImportRefused):
                        exports._validate_tar_archive(tar_p)
                    with self.assertRaises(exports.ImportRefused):
                        exports._safe_extract_tar(tar_p, root / f"out-{idx}")

            # Symlink, hardlink, FIFO, character device
            for kind_name, mtype, linkname in [
                ("sym", tarfile.SYMTYPE, "/etc/passwd"),
                ("lnk", tarfile.LNKTYPE, "target"),
                ("fifo", tarfile.FIFOTYPE, ""),
                ("chr", tarfile.CHRTYPE, ""),
                ("blk", tarfile.BLKTYPE, ""),
            ]:
                tar_p = root / f"type-{kind_name}.tar"
                with tarfile.open(tar_p, "w") as tf:
                    info = tarfile.TarInfo(name=f"entry_{kind_name}")
                    info.type = mtype
                    info.linkname = linkname
                    tf.addfile(info)
                with self.assertRaises(exports.ImportRefused):
                    exports._safe_extract_tar(tar_p, root / f"out-{kind_name}")

            # Duplicate member collision
            dup_tar = root / "dup.tar"
            dup_tar.write_bytes(_create_tar_bytes([("same.txt", b"a", 1), ("same.txt", b"b", 2)]))
            with self.assertRaises(exports.ImportRefused):
                exports._safe_extract_tar(dup_tar, root / "out-dup")

            # Pre-existing symlink at destination
            sym_dest = root / "sym-dest"
            sym_dest.mkdir()
            (sym_dest / "sub").symlink_to(root)
            ok_tar = root / "ok-sub.tar"
            ok_tar.write_bytes(_create_tar_bytes([("sub/pwn.txt", b"x", 1)]))
            with self.assertRaises(exports.ImportRefused):
                exports._safe_extract_tar(ok_tar, sym_dest)

            # Tar-bomb size limit & member count limit
            bomb_gz = root / "bomb.tar.gz"
            with tarfile.open(bomb_gz, "w:gz") as tf:
                info = tarfile.TarInfo(name="huge.bin")
                info.size = 1024 * 1024
                tf.addfile(info, io.BytesIO(b"A" * (1024 * 1024)))
            with mock.patch.object(exports, "MAX_MEMBER_BYTES", 1024), self.assertRaises(exports.ImportRefused):
                exports._safe_extract_tar(bomb_gz, root / "out-bomb")

            many_tar = root / "many.tar"
            many_tar.write_bytes(_create_tar_bytes([(f"f{i}.txt", b"x", 1) for i in range(25)]))
            with mock.patch.object(exports, "MAX_ARCHIVE_MEMBERS", 10), self.assertRaises(exports.ImportRefused):
                exports._safe_extract_tar(many_tar, root / "out-many")

            # Truncated / corrupt .tar.gz fuzzing
            valid_gz = root / "valid.tar.gz"
            with tarfile.open(valid_gz, "w:gz") as tf:
                info = tarfile.TarInfo(name="hello.txt")
                info.size = 64
                tf.addfile(info, io.BytesIO(b"x" * 64))
            raw_gz = valid_gz.read_bytes()
            for cut in (0, 1, 5, len(raw_gz) // 2, len(raw_gz) - 3):
                corrupt = root / f"trunc-{cut}.tar.gz"
                corrupt.write_bytes(raw_gz[:cut])
                with self.assertRaises(exports.ImportRefused):
                    exports._safe_extract_tar(corrupt, root / f"out-trunc-{cut}")

            # Random garbage payloads
            for trial in range(10):
                junk = root / f"junk-{trial}.tar"
                junk.write_bytes(rng.randbytes(rng.randint(1, 512)))
                with self.assertRaises(exports.ImportRefused):
                    exports._safe_extract_tar(junk, root / f"out-junk-{trial}")

    def test_malicious_sqlite_triggers_views_headers_and_bundle_tampering(self) -> None:
        with tempfile.TemporaryDirectory(prefix="arete-fuzz-db-") as td:
            root = Path(td)
            base_db = root / "base.db"
            shutil.copyfile(self._seed_db, base_db)

            # 1. Backup header & schema validation
            for bad_name, content in [
                ("short20", b"SQLite format 3\x00\x10\x00\x01\x01"),
                ("badpagesize", b"SQLite format 3\x00\x00\x03" + b"\x00" * 82),
                ("notdb", b"Not SQLite" * 15),
            ]:
                p = root / f"{bad_name}.db"
                p.write_bytes(content)
                res = backup.inspect(p)
                self.assertNotEqual(res["quick_check"], "ok", bad_name)

            # 2. Malicious TRIGGER / VIEW / VIRTUAL TABLE / unsafe identifier rejected by backup & import
            malicious_sqls = [
                ("evil_trigger", "CREATE TRIGGER evil_trig AFTER INSERT ON schema_meta BEGIN DELETE FROM tokens; END"),
                ("tampered_grace", "DROP TRIGGER IF EXISTS versioned_api_grace_insert; CREATE TRIGGER versioned_api_grace_insert BEFORE INSERT ON schema_meta BEGIN DELETE FROM tokens; END"),
                ("evil_view", "CREATE VIEW evil_view AS SELECT * FROM tokens"),
                ("evil_vtable", "CREATE VIRTUAL TABLE evil_fts USING fts5(content)"),
                ("evil_table_ident", 'CREATE TABLE "bad;--" (x TEXT)'),
                ("evil_col_ident", 'CREATE TABLE clean_tbl ("bad;col" TEXT)'),
            ]
            for label, sql in malicious_sqls:
                mal_db = root / f"mal-{label}.db"
                shutil.copyfile(base_db, mal_db)
                conn = sqlite3.connect(mal_db)
                conn.executescript(sql)
                conn.close()

                with self.subTest(label=label):
                    with self.assertRaises(backup.Refused), backup.private_database(mal_db, validate_schema=True):
                        pass

                    # Also test import_bundle refuses it
                    patches, stack = _make_isolated_env(root / f"imp-{label}")
                    with contextlib.closing(sqlite3.connect(mal_db)) as mal_conn:
                        mal_schema_ver = int(mal_conn.execute("PRAGMA user_version").fetchone()[0])
                    with stack:
                        bundle = root / f"bundle-{label}.tar"
                        _build_valid_bundle(
                            bundle,
                            mal_db,
                            root / f"cfg-src-{label}",
                            instance_id="a" * 32,
                            instance_tag="aaaaaaaa",
                            schema_version=mal_schema_ver,
                        )
                        with self.assertRaises(exports.ImportRefused):
                            exports.import_bundle(bundle, mode="copy")

            # 3. Extra file inside bundle.tar, manifest tampering, unscrubbed token
            patches, stack = _make_isolated_env(root / "imp-tamper")
            with stack:
                clean_db = root / "clean-import.db"
                shutil.copyfile(base_db, clean_db)
                c = sqlite3.connect(clean_db)
                ver = int(c.execute("PRAGMA user_version").fetchone()[0])
                c.execute("INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('instance_id', ?)", ("b" * 32,))
                c.execute("INSERT OR REPLACE INTO schema_meta (key, value) VALUES ('instance_tag', 'bbbbbbbb')")
                c.commit()
                c.close()

                extra_bundle = root / "extra.tar"
                _build_valid_bundle(
                    extra_bundle, clean_db, root / "cfg-src-extra",
                    instance_id="b" * 32, instance_tag="bbbbbbbb", schema_version=ver,
                    extra_bundle_members=[("evil.txt", b"sneaky")],
                )
                with self.assertRaises(exports.ImportRefused):
                    exports.import_bundle(extra_bundle, mode="copy")

                # Manifest schema_version mismatch vs user_version
                mismatch_bundle = root / "mismatch.tar"
                _build_valid_bundle(
                    mismatch_bundle, clean_db, root / "cfg-src-mm",
                    instance_id="b" * 32, instance_tag="bbbbbbbb", schema_version=1,
                )
                with self.assertRaises(exports.ImportRefused):
                    exports.import_bundle(mismatch_bundle, mode="copy")

                # Bool in manifest counts
                bool_bundle = root / "bool.tar"
                _build_valid_bundle(
                    bool_bundle, clean_db, root / "cfg-src-bool",
                    instance_id="b" * 32, instance_tag="bbbbbbbb", schema_version=ver,
                    manifest_overrides={"counts": {"run_folders": True}},
                )
                with self.assertRaises(exports.ImportRefused):
                    exports.import_bundle(bool_bundle, mode="copy")

            # 4. backup.stamp_of and retain handle invalid dates & symlink sidecars cleanly
            self.assertIsNone(backup.stamp_of(Path("arete-99999999T999999Z-hand.db")))
            sym_db = root / "sym.db"
            sym_db.symlink_to(base_db)
            with self.assertRaises(backup.Refused), backup.private_database(sym_db, validate_schema=True):
                pass


class MoneyAndNumericFuzzTests(unittest.TestCase):
    """Fuzz NaN, Inf, negatives, huge ints, bool/str/None type confusion, and precision across math modules."""

    def test_prices_rejects_invalid_numbers_and_preserves_decimal_precision(self) -> None:
        rng = random.Random(4242)
        bad_floats = [float("nan"), float("inf"), float("-inf"), -1.0, -0.0001, True, False, "1.0", None, 1e13]
        for bad in bad_floats:
            if bad is not None:
                with self.assertRaises(ValueError):
                    prices.BillingRate(input=bad, output=1.0)
                with self.assertRaises(ValueError):
                    prices.BillingRate(input=1.0, output=bad)

        rate = prices.BillingRate(input=3.0, output=15.0)
        for bad_tok in [-1, -100, True, False, float("nan"), float("inf"), "10", None, 1.5]:
            with self.assertRaises(ValueError):
                rate.cost_nusd(bad_tok, 0)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                rate.cost_nusd(0, bad_tok)  # type: ignore[arg-type]

        # Huge int without OverflowError and exact Decimal arithmetic
        self.assertEqual(rate.cost_nusd(10**30, 0), 3 * 10**33)

        # Negative cache_read must NOT inflate fresh tokens in reference_nusd!
        quote = {
            "currency": "USD", "unit": "per_million_tokens",
            "input": 3.0, "output": 15.0, "cache_read": 0.3, "cache_write": 3.75,
        }
        self.assertIsNone(prices.reference_nusd(quote, 0, 0, -100, 0))
        self.assertIsNone(prices.reference_nusd(quote, 100, -50, 0, 0))
        self.assertIsNone(prices.reference_nusd(quote, True, 0, 0, 0))  # type: ignore[arg-type]
        self.assertIsNotNone(prices.reference_nusd(quote, 10**30, 0, 0, 0))

        # price_turn & price_call fuzzing
        for _ in range(100):
            tin = rng.choice([0, 1, 1000, 10**12, -5, True, "bad", float("nan")])
            cost = rng.choice([None, 0.0, 0.01, float("nan"), float("inf"), float("-inf"), -2.5, True, "x", 1e13])
            ev = {"tokens_in": tin, "tokens_out": 10, "cost_usd": cost}
            if type(tin) is not int or tin < 0:
                with self.assertRaises(ValueError):
                    prices.price_turn({"runner": "claude", "auth_mode": "api_key"}, ev)
            else:
                out = prices.price_turn({"runner": "claude", "auth_mode": "api_key"}, ev)
                if out.cost_nusd is not None:
                    self.assertGreaterEqual(out.cost_nusd, 0)

        with self.assertRaises(ValueError):
            prices.moved(float("nan"), 1.0)
        with self.assertRaises(ValueError):
            prices.moved(True, 1.0)
        with self.assertRaises(ValueError):
            prices.load_version(123)  # type: ignore[arg-type]

    def test_stats_bands_floor_and_insights_numeric_fuzz(self) -> None:
        rng = random.Random(1337)
        # stats
        for bad_tot, bad_cnt in [(True, 1), (10, 0), (10, -1), (10, True)]:
            with self.assertRaises(ValueError):
                stats.round_div_half_even(bad_tot, bad_cnt)  # type: ignore[arg-type]

        self.assertEqual(stats._mean_from_step_rows([("r1", 1, 10**30, 1)]), (10**30, 1e21))
        self.assertEqual(stats._mean_from_step_rows([("r1", 1, -7, 1), ("r1", 2, 10, 1)]), (3, 3e-9))
        self.assertIsNone(stats._median_seconds([float("nan"), float("inf"), -5.0, True]))  # type: ignore[list-item]
        with self.assertRaises(ValueError):
            stats.window_bounds(datetime(1, 1, 1, tzinfo=UTC))

        # bands
        for bad_vals, bad_pct in [([], 0.5), ([float("nan")], 0.5), ([1.0], float("nan")), ([1.0], -0.1), ([1.0], 1.5), ([True], 0.5)]:
            with self.assertRaises(ValueError):
                bands.percentile(bad_vals, bad_pct)  # type: ignore[arg-type]

        for _ in range(100):
            malformed_band = {
                "step1": rng.choice([
                    [float("nan"), float("inf")],
                    ["bad", None],
                    [True, False],
                    [-10, -5],
                    [100, 10],
                    [1e20, 1e20],
                    [5, 10],
                ])
            }
            canon = bands._canonical_band(malformed_band)
            for v in canon.values():
                self.assertTrue(all(math.isfinite(float(x)) and x >= 0 for x in v))
                self.assertLessEqual(v[0], v[1])
            eta, partial = bands.run_eta(
                [{"node": "step1", "status": "running", "seconds": rng.choice([0, float("nan"), float("inf"), True, -1])}],
                malformed_band,
                now=datetime(2026, 1, 1, tzinfo=UTC),
            )
            self.assertIsInstance(partial, bool)
            if eta is not None:
                self.assertTrue(eta.endswith("Z"))

        # floor.line_stations with non-empty steps and malformed band
        mem_conn = sqlite3.connect(":memory:")
        try:
            stations = floor.line_stations(
                mem_conn,
                {"id": "l1", "repo": "sample", "kind": "pipeline", "paused": 0},
                line_runs=[{"id": "r1", "status": "running"}],
                steps_by_run={"r1": [{"id": 1, "step": "plan", "node": "plan", "status": "running", "try": 1}]},
                waiting_map={},
            )
            self.assertIsInstance(stations, list)
        finally:
            mem_conn.close()

        # insights days validation & corrupt DB rows
        for bad_days in [True, False, float("nan"), float("inf"), float("-inf"), -1.0, 1e9, 10**7]:
            with self.assertRaises(ValueError):
                insights._day_window(bad_days)
            with self.assertRaises(ValueError):
                insights._window(bad_days)

        with tempfile.TemporaryDirectory(prefix="arete-fuzz-ins-") as td:
            root = Path(td).resolve()
            patches, stack = _make_isolated_env(root)
            with stack:
                repo_dir = root / "repos" / "sample"
                replay.sample(repo_dir)
                patches["CONFIG_FILE"].write_text(
                    f'[replay]\nall = true\n[[repo]]\nname = "sample"\npath = "{repo_dir.as_posix()}"\n',
                    encoding="utf-8",
                )
                foundation.mark_writer(True)
                foundation.migrate(contracts=True)
                with foundation.tx() as c:
                    now = util.iso()
                    c.execute(
                        "INSERT INTO runs (id, kind, status, started, finished, wait_minutes) "
                        "VALUES ('r-ins-1', 'loop', 'done', ?, ?, ?)",
                        (now, now, '{"ci": NaN, "review": Infinity, "owner": -5}'),
                    )
                    c.execute(
                        "INSERT INTO verdicts (kind, run_id, at, answers, outcome) "
                        "VALUES ('push', 'r-ins-1', ?, 'not-json', 'rejected')",
                        (now,),
                    )
                with foundation.reader() as c:
                    cost_payload, _ = insights.query("cost", days=7, conn=c)
                    waits = cost_payload["series"]["wait_minutes"]  # type: ignore[index]
                    self.assertTrue(all(math.isfinite(v) and v >= 0 for v in waits.values()))
                    jev_payload, _ = insights.query("jev", days=7, conn=c)
                    self.assertIn("series", jev_payload)
                with self.assertRaises(ValueError):
                    insights.query("cost", min_seq=True)  # type: ignore[arg-type]


class DynamicSqlAndIdentifierFuzzTests(unittest.TestCase):
    """Fuzz SQL identifiers, WHERE clauses, and parameterized query builders against injection payloads."""

    def test_identifier_and_where_fuzzing_across_derived_and_stores(self) -> None:
        rng = random.Random(7777)
        sqli_payloads = [
            'runs" --',
            "runs; DROP TABLE runs; --",
            "runs/*comment*/",
            "runs\x00evil",
            "1=1 OR 1=1",
            "id = ? UNION SELECT sql FROM sqlite_master --",
            "id = 'x'",
            "id = ?; DROP TABLE runs",
            "",
            "   ",
        ]
        conn = sqlite3.connect(":memory:")
        try:
            conn.execute("CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER) STRICT")
            conn.execute("CREATE TEMP TABLE temp_t (id TEXT PRIMARY KEY, v INTEGER) STRICT")
            for payload in sqli_payloads:
                if payload:
                    with self.assertRaises(ValueError):
                        derived.validate_ident(payload)
                    with self.assertRaises(ValueError):
                        derived.exact_table_diff(conn, payload, "temp_t", ("id", "v"))
                    with self.assertRaises(ValueError):
                        derived.exact_table_diff(conn, "t", "temp_t", (payload,))
                    with self.assertRaises(ValueError):
                        derived.exact_table_diff(conn, "t", "temp_t", ("id", "v"), where=payload, params=("x",))

            # Random ASCII fuzzing of validate_ident & exact_table_diff where
            alphabet = 'abcdefghijklmnopqrstuvwxyz0123456789_";--/*\x00 ()='
            for _ in range(200):
                s = "".join(rng.choices(alphabet, k=rng.randint(1, 20)))
                if derived._IDENT_RE.fullmatch(s):
                    self.assertEqual(derived.validate_ident(s), f'"{s}"')
                else:
                    with self.assertRaises(ValueError):
                        derived.validate_ident(s)
                    with self.assertRaises(ValueError):
                        derived.exact_table_diff(conn, "t", "temp_t", ("id", "v"), where=s, params=("x",))

            # Valid equality where works
            rep = derived.exact_table_diff(conn, "t", "temp_t", ("id", "v"), where="id = ?", params=("x",))
            self.assertEqual(rep.diff_rows, 0)
            # Mismatched param count fails cleanly
            with self.assertRaises(ValueError):
                derived.exact_table_diff(conn, "t", "temp_t", ("id", "v"), where="id = ?", params=())
            with self.assertRaises(ValueError):
                derived.exact_table_diff(conn, "t", "temp_t", ("id", "v"), sample_limit=-1)
        finally:
            conn.close()

        # store/exports.py parse_id & registered_paths
        for bad_id in [True, False, 0, -1, 1 << 63, 10**30, "EX-0", "EX-1; DROP TABLE exports", "EX-1\x00"]:
            with self.assertRaises(ValueError):
                exports_store.parse_id(bad_id)  # type: ignore[arg-type]
        self.assertFalse(exports_store.is_export_blob("abc\x00def"))

        with tempfile.TemporaryDirectory(prefix="arete-fuzz-paths-") as td:
            bad_store = Path(td) / "bad_mod.py"
            bad_store.write_text('PATHS = [("runs\\";--", "log", "state")]\n', encoding="utf-8")
            with self.assertRaises(ValueError):
                exports_store.registered_paths(Path(td))

        # store/projects.py entity_history without restore_epoch and with bad limit/after
        pconn = sqlite3.connect(":memory:")
        pconn.row_factory = sqlite3.Row
        try:
            pconn.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT")
            pconn.execute(
                "CREATE TABLE events_log (seq INTEGER PRIMARY KEY, id TEXT, at TEXT, actor TEXT, "
                "kind TEXT, subject TEXT, class TEXT, ver INTEGER, data TEXT)"
            )
            rows, nxt = projects_store.entity_history(pconn, "project:x")
            self.assertEqual(rows, [])
            self.assertIsNone(nxt)
            with self.assertRaises(ValueError):
                projects_store.entity_history(pconn, "project:x", limit=True)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                projects_store.entity_history(pconn, "project:x", after=True)  # type: ignore[arg-type]
        finally:
            pconn.close()

        # derived_stores & insights SQLi params
        with tempfile.TemporaryDirectory(prefix="arete-fuzz-ins-sql-") as td:
            root = Path(td).resolve()
            patches, stack = _make_isolated_env(root)
            with stack:
                repo_dir = root / "repos" / "sample"
                replay.sample(repo_dir)
                patches["CONFIG_FILE"].write_text(
                    f'[replay]\nall = true\n[[repo]]\nname = "sample"\npath = "{repo_dir.as_posix()}"\n',
                    encoding="utf-8",
                )
                foundation.mark_writer(True)
                foundation.migrate(contracts=True)
                with foundation.reader() as c:
                    self.assertTrue(derived_stores._runs_cost_source_mark(c, "runs.cost_nusd"))
                    for sqli in sqli_payloads[:6]:
                        payload, _ = insights.query("cost", run_id=sqli, step=sqli, conn=c)
                        self.assertEqual(payload["series"]["cost_nusd"], 0)  # type: ignore[index]
                        grid_payload, _ = insights.query("grid", adw=sqli, conn=c)
                        self.assertEqual(grid_payload["series"]["runs"], [])  # type: ignore[index]


if __name__ == "__main__":
    unittest.main()
