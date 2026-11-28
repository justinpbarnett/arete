import ast
import errno
import fcntl
import hashlib
import http.client
import json
import os
import shlex
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import sysconfig
import tempfile
import threading
import time
import tomllib
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext, redirect_stderr, redirect_stdout
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from io import StringIO
from itertools import chain, repeat
from pathlib import Path
from socket import socketpair
from tempfile import TemporaryDirectory
from textwrap import indent
from types import SimpleNamespace
from typing import ClassVar
from unittest import mock

from arete import (
    accounts, adw, api_check, ci, claude, codebase, codex, config, dashboard, dbstats, diffguard, evals, factory, flows,
    gh,
    guard, install, jev, journeys, launch_lease, loop_run, mergecheck, miner, orchestration, outbound, outcomes, owner_asks,
    paths, pipeline, poll, principals, prompt_loader, queueing, record, repairs, routing, runlimits, runner, sandbox,
    serve, serve_guard, slots, tailnet, tasks, tracker, util, verify, workspace,
)
from arete.agent import NO_SESSION, Result
from arete.orchestration_api import OPERATIONS, help_text
from arete.review import Review, catch_up_problems
from arete.store import db, orchestration as ledger
from arete.store import runs as run_store
from arete.store import specgraphs
from arete.store import tasks as task_store
from arete.store import workspaces
from tests import parallel, support
from tests.parallel import stack_env
from tests.subprocess_helpers import CHILD_HANG_TIMEOUT


class ParallelDurationHistoryTests(unittest.TestCase):
    class A(unittest.TestCase):
        def runTest(self):
            pass

    class B(unittest.TestCase):
        def runTest(self):
            pass

    def setUp(self):
        self.history = Path(self.enterContext(TemporaryDirectory())) / "durations.json"
        self.enterContext(mock.patch.object(parallel, "HISTORY", self.history))
        self.a = self.A().id().rsplit(".", 1)[0]
        self.b = self.B().id().rsplit(".", 1)[0]

    def run_classes(self, runner, *tests):
        started = []

        def record_result(item):
            _, batch = item
            started.append(batch.identifier)
            runner.results[batch.identifier] = {
                "ran": batch.count, "errors": [], "failures": [], "skipped": [], "unexpected": [], "seconds": 2.5,
            }

        with mock.patch.object(runner, "child", new=record_result), redirect_stdout(StringIO()):
            self.assertEqual(runner.run(tests), 0)
        return started

    def test_partial_run_preserves_latest_duration_for_unrun_class(self):
        self.history.write_text(json.dumps({self.a: 1.0, self.b: 5.0}))
        runner = parallel.Runner(SimpleNamespace(jobs=1, slowest=0))
        self.history.write_text(json.dumps({self.a: 3.0, self.b: 5.0}))

        self.run_classes(runner, self.B())

        self.assertEqual(json.loads(self.history.read_text()), {self.a: 3.0, self.b: 2.5})

    def test_overlapping_runs_preserve_both_duration_updates(self):
        self.history.write_text(json.dumps({self.a: 1.0, self.b: 5.0}))
        runner = parallel.Runner(SimpleNamespace(slowest=0))
        runner.folder = tempfile.mkdtemp(dir=self.history.parent)
        runner.results[self.b] = {"ran": 1, "errors": [], "failures": [], "skipped": [], "unexpected": [], "seconds": 2.5}
        first_writer = """
import os
import sys
import tempfile
from pathlib import Path
from socket import socket
from types import SimpleNamespace
from unittest import mock

from tests import parallel
from tests.subprocess_helpers import CHILD_HANG_TIMEOUT

parallel.HISTORY = Path(sys.argv[1])
runner = parallel.Runner(SimpleNamespace(slowest=0))
runner.folder = tempfile.mkdtemp(dir=parallel.HISTORY.parent)
runner.results[sys.argv[2]] = dict(ran=1, errors=[], failures=[], skipped=[], unexpected=[], seconds=3.0)
replace = os.replace

with socket(fileno=int(sys.argv[3])) as peer:
    peer.settimeout(CHILD_HANG_TIMEOUT)

    def pause_at_replace(source, target):
        peer.sendall(b"R")
        assert peer.recv(1) == b"W"
        replace(source, target)
        peer.sendall(b"W")
        assert peer.recv(1) == b"F"

    with mock.patch.object(os, "replace", side_effect=pause_at_replace):
        sys.exit(runner.finish(0))
"""
        peer, child_peer = socketpair()
        with peer, child_peer, subprocess.Popen(
            [sys.executable, "-c", first_writer, str(self.history), self.a, str(child_peer.fileno())],
            pass_fds=(child_peer.fileno(),), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        ) as first:
            child_peer.close()
            peer.settimeout(CHILD_HANG_TIMEOUT)
            flock = fcntl.flock

            def contend(lock, operation):
                with self.assertRaises(BlockingIOError):
                    flock(lock, operation | fcntl.LOCK_NB)
                peer.sendall(b"W")
                self.assertEqual(peer.recv(1), b"W")
                # A fresh open after replacement must still contend with the first writer.
                with open(lock.name, "a") as reopened, self.assertRaises(BlockingIOError):
                    flock(reopened, operation | fcntl.LOCK_NB)
                peer.sendall(b"F")
                output, _ = first.communicate(timeout=CHILD_HANG_TIMEOUT)
                self.assertEqual(first.returncode, 0, output)
                flock(lock, operation | fcntl.LOCK_NB)

            try:
                self.assertEqual(peer.recv(1), b"R")
                with mock.patch.object(fcntl, "flock", side_effect=contend), redirect_stdout(StringIO()):
                    self.assertEqual(runner.finish(0), 0)
            finally:
                first.kill()

        self.assertEqual(json.loads(self.history.read_text()), {self.a: 3.0, self.b: 2.5})

    def test_unreadable_history_is_replaced_with_this_runs_durations(self):
        self.history.write_bytes(b"\xff")
        runner = parallel.Runner(SimpleNamespace(jobs=1, slowest=0))

        self.run_classes(runner, self.B())

        self.assertEqual(json.loads(self.history.read_text()), {self.b: 2.5})

    def test_full_suite_starts_longest_recorded_class_first(self):
        self.history.write_text(json.dumps({self.a: 1.0, self.b: 5.0}))
        runner = parallel.Runner(SimpleNamespace(jobs=1, slowest=0))

        self.assertEqual(self.run_classes(runner, self.A(), self.B()), [self.b, self.a])


class ParallelStackEnvironmentTests(unittest.TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()

    def test_stack_env_creates_fresh_directories_outside_live_arete(self):
        home = Path.home().resolve()
        live = {"ARETE_STATE_DIR": home / ".local/share/arete",
                "ARETE_CONFIG_DIR": home / ".config/arete",
                "ARETE_LOG_DIR": home / "Library/Logs/arete"}
        inherited = {name: str(self.home / directory.relative_to(home)) for name, directory in live.items()}
        inherited["HOME"] = str(self.home)
        first, second = stack_env(inherited), stack_env(inherited)

        self.assertNotEqual(first["ARETE_STATE_DIR"], second["ARETE_STATE_DIR"])
        for env in (first, second):
            state, config_dir, log_dir = (Path(env[name]).resolve() for name in live)
            self.assertIn(state, config_dir.parents)
            self.assertIn(state, log_dir.parents)
            for directory in (state, config_dir, log_dir):
                self.assertTrue(directory.is_dir())
                self.assertFalse(any(directory.is_relative_to(root) for root in live.values()), directory)

    def test_child_import_resolves_locks_under_stack_state(self):
        env = stack_env({"HOME": str(self.home)})
        state = Path(env["ARETE_STATE_DIR"])
        child = subprocess.run([sys.executable, "-c", "from arete.paths import LOCKS_DIR; print(LOCKS_DIR)"],
                               env=env, check=True, capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual(Path(child.stdout.strip()), state / "locks")

    def scratch_child(self, settings):
        env = stack_env({"HOME": str(self.home), "ARETE_FIXTURE_TOKEN": "synthetic", **settings})
        probe = """
import os
from arete import paths

print(paths.CONFIG_DIR)
print(paths.LOCKS_DIR)
print(paths.ISOLATED)
print("ARETE_FIXTURE_TOKEN" in os.environ)
"""
        return subprocess.run(
            [sys.executable, "-c", probe],
            env=env, capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT,
        )

    def test_child_scrubs_credentials_for_each_scratch_selector(self):
        scratch = self.home / (paths.SCRATCH_PREFIX + "0123456789abcdef")
        scratch.mkdir(mode=0o700)
        for name, selected in ((paths.SCRATCH_ENV, scratch),
                               ("ARETE_CONFIG_DIR", scratch / "custom-config"),
                               ("ARETE_STATE_DIR", scratch / "custom-state")):
            with self.subTest(selector=name):
                child = self.scratch_child({name: str(selected)})
                config_dir = selected if name == "ARETE_CONFIG_DIR" else scratch / "config"
                state_dir = selected if name == "ARETE_STATE_DIR" else scratch / "state"
                self.assertEqual(child.returncode, 0, child.stderr)
                self.assertEqual(child.stdout.splitlines(), [str(config_dir), str(state_dir / "locks"), "True", "False"])

    def test_child_refuses_invalid_scratch_settings(self):
        invalid = self.home / (paths.SCRATCH_PREFIX + "invalid")
        invalid.mkdir(mode=0o700)
        alias = self.home / "alias"
        alias.symlink_to(invalid, target_is_directory=True)
        for name, selected in ((paths.SCRATCH_ENV, invalid),
                               ("ARETE_CONFIG_DIR", invalid / "config"),
                               ("ARETE_STATE_DIR", invalid / "state"),
                               ("ARETE_STATE_DIR", alias / "state"),
                               ("HOME", invalid / "home")):
            with self.subTest(selector=name, path=selected):
                child = self.scratch_child({name: str(selected)})
                self.assertNotEqual(child.returncode, 0)
                self.assertIn("refusing to start", child.stderr)


class ParallelClassDeadlineTests(unittest.TestCase):
    def run_first_attempt(self, load_ratio, *, expected_samples):
        folder = self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True))
        (Path(folder) / "deadline_worker.py").write_text(
            "import time\n"
            "import unittest\n\n"
            "class Sleeper(unittest.TestCase):\n"
            "    class_timeout = 1\n\n"
            "    def test_sleep(self):\n"
            "        time.sleep(1.5)\n"
        )
        batch = parallel.Batch("deadline_worker.Sleeper", 1, timeout=1)
        runner = parallel.Runner(SimpleNamespace(start=folder, timeout=None, verbose=False))
        runner.folder = folder
        runner.lifeline, held = os.pipe()
        self.addCleanup(os.close, runner.lifeline)
        self.addCleanup(os.close, held)
        load = load_ratio * os.cpu_count()
        popen = subprocess.Popen

        def start(*args, **kwargs):
            getloadavg.assert_called_once_with()
            return popen(*args, **kwargs)

        with (mock.patch.object(os, "getloadavg", return_value=(load, 0, 0)) as getloadavg,
              mock.patch.object(subprocess, "Popen", side_effect=start)):
            runner.child((0, batch))
        self.assertEqual(getloadavg.call_args_list, [mock.call()] * expected_samples)
        return runner.results[batch.identifier]

    def run_class(self, load, *, expected_samples, cpu_count=8, timeout=None, stretch=1):
        class Sleeper(unittest.TestCase):
            class_timeout = 1

            def test_sleep(self):
                time.sleep(1.5)

        runner = parallel.Runner(SimpleNamespace(start="tests", timeout=timeout, verbose=False))
        runner.folder = "worker-reports"
        runner.lifeline = 0
        batch = parallel.Batch("Sleeper", 1, timeout=Sleeper.class_timeout)
        process = mock.Mock(returncode=0)
        result = None

        def open_report(path, mode="r"):
            if mode == "w":
                return StringIO()
            if result is not None:
                return StringIO(result)
            raise FileNotFoundError(path)

        def wait(deadline=None):
            nonlocal result
            if deadline is None:
                return

            def sleep(seconds):
                if seconds > deadline:
                    raise subprocess.TimeoutExpired(batch.identifier, deadline)

            with mock.patch.object(time, "sleep", side_effect=sleep):
                Sleeper("test_sleep").test_sleep()
            result = json.dumps({"ran": 1, "errors": [], "failures": [], "skipped": [], "unexpected": []})

        def start(*args, **kwargs):
            getloadavg.assert_called_once_with()
            return process

        process.wait.side_effect = wait
        load_sample = {"side_effect": load} if isinstance(load, OSError) else {"return_value": (load, 0, 0)}
        with (mock.patch.object(os, "cpu_count", return_value=cpu_count),
              mock.patch.object(os, "getloadavg", **load_sample) as getloadavg,
              mock.patch.object(subprocess, "Popen", side_effect=start),
              mock.patch.object(parallel, "open", side_effect=open_report, create=True),
              mock.patch.multiple(runner, kill=mock.DEFAULT, output=mock.Mock(return_value=""),
                                  request_stacks=mock.Mock(return_value=[]))):
            runner.child((0, batch), stretch=stretch)
        self.assertEqual(getloadavg.call_args_list, [mock.call()] * expected_samples)
        return runner.results[batch.identifier], process.wait.call_args_list[0].args[0]

    def test_double_load_passes_on_first_run(self):
        report = self.run_first_attempt(2, expected_samples=1)
        self.assertFalse(parallel.failed(report), report)
        self.assertEqual(report["ran"], 1)

    def test_half_load_times_out_on_first_run(self):
        report = self.run_first_attempt(0.5, expected_samples=2)
        self.assertIn("class exceeded 1s", report["timeout"].splitlines(), report)
        self.assertIn("in test_sleep", report["timeout"])

    def test_factor_is_capped_at_four(self):
        report, deadline = self.run_class(80, expected_samples=1)
        self.assertEqual(deadline, 4)
        self.assertFalse(parallel.failed(report))

    def test_unavailable_load_or_cpu_count_uses_unscaled_deadline(self):
        for load, cpu_count in ((OSError("unavailable"), 8), (16, None)):
            with self.subTest(load=load, cpu_count=cpu_count):
                report, deadline = self.run_class(load, expected_samples=2, cpu_count=cpu_count)
                self.assertEqual(deadline, 1)
                self.assertIn("class exceeded 1s", report["timeout"].splitlines())

    def test_scaled_timeout_reports_deadline_and_factor_for_stretched_override(self):
        report, deadline = self.run_class(10.56, expected_samples=2, timeout=0.375, stretch=2)
        self.assertAlmostEqual(deadline, 0.99)
        self.assertIn("class exceeded 0.99s (deadline 0.75s x load 1.32)", report["timeout"].splitlines())


class ParallelDeadlineExtensionTests(unittest.TestCase):
    def sleeper(self, seconds, *, class_timeout=0.4):
        folder = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        (folder / "deadline_extension_worker.py").write_text(
            "import time\n"
            "import unittest\n\n"
            "class Sleeper(unittest.TestCase):\n"
            f"    class_timeout = {class_timeout}\n\n"
            "    def test_sleep(self):\n"
            f"        time.sleep({seconds})\n"
        )
        self.enterContext(mock.patch.object(parallel, "HISTORY", folder / "history.json"))
        runner = parallel.Runner(SimpleNamespace(start=str(folder), timeout=None, verbose=False, jobs=1, slowest=0))
        # Stack capture can add a second to each timeout and is covered elsewhere.
        self.enterContext(mock.patch.object(runner, "request_stacks", return_value=[]))
        return runner, "deadline_extension_worker.Sleeper"

    def test_pool_timeout_passes_alone_with_triple_deadline(self):
        # At load factor 1, the 1.0s sleep exceeds the pool's 0.8s deadline while
        # leaving generous headroom for cold Python worker startup within the 2.4s (3x) solo rerun.
        runner, identifier = self.sleeper(1.0, class_timeout=0.8)
        self.addCleanup(sys.modules.pop, "deadline_extension_worker", None)

        def remove_reports(path):
            shutil.rmtree(path, ignore_errors=True)

        # The managed sandbox can deny removal of temporary directories.
        with (mock.patch.object(sys, "path", [runner.args.start, *sys.path]),
              mock.patch.object(os, "getloadavg", return_value=(os.cpu_count(), 0, 0)),
              mock.patch.object(parallel, "shutil", SimpleNamespace(rmtree=remove_reports)),
              redirect_stdout(StringIO()) as output):
            code = runner.run([], [identifier])
        self.addCleanup(shutil.rmtree, runner.folder, ignore_errors=True)
        self.assertEqual(code, 0, output.getvalue())
        self.assertIn("class exceeded 0.8s", runner.first_failures[identifier]["timeout"].splitlines())
        self.assertEqual(runner.crowded, [identifier])
        self.assertIn(f"{identifier}: ran past its deadline on its first run, "
                      "then passed alone within three times its deadline", output.getvalue())
        self.assertEqual(runner.results[identifier]["ran"], 1)

    def first_attempt(self, deadline_load_ratio):
        runner, identifier = self.sleeper(0.8)
        runner.folder = runner.args.start
        runner.lifeline, held = os.pipe()
        self.addCleanup(os.close, runner.lifeline)
        self.addCleanup(os.close, held)
        cpus = os.cpu_count()
        # Sample factor 1 at startup and the chosen factor at the 0.4s deadline.
        # The 0.8s sleep has room to finish within 1.2s only when the deadline extends.
        samples = chain([(cpus, 0, 0)], repeat((deadline_load_ratio * cpus, 0, 0)))
        with mock.patch.object(os, "getloadavg", side_effect=samples) as getloadavg:
            runner.child((0, parallel.Batch(identifier, 1, timeout=0.4)))
        return runner.results[identifier], getloadavg.call_args_list

    def test_rising_load_extends_first_attempt(self):
        report, samples = self.first_attempt(3)
        self.assertFalse(parallel.failed(report), report)
        self.assertEqual(report["ran"], 1)
        self.assertEqual(samples, [mock.call(), mock.call()])

    def test_steady_load_times_out_on_first_attempt(self):
        report, samples = self.first_attempt(1)
        self.assertIn("class exceeded 0.4s", report["timeout"].splitlines(), report)
        self.assertEqual(samples, [mock.call(), mock.call()])


class QueueScoringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(cls.enterClassContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()
        cls.enterClassContext(support.workspace_state(root))
        with redirect_stdout(StringIO()):
            db.migrate()

    def setUp(self):
        remote = "fixture/repo"
        self.repo = config.Repo("fixture", Path("."), github=remote, parts=[config.Part("", remote)])
        self.source = tracker.for_repo(config.Config(), self.repo)

    def issue(self, number, *labels, body="", created="2026-11-21T00:00:00Z", author="fixture"):
        return {"number": number, "title": f"Issue {number}", "body": body, "createdAt": created,
                "blockedBy": {"nodes": [], "totalCount": 0},
                "author": {"login": author}, "labels": [{"name": name} for name in ("agent", *labels)]}

    def next_ticket(self):
        self.enterContext(mock.patch.object(poll.runlimits, "latest_park", return_value=(None, None)))
        self.enterContext(mock.patch.multiple(poll.run_store, issue_running=mock.Mock(return_value=False),
                                             pending_label=mock.Mock(return_value=""),
                                             environment_waits=mock.Mock(return_value=[])))
        self.enterContext(mock.patch.object(poll.pilot, "pickable", return_value=True))
        self.enterContext(mock.patch.object(poll.zte, "reserved", return_value=False))
        self.enterContext(mock.patch.object(tracker.LocalTracker, "todo", return_value=[]))
        self.enterContext(mock.patch.object(specgraphs, "launch_blocker", return_value=""))
        return poll.next_ticket(self.repo, self.source, pipeline.SkipLog({}))

    def test_waits_on_ignores_oversized_reference(self):
        oversized = "9" * 4500
        self.assertEqual(tracker.waits_on(f"Waits on #12, #{oversized}, #34 and #12."), [12, 34])

    def test_poll_uses_valid_reference_alongside_oversized_reference(self):
        oversized = "9" * 4500
        body = (f"Waits on #{oversized}, fixture/repo#{oversized}, "
                f"https://github.com/fixture/repo/issues/{oversized} and #1.")
        issues = [self.issue(1), self.issue(2, "agent:pr", body=body), self.issue(3, created="2026-11-20T00:00:00Z")]
        self.enterContext(mock.patch.object(gh, "issues", return_value=issues))

        self.assertEqual(self.next_ticket().id, "1")

    def test_poll_ranks_only_same_repository_references(self):
        cases = [
            ("Fixture/Repo#708", "708"),
            ("https://github.com/Fixture/Repo/issues/708", "708"),
            ("fixture/other#708", "692"),
            ("https://github.com/fixture/other/issues/708", "692"),
        ]
        for reference, expected in cases:
            with self.subTest(reference=reference):
                issues = [self.issue(708), self.issue(283, "agent:pr", body=f"Waits on {reference}."),
                          self.issue(692, created="2026-11-20T00:00:00Z")]
                with mock.patch.object(gh, "issues", return_value=issues):
                    self.assertEqual(self.next_ticket().id, expected)

    def test_poll_prioritizes_prerequisite_of_in_flight_chain(self):
        issues = [self.issue(1), self.issue(2, "agent:pr", body="Waits on #1."),
                  self.issue(3, "agent:running", body="Waits on #2."),
                  self.issue(4, created="2026-11-20T00:00:00Z")]
        self.enterContext(mock.patch.object(gh, "issues", return_value=issues))

        todo = self.source.todo()
        self.assertEqual([ticket.id for ticket in todo], ["4", "1"])
        self.assertEqual(self.next_ticket().id, "1")
        self.assertEqual(queueing.scores(list(self.source.open_agent_tickets))["1"], (3, 2))

    def test_poll_counts_local_waits_on_inside_underscores(self):
        older = [self.issue(number, created="2026-11-20T00:00:00Z") for number in (692, 693, 697, 698)]
        issues = [*older, self.issue(708), self.issue(283, "agent:pr", body="__Waits on #708__")]
        self.enterContext(mock.patch.object(gh, "issues", return_value=issues))

        todo = self.source.todo()
        ranked = queueing.prioritized(todo, open_tickets=self.source.open_agent_tickets)
        self.assertEqual([ticket.id for ticket in ranked], ["708", "692", "693", "697", "698"])
        self.assertEqual(self.next_ticket().id, "708")

    def test_poll_uses_one_limited_listing_and_main_prerequisite_cache(self):
        candidate = self.issue(1, body="Waits on #1001.")
        issues = [candidate, *(self.issue(n, "agent:pr") for n in range(2, 1001))]
        github = self.enterContext(mock.patch.object(gh, "gh_json", side_effect=[issues, {"state": "CLOSED"}]))

        self.assertEqual(self.next_ticket().id, "1")
        self.assertEqual(len(self.source.open_agent_tickets), 1000)
        self.assertIs(self.source.is_open(2), True)
        self.assertIs(self.source.is_open(1001), False)
        self.assertEqual(github.call_args_list, [
            mock.call(["issue", "list", "--repo", "fixture/repo", "--state", "open", "--limit", "1000", "--json",
                       "number,title,body,labels,url,createdAt,updatedAt,author,blockedBy", "--label", "agent"]),
            mock.call(["issue", "view", "1001", "--repo", "fixture/repo", "--json",
                       "number,title,body,labels,url,comments,state,author,updatedAt,blockedBy"]),
        ])

    def test_poll_preserves_candidate_cycle_ranking_with_unrelated_in_flight_issue(self):
        issues = [self.issue(1), self.issue(2, body="Waits on #1 and #3."), self.issue(3, body="Waits on #2."),
                  self.issue(5), self.issue(6, body="Waits on #5.")]
        with mock.patch.object(gh, "issues", return_value=issues):
            self.assertEqual(self.next_ticket().id, "5")

        with mock.patch.object(gh, "issues", return_value=[*issues, self.issue(7, "agent:pr")]):
            self.assertEqual(self.next_ticket().id, "5")

    def test_rank_counts_failed_and_other_ineligible_open_agent_tickets(self):
        issues = [self.issue(1), self.issue(2, created="2026-11-19T00:00:00Z"),
                  self.issue(3, "agent:failed", body="Waits on #1, #1, #2 and #6."),
                  self.issue(4, "agent:zte", body="Waits on #1."), self.issue(5, body="Waits on #1.", author="other"),
                  self.issue(6, created="2026-11-20T00:00:00Z")]
        self.enterContext(mock.patch.object(gh, "issues", return_value=issues))

        todo = self.source.todo()
        self.assertEqual([ticket.id for ticket in todo], ["2", "6", "1"])
        open_tickets = self.source.open_agent_tickets
        scores = queueing.scores(list(open_tickets))
        self.assertEqual((scores["1"], scores["2"], scores["6"]), ((2, 3), (2, 1), (2, 1)))
        ranked = queueing.prioritized(todo[::-1], open_tickets=open_tickets)
        self.assertEqual([ticket.id for ticket in ranked], ["1", "2", "6"])

        parked = self.source.todo(parked=lambda tid: tid == "3")
        self.assertEqual({ticket.id for ticket in parked}, {"1", "2", "3", "6"})
        self.assertEqual(queueing.scores(list(self.source.open_agent_tickets)), scores)

    def test_todo_refresh_drops_dependents_no_longer_in_open_agent_list(self):
        first = [self.issue(1), self.issue(2, "agent:pr", body="Waits on #1 and #99.")]
        self.enterContext(mock.patch.object(gh, "issues", side_effect=[first, first[:1]]))

        self.source.todo()
        self.assertEqual(queueing.scores(list(self.source.open_agent_tickets)), {"1": (2, 1), "2": (1, 0)})

        self.source.todo()
        self.assertEqual(queueing.scores(list(self.source.open_agent_tickets)), {"1": (1, 0)})


class PipelineNoSlotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state = Path(cls.enterClassContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()
        cls.template = cls.state / "template.db"
        with (mock.patch.multiple(paths, STATE_DIR=cls.state, DB_FILE=cls.template, RUNS_DIR=cls.state / "runs",
                                  LOCKS_DIR=cls.state / "locks", WORKTREES_DIR=cls.state / "worktrees",
                                  LOG_DIR=cls.state / "logs"), redirect_stdout(StringIO())):
            support.seed_db(cls.state, db_file=cls.template)

    def setUp(self):
        root = self.state / self._testMethodName
        root.mkdir()
        shutil.copyfile(self.template, root / "arete.db")
        self.enterContext(mock.patch.multiple(paths, STATE_DIR=root, DB_FILE=root / "arete.db",
                                             RUNS_DIR=root / "runs", LOCKS_DIR=root / "locks",
                                             WORKTREES_DIR=root / "worktrees", LOG_DIR=root / "logs"))
        paths.ensure_dirs()
        remote = "fixture/repo"
        self.repo = config.Repo("fixture", root, github=remote, layer=root, parts=[config.Part("", remote)])
        cfg = config.Config(repos=[self.repo], max_parallel=1)
        self.enterContext(mock.patch.object(config, "load", return_value=cfg))
        self.enterContext(mock.patch.multiple(pipeline.scratch, process_ids=set, service_labels=set))

    def refused_child(self, issue, *, tid="765", path="orchestrate", status=1):
        def no_slots(_):
            read_issue.side_effect = AssertionError("tracker read after the slot check")
            return 0

        script = pipeline.Script(path, mock.Mock(side_effect=AssertionError("started without a slot")))
        log = paths.LOG_DIR / pipeline.RUNS_LOG
        with (
            mock.patch.object(gh, "issue", return_value=issue) as read_issue,
            mock.patch.object(slots, "slots_free_to_start", side_effect=no_slots) as free_slots,
            mock.patch.object(slots.RunSlot, "hold") as hold_slot,
            log.open("w") as stdout,
            redirect_stdout(stdout),
        ):
            self.assertEqual(pipeline.run_issue("fixture", tid, force=True, script=script), status)
        if issue is None:
            read_issue.assert_not_called()
        else:
            read_issue.assert_called_once_with(self.repo.github, int(tid))
        if status in (1, pipeline.SLOT_QUEUE_FAILED_EXIT):
            free_slots.assert_called_once_with(1)
        else:
            free_slots.assert_not_called()
        hold_slot.assert_not_called()
        return log.read_text().strip()

    def record_feedback(self, path="orchestrate", tid="765"):
        url = f"https://github.com/{self.repo.github}/pull/{tid}"
        run = support.start_pipeline(repo=self.repo.name, issue=tid, adw=None if path == "classic" else path)
        self.assertTrue(record.move(run, "pr", ("running",), pr_url=url))
        with redirect_stdout(StringIO()):
            pipeline.run_lines.write(run, "execution", path=path)
        pipeline.insights_store.add_feedback([{"pr_url": url, "kind": "comment", "gh_id": 1, "repo": self.repo.name, "issue": tid,
                                                   "body": "Please revise", "created": "2026-01-01T00:00:00Z",
                                                   "status": "new", "pr_state": "OPEN"}])

    def assert_original_refusal(self, line, name="fixture#765"):
        self.assertEqual(pipeline.source_store.tickets_passed_over(), [])
        self.assertEqual(line, f"{name} was not started: no run slot is free (max_parallel 1). "
                               "Wait for a run to finish or raise max_parallel in "
                               f"{paths.short_path(paths.CONFIG_FILE)}.")

    def test_no_slot_queues_ticket_for_next_poll(self):
        line = self.refused_child({"state": "OPEN", "labels": []})
        row, = pipeline.source_store.tickets_passed_over()
        self.assertEqual((row["repo"], row["issue"]), ("fixture", "765"))
        self.assertEqual(line, "fixture#765 was not started: no run slot is free (max_parallel 1). "
                               "Ticket queued for the next poll.")

    def test_no_slot_refuses_promptly_when_database_is_busy(self):
        with closing(sqlite3.connect(paths.DB_FILE)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            line = self.refused_child({"state": "OPEN", "labels": []}, status=pipeline.SLOT_QUEUE_FAILED_EXIT)
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 2)
        self.assertEqual(pipeline.source_store.tickets_passed_over(), [])
        self.assertEqual(line, "fixture#765 was not started: no run slot is free (max_parallel 1). "
                               "Ticket could not be queued for the next poll because the database was busy. "
                               "Start the ticket again.")

    def test_zte_label_keeps_original_refusal(self):
        line = self.refused_child({"state": "OPEN", "labels": [{"name": tracker.ZTE_LABEL}]}, status=2)
        self.assertEqual(pipeline.source_store.tickets_passed_over(), [])
        self.assertEqual(line, f"could not read fixture#765: {tracker.ZTE_QUEUE}")

    def test_closed_issue_with_pr_feedback_is_not_queued(self):
        self.record_feedback()
        self.assert_original_refusal(self.refused_child({"state": "CLOSED", "labels": []}))

    def test_closed_issue_with_feedback_in_recorded_flow_is_not_queued(self):
        for tid, flow in (("765", "feature"), ("766", "patch")):
            with self.subTest(flow=flow):
                self.record_feedback(path=flow, tid=tid)
                path = pipeline.dispatch_path(self.repo, tid)
                self.assertEqual(path, flow)
                line = self.refused_child({"state": "CLOSED", "labels": []}, tid=tid, path=path)
                self.assert_original_refusal(line, name=f"fixture#{tid}")

    def test_missing_github_metadata_keeps_original_refusal(self):
        for issue in ({"state": "OPEN"}, {"labels": []}):
            with self.subTest(issue=issue):
                self.assert_original_refusal(self.refused_child(issue))

    def test_jira_without_metadata_keeps_original_refusal(self):
        self.repo.tracker = "jira"
        with mock.patch.object(tracker.JiraTracker, "client", new_callable=mock.PropertyMock,
                               side_effect=AssertionError("unexpected Jira tracker read")) as client:
            self.assert_original_refusal(self.refused_child(None, tid="FIX-765"), name="fixture FIX-765")
        client.assert_not_called()


class TaskSlotQueueFallbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(cls.enterClassContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()
        cls.template = cls.root / "template.db"
        cls.enterClassContext(mock.patch.multiple(paths, STATE_DIR=cls.root, DB_FILE=cls.template,
                                                  RUNS_DIR=cls.root / "runs", LOCKS_DIR=cls.root / "locks",
                                                  WORKTREES_DIR=cls.root / "worktrees", LOG_DIR=cls.root / "logs"))
        with redirect_stdout(StringIO()):
            db.migrate()

    def setUp(self):
        database = self.root / f"{self._testMethodName}.db"
        shutil.copyfile(self.template, database)
        self.enterContext(mock.patch.object(paths, "DB_FILE", database))
        self.repo = config.Repo("fixture", self.root, github="fixture/repo", layer=self.root)
        self.cfg = config.Config(repos=[self.repo], max_parallel=1)
        self.enterContext(mock.patch.object(tasks, "held", return_value=""))

    def child_command(self, code):
        return [sys.executable, "-c", f"raise SystemExit({code})"]

    def begin_with_exit(self, code):
        def spawn(repo, tid, force, *, run_id=""):
            return tasks.control.launch(self.child_command(code), pipeline.RUNS_LOG)

        with mock.patch.object(pipeline, "spawn_run", side_effect=spawn):
            return tasks.begin(self.cfg, self.repo, "936", force=True, poller_picks=True)

    def test_begin_queues_slot_refusal_even_when_a_slot_is_free(self):
        with mock.patch.object(tasks, "held", return_value="all 1 slots busy"):
            result = tasks.begin(self.cfg, self.repo, "936", force=True, poller_picks=True)
        self.assertEqual(result["state"], "queued")
        row, = pipeline.source_store.tickets_passed_over()
        self.assertEqual((row["repo"], row["issue"]), (self.repo.name, "936"))

    def test_begin_commits_queued_run_without_waiting_on_child(self):
        result = self.begin_with_exit(1)
        self.assertEqual(result["state"], "running")
        row = run_store.run_get(result["run"])
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "queued")
        self.assertIsNone(row["pid"])

    def test_launch_commits_queued_run_without_waiting_on_child(self):
        command = self.child_command(pipeline.SLOT_QUEUE_FAILED_EXIT)
        result = tasks.launch(self.cfg, self.repo, "936", command)
        self.assertEqual(result["state"], "running")
        row = run_store.run_get(result["run"])
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "queued")
        self.assertIsNone(row["pid"])


class PolicyRetryCapTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state = Path(cls.enterClassContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        cls.template = cls.state / "template.db"
        cls.enterClassContext(mock.patch.multiple(paths, STATE_DIR=cls.state, DB_FILE=cls.template,
                                                 RUNS_DIR=cls.state / "runs", LOCKS_DIR=cls.state / "locks",
                                                 WORKTREES_DIR=cls.state / "worktrees", LOG_DIR=cls.state / "logs"))
        db.migrate()

    def setUp(self):
        database = self.state / f"{self._testMethodName}.db"
        shutil.copyfile(self.template, database)
        self.enterContext(mock.patch.object(paths, "DB_FILE", database))
        self.now = util.parse_iso("2026-11-22T16:00:00Z")
        self.enterContext(mock.patch.object(util, "now", return_value=self.now))
        self.enterContext(mock.patch.object(poll.pilot, "pickable", return_value=True))
        self.enterContext(mock.patch.object(poll.zte, "reserved", return_value=False))
        remote = "fixture/repo"
        self.repo = config.Repo("fixture", self.state, github=remote, parts=[config.Part("", remote)])
        self.local = tracker.LocalTracker(self.repo)
        self.tid = task_store.task_add(self.repo.name, "Retry policy fixture")
        task_store.task_set_state(self.tid, "failed")

    def add_run(self, hours, *, tid=None, repo=None, status="failed", reason="policy-changed", duration=1):
        tid = self.tid if tid is None else tid
        repo = self.repo.name if repo is None else repo
        task_id, issue_key = support.ensure_task_id(repo, tid)
        run_store.insert_run(f"{repo}-{tid}-{hours}-{status}-{reason}", {
            "kind": "pipeline", "repo": repo, "issue": tid, "task_id": task_id, "issue_key": issue_key,
            "status": status,
            "started": util.iso(self.now - timedelta(hours=hours + duration)),
            "finished": util.iso(self.now - timedelta(hours=hours)),
            "summary": pipeline.worker_policy_changed(),
            "failure": json.dumps({"class": "environment", "reason": reason}),
        })

    def pick(self, source):
        output = StringIO()
        with redirect_stdout(output):
            ticket = poll.next_ticket(self.repo, source, pipeline.SkipLog({}))
        return ticket, output.getvalue()

    def test_local_retries_at_three_recent_policy_failures(self):
        for hours in (1, 2, 3, 24):
            self.add_run(hours)
        self.add_run(4, status="stopped")
        self.add_run(5, reason="engine-crash")
        other_tid = task_store.task_add(self.repo.name, "Other task")
        task_store.task_set_state(other_tid, "done")
        other_repo_tid = task_store.task_add("other", "Other repo task")
        self.add_run(6, tid=other_tid)
        self.add_run(7, repo="other", tid=other_repo_tid)

        ticket, output = self.pick(self.local)

        self.assertEqual(ticket.id, self.tid)
        self.assertEqual(output, "")

    def test_local_stays_failed_at_four_recent_policy_failures(self):
        for hours in (1, 2, 3):
            self.add_run(hours)
        self.add_run(4, duration=24)

        with db.reader():
            ticket, output = self.pick(self.local)

        self.assertIsNone(ticket)
        self.assertEqual(output.splitlines(), [
            f"{util.iso(self.now)} {self.repo.name} {self.tid}: kept failed after 3 policy requeues in 24 hours",
        ])

    def test_local_retries_when_older_policy_failures_age_out(self):
        for hours in (1, 2, 25, 26):
            self.add_run(hours)

        ticket, output = self.pick(self.local)

        self.assertEqual(ticket.id, self.tid)
        self.assertEqual(output, "")

    def test_github_admission_still_depends_on_failed_label_and_park(self):
        source = tracker.for_repo(config.Config(), self.repo)
        tid = "845"
        for hours in (1, 2, 3, 4):
            self.add_run(hours, tid=tid)
        issue = {"number": int(tid), "title": "GitHub retry fixture", "author": {"login": source.owner},
                 "labels": [{"name": "agent"}, {"name": source.label_name("failed")}]}
        self.enterContext(mock.patch.object(gh, "issues", return_value=[issue]))

        self.assertEqual(self.pick(source), (None, ""))
        with mock.patch.object(runlimits, "latest_park", return_value=({}, {"reason": "parked"})):
            ticket, output = self.pick(source)
        self.assertEqual(ticket.id, tid)
        self.assertEqual(output, "")
        issue["labels"].pop()
        ticket, output = self.pick(source)
        self.assertEqual(ticket.id, tid)
        self.assertEqual(output, "")


class PrepareResumeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state = Path(tempfile.mkdtemp()).resolve()
        cls.addClassCleanup(shutil.rmtree, cls.state, ignore_errors=True)
        cls.template = cls.state / "template.db"
        connect = db.connect_db

        def fixture_connect(*args, **kwargs):
            conn = connect(*args, **kwargs)
            if not kwargs.get("readonly"):
                conn.execute("PRAGMA journal_mode=MEMORY")
            conn.execute("PRAGMA synchronous=OFF")
            return conn

        cls.enterClassContext(mock.patch.object(db, "connect_db", fixture_connect))
        cls.enterClassContext(mock.patch.object(db.dbstats.Timing, "finished"))
        with (mock.patch.multiple(paths, STATE_DIR=cls.state, DB_FILE=cls.template, RUNS_DIR=cls.state / "runs",
                                  LOCKS_DIR=cls.state / "locks", WORKTREES_DIR=cls.state / "worktrees",
                                  LOG_DIR=cls.state / "logs"), redirect_stdout(StringIO())):
            support.seed_db(cls.state, db_file=cls.template)

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(dir=self.state))
        shutil.copyfile(self.template, self.root / "arete.db")
        self.enterContext(mock.patch.multiple(paths, STATE_DIR=self.root, DB_FILE=self.root / "arete.db",
                                             RUNS_DIR=self.root / "runs", LOCKS_DIR=self.root / "locks",
                                             WORKTREES_DIR=self.root / "worktrees", LOG_DIR=self.root / "logs"))
        self.repo = config.Repo("fixture", self.root)
        self.cfg = config.Config(repos=[self.repo])
        self.tracker = mock.Mock(states=("running", "needs-info"), label_name=lambda status: status, ref=lambda tid: tid)
        self.tracker.label.return_value = self.tracker.move.return_value = self.tracker.comment.return_value = ""
        self.enterContext(mock.patch.object(pipeline.alerts, "ask_notice"))

    def controller(self, run_id, previous=""):
        support.start_pipeline(run_id=run_id, repo=self.repo.name, issue="7")
        folder = self.root / run_id
        folder.mkdir()
        run = pipeline.Run(run_id, self.repo, folder, tracker=self.tracker, tid="7", path="orchestrate", cfg=self.cfg)
        return orchestration.Controller(flows.start(self.cfg, run, {}, continues=previous))

    def check_ask_resume(self, first_prepare):
        from arete.store import asks as ask_store

        first = self.controller("first")
        prepare = mock.Mock(side_effect=first_prepare)
        with mock.patch.dict(factory.STEPS, prepare=prepare):
            status, summary, _ = flows.driven(first.flow, lambda _: first.prepare())
        self.assertEqual(status, "needs-info")
        saved = ledger.snapshot(first.lease)["data"]
        self.assertNotIn("preparing", saved)
        self.assertNotIn("prepared", saved)
        record.settle(first.run.id, status, summary=summary)
        ask, = ask_store.asks_of(first.run.id, "open")
        answer = "Keep the branch change."
        self.assertTrue(ask_store.ask_close(ask["id"], "answered", owner_asks.text_answers(ask, answer)))

        resumed = self.controller("resumed", first.run.id)

        def resolve(flow, tree):
            flow.ctx.run.agent("resolve", "Resolve the merge.", Path(tree), resume=NO_SESSION)
            return factory.Outcome("stop", data={"ending": "quiet", "status": "noop"})

        prepare.side_effect = resolve
        with (mock.patch.dict(factory.STEPS, prepare=prepare),
              mock.patch.object(pipeline.AgentRun, "agent", return_value=Result(ok=True)) as agent):
            self.assertEqual(resumed.prepare()[0], "noop")
        prepare.assert_called_with(resumed.flow, tree=str(resumed.job.ws))
        self.assertEqual(prepare.call_count, 2)
        agent.assert_called_once()
        self.assertIn(f"Answer: {answer}", agent.call_args.args[1])
        self.assertEqual(ask_store.ask_get(ask["id"])["taken_by"], resumed.run.id)

    def test_returned_prepare_ask_resumes_with_the_answer(self):
        def ask(flow, tree):
            sent = owner_asks.text_ask("Which change should the merge keep?")
            return factory.Outcome("ask", data={
                "ending": "ask", "summary": "Resolve the merge", "session": asdict(NO_SESSION),
                "asked": [{**sent, "ask_id": "first-a1", "step": "prepare", "call": "resolve"}],
            })

        self.check_ask_resume(ask)

    def test_resolver_ask_resumes_with_the_answer(self):
        def ask(flow, tree):
            flow.ctx.run.owner_ask("resolve", [owner_asks.text_ask("Which change should the merge keep?")], NO_SESSION)

        self.check_ask_resume(ask)

    def test_interrupted_prepare_still_refuses_resume(self):
        first = self.controller("first")
        prepare = mock.Mock(side_effect=RuntimeError("prepare interrupted"))
        with (mock.patch.dict(factory.STEPS, prepare=prepare),
              self.assertRaisesRegex(RuntimeError, "prepare interrupted")):
            first.prepare()
        saved = ledger.snapshot(first.lease)["data"]
        self.assertIs(saved["preparing"], True)
        self.assertNotIn("prepared", saved)
        record.settle(first.run.id, "interrupted")
        resumed = self.controller("resumed", first.run.id)
        prepare.reset_mock()
        with (mock.patch.dict(factory.STEPS, prepare=prepare),
              self.assertRaisesRegex(factory.Refused, "preparation was interrupted before durable workspace authority")):
            resumed.prepare()
        prepare.assert_not_called()


class RestoredPRRevisionTests(unittest.TestCase):
    base = "old-base"
    head = "pr-head"
    deny = '[limits]\ndeny = ["owner-only.txt"]\n'
    workspace_db_seed: bytes | None = None

    def setUp(self):
        root = Path(tempfile.mkdtemp(prefix="arete-restored-pr-"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        self.enterContext(support.workspace_state(root))
        if self.workspace_db_seed is None:
            db.migrate()
            type(self).workspace_db_seed = paths.DB_FILE.read_bytes()
        else:
            paths.ensure_dirs()
            paths.DB_FILE.write_bytes(self.workspace_db_seed)
        self.enterContext(mock.patch.object(sandbox, "AUTHORITY", root / "verification-authority"))
        self.ws = root / "worktrees"
        self.tips, self.heads, self.prs = {}, {}, {}
        self.conflicts, self.merging = set(), set()
        self.checkout = c = self.add_checkout("primary", 7)
        layer = self.ws / ".agents"
        layer.mkdir()
        self.config = layer / "config.toml"
        self.config.write_text(self.deny)
        ticket = tracker.Ticket("7", "#7", "Revise the PR")
        repo = config.Repo("fixture", root / "source", parts=[config.Part(c.dir, c.github)])
        self.run = pipeline.Run(id="revision-run", repo=repo, tracker=mock.Mock(), tid="7",
                                dir=root, path="orchestrate", alone=True)
        self.run.tracker.get.return_value = ticket
        self.enterContext(mock.patch.object(self.run, "log"))
        self.job = job = flows.Job(config.Config(), self.run, self.ws, continues="prior-run")
        self.controller = ctl = orchestration.Controller.__new__(orchestration.Controller)
        ctl.run, ctl.job = self.run, job
        ctl.flow = SimpleNamespace(ctx=job, continues=job.continues, only="", refusal="")
        ctl.lease, ctl.ending, ctl.workers = ledger.Lease(job.continues, self.run.id, 2), None, {}
        ctl.policy = config.Orchestration()
        ctl.data = {"prepared": flows.prepared_fields(ticket, "revision", [c], config.load_layer(layer), [], "", None),
                    "run_settings": ledger.digest([{}, {}]), "overrides": {}, "step_overrides": {},
                    "job": {"goal": ticket.title}, "worker_trees": {c.github: "prior-worker-tree"},
                    "verified": asdict(job.verified)}
        self.worker = {"id": "first-worker", "op": "worker.start", "state": "accepted", "result": {}, "run": self.run.id}
        self.actions = self.enterContext(mock.patch.object(ledger, "actions", return_value=[self.worker]))
        self.enterContext(mock.patch.object(ledger, "pending", return_value=[]))
        self.transition = self.enterContext(mock.patch.object(ledger, "transition"))
        self.saved = self.enterContext(mock.patch.object(ledger, "save"))
        self.dispatch = self.enterContext(mock.patch.object(ctl, "dispatch",
                                                            side_effect=AssertionError("unexpected dispatch")))
        self.reclaim = self.enterContext(mock.patch.object(job, "reclaim", return_value=""))
        self.enterContext(mock.patch.object(flows, "authors", return_value={"prior-run"}))
        self.enterContext(mock.patch.object(flows, "authority", return_value=(self.head, True)))
        self.enterContext(mock.patch.object(orchestration.zte, "reserved", return_value=False))
        self.enterContext(mock.patch.object(orchestration.run_lines, "write"))
        self.enterContext(mock.patch.object(util, "github_token", return_value=""))
        self.kept_work = workspace.kept_work
        self.workspace_git = {name: getattr(workspace, name) for name in
                              ("fetch", "ignored_files", "kept_onto", "kept_work", "note_made", "uncommitted")}
        self.pipeline_git = {name: getattr(pipeline, name) for name in
                             ("abort_merge", "changed_tree_paths", "git", "merge_as_run", "stageable_untracked",
                              "unmerged_paths")}
        self.enterContext(mock.patch.multiple(workspace, kept_work=mock.Mock(return_value=""),
                                              kept_onto=mock.Mock(return_value={}), scratch_held=mock.Mock(return_value=[]),
                                              uncommitted=mock.Mock(return_value=[]), note_made=mock.DEFAULT,
                                              ignored_files=mock.Mock(return_value=[])))
        self.pr_details = self.enterContext(mock.patch.object(gh, "pr_merge_details", side_effect=self.prs.__getitem__))
        self.comment = self.enterContext(mock.patch.object(gh, "pr_comment"))
        self.fetch = self.enterContext(mock.patch.object(workspace, "fetch", side_effect=self.check_base))
        self.push = self.enterContext(mock.patch.object(pipeline, "commit_and_push", wraps=pipeline.commit_and_push))
        self.enterContext(mock.patch.object(pipeline, "git", side_effect=self.git))
        self.enterContext(mock.patch.object(pipeline, "stageable_untracked", return_value=set()))
        self.enterContext(mock.patch.object(pipeline, "changed_tree_paths", return_value=set()))
        self.enterContext(mock.patch.object(pipeline.record, "timed", side_effect=lambda *_a, **_kw: nullcontext({})))
        self.enterContext(mock.patch.object(pipeline, "resolution_diff", return_value=SimpleNamespace(lines=1)))
        self.enterContext(mock.patch.object(pipeline, "unmerged_paths",
                                            side_effect=lambda wt: ["file.txt"] if wt in self.merging else []))
        self.merge = self.enterContext(mock.patch.object(pipeline, "merge_as_run", side_effect=self.start_merge))
        self.abort = self.enterContext(mock.patch.object(pipeline, "abort_merge", side_effect=self.merging.discard))
        self.resolver = self.enterContext(mock.patch.object(pipeline, "resolve_conflicts", side_effect=self.resolve))

    def add_checkout(self, name, pr_number=None, *, base="main", state="OPEN", present=True):
        url = f"https://github.com/fixture/{name}/pull/{pr_number}" if pr_number else ""
        c = workspace.Checkout(name, f"fixture/{name}", self.ws.parent / "source" / name, self.ws / name, base,
                               pr=url, lease=self.head, revision=self.base, base_commit=self.base)
        if present:
            c.wt.mkdir(parents=True)
            (c.wt / ".git").touch()
        self.tips[c.src] = self.base
        self.heads[c.wt] = self.head
        if url:
            self.prs[url] = {"state": state, "baseRefName": base}
        return c

    def add_sibling(self, pr_number=None, **kw):
        checkout = self.add_checkout("sibling", pr_number, **kw)
        self.controller.data["prepared"]["checkouts"].append(checkout.to_row())
        return checkout

    def answer_owner(self):
        answer = {**owner_asks.text_ask("Keep the edit?"), "answers": [{"text": "Keep it"}], "status": "answered",
                  "run": "prior-run", "id": "question", "step": "orchestrate"}
        self.run.answers_due = [answer]
        self.actions.return_value.insert(0, {**self.worker, "id": "ask", "op": "owner.ask", "state": "succeeded",
                                            "result": {"awaiting_owner": True, "ask_ids": [answer["id"]]}})
        self.enterContext(mock.patch.object(orchestration.ask_store, "ask_get", return_value=answer))

    def advance(self, checkout, *, conflict=False):
        self.tips[checkout.src] = "moved-base"
        if conflict:
            self.conflicts.add(checkout.wt)

    def check_base(self, src, base):
        self.assertIn(src, self.tips)
        self.assertNotEqual(base, "deleted-base")

    def git(self, args, cwd, *, check=True):
        if args in (["rev-parse", "HEAD"], ["rev-parse", "--verify", "HEAD"]):
            return self.heads[cwd]
        if args == ["symbolic-ref", "-q", "HEAD"] and not check:
            return "refs/heads/revision"
        if args == ["rev-parse", "origin/main"]:
            return self.tips[self.ws.parent / "source" / cwd.name]
        if args[:2] == ["rev-list", "--count"]:
            return "0" if args[2] == f"HEAD..{self.base}" else "1"
        self.fail(f"unexpected git call {args}")

    def start_merge(self, run_id, checkout, commit, ref, *, overwrite_ignore):
        self.assertEqual((run_id, commit, ref), (self.run.id, self.tips[checkout.src], checkout.origin_base))
        self.assertFalse(overwrite_ignore)
        if checkout.wt in self.conflicts:
            self.merging.add(checkout.wt)
            raise RuntimeError("merge conflict")
        self.heads[checkout.wt] = "merged-head"

    def resolve(self, run, checkout, conflicts, layer, ticket):
        self.dispatch.assert_not_called()
        self.assertEqual(conflicts, ["file.txt"])
        self.merging.remove(checkout.wt)
        self.heads[checkout.wt] = "resolved-head"

    def first_dispatch(self, check):
        ending = ("pr", "fixture complete", "")

        def dispatch(action):
            self.assertEqual(action, self.worker)
            self.saved.assert_called_once()
            rows = self.saved.call_args.args[1]["prepared"]["checkouts"]
            check(next(row for row in rows if row["github"] == self.checkout.github))
            self.controller.ending = ending

        self.dispatch.side_effect = dispatch
        self.assertEqual(self.controller.drive(), ending)
        self.dispatch.assert_called_once_with(self.worker)

    def test_merges_and_resolves_a_moved_base_before_the_first_worker(self):
        c = self.checkout
        self.advance(c, conflict=True)

        def check(row):
            self.resolver.assert_called_once()
            self.assertEqual(row["base_commit"], self.tips[c.src])
            self.assertEqual(row["merge"], self.heads[c.wt])
            self.assertEqual(row["resolved"], ["file.txt"])
            self.assertNotIn(c.github, self.job.b.worker_trees)

        self.first_dispatch(check)

    def test_unchanged_base_leaves_head_and_skips_a_sibling_without_a_pr(self):
        c = self.checkout
        sibling = self.add_sibling(base="deleted-base")

        def check(row):
            self.fetch.assert_called_once_with(c.src, c.base)
            self.merge.assert_not_called()
            self.resolver.assert_not_called()
            self.assertEqual(row["base_commit"], self.base)
            self.assertEqual(self.heads[c.wt], self.head)
            self.assertEqual(self.heads[sibling.wt], self.head)
            self.assertEqual(self.job.b.worker_trees[c.github], "prior-worker-tree")

        self.first_dispatch(check)

    def test_resumed_current_finding_cannot_use_legacy_inspection(self):
        ctl = self.controller
        current = "prior-run:review:012345abcdef"
        review = Review.judged({"problems": [{"severity": "blocker", "problem": "Rollback reads the wrong revision."}]},
                              [{"finding": "legacy:B1", "file": "README.md", "severity": "blocker",
                                "problem": "The README names the wrong owning team."}], [], {}).identify(current)
        ctl.data["review"] = review.asdict()
        self.assertEqual(ctl.data["review"]["problems"][0].pop("verification"), "check")
        ctl.data["repair_state"] = {"findings": {key: {**f, "reviewed_trees": {}}
                                                for key, f in review.repair_requirements().items()}}
        self.assertIsNone(ctl.prepare())
        b, condition = self.job.b, "Confirm the README names the owning team."
        choices = [{"id": key, "verification": "review", "reason": "Prose attribution.", "inspection_condition": condition}
                   for key in b.repair_findings]
        with (mock.patch.object(self.run, "agent", return_value=Result(True, structured={"selectors": choices})),
              mock.patch.object(b, "restage", return_value=pipeline.Staged()),
              mock.patch.object(pipeline, "verification_trees", return_value={self.checkout.prefix: "fixture-tree"})):
            result = ctl.perform({"id": "repair-check", "op": "checks.run", "request": {"scope": "focused"}})
            self.assertEqual(result["pending"], f"{current}:B1 (blocked)")
            with self.assertRaisesRegex(ValueError, f"needs current focused repair evidence: {current}:B1"):
                ctl.perform({"op": "review.run", "request": {}})
        self.assertEqual(b.repair_findings["legacy:B1"]["acceptance"], condition)

    def test_fresh_explicit_repair_worker_gets_saved_selector_and_failure(self):
        ctl, c = self.controller, self.checkout
        self.run.repairs = "prior-run"
        ctl.flow.continues = self.job.continues = ""
        ctl.lease = ledger.Lease(self.run.id, self.run.id, 1)
        prepared, ctl.data = ctl.data["prepared"], {}
        ctl.flow.run = lambda *_: factory.Outcome("pass", data=prepared)
        command = (f'saw=$(cat {c.prefix}revision.txt) || exit 2; echo "observed $saw"; '
                   'test "$saw" = "1 blue" || { echo ARETE_REGRESSION_FAILED; exit 1; }')
        trees = {c.prefix: "reviewed-tree"}
        self.config.write_text(self.deny + f'\n[checks]\nrollback = {json.dumps(command)}\n')
        review = Review.judged({"problems": [{"severity": "blocker", "problem": "Rollback reads the wrong revision."}]},
                              [], [], trees).identify("prior-run:review:012345abcdef")
        requirements = review.repair_requirements()
        key, = requirements
        requirements[key].update(check="rollback", reviewed_trees=trees)
        receipt = {"finding": key, "check": "rollback", "test_class": "", "tree": trees, "after_tree": trees,
                   "command_sha": hashlib.sha256(command.encode()).hexdigest(), "outcome": "fail", "exit": 1,
                   "on_reviewed_tree": True, "report": "observed 2 green"}
        source = repairs.Source("prior-run", "revision", [c.pr], review, "", "Repair rollback", "", "",
                                repair_state={"findings": requirements, "receipts": {key: receipt},
                                              "baselines": {key: receipt}})
        with (mock.patch.object(run_store, "run_get", return_value={}),
              mock.patch.object(repairs, "source", return_value=source), mock.patch.object(repairs, "matched_head"),
              mock.patch.object(factory, "fingerprint", return_value=trees[c.prefix])):
            self.assertIsNone(ctl.prepare())
            for invalid in ({"finding": "unrelated:B1"}, {"tree": {c.prefix: "older-tree"}}):
                with (mock.patch.dict(self.job.b.repair_receipts, {key: {**receipt, "outcome": "pass", "exit": 0, **invalid}}),
                      self.assertRaisesRegex(ValueError, "needs current focused repair evidence: .*stale")):
                    ctl.perform({"op": "review.run", "request": {}})
            args = {"tool_bundle": "write", "depends_on": [], "context_refs": [], "goal": "Repair", "inputs": {}}
            with (mock.patch.object(ctl.catalog, "worker", return_value=(self.run.settings("build"), "build", True)),
                  mock.patch.object(orchestration.delegation, "Worker") as launched):
                ctl.worker_start(self.worker, args)
            prompt = launched.call_args.args[2]["prompt"]
            self.assertIn("Focused check `rollback`: fail", prompt)
            self.assertIn("Last attempt (fail): observed 2 green", prompt)

    def seed_checkout(self):
        cls = type(self)
        if hasattr(cls, "git_seed"):
            return cls.git_seed
        origin = Path(tempfile.mkdtemp(prefix="arete-pr-seed-"))
        self.addClassCleanup(shutil.rmtree, origin, ignore_errors=True)
        self.fixture_git(origin, "init", "-q", "--template=", "-b", "revision")
        commits = []
        branches = {
            "base": {"file.txt": "base", "tracked-denied.txt": "committed content", ".agents/config.toml": self.deny,
                     "tracked-absent.txt": "committed content"},
            "revision": {"file.txt": "kept edit"},
            "main": {"upstream.txt": "base advance"},
            "ignore": {"upstream.txt": "base advance", ".gitignore": "ignored-*.txt\n*.cache\n"},
            "conflict": {"file.txt": "base advance", ".agents/config.toml": ""},
        }
        for mark, (branch, files) in enumerate(branches.items(), start=1):
            parent = "from :1\n" if mark != 1 else ""
            commits.append(f"commit refs/heads/{branch}\nmark :{mark}\n"
                           "committer Fixture <fixture@example.com> 1 +0000\n"
                           f"data {len(branch)}\n{branch}\n{parent}")
            commits.extend(f"M 100644 inline {name}\ndata {len(content)}\n{content}\n" for name, content in files.items())
        marks_file = origin / ".git" / "marks"
        self.fixture_git(origin, "fast-import", "--quiet", f"--export-marks={marks_file}",
                         input="".join(commits) + "done\n")
        self.fixture_git(origin, "reset", "-q", "--hard")
        shas = dict(zip(branches, (line.split()[1] for line in marks_file.read_text().splitlines()), strict=True))
        cls.git_seed = origin, shas
        self.addClassCleanup(delattr, cls, "git_seed")
        return cls.git_seed

    def real_checkout(self, advance):
        c = self.checkout
        self.enterContext(mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}))
        origin, shas = self.seed_checkout()
        (c.wt / ".git").unlink()
        shutil.copytree(origin, c.wt, dirs_exist_ok=True)
        self.fixture_git(c.wt, "update-ref", "refs/remotes/origin/main", shas[advance])
        c.src = c.wt
        c.lease, c.base_commit = shas["revision"], shas["base"]
        c.revision = c.lease
        self.controller.data["prepared"]["checkouts"] = [c.to_row()]
        self.enterContext(mock.patch.multiple(workspace, fetch=self.workspace_git["fetch"],
                                              uncommitted=self.workspace_git["uncommitted"]))
        self.enterContext(mock.patch.multiple(pipeline, **self.pipeline_git))
        self.enterContext(mock.patch.object(workspace, "drop_untracked_bytecode"))
        return c, shas[advance]

    def fixture_git(self, cwd, *args, input=None):
        result = subprocess.run(["git", *args], cwd=cwd, input=input, capture_output=True, text=True,
                                timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_restored_merge_preserves_the_denied_worktree_baseline_at_the_next_checks(self):
        c, moved = self.real_checkout("ignore")
        ctl = self.controller
        self.config.write_text('[limits]\ndeny = ["owner-only.txt", "prior-only.txt", "upstream.txt", '
                               '"ignored-*.txt", "tracked-denied.txt", "tracked-absent.txt", "deleted-local.txt"]\n'
                               '[checks]\nfixture = "check workspace"\n')
        tracked = c.wt / "tracked-denied.txt"
        tracked.write_text("pre-worker content")
        absent = c.wt / "tracked-absent.txt"
        absent.unlink()
        prior = c.wt / "prior-only.txt"
        prior.write_text("original local content")
        deleted = c.wt / "deleted-local.txt"
        deleted.write_text("pre-existing local content")
        ignored_prior = c.wt / "ignored-prior.txt"
        ignored_prior.write_text("original content before the ignore rule")
        ctl.data["worker_trees"][c.github] = factory.fingerprint(c.wt)
        deleted.unlink()
        denied = c.wt / "owner-only.txt"
        denied.write_text("left by the previous worker")
        prior.write_text("retained edit to the local file")
        ignored_denied = c.wt / "ignored-denied.txt"
        ignored_denied.write_text("retained denied edit under the new ignore rule")
        ignored_prior.write_text("retained edit under the new ignore rule")
        allowed = c.wt / "allowed.cache"
        allowed.write_text("local cache")
        tracked.write_text("parked tracked edit")
        absent.write_text("parked edit on a path absent from the saved baseline")
        with (mock.patch.object(workspace, "leftovers", return_value=[c.prefix + p.name for p in (tracked, absent)]),
              mock.patch.object(workspace, "git", return_value=c.lease)):
            pipeline.claim_workspace(self.run, self.ws, [c])
            self.workspace_git["note_made"](self.ws, [c])
        self.answer_owner()

        def start_worker(row):
            self.assertTrue(row["merged_base"])
            self.assertEqual(row["base_commit"], moved)
            self.assertIn("Keep it", self.job.goal)
            self.assertFalse(deleted.exists())
            self.assertEqual(denied.read_text(), "left by the previous worker")
            self.assertEqual(tracked.read_text(), "parked tracked edit")
            setting = self.run.settings("build")
            args = {"tool_bundle": "write", "depends_on": [], "context_refs": [], "goal": "Revise", "inputs": {}}
            with (mock.patch.object(ctl.catalog, "worker", return_value=(setting, "build", True)),
                  mock.patch.object(orchestration.delegation, "Worker") as launched):
                ctl.worker_start(self.worker, args)
            launched.assert_called_once()
            ctl.workers.clear()
            self.assertNotIn(denied.name, self.fixture_git(c.wt, "ls-tree", "--name-only",
                                                           self.job.b.worker_trees[c.github]).splitlines())

        with (mock.patch.object(workspace, "fetch"), mock.patch.object(pipeline, "check_merge_paths")):
            self.first_dispatch(start_worker)
        self.assertEqual(workspace.ignored_file_paths(c.wt), {ignored_denied.name, ignored_prior.name, allowed.name})
        self.assertEqual(self.saved.call_args.args[1]["ignored_denied_paths"][c.github],
                         [ignored_denied.name, ignored_prior.name])
        with (mock.patch.object(pipeline.record, "mark"),
              mock.patch.object(pipeline, "checkout_patch", return_value=""),
              mock.patch.object(pipeline, "run_checks", return_value=(True, "")) as commands):
            self.assertFalse(self.job.b.check())
        commands.assert_not_called()
        self.assertIn("owner-only.txt", self.job.b.report)
        self.assertIn("prior-only.txt", self.job.b.report)
        self.assertFalse(denied.exists())
        self.assertEqual(prior.read_text(), "original local content")
        self.assertEqual((c.wt / "upstream.txt").read_text(), "base advance")
        self.assertIn(ignored_denied.name, self.job.b.report)
        self.assertIn(ignored_prior.name, self.job.b.report)
        self.assertFalse(ignored_denied.exists())
        self.assertEqual(ignored_prior.read_text(), "original content before the ignore rule")
        self.assertEqual(allowed.read_text(), "local cache")
        self.assertIn(tracked.name, self.job.b.report)
        self.assertEqual(tracked.read_text(), "pre-worker content")
        self.assertFalse(absent.exists())
        self.assertIn(deleted.name, self.job.b.report)
        self.assertEqual(deleted.read_text(), "pre-existing local content")

        def check(command, cfg, repo, *, cwd, timeout):
            self.assertEqual((command, cwd), ("check workspace", self.ws))
            self.assertFalse(denied.exists())
            self.assertEqual(deleted.read_text(), "pre-existing local content")
            self.assertEqual(tracked.read_text(), "pre-worker content")
            self.assertFalse(absent.exists())
            return subprocess.CompletedProcess([], 0, "", "")

        with (mock.patch.object(factory, "fingerprint", return_value="checked-tree"),
              mock.patch.object(pipeline, "check_lane", return_value=nullcontext()),
              mock.patch.object(pipeline.environment, "sh", side_effect=check) as command):
            self.assertTrue(self.job.b.check(staged=self.job.b.staged))
        command.assert_called_once()

    def test_restored_merge_keeps_the_baseline_for_git_clean_denied_edits(self):
        c, moved = self.real_checkout("main")
        self.config.write_text('[limits]\ndeny = ["tracked-denied.txt", "tracked-absent.txt"]\n'
                               '[checks]\nfixture = "check workspace"\n')
        tracked = c.wt / "tracked-denied.txt"
        absent = c.wt / "tracked-absent.txt"
        tracked.write_text("pre-worker content")
        absent.unlink()
        self.controller.data["worker_trees"][c.github] = factory.fingerprint(c.wt)
        tracked.write_text("committed content")
        absent.write_text("committed content")
        self.assertEqual(self.fixture_git(c.wt, "status", "--porcelain"), "")
        self.answer_owner()

        def at_dispatch(row):
            self.assertEqual(row["base_commit"], moved)
            self.assertEqual(tracked.read_text(), "committed content")
            self.assertTrue(absent.exists())

        with mock.patch.object(workspace, "fetch"):
            self.first_dispatch(at_dispatch)

        def check(command, cfg, repo, *, cwd, timeout):
            self.assertEqual((command, cwd), ("check workspace", self.ws))
            self.assertEqual(tracked.read_text(), "pre-worker content")
            self.assertFalse(absent.exists())
            self.assertEqual((c.wt / "upstream.txt").read_text(), "base advance")
            return subprocess.CompletedProcess([], 0, "", "")

        b = self.job.b
        with (mock.patch.object(pipeline.record, "mark"),
              mock.patch.object(pipeline, "check_lane", return_value=nullcontext()),
              mock.patch.object(pipeline.environment, "sh", side_effect=check) as command):
            self.assertFalse(b.check())
            command.assert_not_called()
            self.assertIn(tracked.name, b.report)
            self.assertIn(absent.name, b.report)
            self.assertTrue(b.check(staged=b.staged))
        command.assert_called_once()

    def test_moved_base_refuses_a_changed_recorded_tracked_edit(self):
        c = self.checkout
        self.advance(c)
        path = c.wt / "owner-only.txt"
        path.write_text("parked denied edit")
        salt = "fixture-salt"
        made = {workspace.SALT_KEY: salt, workspace.head_key(c): self.head,
                c.prefix + path.name: workspace.fingerprint(path, salt)}
        path.write_text("edit since parking")
        with (mock.patch.object(workspace, "made_before", return_value=made),
              mock.patch.object(workspace, "uncommitted", return_value=[path.name]),
              self.assertRaisesRegex(workspace.RunFailed, r"has uncommitted edits \(owner-only\.txt\)")):
            self.controller.drive()
        self.merge.assert_not_called()
        self.dispatch.assert_not_called()
        self.assertEqual(path.read_text(), "edit since parking")

    def test_closed_sibling_ignored_files_must_match_the_workspace_record(self):
        c = self.checkout
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        self.enterContext(mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}))
        (sibling.wt / ".git").unlink()
        self.fixture_git(sibling.wt, "init", "-q", "--template=")
        (sibling.wt / ".git" / "info").mkdir(exist_ok=True)
        (sibling.wt / ".git" / "info" / "exclude").write_text("*.cache\n")
        self.enterContext(mock.patch.multiple(workspace, ignored_files=self.workspace_git["ignored_files"],
                                              uncommitted=self.workspace_git["uncommitted"]))
        recorded = sibling.wt / "recorded.cache"
        recorded.write_text("content left by Arete")
        salt = "fixture-salt"
        workspaces.create(self.ws.name, salt=salt,
                          files={sibling.prefix + recorded.name: workspace.fingerprint(recorded, salt)})
        self.workspace_git["note_made"](self.ws, [], excluded={c.wt, sibling.wt})
        self.assertIsNone(self.controller.restore_pr_targets(self.controller.data["prepared"]))
        self.assertEqual(self.job.closed_prs, {sibling.pr})
        self.actions.return_value.insert(0, {**self.worker, "id": "checks", "op": "checks.run"})
        self.advance(c)

        new = sibling.wt / "new.cache"
        for path in (new, recorded):
            path.write_text("owner's ignored edit")
        self.assertEqual(workspace.uncommitted(sibling.wt), [])
        with mock.patch.object(pipeline, "run_checks") as commands:
            status, summary, pr = self.controller.drive()
        self.assertEqual((status, pr), ("failed", c.pr))
        self.assertIn(sibling.github, summary)
        self.assertIn("git-ignored files that arete has no record of leaving there", summary)
        self.comment.assert_called_once()
        self.assertEqual(self.comment.call_args.args, (pr, summary))
        self.dispatch.assert_not_called()
        self.fetch.assert_not_called()
        self.merge.assert_not_called()
        commands.assert_not_called()
        for path in (new, recorded):
            self.assertIn(sibling.prefix + path.name, summary)
            self.assertEqual(path.read_text(), "owner's ignored edit")

    def test_dirty_closed_sibling_stops_before_any_worker_or_check_and_keeps_the_edit(self):
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        owner = sibling.wt / "file.txt"
        owner.write_text("uncommitted owner edit\n")
        self.actions.return_value.insert(0, {**self.worker, "id": "checks", "op": "checks.run"})

        with (mock.patch.object(self.controller, "atomic") as checks,
              mock.patch.object(workspace, "uncommitted", return_value=[owner.name]) as dirty):
            status, summary, pr = self.controller.drive()
        pipeline.keep_edits(self.run)

        self.assertEqual((status, pr), ("failed", self.checkout.pr))
        self.assertIn(sibling.github, summary)
        self.comment.assert_called_once()
        self.assertEqual(self.comment.call_args.args, (pr, summary))
        self.assertIsNone(self.run.workspace)
        self.assertEqual(owner.read_text(), "uncommitted owner edit\n")
        dirty.assert_called_once_with(sibling.wt)
        self.dispatch.assert_not_called()
        checks.assert_not_called()
        self.fetch.assert_not_called()

    def test_incomplete_closed_sibling_stops_before_fetch_workers_or_checks(self):
        c = self.checkout
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        (sibling.wt / ".git").unlink()
        owner = sibling.wt / "notes" / "local.txt"
        owner.parent.mkdir()
        owner.write_text("retained local file")
        self.advance(c)
        self.actions.return_value.insert(0, {**self.worker, "id": "checks", "op": "checks.run"})

        with (mock.patch.object(self.controller, "atomic") as checks,
              mock.patch.object(pipeline, "run_checks") as commands):
            status, summary, pr = self.controller.drive()
        self.assertEqual((status, pr), ("failed", c.pr))
        self.assertIn(sibling.github, summary)
        self.assertIn("incomplete", summary)
        self.comment.assert_called_once()
        self.assertEqual(self.comment.call_args.args, (pr, summary))
        self.fetch.assert_not_called()
        self.merge.assert_not_called()
        self.dispatch.assert_not_called()
        checks.assert_not_called()
        commands.assert_not_called()
        self.assertEqual(owner.read_text(), "retained local file")

    def test_parked_owner_answer_merges_the_new_base_with_kept_edits_and_no_pr(self):
        c, moved = self.real_checkout("main")
        kept = c.lease
        c.pr = c.lease = ""
        c.revision = c.base_commit
        prepared = self.controller.data["prepared"]
        prepared["checkouts"] = [c.to_row()]
        self.answer_owner()

        def check(row):
            head, *parents = self.fixture_git(c.wt, "rev-list", "--parents", "-1", "HEAD").split()
            self.assertEqual(parents, [kept, moved])
            self.assertEqual((row["base_commit"], row["merge"], row["onto"]), (moved, head, moved))
            self.assertEqual((c.wt / "file.txt").read_text(), "kept edit")
            self.assertEqual((c.wt / "upstream.txt").read_text(), "base advance")
            self.assertIn("Keep it", self.job.goal)

        with (mock.patch.object(workspace, "remote_head", return_value=moved),
              mock.patch.object(workspace, "fetch") as fetch,
              mock.patch.object(workspace, "kept_onto", return_value={str(c.wt): c.base_commit}),
              mock.patch.object(flows, "prepared_data", return_value=prepared)):
            self.first_dispatch(check)
        fetch.assert_called_once_with(c.src, c.base)
        self.pr_details.assert_not_called()
        self.resolver.assert_not_called()

    def test_closed_sibling_with_a_deleted_base_is_excluded_from_the_revision(self):
        c = self.checkout
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        self.run.feedback = [{"pr_url": url, "kind": "review", "gh_id": i} for i, url in enumerate((c.pr, sibling.pr))]
        self.enterContext(mock.patch.object(pipeline, "feedback_markdown", return_value="Open PR feedback"))
        self.enterContext(mock.patch.object(pipeline, "left_on_prs", return_value=""))
        self.advance(c)

        def check(row):
            self.pr_details.assert_has_calls([mock.call(c.pr), mock.call(sibling.pr)])
            self.fetch.assert_called_once_with(c.src, c.base)
            self.reclaim.assert_called_once()
            self.assertEqual([checkout.pr for checkout in self.job.checkouts], [c.pr])
            self.assertEqual(self.run.feedback_prs, [c.pr])
            self.assertEqual(self.heads[sibling.wt], self.head)
            self.assertEqual(row["base_commit"], self.tips[c.src])

        self.first_dispatch(check)

    def test_parked_repair_with_a_closed_sibling_resumes_the_open_pr_after_the_answer(self):
        c = self.checkout
        sibling = self.add_sibling(8, base="deleted-base", state="MERGED")
        self.advance(c, conflict=True)
        self.run.repairs = "repair-source"
        self.run.answers_due = [answer := {
            **owner_asks.text_ask("Keep the edit?"), "answers": [{"text": "Keep it"}], "status": "answered",
            "run": "prior-run", "id": "question", "step": "orchestrate"}]
        self.controller.data["repair_source"] = self.run.repairs
        self.actions.return_value.insert(0, {**self.worker, "id": "ask", "op": "owner.ask", "state": "succeeded",
                                            "result": {"awaiting_owner": True, "ask_ids": ["question"]}})
        source = orchestration.repairs.Source(self.run.repairs, "revision", [c.pr, sibling.pr],
                                              Review.stored({}), "", "", "", "")

        def check(row):
            self.fetch.assert_called_once_with(c.src, c.base)
            matched.assert_called_once_with(c.wt, self.head, source)
            self.resolver.assert_called_once()
            self.assertEqual([checkout.pr for checkout in self.job.checkouts], [c.pr])
            self.assertEqual(row["base_commit"], self.tips[c.src])
            self.assertEqual(row["merge"], self.heads[c.wt])
            self.assertIn("Keep it", self.job.goal)

        with (mock.patch.object(orchestration.ask_store, "ask_get", return_value=answer),
              mock.patch.object(pipeline.run_store, "run_get", return_value={}),
              mock.patch.object(orchestration.repairs, "source", return_value=source),
              mock.patch.object(orchestration.repairs, "matched_head", return_value=self.head) as matched):
            self.first_dispatch(check)

    def test_rebuilds_missing_open_worktree_beside_the_clean_closed_sibling(self):
        sibling = self.checkout
        sibling.base = "deleted-base"
        self.prs[sibling.pr] = {"state": "MERGED", "baseRefName": sibling.base}
        self.checkout = c = self.add_checkout("surviving", 8, present=False)
        self.controller.data["prepared"]["checkouts"] = [c.to_row(), sibling.to_row()]
        self.run.feedback = [{"pr_url": sibling.pr, "kind": "review", "gh_id": 1}]
        self.actions.return_value.insert(0, {"id": "published", "op": "publication.request", "state": "succeeded",
                                            "result": {}, "run": "prior-run"})
        kept = sibling.wt / "owner.txt"
        kept.write_text("leave this file here")
        sibling.src.mkdir(parents=True)
        (sibling.src / kept.name).write_text("copy would replace the owner's edit")
        self.config.write_text(self.deny + f'\n[setup]\ncopy = ["{sibling.dir}/{kept.name}"]\n')
        self.advance(c)
        salt = "recorded"
        made = {workspace.SALT_KEY: salt, ".agents/config.toml": workspace.fingerprint(self.config, salt),
                workspace.head_key(sibling): self.head}

        def add_worktree(checkout, branch, start):
            self.assertEqual((checkout.wt, branch, start), (c.wt, "revision", "origin/revision"))
            c.wt.mkdir()
            (c.wt / ".git").touch()

        def fetch(src, ref):
            self.assertEqual(src, c.src)
            self.assertIn(ref, ("revision", "main"))

        def check(row):
            self.assertEqual([checkout.pr for checkout in self.job.checkouts], [c.pr])
            self.assertEqual([checkout.pr for checkout in self.run.workspace[1]], [c.pr])
            self.assertEqual(self.run.feedback, [])
            self.assertEqual(row["base_commit"], self.tips[c.src])
            self.assertFalse(pipeline.release_workspace(self.run, self.ws, self.job.checkouts))
            self.assertEqual(kept.read_text(), "leave this file here")

        self.fetch.side_effect = fetch
        with (mock.patch.object(ledger, "publication_pending", return_value=False),
              mock.patch.object(workspace, "kept_work", wraps=self.kept_work),
              mock.patch.object(workspace, "made_before", return_value=made),
              mock.patch.object(workspace, "remote_head", return_value=self.head) as remote,
              mock.patch.object(workspace, "add_worktree", side_effect=add_worktree) as add,
              mock.patch.object(workspace, "uncommitted", return_value=[]) as dirty,
              mock.patch.object(workspace, "ignored_files", return_value=[]),
              mock.patch.object(workspace, "git", side_effect=self.git),
              mock.patch.object(workspace, "remove_workspace") as remove,
              mock.patch.object(util, "git", return_value="")):
            self.first_dispatch(check)
        remote.assert_called_once_with(c.src, "revision")
        add.assert_called_once()
        dirty.assert_any_call(sibling.wt)
        remove.assert_not_called()
        self.assertEqual(self.fetch.call_args_list, [mock.call(c.src, "revision"), mock.call(c.src, c.base)])

    def test_unresolved_conflict_ends_prepare_after_an_earlier_checkout_merges(self):
        self.advance(self.checkout)
        sibling = self.add_sibling(8)
        self.advance(sibling, conflict=True)
        why = "fixture conflict remains"
        self.resolver.side_effect = workspace.RunFailed(why)
        ending = ("failed", why, "")
        with mock.patch.object(flows, "finish", return_value=ending) as finish:
            self.assertEqual(flows.driven(self.controller.flow, lambda _: self.controller.drive()), ending)
        finish.assert_called_once_with(self.controller.flow, "failed", why=why, detail="", recovery=None)
        self.abort.assert_called_once_with(sibling.wt)
        self.assertEqual(self.heads[self.checkout.wt], "merged-head")
        self.assertEqual(self.heads[sibling.wt], self.head)
        self.dispatch.assert_not_called()
        self.saved.assert_not_called()

    def test_retargeted_sibling_stops_prepare_before_fetch_or_merge_in_any_checkout(self):
        self.advance(self.checkout)
        sibling = self.add_sibling(8)
        self.prs[sibling.pr]["baseRefName"] = "release"

        self.assert_retargeted(self.controller.drive(), sibling.pr)
        self.pr_details.assert_has_calls([mock.call(self.checkout.pr), mock.call(sibling.pr)])
        self.reclaim.assert_not_called()
        self.fetch.assert_not_called()
        self.merge.assert_not_called()
        self.push.assert_not_called()
        self.dispatch.assert_not_called()
        self.saved.assert_not_called()

    def test_retarget_during_the_worker_blocks_publication(self):
        c, ctl = self.checkout, self.controller
        publication = {"id": "publish", "op": "publication.request", "request": {}, "state": "accepted"}

        def dispatch(action):
            if action == self.worker:
                self.arrange_branch_publication(fresh_edit=True)
                self.prs[c.pr]["baseRefName"] = "release"
                action["state"] = "succeeded"
                self.actions.return_value.append(publication)
            else:
                orchestration.Controller.dispatch(ctl, action)

        self.dispatch.side_effect = dispatch
        with (mock.patch.object(workspace, "remote_head", return_value=self.head),
              mock.patch.object(util, "sh", side_effect=AssertionError("unexpected push")) as push):
            self.assert_retargeted(ctl.drive(), c.pr)
        self.dispatch.assert_has_calls([mock.call(self.worker), mock.call(publication)])
        self.assertEqual(self.pr_details.call_args_list, [mock.call(c.pr), mock.call(c.pr)])
        self.merge.assert_not_called()
        push.assert_not_called()
        self.assertNotIn("publication_intent", ctl.data)

    def arrange_branch_publication(self, *, fresh_edit=False):
        ctl = self.controller
        c, = self.job.checkouts
        self.enterContext(mock.patch.object(ctl, "fingerprint", return_value="tree"))
        self.enterContext(mock.patch.object(ctl, "current", return_value=True))
        self.enterContext(mock.patch.object(ctl, "validate_publication_diff"))
        staged = pipeline.Staged(changed=[c], counts={"file.txt": 1})
        fresh = staged if fresh_edit else pipeline.Staged()
        self.enterContext(mock.patch.object(self.job.b, "restage", side_effect=[fresh, staged]))
        self.enterContext(mock.patch.object(flows, "change", return_value=(staged, "1 line", "fixture")))
        self.enterContext(mock.patch.object(flows, "ancestor", return_value=True))
        self.enterContext(mock.patch.object(ctl, "atomic", side_effect=lambda _name, **kw: flows.pr(ctl.flow, **kw)))
        git = util.git

        def publication_git(args, cwd, **kw):
            self.assertEqual(cwd, c.wt)
            if args[0] == "push":
                return git(args, cwd, **kw)
            if args == ["merge-base", c.origin_base, "HEAD"]:
                return c.base_commit
            self.assertEqual(args, ["diff", "--cached", "--name-only"])
            return ""

        self.enterContext(mock.patch.object(util, "git", return_value="new-head"))
        self.enterContext(mock.patch.object(pipeline, "git", side_effect=publication_git))

        review = {"method": "code-review", "verdict": "approve", "trees": {c.prefix: "tree"},
                  "bases": {c.prefix: c.base_commit}}
        self.enterContext(mock.patch.object(orchestration.code_review, "candidate_trees", return_value=review["trees"]))
        self.job.review = Review.stored(review)
        ctl.data["evidence"] = {"checks": {"result": {"full": True}}, "review": {"result": review}}

    def unpushed_merge_publication(self):
        ctl = self.controller
        self.assertIsNone(ctl.prepare())
        self.arrange_branch_publication()
        c, = self.job.checkouts
        publication = {"id": "publish", "op": "publication.request", "request": {}, "state": "accepted"}
        return ctl, c, publication

    def test_retarget_after_publication_starts_blocks_the_unpushed_merge(self):
        ctl, c, publication = self.unpushed_merge_publication()

        def check_remote(src, branch):
            if remote.call_count == 2:
                self.prs[c.pr]["baseRefName"] = "release"
            return self.head

        with (mock.patch.object(workspace, "remote_head", side_effect=check_remote) as remote,
              mock.patch.object(util, "sh", side_effect=AssertionError("unexpected push")) as push):
            orchestration.Controller.dispatch(ctl, publication)

        self.assert_retargeted(ctl.ending, c.pr)
        self.push.assert_called_once()
        push.assert_not_called()
        self.assertNotIn("publication_intent", ctl.data)

    def test_retarget_during_network_backoff_stops_the_retry_push(self):
        from arete import outbox, send_push

        ctl, c, publication = self.unpushed_merge_publication()
        push = mock.Mock(side_effect=send_push.PushUnsure("connection reset"))
        with (mock.patch.object(workspace, "remote_head", return_value=self.head),
              mock.patch.object(send_push, "push_pr_branch", side_effect=push),
              redirect_stdout(StringIO()),
              self.assertRaisesRegex(workspace.RunFailed, "the push to fixture/primary failed")):
            orchestration.Controller.dispatch(ctl, publication)

        push.assert_called_once()
        self.assertEqual(c.lease, self.head)
        items = [it for it in outbox.list_items() if it["kind"] == "push"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["state"], "approved")

    def test_retarget_before_a_catch_up_push_stops_the_git_command(self):
        ctl = self.controller
        self.assertIsNone(ctl.prepare())
        c, = self.job.checkouts
        self.prs[c.pr].update(headRefOid=self.head, isDraft=False)

        def remote_head(src, branch):
            self.prs[c.pr]["baseRefName"] = "release"
            return self.head

        with (mock.patch.object(pipeline, "git", return_value="") as git,
              mock.patch.object(workspace, "remote_head", side_effect=remote_head),
              self.assertRaisesRegex(orchestration.RetargetedPR, "from `main` to `release`")):
            pipeline.push_caught_up_head(self.job.b, c, self.job.branch, "catch-up-head",
                                         check_targets=self.job.check_publication_targets)
        git.assert_called_once_with(["diff", "--cached", "--name-only"], c.wt)
        self.assertEqual(self.pr_details.call_args_list, [mock.call(c.pr)] * 3)

    def assert_retargeted(self, ending, pr):
        self.assertEqual((ending[0], ending[2]), ("failed", pr))
        self.comment.assert_called_once()
        url, body = self.comment.call_args.args
        self.assertEqual(url, pr)
        self.assertIn("from `main` to `release`", body)

    def test_rerun_alone_runs_selected_checks_on_the_retained_head(self):
        self.rerun_saved_checks()

    def test_rerun_alone_refuses_a_dirty_excluded_sibling_before_checks(self):
        self.rerun_saved_checks(dirty_sibling=True)

    def rerun_saved_checks(self, *, dirty_sibling=False):
        c, ctl = self.checkout, self.controller
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        owner = sibling.wt / "owner.txt"
        if dirty_sibling:
            owner.write_text("closed sibling owner edit")
            workspace.uncommitted.side_effect = lambda wt: [owner.name] if wt == sibling.wt else []
        ctl.data["prepared"]["closed_prs"] = [sibling.pr]
        self.config.write_text(self.deny + '\n[checks]\nlint = "verify retained tree"\nslow = "run full checks"\n')
        (c.wt / "file.txt").write_text("retained version")
        self.advance(c, conflict=True)
        self.worker.update(id="saved-checks", op="checks.run", state="succeeded", request={"scope": "quick"})
        self.run.action, self.run.action_only = self.worker["id"], True
        rerun = {**self.worker, "id": "rerun-checks", "state": "accepted"}
        self.enterContext(mock.patch.object(ledger, "snapshot", return_value={"version": 1}))
        self.enterContext(mock.patch.object(ledger, "begin", return_value="rerun-turn"))
        self.enterContext(mock.patch.object(ctl, "fingerprint", return_value="retained-tree"))
        self.enterContext(mock.patch.object(ctl, "decide", side_effect=AssertionError("unexpected decision")))

        def accept(lease, turn, version, response, limit):
            self.assertEqual(response["calls"], [{"op": "checks.run", "args": {"scope": "quick"}}])
            self.actions.return_value.append(rerun)
            return [rerun]

        def check(command, cfg, repo, *, cwd, timeout):
            self.assertEqual((command, cwd), ("verify retained tree", self.ws))
            self.assertEqual(self.heads[c.wt], self.head)
            self.assertEqual((cwd / c.dir / "file.txt").read_text(), "retained version")
            self.assertEqual([checkout.wt for checkout in self.job.checkouts], [c.wt])
            if dirty_sibling:
                owner.write_text("regenerated by the check")
            return subprocess.CompletedProcess([], 0, "", "")

        def read_index(args, cwd):
            self.assertEqual((args, cwd), (["ls-files", "--stage", "-v", "-z"], c.wt))
            return b""

        def transition(lease, action, state, result):
            self.assertEqual(action, rerun["id"])
            rerun.update(state=state, result=result)

        self.transition.side_effect = transition
        self.enterContext(mock.patch.object(ledger, "accept", side_effect=accept))
        self.dispatch.side_effect = lambda action: orchestration.Controller.dispatch(ctl, action)
        with (mock.patch.object(ctl, "atomic", side_effect=lambda _, **kw: flows.checks(ctl.flow, **kw)),
              mock.patch.object(pipeline.Build, "restage", return_value=pipeline.Staged(counts={"file.txt": 1})),
              mock.patch.object(pipeline, "check_lane", return_value=nullcontext()),
              mock.patch.object(factory, "fingerprint", return_value="retained-tree"),
              mock.patch.object(util, "git", side_effect=self.git),
              mock.patch.object(util, "git_bytes", side_effect=read_index),
              mock.patch.object(pipeline, "untracked_by_dir", return_value={}),
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(pipeline.environment, "sh", side_effect=check) as checks):
            ending = ctl.drive()

        if dirty_sibling:
            self.assertEqual(owner.read_text(), "closed sibling owner edit")
            self.assertEqual((ending[0], ending[2]), ("failed", c.pr))
            self.assertIn(sibling.github, ending[1])
            self.comment.assert_called_once()
            self.assertEqual(self.comment.call_args.args, (c.pr, ending[1]))
            self.dispatch.assert_not_called()
            checks.assert_not_called()
        else:
            self.assertEqual(ending, ("step", "rerun-checks succeeded; dependent evidence must be refreshed", ""))
            checks.assert_called_once()
            self.dispatch.assert_called_once_with(rerun)
        self.pr_details.assert_not_called()
        self.fetch.assert_not_called()
        self.merge.assert_not_called()
        self.resolver.assert_not_called()

    def test_merging_away_a_deny_rule_stops_before_dispatch(self):
        c = self.checkout
        self.advance(c)

        def merge(*args, **kwargs):
            self.start_merge(*args, **kwargs)
            self.config.write_text("")

        self.merge.side_effect = merge
        with self.assertRaisesRegex(workspace.RunFailed, "PolicyChanged: worker policy changed after action acceptance"):
            self.controller.drive()
        self.assertEqual(self.heads[c.wt], "merged-head")
        self.assertIn("owner-only.txt", diffguard.denied_paths(self.job.layer))
        self.dispatch.assert_not_called()
        self.saved.assert_not_called()

    def test_conflicting_merge_checks_the_policy_before_starting_the_resolver(self):
        c = self.checkout
        self.advance(c, conflict=True)

        def merge(*args, **kwargs):
            self.config.write_text("")
            self.start_merge(*args, **kwargs)

        self.merge.side_effect = merge
        with self.assertRaisesRegex(workspace.RunFailed, "PolicyChanged: worker policy changed after action acceptance") as held:
            self.controller.drive()
        self.assertEqual(held.exception.recovery, {"reason": "policy-changed"})
        self.abort.assert_called_once_with(c.wt)
        self.assertEqual(self.heads[c.wt], self.head)
        self.resolver.assert_not_called()
        self.dispatch.assert_not_called()
        self.saved.assert_not_called()

    def test_real_conflict_aborts_when_the_base_merge_removes_a_deny_rule(self):
        c, _ = self.real_checkout("conflict")
        layer = c.wt / ".agents"
        self.run.repo = replace(self.run.repo, layer=layer)
        self.controller.data["prepared"]["layer"] = str(layer)
        self.controller.data["worker_trees"].clear()

        with (mock.patch.object(workspace, "fetch"),
              mock.patch.object(pipeline, "check_merge_paths"),
              self.assertRaisesRegex(workspace.RunFailed, "PolicyChanged: worker policy changed after action acceptance")):
            self.controller.drive()

        self.assertEqual(self.fixture_git(c.wt, "rev-parse", "HEAD").strip(), c.lease)
        self.assertFalse((c.wt / ".git" / "MERGE_HEAD").exists())
        self.assertEqual((layer / "config.toml").read_text(), self.deny)
        self.resolver.assert_not_called()
        self.dispatch.assert_not_called()

    def test_policy_change_in_a_sibling_stops_before_resolving_the_first_checkout(self):
        sibling = self.add_sibling(8)
        layer = sibling.wt / ".agents"
        layer.mkdir()
        policy = layer / "config.toml"
        policy.write_text(self.deny)
        self.run.repo = replace(self.run.repo, layer=layer,
                                parts=[*self.run.repo.parts, config.Part(sibling.dir, sibling.github)])
        self.controller.data["prepared"]["layer"] = str(layer)
        self.advance(self.checkout, conflict=True)
        self.advance(sibling)

        def merge(run_id, checkout, commit, ref, *, overwrite_ignore):
            self.start_merge(run_id, checkout, commit, ref, overwrite_ignore=overwrite_ignore)
            if checkout.github == sibling.github:
                policy.write_text("")

        self.merge.side_effect = merge
        with self.assertRaisesRegex(workspace.RunFailed, "PolicyChanged: worker policy changed after action acceptance"):
            self.controller.drive()

        self.resolver.assert_not_called()
        self.dispatch.assert_not_called()

    def test_policy_change_on_answered_pr_repair_without_feedback_starts_fresh_at_next_poll(self):
        ctl = self.controller
        state = self.ws.parent / "poll-state"
        state.mkdir()
        self.enterContext(mock.patch.multiple(paths, STATE_DIR=state, DB_FILE=state / "arete.db",
                                              RUNS_DIR=state / "runs", LOCKS_DIR=state / "locks",
                                              WORKTREES_DIR=state / "worktrees", LOG_DIR=state / "logs"))
        paths.ensure_dirs()
        uri = f"file:{state.as_posix()}?mode=memory&cache=shared"
        self.enterContext(closing(sqlite3.connect(uri, uri=True)))
        paths.DB_FILE.touch()
        self.enterContext(mock.patch.object(dbstats.Timing, "finished"))
        self.enterContext(mock.patch.object(db, "connect_db", side_effect=lambda *_a, **_kw: sqlite3.connect(uri, uri=True)))
        with redirect_stdout(StringIO()):
            db.migrate()
        self.ws = self.job.ws = paths.WORKTREES_DIR / "fixture-7"
        self.checkout = c = self.add_checkout("primary", 7)
        ctl.data["prepared"]["checkouts"] = [c.to_row()]
        sibling = self.add_sibling(8, base="deleted-base", state="CLOSED")
        self.config = self.ws / ".agents" / "config.toml"
        self.config.parent.mkdir()
        self.config.write_text(self.deny)
        ctl.data["prepared"]["layer"] = str(self.config.parent)
        layer = config.load_layer(self.config.parent)
        self.job.use_layer(layer)
        old_lineage, _ = ctl.lineage()
        ctl.data.update(old_lineage)
        self.assertIn("owner-only.txt", diffguard.denied_paths(layer))
        self.advance(c)

        def merge(run_id, checkout, commit, ref, *, overwrite_ignore):
            if run_id == self.run.id:
                self.start_merge(run_id, checkout, commit, ref, overwrite_ignore=overwrite_ignore)
            else:
                self.assertEqual(run_id, "fresh-run")
                self.assertTrue(overwrite_ignore)
                self.heads[checkout.wt] = "merged-head"
            self.config.write_text("")

        self.merge.side_effect = merge
        why = "PolicyChanged: worker policy changed after action acceptance"
        repo = self.run.repo = replace(self.run.repo, path=c.src.parent, github=c.github, pipeline=True, tracker="github")
        repo.parts.append(config.Part(sibling.dir, sibling.github))
        self.run.alone = False
        cfg = config.Config(repos=[repo], replay=config.ReplayConfig(all=True))
        self.run.tracker = tracker.for_ticket(cfg, repo, self.run.tid)
        ctl.data["prepared"]["ticket"].update(id=self.run.tid, ref=self.run.ref)
        repo.layer_dir.mkdir(parents=True)
        (repo.layer_dir / "config.toml").write_text(self.deny)
        labels = {"agent", "agent:running"}

        def issue(_repo, number):
            return {"number": number, "state": "OPEN", "title": "Revise the PR", "author": {"login": "fixture"},
                    "labels": [{"name": name} for name in sorted(labels)]}

        def edit_labels(_repo, _number, *, add=(), remove=(), **_kw):
            labels.difference_update(remove)
            labels.update(add)

        api = support.parentless_github_issue(repo.github, self.run.tid, issue)
        self.enterContext(mock.patch.multiple(gh, issue=issue, issue_labels=edit_labels, issue_comment=mock.DEFAULT,
                                              api_create_comment=mock.Mock(return_value=("1", "url")),
                                              gh_json=mock.Mock(side_effect=api),
                                              find_issue_comment_marker=mock.Mock(return_value=""),
                                              ensure_label=mock.Mock(return_value=""),
                                              issues=lambda r, label, **kw: [issue(r, 7)] if label in labels else []))
        self.enterContext(mock.patch.object(codebase, "STAMP", "same-engine"))
        self.enterContext(mock.patch.object(pipeline, "write_report"))
        support.start_pipeline(run_id="prior-run", repo=repo.name, issue=self.run.tid)
        self.run.repairs = "repair-source"
        support.start_pipeline(run_id=self.run.repairs, repo=repo.name, issue=self.run.tid)
        record.settle(self.run.repairs, "pr", pr_url=c.pr, branch="revision")
        record.settle("prior-run", "needs-info", summary="Keep the edit?", branch="revision")
        self.run.answering = pipeline.run_store.run_get("prior-run")
        self.run.answers_due = [{**owner_asks.text_ask("Keep the edit?"), "answers": [{"text": "Keep it"}],
                                 "status": "answered", "run": "prior-run", "id": "ask", "step": "orchestrate"}]
        ctl.data["repair_source"] = self.run.repairs
        source = orchestration.repairs.Source(self.run.repairs, "revision", [c.pr], Review.stored({}), "", "", "", "")
        self.enterContext(mock.patch.object(orchestration.repairs, "source", return_value=source))
        self.enterContext(mock.patch.object(orchestration.repairs, "matched_head", return_value=self.head))
        support.start_pipeline(run_id=self.run.id, repo=repo.name, issue=self.run.tid)

        def finish(flow, ending, **fields):
            said = flows.respond(flow, ending, **fields).data
            return said["status"], said["summary"], said["pr_url"]

        ending = ("failed", why, "")
        recovery = {"reason": "policy-changed", "branch": "revision", "closed_checkouts": [sibling.to_row()]}
        with mock.patch.object(flows, "finish", side_effect=finish) as respond:
            self.assertEqual(flows.driven(ctl.flow, lambda _: ctl.drive()), ending)
        respond.assert_called_once_with(ctl.flow, "failed", why=why, detail="", recovery=recovery)
        self.assertEqual(self.heads[c.wt], "merged-head")
        self.assertIn("owner-only.txt", diffguard.denied_paths(self.job.layer))
        self.assertEqual(ctl.data["policy_sha"], old_lineage["policy_sha"])
        self.dispatch.assert_not_called()
        self.saved.assert_not_called()
        pipeline.settle_run(self.run, *ending, restarting=False, flow=None)
        from arete import outbox

        outbox.send_due()
        failed = pipeline.run_store.newest_live_whole_run(repo.name, self.run.tid)
        self.assertEqual((failed["summary"], failed["engine_sha"]), (why, codebase.STAMP))
        self.assertEqual([row["pr_url"] for row in pipeline.task_store.open_pr_runs(repo.name, self.run.tid)], [c.pr])
        self.assertEqual(pipeline.pending_feedback(repo.name, self.run.tid), [])
        self.assertIn(self.run.tracker.label_name("failed"), labels)
        preview = support.start_pipeline(run_id="newer-preview", repo=repo.name, issue=self.run.tid, dry_run=True)
        record.settle(preview, "dry-run")
        self.assertEqual(pipeline.run_store.newest_whole_run(repo.name, self.run.tid)["id"], preview)
        self.assertEqual(pipeline.run_store.newest_live_whole_run(repo.name, self.run.tid)["id"], failed["id"])

        def add_worktree(checkout, branch, start):
            self.assertEqual((checkout.wt, branch, start), (c.wt, "revision", "origin/revision"))
            self.assertFalse((c.wt / ".git").exists())
            (c.wt / ".git").touch()
            self.heads[c.wt] = self.head
            self.config.write_text(self.deny)

        def worktree_git(args, cwd, *, check=True):
            if args[:2] == ["worktree", "remove"]:
                self.assertEqual((args, cwd), (["worktree", "remove", "--force", "--", str(c.wt)], c.src))
                self.assertTrue(check)
                (c.wt / ".git").unlink()
                return ""
            if args == ["rev-list", "--count", "HEAD", "--not", "--remotes=origin"]:
                return "0"
            return self.git(args, cwd)

        def start(repo_name, tid):
            command = [repo.name, self.run.tid]
            self.assertEqual(pipeline.run_command(repo_name, tid), command)
            with (mock.patch.object(pipeline, "pending_feedback", return_value=[{"pr_url": c.pr}]),
                  mock.patch.object(pipeline, "recorded_path", return_value="orchestrate")):
                self.assertEqual(pipeline.run_command(repo_name, tid), command)
            fresh = pipeline.Run(id="fresh-run", repo=repo, tracker=self.run.tracker, tid=tid, path="orchestrate",
                                 dir=self.run.dir / "fresh")
            fresh.dir.mkdir()
            support.start_pipeline(run_id=fresh.id, repo=repo_name, issue=tid)
            flow = flows.start(cfg, fresh, failed)
            self.assertEqual(flow.ctx.ws, self.ws)
            self.actions.return_value = []
            with (mock.patch.object(workspace, "kept_work", wraps=self.kept_work) as kept,
                  mock.patch.object(workspace, "note_made", side_effect=self.workspace_git["note_made"]),
                  mock.patch.object(workspace, "kept_onto", side_effect=self.workspace_git["kept_onto"]),
                  mock.patch.object(workspace, "untracked_files", return_value=set()),
                  mock.patch.object(workspace, "ignored_files", return_value=[]),
                  mock.patch.object(workspace, "add_worktree", side_effect=add_worktree) as add,
                  mock.patch.object(workspace, "git", side_effect=worktree_git),
                  mock.patch.object(gh, "default_branch", return_value="main"),
                  mock.patch.object(gh, "open_pr_url", return_value=c.pr) as open_pr,
                  mock.patch.object(workspace, "remote_head", return_value=self.head),
                  mock.patch.object(util, "git", side_effect=self.git)):
                workspace.note_made(*self.run.workspace, excluded=self.run.closed_checkout_paths)
                controller = orchestration.Controller(flow)
                self.assertIsNone(controller.prepare())
            kept.assert_called_once()
            self.assertEqual(kept.call_args.kwargs["excluded"], {sibling.wt})
            add.assert_called_once()
            open_pr.assert_called_once_with(c.github, "revision")
            self.assertEqual(fresh.closed_checkout_paths, {sibling.wt})
            self.assertEqual([checkout.wt for checkout in controller.job.checkouts], [c.wt])
            self.assertTrue((sibling.wt / ".git").exists())
            self.assertFalse(flow.continues)
            self.assertNotIn("owner-only.txt", diffguard.denied_paths(controller.job.layer))
            self.assertEqual(controller.data["policy_sha"], controller.policy_sha())
            self.assertNotEqual(controller.data["policy_sha"], old_lineage["policy_sha"])
            self.assertEqual(controller.data["prepared"]["checkouts"][0]["base_commit"], self.tips[c.src])
            self.assertNotIn(self.run.tracker.label_name("failed"), labels)

        def launch_pending(repo, tid, launch):
            with launch_lease.acquiring(repo, tid):
                return launch()

        with (mock.patch.object(config, "load", return_value=cfg),
              mock.patch.object(pipeline, "wanted", return_value=pipeline.ORCHESTRATED),
              mock.patch.object(pipeline, "adw_command", side_effect=lambda *args: list(args)),
              mock.patch.object(tasks, "spawn_pending", side_effect=launch_pending),
              mock.patch.object(tasks, "spawn_queued", side_effect=launch_pending),
              mock.patch.object(poll, "spawn_run", side_effect=lambda repo_name, tid, *, run_id="": start(repo_name, tid)) as spawn,
              mock.patch.multiple(poll, network_up_or_skip=mock.Mock(return_value=True),
                                  settle_abandoned_runs=mock.DEFAULT, sync_labels=mock.DEFAULT,
                                  retry_scratch=mock.DEFAULT, mark_loop=mock.DEFAULT),
              mock.patch.multiple(outcomes, sync_outcomes=mock.DEFAULT, sync_moves=mock.DEFAULT,
                                  sync_landings=mock.DEFAULT), redirect_stdout(StringIO()) as output):
            self.assertEqual(poll.poll(), 0, output.getvalue())
        spawn.assert_called_once_with(repo.name, self.run.tid, run_id=mock.ANY)
        self.assertEqual(self.merge.call_count, 2)


class PublicationFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._seed_repo = Path(tempfile.mkdtemp(prefix="arete-pub-seed-"))
        cls.addClassCleanup(shutil.rmtree, cls._seed_repo, ignore_errors=True)
        cls.create_repository(cls._seed_repo)

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        state_root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(state_root))
        paths.LOCKS_DIR.mkdir(parents=True, exist_ok=True)
        db.migrate()
        self.file = self.root / "file.txt"
        shutil.copytree(self._seed_repo, self.root, dirs_exist_ok=True)
        self.checkout = workspace.Checkout("", "fixture/repo", self.root, self.root, "main")
        self.controller = orchestration.Controller.__new__(orchestration.Controller)
        run = mock.Mock(id="fixture-run", environment_release="", dry_run=False)
        self.build = pipeline.Build(cfg=config.Config(), run=run, ticket=mock.Mock(), ws=self.root,
                                    checkouts=[self.checkout], layer=config.RepoLayer(dir=self.root), timeout=0,
                                    workspace="fixture", tools=[], deny=[])
        self.controller.run = run
        self.controller.job = SimpleNamespace(b=self.build, checkouts=[self.checkout], verified=verify.Verified("pass"),
                                              check_publication_targets=None, recovery_publication=None)
        self.controller.lease, self.controller.ending, self.controller.workers = "fixture-lease", None, {}
        self.controller.data = {"acceptance": "task", "evidence": {"checks": {"result": {"full": True}}}}
        self.controller.current = mock.Mock(return_value=True)
        self.controller.policy_sha = mock.Mock(return_value="policy")
        self.controller.persist = mock.Mock()
        self.controller.atomic = mock.Mock()
        self.action = {"id": "d0001-0", "op": "publication.request", "state": "accepted", "request": {}}
        self.transition = self.enterContext(mock.patch.object(ledger, "transition", wraps=ledger.transition,
                                                              return_value=None))
        self.enterContext(mock.patch.object(pipeline.record, "mark"))
        self.write_run_line = orchestration.run_lines.write
        self.enterContext(mock.patch.object(orchestration.run_lines, "write"))

    @staticmethod
    def create_repository(root):
        def git(*args):
            util.git(list(args), root)

        git("init", "-q", "--template=", "-b", "main")
        (root / "file.txt").write_text("base\n")
        git("add", "--", "file.txt")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
            "-c", "commit.gpgSign=false", "commit", "-qm", "base")
        git("update-ref", "refs/remotes/origin/main", "HEAD")

    def git(self, *args):
        return util.git(list(args), self.root).strip()

    def commit(self, subject, *files):
        self.git("add", "--", *(files or ("file.txt",)))
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                 "-c", "commit.gpgSign=false", "commit", "-qm", subject)

    def record_pushed_head(self):
        self.file.write_text("implementation\n")
        self.commit("implementation")
        self.checkout.note_pushed_head(self.git("rev-parse", "HEAD"))
        self.checkout.pr = "https://github.com/fixture/repo/pull/7"
        self.controller.data["publication"] = {"heads": {self.checkout.github: self.checkout.lease}}

    def publication_job(self, repo, branch, *, verified, carried=False, continues="", stamp=True):
        c, controller, b = self.checkout, self.controller, self.build
        run = controller.run
        run.configure_mock(dir=self.root, tid="7", repairs="", feedback=[], feedback_prs=[], facts={}, story=[],
                           resolved_settings={}, repo=repo, waiting=mock.Mock(return_value=nullcontext()))
        run.tracker.pr_link.return_value = "Closes #7"
        run.tracker.pr_title.return_value = "Edit fixture"
        b.ticket = tracker.Ticket("7", "#7", "Edit fixture")
        run.layer = b.layer
        job = flows.Job(b.cfg, run, c.wt, ticket=b.ticket, branch=branch, checkouts=[c], layer=b.layer, built=b,
                        slot=mock.Mock(), carried=carried, continues=continues, verified=verified,
                        review=Review.stored({"verdict": "approve"}))
        flow = SimpleNamespace(ctx=job, skipped=0)
        flow.run = lambda name, args, kw: getattr(flows, name)(flow, *args, **kw)
        flow.step = lambda name, **kw: flow.run(name, (), kw)
        controller.job, controller.flow = job, flow
        controller.catalog = mock.Mock(context={}, protocol=orchestration.PROTOCOL, operations=OPERATIONS)
        del controller.atomic, controller.current
        controller.executing = "prior-action"
        if stamp:
            controller.stamp("checks", {"full": True})
            controller.stamp("review", job.review.asdict())
        return job

    def execute_check(self, command, _cfg, _repo, *, cwd, timeout):
        return subprocess.run(["/bin/sh", "-c", command], cwd=cwd, timeout=timeout or CHILD_HANG_TIMEOUT,
                              capture_output=True, text=True)

    def use_fixture_checks(self):
        self.enterContext(mock.patch.object(pipeline, "check_lane", return_value=nullcontext()))
        self.enterContext(mock.patch.object(pipeline.environment, "sh", side_effect=self.execute_check))


class SigtermKeepWorkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from functools import cache
        from inspect import getsource
        from textwrap import dedent

        from arete.store import migrations

        source = dedent(getsource(cls.run_ticket)).removeprefix("@staticmethod\n")
        cls.child_script = """\
import os, signal, subprocess, sys
from contextlib import nullcontext
from functools import cache
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from arete.store import migrations
migrations.owners = cache(migrations.owners)
from arete import config, flows, orchestration, pipeline, record, runlimits, util, workspace
from arete.store import orchestration as ledger, runs as run_store, tasks as task_store
""" + source + "\nraise SystemExit(run_ticket(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]))"

        seed = Path(tempfile.mkdtemp(prefix="arete-sigterm-seed-")).resolve()
        cls.addClassCleanup(shutil.rmtree, seed, ignore_errors=True)
        cls.source = seed / "source"
        cls.source.mkdir()
        env = cls.fixture_env(seed)
        with mock.patch.dict(os.environ, {k: env[k] for k in ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM")}):
            PublicationFixture.create_repository(cls.source)
            cls.initial_head = util.git(["rev-parse", "HEAD"], cls.source).strip()
        state = seed / "state"
        cls.seed_db = state / "arete.db"
        with (mock.patch.multiple(paths, STATE_DIR=state, DB_FILE=cls.seed_db, RUNS_DIR=state / "runs",
                                  LOCKS_DIR=state / "locks", WORKTREES_DIR=seed / "worktrees", LOG_DIR=seed / "logs"),
              mock.patch.object(migrations, "owners", cache(migrations.owners)),
              redirect_stdout(StringIO())):
            support.seed_db(state, db_file=cls.seed_db)

    @staticmethod
    def fixture_env(root):
        env = {**os.environ, "ARETE_CONFIG_DIR": str(root / "config"), "ARETE_STATE_DIR": str(root / "state"),
               "ARETE_LOG_DIR": str(root / "logs"), "ARETE_WORKTREES_DIR": str(root / "worktrees"),
               "ARETE_DESKTOP_NOTIFY": "0", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
        env.pop(paths.SCRATCH_ENV, None)
        return env

    def setUp(self):
        self.root = self.make_checkout()
        self.wt = self.root / "ticket"
        self.state = self.root / "state"
        self.env = self.fixture_env(self.root)
        self.enterContext(mock.patch.multiple(paths, STATE_DIR=self.state, DB_FILE=self.state / "arete.db",
                                              RUNS_DIR=self.state / "runs", LOCKS_DIR=self.state / "locks"))
        self.checkout = workspace.Checkout("", "fixture/repo", self.source, self.wt, "main")

    def make_checkout(self):
        root = Path(tempfile.mkdtemp(prefix="arete-sigterm-test-")).resolve()
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        state = root / "state"
        state.mkdir()
        shutil.copyfile(self.seed_db, state / "arete.db")
        util.git(["worktree", "add", "-qb", root.name, str(root / "ticket")], self.source, env=self.fixture_env(root))
        return root

    def git(self, *args):
        return util.git(list(args), self.wt, env=self.env).strip()

    @staticmethod
    def run_ticket(root, source, case):
        from arete import environment_gaps
        from arete.store import db as _db

        _db.mark_writer(True)

        wt = root / "ticket"
        repo = config.Repo("fixture", source, parts=[config.Part("", "fixture/repo")])
        cfg = config.Config(repos=[repo], max_parallel=1)
        layer = config.RepoLayer(repo.layer_dir, factory_path="classic", checks={"check": "write output"})
        tid = task_store.task_add(repo.name, "Edit files", "Fixture ticket")
        children = []
        set_handler = signal.signal
        keep = pipeline.keep_edits
        resetting = False

        def reset_at_finalization(signum, handler):
            nonlocal resetting
            if not resetting and signum == signal.SIGTERM and handler == signal.SIG_DFL:
                resetting = True
                signal.raise_signal(signal.SIGTERM)
            return set_handler(signum, handler)

        def signal_after_keep(run):
            keep(run)
            signal.raise_signal(signal.SIGTERM)

        def live_child():
            child = subprocess.Popen(["/bin/cat"], stdin=subprocess.PIPE,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            children.append(child)
            return child

        def check(*_args, **_kwargs):
            (wt / "check-output.txt").write_text("temporary check output\n")
            os.kill(os.getpid(), signal.SIGTERM)

        def catch_up(run, checkout):
            controller = orchestration.Controller.__new__(orchestration.Controller)
            controller.run = run
            controller.data = {"catch_up_hold": {"reason": "checks failed"}}
            controller.workers = {}
            controller.ending = None
            controller.job = SimpleNamespace(with_prs=[], b=SimpleNamespace(catch_ups=0), slot=None,
                                             branch="ticket", goal="goal", plan_text="plan", review=None,
                                             with_left=lambda text: text, check_publication_targets=None)

            def repair():
                try:
                    signal.raise_signal(signal.SIGTERM)
                finally:
                    signal.raise_signal(signal.SIGALRM)

            def restore_failure(*_args, **_kwargs):
                try:
                    signal.raise_signal(signal.SIGTERM)
                finally:
                    raise OSError("verifier restore failed")

            if case == "catch-up-parked":
                controller.prepare = repair
                return controller.drive()
            if case == "catch-up-close":
                controller.prepare = lambda: None
                controller.observe = dict
                controller.merge_lease = None
                controller.policy = config.Orchestration(max_decisions=1)
                controller.lease = ledger.acquire(run.id, "", controller.data)
                ledger.begin(controller.lease, {}, controller.policy.max_decisions)
                controller.workers["writer"] = SimpleNamespace(
                    receive=lambda: (), proc=live_child(), close=lambda: signal.raise_signal(signal.SIGTERM))
                run.enter("running")
                return controller.drive()
            with (mock.patch.object(pipeline, "catch_up_target", return_value=("base", "")),
                  mock.patch.object(pipeline, "catch_up_base", side_effect=restore_failure)):
                failure = controller.catch_up(checkout)
            controller.settle_publication_failure(failure)
            return controller.ending or ("failed", failure["error"], "")

        def collision(run, checkout):
            checkout.lease, tree = util.git(["rev-parse", "HEAD", "HEAD^{tree}"], wt).splitlines()
            prior_review = pipeline.Review(verdict="approve", trees={"": tree})
            build = SimpleNamespace(run=run, layer=layer, ticket=None, checked={}, report="", staged={})
            log = run.log

            def log_collision(message):
                if message.startswith("automerge: catch-up failed: the merge would overwrite untracked file"):
                    assert not run.catch_up_preserved
                    signal.raise_signal(signal.SIGTERM)
                log(message)

            (wt / "collision.txt").write_text("preexisting file\n")
            with (mock.patch.object(run, "log", log_collision),
                  mock.patch.object(pipeline, "merge_moved_bases",
                                    side_effect=pipeline.CatchUpPathCollision("collision.txt", "untracked"))):
                return pipeline.catch_up_base(build, checkout, "ticket", "moved-base", "goal", "plan", prior_review)

        def work(_cfg, run, _slot):
            (root / "run-id").write_text(run.id)
            checkout = workspace.Checkout("", "fixture/repo", source, wt, "main")
            pipeline.claim_workspace(run, wt, [checkout])
            if case == "collision":
                return collision(run, checkout)
            (wt / "file.txt").write_text("tracked edit\n")
            (wt / "new.txt").write_text("new file\n")
            if case == "finalization-reset":
                record.ask_stop(run.id)
                return "failed", "fixture ended", ""
            if case in {"catch-up-parked", "catch-up-park-result", "catch-up-close"}:
                return catch_up(run, checkout)
            if case == "stopped":
                record.ask_stop(run.id)
            elif case == "child":
                live_child()
            elif case == "park":
                raise runlimits.Parked("budget exhausted")
            try:
                if case == "check":
                    pipeline.run_checks(layer, wt, [wt], run, 2)
                else:
                    os.kill(os.getpid(), signal.SIGTERM)
            finally:
                if case == "unwind":
                    (root / "release-result").write_text(str(pipeline.release_workspace(run, wt, [checkout])))
                    raise RuntimeError("cleanup failed after releasing the workspace")
                if case == "second":
                    (root / "unwinding").touch()
                    os.kill(os.getpid(), signal.SIGTERM)

        def resume(flow):
            run = flow.ctx.run
            (root / "run-id").write_text(run.id)
            checkout = workspace.Checkout("", "fixture/repo", source, wt, "main")
            if case == "reconcile":
                ledger.acquire(run.id, flow.continues, {})
            pipeline.claim_workspace(run, wt, [checkout])
            if case == "verify-retry":
                (wt / "file.txt").write_text("setup edit\n")
            signal.raise_signal(signal.SIGTERM)

        script = None
        if case in {"reconcile", "verify-retry"}:
            from tests import support

            head = util.git(["rev-parse", "HEAD"], wt).strip()
            pr = "https://github.com/fixture/repo/pull/1"
            previous = support.start_pipeline(repo=repo.name, issue=tid, branch="ticket", pr_url=pr)
            if case == "reconcile":
                pending = {"action": "d0001-1", "pr": pr, "previous": "previous-head",
                           "head": head, "base": "base", "verified": {}, "review": {}}
                ledger.acquire(previous, "", {"mode": "orchestrate",
                                              "publication_intent": {"phase": "publish", "catch_up": pending}})
                record.move(previous, "interrupted", ("running",))
                (wt / "personal.txt").write_text("added between runs\n")
                script = pipeline.Script("orchestrate", resume, continues=previous)
            else:
                run_store.save_environment_hold(previous, [("fixture/repo", 1, pr, head)])
                record.move(previous, "pr", ("running",))
                script = pipeline.Script("classic", resume, continues=previous, again="verify",
                                         environment_release="live-release")

        with (mock.patch.object(config, "load", return_value=cfg),
              mock.patch.object(config, "load_layer", return_value=layer),
              mock.patch.multiple(pipeline.scratch, process_ids=dict, service_labels=dict),
              mock.patch.object(pipeline, "_run", side_effect=work),
              mock.patch.object(pipeline, "check_lane", return_value=nullcontext(())),
              mock.patch.object(pipeline.environment, "sh", side_effect=check),
              mock.patch.object(environment_gaps, "live_release", return_value="live-release"),
              mock.patch.object(environment_gaps, "confirmed_retry_gaps", return_value=(("fixture", 1),)),
              mock.patch.object(flows, "check_environment_workspace"),
              mock.patch.object(pipeline, "keep_edits", signal_after_keep) if case == "park" else nullcontext(),
              mock.patch.object(signal, "signal", reset_at_finalization) if case == "finalization-reset" else nullcontext()):
            return pipeline.run_issue(repo.name, tid, script=script)

    def run_child(self, root, case):
        return subprocess.run([sys.executable, "-c", self.child_script, str(root), str(self.source), case],
                              env=self.fixture_env(root), capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)

    def run_case(self, case, expected=-signal.SIGTERM):
        child = self.run_child(self.root, case)
        self.assertEqual(child.returncode, expected, child.stdout + child.stderr)
        run_id = (self.root / "run-id").read_text()
        self.assertEqual(run_store.run_get(run_id)["status"], "running" if expected == -signal.SIGTERM else "stopped")
        return run_id

    def assert_kept(self, run_id):
        head, subject, _, *changed = self.git("show", "--format=%H%n%s", "--name-only", "HEAD").splitlines()
        self.assertTrue(subject.startswith(f"wip: edits of arete run {run_id},"))
        self.assertEqual(changed, ["file.txt", "new.txt"])
        self.assertEqual((self.wt / "file.txt").read_text(), "tracked edit\n")
        self.assertEqual((self.wt / "new.txt").read_text(), "new file\n")
        self.assertEqual(self.git("status", "--porcelain"), "")
        made = workspace.made_before(self.wt)
        self.assertEqual(workspace.head_recorded(made, self.checkout), head)
        self.assertEqual(workspaces.open_for(self.wt.name)["owner_run"], run_id)

    def assert_not_kept(self, case, gate=""):
        run_id = self.run_case(case)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.initial_head)
        self.assertEqual(workspace.made_before(self.wt), {})
        self.assertEqual((self.wt / "file.txt").read_text(), "tracked edit\n")
        self.assertEqual((self.wt / "new.txt").read_text(), "new file\n")
        if gate:
            log = (self.state / "runs" / run_id / "run.log").read_text().splitlines()
            failed_gates = [line for line in log if "SIGTERM: did not keep work" in line]
            self.assertEqual(len(failed_gates), 1, failed_gates)
            self.assertIn(gate, failed_gates[0])
        return run_id

    def test_signal_during_check_keeps_run_edits_for_restart_and_refuses_later_file(self):
        self.assert_kept(self.run_case("check"))
        self.assertFalse((self.wt / "check-output.txt").exists())
        self.assertEqual(workspace.kept_checkout(self.wt, self.checkout, self.source, []), "")
        (self.wt / "personal.txt").write_text("added after the run died\n")
        why = workspace.kept_checkout(self.wt, self.checkout, self.source, [])
        self.assertIn("uncommitted edits that arete has no record of leaving there (personal.txt)", why)

    def test_signal_preserves_checkouts_excluded_from_the_final_save(self):
        workspaces.claim(self.wt, "fixture", "1", "previous-run", checkouts=[self.checkout])
        workspace.note_made(self.wt, [self.checkout])
        original_snapshot = workspace.made_before(self.wt)
        cases = (
            ("collision", self.root, "??", "collision.txt", "preexisting file\n"),
            ("reconcile", self.make_checkout(), "??", "personal.txt", "added between runs\n"),
            ("verify-retry", self.make_checkout(), " M", "file.txt", "setup edit\n"),
        )
        with ThreadPoolExecutor(max_workers=len(cases)) as pool:
            children = [pool.submit(self.run_child, root, case) for case, root, *_ in cases]
            for (case, root, status, name, contents), child in zip(cases, children, strict=True):
                with self.subTest(case=case):
                    result = child.result()
                    self.assertEqual(result.returncode, -signal.SIGTERM, result.stdout + result.stderr)
                    wt, env = root / "ticket", self.fixture_env(root)
                    self.assertEqual(util.git(["rev-parse", "HEAD"], wt, env=env).strip(), self.initial_head)
                    self.assertEqual(util.git(["status", "--porcelain"], wt, env=env), f"{status} {name}\n")
                    self.assertEqual((wt / name).read_text(), contents)
                    with mock.patch.multiple(paths, STATE_DIR=root / "state", DB_FILE=root / "state/arete.db"):
                        expected = original_snapshot if case == "collision" else {}
                        self.assertEqual(workspace.made_before(wt), expected)

    def test_unwind_error_blocks_release_and_keeping(self):
        self.assert_not_kept("unwind", "the termination exception did not survive unwinding")
        self.assertEqual((self.root / "release-result").read_text(), "False")

    def test_signal_after_park_commit_leaves_head_unrecorded(self):
        run_id = self.run_case("park")
        self.assertFalse((self.state / "runs" / run_id / "parked.json").exists())
        self.assertIn(f"wip: edits of arete run {run_id},", self.git("log", "-1", "--format=%s"))
        self.assertEqual(workspace.made_before(self.wt), {})
        self.assertIn("1 commit that are not on origin", workspace.kept_checkout(self.wt, self.checkout, self.source, []))

    def test_stop_signal_during_finalization_handler_reset_keeps_nothing(self):
        self.assert_not_kept("finalization-reset")

    def test_catch_up_budget_alarm_during_unwind_prevents_keeping(self):
        run_id = self.assert_not_kept("catch-up-parked", "the termination exception did not survive unwinding")
        self.assertFalse((self.state / "runs" / run_id / "parked.json").exists())

    def test_catch_up_publication_park_result_during_unwind_prevents_keeping(self):
        run_id = self.assert_not_kept("catch-up-park-result", "the termination exception did not survive unwinding")
        self.assertFalse((self.state / "runs" / run_id / "parked.json").exists())

    def test_signal_during_decision_limit_close_leaves_ticket_running_for_reaper(self):
        run_id = self.assert_not_kept("catch-up-close", "a child process is still alive")
        self.assertFalse((self.state / "runs" / run_id / "parked.json").exists())
        self.assertEqual(task_store.task_get(run_store.run_get(run_id)["issue"])["state"], "running")

    def test_live_child_prevents_keeping(self):
        self.assert_not_kept("child", "a child process is still alive")

    def test_merge_in_progress_prevents_keeping(self):
        git_dir = Path(self.git("rev-parse", "--absolute-git-dir"))
        merge_head = git_dir / "MERGE_HEAD"
        merge_head.write_text(self.initial_head + "\n")
        self.assert_not_kept("merge", "a Git operation is in progress")
        self.assertTrue(merge_head.exists())

    def test_requested_stop_still_settles_as_stopped(self):
        self.assert_kept(self.run_case("stopped", expected=1))

    def test_second_signal_kills_during_unwinding(self):
        self.assert_not_kept("second")
        self.assertTrue((self.root / "unwinding").exists())

    def test_zte_and_runs_without_a_workspace_use_default_death(self):
        for checkouts, zte_grant in ((None, False), ((self.wt, [self.checkout]), True)):
            with (self.subTest(workspace=bool(checkouts), zte_grant=zte_grant),
                  mock.patch.object(record, "stop_asked", return_value=False),
                  mock.patch.object(signal, "signal") as set_handler,
                  mock.patch.object(os, "kill") as kill):
                run = SimpleNamespace(id="fixture", workspace=checkouts, parking=False)
                pipeline.stop_on_term(run, zte_grant=zte_grant, finalizing=lambda: False)()
                set_handler.assert_called_once_with(signal.SIGTERM, signal.SIG_DFL)
                kill.assert_called_once_with(os.getpid(), signal.SIGTERM)


class AutomaticCIRerunFixture:
    hold_reason = "GitHub has no fully passing CI result for the verified head"

    def setUp(self):
        state_root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(state_root))
        paths.LOCKS_DIR.mkdir(parents=True, exist_ok=True)
        db.migrate()
        root = Path(".")
        self.checkout = workspace.Checkout("", "fixture/repo", root, root, "main",
                                           "https://github.com/fixture/repo/pull/7", "original-head")
        self.run = mock.Mock(dir=root, tid="7", dry_run=False, add_dirs=[], facts={}, feedback=[], repairs="",
                             environment_release=False, feedback_prs=[],
                             repo=SimpleNamespace(public=False, parts=[self.checkout]))
        self.run.waiting.return_value = nullcontext()
        self.run.settings.return_value = SimpleNamespace(tries=3)
        self.run.tracker.pr_link.return_value = ""
        self.build = pipeline.Build(cfg=config.Config(), run=self.run, ticket=tracker.Ticket("7", "#7", "Fixture"),
                                    ws=root, checkouts=[self.checkout], layer=config.RepoLayer(dir=root),
                                    timeout=0, workspace="fixture", tools=[], deny=[])
        self.slot = mock.Mock()
        self.failed = [self.job("checks", 101, "failure")]
        self.base_jobs = []
        self.rerun_jobs = [self.job("checks", 201, "success")]
        self.workflow_job_pages = None
        self.workflow_attempt = 1
        self.launched = False
        self.attempt_read = False
        self.attempt_error = None
        self.attempt_ready = False
        self.rerun_error = None
        self.workflow_pr = 7
        self.attempt_pr = 7
        self.workflow_head = ""
        self.workflow_branch = "fixture-branch"
        self.workflow_head_repo = self.checkout.github
        self.verdicts = {"checks": False}
        self.fix = mock.Mock(side_effect=self.judge)
        self.run.agent.side_effect = lambda *_args, **_options: self.judge()

        self.enterContext(mock.patch.object(gh, "gh", side_effect=self.command))
        self.enterContext(mock.patch.object(gh, "gh_json", side_effect=self.api))
        self.enterContext(mock.patch.object(gh, "pr_merge_details", side_effect=self.pr_details))
        self.enterContext(mock.patch.object(gh, "branch_sha", return_value="base-head"))
        self.enterContext(mock.patch.object(gh, "pr_body", return_value="Fixture PR"))
        self.body = self.enterContext(mock.patch.object(gh, "pr_edit_body"))
        self.comment = self.enterContext(mock.patch.object(gh, "pr_comment"))
        self.enterContext(mock.patch.object(
            gh,
            "api_create_comment",
            side_effect=lambda repo, number, body: (
                self.comment(f"https://github.com/{repo}/pull/{number}", body),
                ("1", f"https://github.com/{repo}/pull/{number}#issuecomment-1"),
            )[1],
        ))
        from arete import outbox

        real_report = pipeline.report_automerge
        real_catch_up_comment = pipeline.comment_catch_up_ci

        def report_and_flush(*a, **kw):
            res = real_report(*a, **kw)
            outbox.send_due()
            return res

        def catch_up_comment_and_flush(*a, **kw):
            res = real_catch_up_comment(*a, **kw)
            outbox.send_due()
            return res

        self.enterContext(mock.patch.object(pipeline, "report_automerge", side_effect=report_and_flush))
        self.enterContext(mock.patch.object(pipeline, "comment_catch_up_ci", side_effect=catch_up_comment_and_flush))
        self.enterContext(mock.patch.object(gh, "find_own_pr_comment", return_value=None))
        self.enterContext(mock.patch.object(ci, "SETTLE_SECONDS", 0))
        self.sleep = mock.Mock(side_effect=self.wait_for_attempt)
        self.enterContext(mock.patch.object(ci, "time", SimpleNamespace(monotonic=time.monotonic, sleep=self.sleep)))
        self.enterContext(mock.patch.object(ci, "failure_note", return_value="Fixture failure"))
        self.run_history = self.enterContext(mock.patch.object(factory, "chain", return_value=[]))
        self.enterContext(mock.patch.object(pipeline, "run_folder", return_value=root))
        self.enterContext(mock.patch.object(pipeline, "checkout_patch", return_value="fixture diff"))
        self.enterContext(mock.patch.object(pipeline, "merge_moved_bases_for_ci_fix", return_value=""))
        self.discard = self.enterContext(mock.patch.object(pipeline, "discard_edits"))
        self.push_fix = self.enterContext(mock.patch.object(pipeline, "push_ci_fix", side_effect=self.fixed))
        self.enterContext(mock.patch.object(pipeline, "merge_evidence_hold", return_value=""))
        self.enterContext(mock.patch.object(pipeline, "fetch_merge_base", return_value="base-head"))
        self.enterContext(mock.patch.object(pipeline, "has_merge_base", return_value=True))
        self.enterContext(mock.patch.object(pipeline, "note_review"))
        self.enterContext(mock.patch.object(pipeline, "publish_gate_evidence"))
        self.enterContext(mock.patch.object(pipeline.slots, "take_merge_lease", return_value=nullcontext()))
        self.enterContext(mock.patch.object(jev, "ready", return_value=True))
        self.merge = self.enterContext(mock.patch.object(pipeline, "screen_and_merge", return_value=""))

    def job(self, name, job, conclusion, *, run=456):
        return {"id": job, "name": name, "status": "completed", "conclusion": conclusion, "run_id": run,
                "html_url": f"https://github.com/fixture/repo/actions/runs/{run}/job/{job}",
                "head_sha": "original-head", "app": {"id": gh.GITHUB_ACTIONS_APP_ID, "slug": "github-actions"}}

    def check_permalink(self):
        self.failed[0].update(details_url=self.failed[0]["html_url"],
                              html_url="https://github.com/fixture/repo/runs/101")

    def pr_details(self, *args, **kwargs):
        return {"state": "OPEN", "isDraft": False, "headRefOid": self.checkout.lease,
                "baseRefName": self.checkout.base, "baseRefOid": "base-head", "mergeable": "MERGEABLE",
                "mergeStateStatus": "CLEAN"}

    def command(self, args, **kwargs):
        self.assertEqual(args, ["run", "rerun", "456", "--failed", "--repo", self.checkout.github])
        self.assertEqual(kwargs, {"write": True})
        if self.rerun_error:
            raise self.rerun_error
        self.assertFalse(self.launched)
        self.launched = True
        return ""

    def wait_for_attempt(self, _seconds):
        self.assertTrue(self.launched)
        self.assertEqual(self.sleep.call_count, 1)

    def api(self, args, **kwargs):
        endpoint = args[1]
        prefix = f"repos/{self.checkout.github}/"
        if endpoint.startswith(prefix + "commits/base-head/check-runs?"):
            return [{"check_runs": self.base_jobs}]
        if endpoint.startswith(prefix + "commits/fixed-head/check-runs?"):
            return [{"check_runs": self.rerun_jobs}]
        if endpoint.startswith(prefix + f"commits/{self.checkout.lease}/check-runs?"):
            latest = self.attempt_read or (self.launched and self.attempt_ready)
            return [{"check_runs": self.rerun_jobs if latest and "filter=latest" in endpoint else self.failed}]
        if endpoint.startswith(prefix + "commits/") and "/statuses?" in endpoint:
            return [[]]
        if endpoint == prefix + "pulls/7":
            return {"number": 7, "state": "open", "head": {"sha": self.checkout.lease, "ref": "fixture-branch",
                                                          "repo": {"full_name": self.checkout.github}}}
        if endpoint == prefix + "actions/runs/789":
            return {"id": 789, "head_sha": self.checkout.lease, "run_attempt": 1}
        if endpoint == prefix + "actions/runs/456":
            rerunning = self.sleep.called or (self.launched and self.attempt_ready)
            attempt = self.workflow_attempt + int(rerunning)
            passed = rerunning and all(j["conclusion"] == "success" for j in self.rerun_jobs)
            number = self.attempt_pr if self.launched else self.workflow_pr
            return {"id": 456, "head_sha": self.workflow_head or self.checkout.lease, "run_attempt": attempt, "run_number": 1,
                    "workflow_id": 1, "status": "completed", "conclusion": "success" if passed else "failure",
                    "event": "pull_request" if number else "push", "pull_requests": [{"number": number}] if number else [],
                    "head_branch": self.workflow_branch, "head_repository": {"full_name": self.workflow_head_repo},
                    "name": "Fixture CI",
                    "html_url": "https://github.com/fixture/repo/actions/runs/456"}
        if endpoint == prefix + "actions/runs/456/jobs?filter=all&per_page=100":
            self.assertEqual(args[2:], ["--paginate", "--slurp"])
            if self.workflow_job_pages is not None:
                return self.workflow_job_pages
            jobs = [{**job, "head_sha": self.checkout.lease, "run_attempt": 1}
                    for job in self.failed if job["run_id"] == 456]
            return [{"total_count": len(jobs), "jobs": jobs}]
        if endpoint == prefix + f"actions/runs/456/attempts/{self.workflow_attempt + 1}/jobs?per_page=100":
            if self.attempt_error:
                raise self.attempt_error
            self.attempt_read = True
            return [{"jobs": [{**job, "head_sha": self.checkout.lease} for job in self.rerun_jobs]}]
        if endpoint.startswith(prefix + "actions/runs?"):
            return [{"workflow_runs": []}]
        self.fail(f"unexpected GitHub endpoint {endpoint}")

    def judge(self, *_args):
        return Result(ok=True, structured={"checks": [
            {"name": check, "caused_by_pr": caused, "reason": "The runner timed out." if not caused else "The diff broke it."}
            for check, caused in self.verdicts.items()
        ], "summary": "Fixed the regression."})

    def fixed(self, b, branch, caused, names, n, *, review=None, goal="", patch_mode=False):
        self.assertEqual([red.check.name for red in caused], [name for name, caused in self.verdicts.items() if caused])
        b.staged = SimpleNamespace(changed=[self.checkout])
        self.checkout.note_pushed_head("fixed-head")

    def watch(self):
        return pipeline.watch_ci(self.build, self.slot, "fixture-branch", [self.checkout], [self.checkout], "", self.fix)

    def automerge_hold(self):
        hold = pipeline.try_automerge(self.build, self.checkout, verify.Verified("pass"), Review(), "")
        pipeline.report_automerge(self.run, self.checkout, hold)
        return hold

    def controller(self):
        controller = orchestration.Controller.__new__(orchestration.Controller)
        controller.run = self.run
        controller.job = SimpleNamespace(b=self.build, ws=self.build.ws, slot=self.slot, ticket=self.build.ticket,
                                         with_prs=[self.checkout], checkouts=[self.checkout], changed=[self.checkout],
                                         picked=list, verified=verify.Verified("pass"), review=Review("approve"),
                                         approval=None, draft_why="", build_summary="Fixture", run=self.run,
                                         prepared_feedback_prs=[], recovery_publication=None)
        controller.data = {"evidence": {"checks": {"result": {"full": True}}}}
        controller.workers = {}
        controller.ending = None
        controller.flow = mock.Mock()
        controller.catalog = mock.Mock(context={})
        controller.current = mock.Mock(return_value=True)
        controller.fingerprint = mock.Mock(return_value="published-tree")
        controller.validate_publication_diff = mock.Mock()
        controller.persist = mock.Mock()
        controller.atomic = mock.Mock(return_value=factory.Outcome("pass", data={"heads": {
            self.checkout.github: self.checkout.lease}}))
        controller.finish_publication = mock.Mock(return_value={"ending": "done"})
        controller.take_merge_lease = mock.Mock()
        return controller


class AutomaticCIRerunTests(AutomaticCIRerunFixture, unittest.TestCase):
    def test_unrelated_red_reruns_once_then_green_reaches_automerge(self):
        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_called_once()
        self.sleep.assert_called_once()
        self.fix.assert_called_once()
        self.discard.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.checkout.lease, "original-head")
        self.assertEqual(self.automerge_hold(), "")
        self.merge.assert_called_once()
        self.run.log.assert_any_call("ci: reran failed jobs for repo#7 checks: The runner timed out.")
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])
        self.assertIn("round 2 of 3", self.body.call_args.args[1])

    def test_second_red_at_same_head_keeps_the_existing_hold(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_called_once()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        self.assertIn(self.hold_reason, self.comment.call_args.args[1])

    def test_caused_red_uses_the_existing_fix_path(self):
        self.verdicts = {"checks": True}

        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_not_called()
        self.fix.assert_called_once()
        self.push_fix.assert_called_once()
        self.discard.assert_not_called()

    def test_case_colliding_jobs_cannot_share_an_unrelated_verdict(self):
        self.failed.insert(0, self.job("Checks", 100, "failure"))
        self.rerun_jobs.append(self.job("Checks", 200, "success"))
        self.verdicts = {"Checks": True, "checks": False}

        self.watch()
        gh.gh.assert_not_called()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft"):
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
        self.run.agent.assert_called_once()
        gh.gh.assert_not_called()

    def test_conflicting_verdicts_for_one_job_cannot_authorize_a_rerun(self):
        self.verdicts = {"repo#7 checks": False, "checks": True}

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_not_called()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_human_rerun_supersedes_old_failure_and_preserves_carried_failure(self):
        self.workflow_attempt = 2
        superseded = self.job("checks", 100, "failure")
        carried = self.job("carried", 102, "failure")
        self.workflow_job_pages = [{"total_count": 3, "jobs": [
            {**self.failed[0], "run_attempt": 2}, {**superseded, "run_attempt": 1}, {**carried, "run_attempt": 1},
        ]}]
        self.failed += [superseded, carried]
        self.verdicts["carried"] = False
        self.rerun_jobs.append(self.job("carried", 202, "success"))

        self.assertEqual(self.watch(), "2 of 2 passed")
        gh.gh.assert_called_once()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), "")

    def test_human_rerun_cannot_hide_an_ambiguous_carried_failure(self):
        self.workflow_attempt = 2
        self.failed += [self.job("checks", 100, "failure"), self.job("checks", 99, "failure")]
        self.workflow_job_pages = [{"total_count": 3, "jobs": [
            {**job, "run_attempt": 2 if job["id"] == 101 else 1} for job in self.failed
        ]}]

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_not_called()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_new_failure_after_rerun_uses_the_remaining_ci_repair_round(self):
        self.rerun_jobs = [self.job("checks", 201, "success"), self.job("dependent", 202, "failure")]
        self.verdicts["dependent"] = True
        ci.failure_note.side_effect = lambda red, _: red.check.name

        def push_fix(b, branch, caused, names, n, *, review=None, goal="", patch_mode=False):
            self.fixed(b, branch, caused, names, n, review=review, goal=goal, patch_mode=patch_mode)
            self.rerun_jobs[1] = self.job("dependent", 302, "success")

        self.push_fix.side_effect = push_fix

        self.assertEqual(self.watch(), "2 of 2 passed")
        self.assertEqual([call.args[2] for call in self.fix.call_args_list], ["checks", "dependent"])
        self.push_fix.assert_called_once()
        self.assertEqual(self.push_fix.call_args.args[-1], 2)
        self.assertEqual(self.checkout.lease, "fixed-head")
        gh.gh.assert_called_once()
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])
        self.assertEqual(self.automerge_hold(), "")

    def test_failed_rerun_request_logs_error_and_keeps_the_existing_hold(self):
        self.rerun_error = gh.GhError("permission denied")

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertIn("round 1 of 3", self.body.call_args.args[1])
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        self.run.log.assert_any_call("ci: could not rerun failed jobs for repo#7 checks: permission denied")

    def test_mixed_verdicts_across_workflows_use_the_fix_path(self):
        self.failed.append(self.job("regression", 102, "failure", run=789))
        self.verdicts["regression"] = True

        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_not_called()
        self.push_fix.assert_called_once()

    def test_two_base_reds_in_a_shared_workflow_use_one_request(self):
        self.failed.append(self.job("other check", 102, "failure"))
        self.base_jobs = self.failed
        self.rerun_jobs.append(self.job("other check", 202, "success"))
        self.run.settings.return_value.tries = 2

        self.assertEqual(self.watch(), "2 of 2 passed")
        gh.gh.assert_called_once()
        self.fix.assert_not_called()
        self.assertIn("round 2 of 2", self.body.call_args.args[1])
        self.assertIn("reran failed jobs for repo#7 checks, repo#7 other check", self.body.call_args.args[1])
        for name in ("checks", "other check"):
            self.assertTrue(any(f"reran failed jobs for repo#7 {name}: failed on main" in call.args[0]
                                for call in self.run.log.call_args_list))

    def test_two_unrelated_red_workflows_keep_the_existing_holds(self):
        self.failed.append(self.job("other check", 102, "failure", run=789))
        self.verdicts["other check"] = False

        self.assertIn("2 red but not caused by the PR", self.watch())
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()
        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIn("2 red and not judged", result["ci"])
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.run.agent.assert_not_called()
        gh.gh.assert_not_called()

    def test_distinct_workflows_with_the_same_red_job_name_do_not_rerun(self):
        self.failed.append(self.job("checks", 102, "failure", run=789))

        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        gh.gh.assert_not_called()

    def test_same_workflow_duplicate_job_name_cannot_borrow_the_judged_verdict(self):
        self.failed.insert(0, self.job("checks", 100, "failure"))
        self.workflow_job_pages = [{"total_count": 2, "jobs": [{**job, "run_attempt": 1}]}
                                   for job in reversed(self.failed)]
        ci.failure_note.side_effect = lambda red, _: {
            100: "The PR changed the expected result.", 101: "The runner timed out."
        }[red.check.job]

        self.assertIn("red but not caused by the PR", self.watch())
        self.fix.assert_called_once()
        self.assertEqual(self.fix.call_args.args[2], "The runner timed out.")
        self.push_fix.assert_not_called()
        gh.gh.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft"):
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
        self.assertIsNone(controller.ending)
        gh.gh.assert_not_called()

    def test_passing_same_name_job_does_not_hide_a_second_red_workflow(self):
        self.failed += [self.job("other check", 102, "failure", run=789),
                        self.job("other check", 103, "success", run=789)]

        self.assertIn("red but not caused by the PR", self.watch())
        self.fix.assert_called_once()
        gh.gh.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_incomplete_workflow_job_pages_keep_the_existing_hold(self):
        self.workflow_job_pages = [{"total_count": 2, "jobs": [{**self.failed[0], "run_attempt": 1}]}]

        self.assertIn("red but not caused by the PR", self.watch())
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        gh.gh.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_older_same_name_red_without_workflow_id_blocks_rerun(self):
        self.failed.insert(0, {**self.job("checks", 100, "failure", run=789),
                               "html_url": "https://github.com/fixture/repo/runs/100"})

        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)

        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()
        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIn("red and not judged", result["ci"])
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.run.agent.assert_not_called()
        gh.gh.assert_not_called()

    def test_final_round_does_not_launch_an_unwatched_rerun(self):
        self.run.settings.return_value.tries = 1

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_default_publication_reruns_an_unrelated_check_and_finishes_on_green(self):
        self.check_permalink()
        controller = self.controller()

        self.assertEqual(controller.publish(), {"ending": "done"})
        controller.finish_publication.assert_called_once()
        gh.gh.assert_called_once()
        self.run.agent.assert_called_once()
        self.assertTrue(self.run.agent.call_args.kwargs["read_only"])
        self.push_fix.assert_not_called()
        self.assertIn("round 2 of 3", self.body.call_args.args[1])
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])

    def test_default_publication_leaves_a_confirmed_repeat_red_for_worker_diagnosis(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        controller = self.controller()
        with (mock.patch.object(pipeline, "set_draft") as draft,
              mock.patch.object(flows, "finish") as finish):
            result = controller.publish()
            self.assertEqual(controller.publish(), result)

        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertEqual(result["error"],
                         "CI needs an explicit worker diagnosis or repair; its failure logs are context ci:failures")
        self.assertIsNone(controller.ending)
        self.assertTrue(self.attempt_read)
        self.assertEqual(controller.data["ci_retry"]["targets"][self.checkout.github]["jobs"], [201])
        controller.catalog.add_context.assert_called_once_with(orchestration.CI_FAILURES, controller.data["ci_failures"])
        controller.atomic.assert_called_once()
        controller.finish_publication.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)
        finish.assert_not_called()
        gh.gh.assert_called_once()
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])

    def test_classic_automerge_watches_a_rerun_after_the_catch_up_push(self):
        self.check_permalink()
        self.build.layer.trust_level = "automerge"
        review, verified = Review("approve"), verify.Verified("pass")

        def catch_up(*_args, repair_focused):
            self.assertTrue(repair_focused)
            self.checkout.note_pushed_head("caught-up-head")
            return verified, review

        with (mock.patch.object(pipeline, "try_automerge", side_effect=[gh.MovedBaseHold("base moved"), None]) as merge,
              mock.patch.object(pipeline, "catch_up_target", return_value=("base-head", "")),
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up)):
            self.assertEqual(pipeline.automerge(self.build, None, "", verified, review, [self.checkout], "",
                                                slot=self.slot, branch="fixture", goal="", plan=""), "1 of 1 passed")

        self.assertEqual(merge.call_count, 2)
        gh.gh.assert_called_once()
        self.assertIn("round 2 of 3", self.comment.call_args.args[1])
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.comment.call_args.args[1])

    def test_orchestrated_automerge_watches_a_rerun_after_the_catch_up_push(self):
        self.build.layer.trust_level = "automerge"
        self.base_jobs = self.failed
        self.run.settings.return_value.tries = 2
        controller = self.controller()

        def catch_up(checkout):
            checkout.note_pushed_head("caught-up-head")
            return ""

        with (mock.patch.object(pipeline, "try_automerge", side_effect=[gh.MovedBaseHold("base moved"), None]) as merge,
              mock.patch.object(controller, "catch_up", side_effect=catch_up) as pushed):
            self.assertIsNone(controller.automerge([self.checkout]))

        pushed.assert_called_once_with(self.checkout)
        self.assertEqual(merge.call_count, 2)
        gh.gh.assert_called_once()
        self.run.agent.assert_not_called()
        self.assertIn("round 2 of 2", self.comment.call_args.args[1])

    def test_foreign_pr_with_the_same_head_never_receives_a_rerun(self):
        self.check_permalink()
        self.workflow_pr = 8

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_not_called()
        self.push_fix.assert_not_called()
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_actions_details_url_in_another_repository_never_receives_a_rerun(self):
        self.check_permalink()
        self.failed[0]["details_url"] = self.failed[0]["details_url"].replace("fixture/repo", "fixture/other")

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_not_called()
        self.push_fix.assert_not_called()

    def test_check_permalink_without_a_workflow_id_keeps_the_existing_hold(self):
        self.check_permalink()
        self.failed[0].pop("details_url")

        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        gh.gh.assert_not_called()

    def test_workflow_run_at_a_different_head_never_receives_a_rerun(self):
        self.workflow_head = "different-head"

        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        gh.gh.assert_not_called()

    def test_rerun_is_skipped_if_the_pr_head_moved(self):
        with mock.patch.object(gh, "pr_merge_details", return_value={**self.pr_details(), "headRefOid": "new-head"}):
            self.assertIn("red but not caused by the PR", self.watch())

        gh.gh.assert_not_called()

    def test_head_branch_workflow_can_rerun_and_clear_ci(self):
        self.workflow_pr = self.attempt_pr = None
        self.check_permalink()

        self.assertEqual(self.watch(), "1 of 1 passed")
        self.assertEqual(self.automerge_hold(), "")
        gh.gh.assert_called_once()

    def test_head_branch_name_alone_does_not_establish_ownership(self):
        self.workflow_pr = None
        self.workflow_head_repo = "other/fork"

        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        gh.gh.assert_not_called()

    def test_foreign_pr_result_cannot_clear_publication_ci(self):
        self.attempt_pr = 8
        self.attempt_ready = True
        controller = self.controller()
        with (mock.patch.object(ci, "WAIT_SECONDS", 0), mock.patch.object(pipeline, "set_draft") as draft):
            self.assertIn("error", controller.publish())

        gh.gh.assert_called_once()
        self.assertFalse(self.attempt_read)
        controller.finish_publication.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)

    def publication_budget(self, remaining):
        budget = runlimits.Budget.__new__(runlimits.Budget)
        budget.run = self.run
        budget.policy = runlimits.Policy(max_repair_cycles=2)
        budget.prior_repairs, budget.repair_calls = 2 - remaining, 0
        budget.verify_deadline = None
        budget.run_deadline = lambda: float("inf")
        budget.checkpoint, budget.persist = mock.Mock(), mock.Mock()
        self.run.budget = budget
        agent_run = pipeline.AgentRun("fixture", self.run.repo, self.build.ws, cfg=self.build.cfg,
                                      layer=self.build.layer, budget=budget, writes_lines=False)
        agent_run.log, agent_run.save, agent_run.write_line = self.run.log, mock.Mock(), mock.Mock()
        agent_run.through_drops = mock.Mock(side_effect=lambda *_args: self.judge())
        self.run.agent.side_effect = agent_run.agent
        self.enterContext(mock.patch.object(pipeline.run_store, "step_tries", return_value=0))
        self.enterContext(mock.patch.object(runlimits.run_lines, "write"))
        return budget

    def test_default_publication_leaves_the_last_cycle_for_a_caused_failure_repair(self):
        budget = self.publication_budget(remaining=1)
        self.verdicts["checks"] = True
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()

        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertTrue(controller.data["ci_failed"])
        gh.gh.assert_not_called()
        self.push_fix.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.assertEqual(budget.repair_calls, 0)
        budget.charge("fixture_worker", "ci_repair")
        self.assertEqual(budget.repair_calls, 1)

    def test_default_publication_records_failure_and_drafts_with_no_repair_cycles(self):
        budget = self.publication_budget(remaining=0)
        self.verdicts["checks"] = True
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()

        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIn("red from the PR", controller.data["ci_failures"])
        controller.catalog.add_context.assert_called_once_with(orchestration.CI_FAILURES, controller.data["ci_failures"])
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.assertEqual(budget.repair_calls, 0)
        gh.gh.assert_not_called()

    def test_default_publication_honors_its_last_round(self):
        self.run.settings.return_value.tries = 1
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft"):
            self.assertIn("error", controller.publish())

        self.run.agent.assert_not_called()
        gh.gh.assert_not_called()
        self.assertIn("round 1 of 1", self.body.call_args.args[1])

    def test_publication_resumes_watching_without_spending_another_round(self):
        controller = self.controller()
        with (mock.patch.object(ci, "WAIT_SECONDS", 0), mock.patch.object(pipeline, "set_draft")):
            self.assertIn("error", controller.publish())

        saved = controller.data["ci_retry"]["reruns"]
        reruns = {repo: [gh.WorkflowRerun(**row) for row in rows] for repo, rows in saved.items()}
        self.attempt_ready = True
        self.assertIsNone(controller.publication_ci([self.checkout], reruns=reruns))

        gh.gh.assert_called_once()
        self.assertIn("round 2 of 3", self.body.call_args.args[1])
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])

    def test_lost_rerun_response_resumes_verified_watch_without_launching_again(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        self.run.settings.return_value.tries = 2
        controller = self.controller()

        def lose_response(args, **options):
            self.command(args, **options)
            raise gh.GhUnsure("GitHub reply was lost")

        gh.gh.side_effect = lose_response
        with (mock.patch.object(ci, "WAIT_SECONDS", 0), mock.patch.object(pipeline, "set_draft")):
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)

        self.assertFalse(self.attempt_read)
        controller.finish_publication.assert_not_called()
        self.assertEqual(controller.data["ci_retry"]["reruns"][self.checkout.github][0]["attempt"], 2)
        self.assertIn("did not receive confirmation", self.body.call_args.args[1])

        resumed = self.controller()
        resumed.data = json.loads(json.dumps(controller.data))
        self.attempt_ready = True
        with (mock.patch.object(pipeline, "set_draft") as draft,
              mock.patch.object(flows, "finish") as finish):
            self.assertEqual(resumed.publish()["failures"], orchestration.CI_FAILURES)

        self.assertTrue(self.attempt_read)
        gh.gh.assert_called_once()
        self.run.agent.assert_called_once()
        resumed.atomic.assert_not_called()
        resumed.finish_publication.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.assertIsNone(resumed.ending)
        finish.assert_not_called()
        self.assertIn("round 2 of 2", self.body.call_args.args[1])

    def test_definite_rerun_failure_keeps_the_existing_publication_hold(self):
        self.rerun_error = gh.GhError("permission denied")
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)

        gh.gh.assert_called_once()
        self.run.log.assert_any_call("ci: could not rerun failed jobs for repo#7 checks: permission denied")
        self.assertNotIn("ci_retried_heads", controller.data)
        self.assertNotIn("reruns", controller.data["ci_retry"])
        self.assertIn("round 1 of 3", self.body.call_args.args[1])
        draft.assert_called_once_with(self.run, self.checkout, True)

    def test_definite_rerun_failure_is_reported_and_cannot_send_again(self):
        self.rerun_error = gh.GhError("permission denied")
        controller = self.controller()

        def rejected(args, **options):
            self.assertEqual(controller.data["ci_rerun_requested_heads"],
                             {self.checkout.github: [self.checkout.lease]})
            return self.command(args, **options)

        gh.gh.side_effect = rejected
        with mock.patch.object(pipeline, "set_draft"):
            result = controller.publish()
        self.assertIn("Arete requested a rerun for repo#7 checks.", self.body.call_args.args[1])
        self.assertEqual(result["failures"], orchestration.CI_FAILURES)

        resumed = self.controller()
        resumed.data = json.loads(json.dumps(controller.data))
        resumed.job.ci_result = controller.job.ci_result
        with mock.patch.object(gh, "failed_job_reruns") as find_reruns:
            self.assertEqual(resumed.publish(), result)
        find_reruns.assert_not_called()
        gh.gh.assert_called_once()

    def test_unreadable_green_attempt_keeps_the_original_publication_hold(self):
        self.attempt_error = gh.GhError("attempt jobs temporarily unavailable")
        self.attempt_ready = True
        controller = self.controller()
        with (mock.patch.object(ci, "WAIT_SECONDS", 0), mock.patch.object(pipeline, "set_draft") as draft):
            result = controller.publish()

        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIn("red but not caused by the PR", controller.data["ci_failures"])
        self.assertIn("GitHub accepted the rerun request.", self.body.call_args.args[1])
        controller.finish_publication.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)
        gh.gh.assert_called_once()

    def test_lost_reply_blocks_a_different_workflow_at_the_same_head(self):
        self.rerun_error = gh.GhUnsure("GitHub reply was lost")
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.assertIn("red but not caused by the PR", self.watch())

        self.assertIn("Arete requested a rerun for repo#7 checks", self.body.call_args.args[1])
        [saved] = self.run.write_line.call_args_list
        self.assertEqual(saved.args, ("ci_rerun_request",))
        self.run_history.return_value = [[{"event": saved.args[0], **saved.kwargs}]]
        self.build.ci_rerun_requested_heads.clear()
        self.failed = [self.job("checks", 102, "failure", run=789)]
        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        gh.gh.assert_called_once()

    def test_red_rerun_with_unavailable_attempt_jobs_keeps_the_unrelated_verdict(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        self.attempt_error = gh.GhError("attempt jobs temporarily unavailable")

        self.assertIn("red but not caused by the PR", self.watch())
        gh.gh.assert_called_once()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()
        self.assertIn("Fixture CI", self.body.call_args.args[1])
        self.assertIn("The runner timed out.", self.body.call_args.args[1])
        self.assertEqual(self.automerge_hold(), self.hold_reason)

    def test_default_publication_keeps_the_worker_hold_when_red_attempt_jobs_are_unavailable(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        self.attempt_error = gh.GhError("attempt jobs temporarily unavailable")
        controller = self.controller()

        with (mock.patch.object(pipeline, "set_draft") as draft,
              mock.patch.object(flows, "finish") as finish):
            result = controller.publish()

        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIn("CI needs an explicit worker diagnosis or repair", result["error"])
        self.assertTrue(controller.data["ci_failed"])
        controller.catalog.add_context.assert_called_once_with(orchestration.CI_FAILURES, controller.data["ci_failures"])
        self.assertIsNone(controller.ending)
        finish.assert_not_called()
        draft.assert_called_once_with(self.run, self.checkout, True)
        self.run.agent.assert_called_once()
        gh.gh.assert_called_once()
        controller.finish_publication.assert_not_called()


class ExactCIRerunTests(AutomaticCIRerunFixture, unittest.TestCase):
    def test_human_rerun_passes_on_unchanged_head_after_automatic_rerun_failed(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        self.merge.assert_not_called()

        self.workflow_attempt += 1
        self.rerun_jobs = [self.job("checks", 301, "success")]
        self.assertEqual(self.checkout.lease, "original-head")
        self.assertEqual(self.automerge_hold(), "")
        self.merge.assert_called_once()
        gh.gh.assert_called_once()

    def test_jobs_in_two_attempts_match_only_the_current_failure(self):
        self.workflow_attempt = 2
        self.failed += [self.job("checks", 100, "failure")]
        self.workflow_job_pages = [{"total_count": 2, "jobs": [
            {**self.failed[0], "run_attempt": 2}, {**self.failed[1], "run_attempt": 1},
        ]}]

        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_called_once()
        self.assertEqual(self.automerge_hold(), "")

    def test_differently_cased_verdict_does_not_authorize_a_rerun(self):
        self.failed = [self.job("Checks", 101, "failure")]
        self.assertIn("red but not caused by the PR", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft"):
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
        gh.gh.assert_not_called()

    def test_timed_out_job_cannot_cover_another_failed_job_with_the_same_name(self):
        self.failed = [self.job("checks", 100, "failure"), self.job("checks", 101, "timed_out")]
        controller = self.controller()
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()
        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertIsNone(controller.ending)
        draft.assert_called_once_with(self.run, self.checkout, True)
        gh.gh.assert_not_called()


class CurrentHeadCIRerunTests(AutomaticCIRerunFixture, unittest.TestCase):
    def test_other_workflow_failure_superseded_by_a_passing_attempt_allows_rerun(self):
        stale = self.job("other check", 102, "failure", run=789)
        passing = self.job("other check", 103, "success", run=789)
        self.failed.append(stale)
        self.verdicts["other check"] = False

        def api(args, **options):
            run_path = f"repos/{self.checkout.github}/actions/runs/789"
            if args[1] == run_path:
                return {"id": 789, "head_sha": self.checkout.lease, "run_attempt": 2,
                        "status": "completed", "conclusion": "success"}
            if args[1] == run_path + "/jobs?filter=all&per_page=100":
                return [{"total_count": 2, "jobs": [
                    {**stale, "run_attempt": 1}, {**passing, "run_attempt": 2}]}]
            return self.api(args, **options)

        gh.gh_json.side_effect = api
        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_called_once()
        self.fix.assert_called_once()
        self.push_fix.assert_not_called()

    def test_latest_green_reaches_classic_merge_screening_during_workflow_lookup_outage(self):
        def api(args, **options):
            if self.launched and args[1].endswith("/actions/runs/456"):
                raise gh.GhError("workflow lookup unavailable")
            return self.api(args, **options)

        gh.gh_json.side_effect = api
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.assertIn("could not read the checks", self.watch())
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        self.merge.assert_not_called()

        self.attempt_ready = True
        gh.gh_json.reset_mock()
        self.assertEqual(self.automerge_hold(), "")
        self.assertTrue(any("filter=latest" in c.args[0][1] for c in gh.gh_json.call_args_list))
        self.merge.assert_called_once()
        gh.gh.assert_called_once()

    def test_default_publication_refreshes_a_repeat_red_on_the_same_head(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        with mock.patch.object(pipeline, "set_draft") as draft:
            hold = controller.publish()

            def unavailable(args, **options):
                if "filter=latest" in args[1]:
                    raise gh.GhError("commit checks unavailable")
                return self.api(args, **options)

            gh.gh_json.side_effect = unavailable
            self.assertEqual(controller.publish(), hold)
            controller.finish_publication.assert_not_called()

            gh.gh_json.side_effect = self.api
            self.rerun_jobs = [self.job("checks", 301, "success")]
            self.assertEqual(controller.publish(), {"ending": "done"})

        self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
        self.assertEqual(self.checkout.lease, "original-head")
        self.assertNotIn("ci_failed", controller.data)
        self.assertNotIn("ci_retry", controller.data)
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])
        self.assertIn("GitHub now reports passing checks", self.body.call_args.args[1])
        self.run.agent.assert_called_once()
        controller.atomic.assert_called_once()
        controller.finish_publication.assert_called_once()
        draft.assert_called_once()
        gh.gh.assert_called_once()


class PublicationCIRerunReviewTests(AutomaticCIRerunFixture, unittest.TestCase):
    def test_actions_failure_missing_from_commit_checks_holds_publication(self):
        self.workflow_attempt = 2
        original = self.failed[0]
        passing = self.job("checks", 201, "success")
        dependent = self.job("dependent", 202, "failure")
        self.failed.append(passing)
        self.workflow_job_pages = [{"total_count": 3, "jobs": [
            {**original, "run_attempt": 1}, {**passing, "run_attempt": 2}, {**dependent, "run_attempt": 2},
        ]}]
        self.verdicts = {"dependent": True}
        ci.failure_note.side_effect = lambda red, _: red.check.name
        latest = [passing]

        def api(args, **options):
            if "filter=latest" in args[1]:
                return [{"check_runs": latest}]
            return self.api(args, **options)

        gh.gh_json.side_effect = api
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        with mock.patch.object(pipeline, "set_draft") as draft:
            result = controller.publish()
            self.assertEqual(result.get("failures"), orchestration.CI_FAILURES)
            self.assertIn("red from the PR", result["ci"])
            self.assertEqual(controller.data["ci_retry"]["targets"][self.checkout.github]["jobs"], [202])
            self.assertEqual(controller.publish(), result)
            controller.finish_publication.assert_not_called()
            latest.append(self.job("dependent", 302, "success"))
            self.assertEqual(controller.publish(), {"ending": "done"})

        controller.finish_publication.assert_called_once()
        draft.assert_called_once_with(self.run, self.checkout, True)
        gh.gh.assert_not_called()

    def test_same_head_retry_refreshes_checks_without_rerunning_a_caused_job(self):
        self.verdicts = {"checks": True}
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        with (mock.patch.object(pipeline, "set_draft"),
              mock.patch.object(gh, "failed_job_reruns",
                                return_value=[gh.WorkflowRerun(456, 2, {"checks": 101})]) as find_jobs):
            hold = controller.publish()
            gh.gh_json.reset_mock()
            self.assertEqual(controller.publish(), hold)
            self.assertTrue(any("filter=latest" in c.args[0][1] for c in gh.gh_json.call_args_list))
            controller.finish_publication.assert_not_called()
            self.failed = [self.job("checks", 201, "success")]
            self.assertEqual(controller.publish(), {"ending": "done"})

        self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
        self.assertIn("red from the PR", hold["ci"])
        self.assertNotIn("ci_failed", controller.data)
        self.assertNotIn("rerun", self.body.call_args.args[1])
        self.run.agent.assert_called_once()
        controller.finish_publication.assert_called_once()
        find_jobs.assert_not_called()
        gh.gh.assert_not_called()

    def test_push_workflow_with_matching_pr_and_head_can_rerun(self):
        def api(args, **options):
            row = self.api(args, **options)
            if args[1].endswith("/actions/runs/456"):
                row["event"] = "push"
            return row

        gh.gh_json.side_effect = api
        with mock.patch.object(pipeline, "set_draft"):
            self.assertEqual(self.controller().publish(), {"ending": "done"})
        gh.gh.assert_called_once()

    def test_green_head_clears_hold_when_red_rerun_watch_timed_out(self):
        self.attempt_ready = True
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        other = self.job("independent", 300, "success", run=789)
        pending = {**other, "status": "in_progress", "conclusion": None}
        green = []

        def api(args, **options):
            endpoint = args[1]
            if endpoint.endswith("/actions/jobs/301"):
                return {**green[0], "run_attempt": 3}
            if f"/commits/{self.checkout.lease}/check-runs?" in endpoint and self.launched:
                if green:
                    return [{"check_runs": green}]
                page, = self.api(args, **options)
                return [{"check_runs": [*page["check_runs"], pending]}]
            return self.api(args, **options)

        gh.gh_json.side_effect = api
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        with (mock.patch.object(ci, "WAIT_SECONDS", 0), mock.patch.object(pipeline, "set_draft") as draft):
            hold = controller.publish()
            self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
            self.assertIn("independent", self.body.call_args.args[1])
            self.assertIn("reruns", controller.data["ci_retry"])
            self.assertTrue(self.attempt_read)
            controller.finish_publication.assert_not_called()
            controller.data = json.loads(json.dumps(controller.data))
            green[:] = [self.job("checks", 301, "success"), other]
            gh.gh_json.reset_mock()
            self.assertEqual(controller.publish(), {"ending": "done"})

        self.assertTrue(any("filter=latest" in c.args[0][1] for c in gh.gh_json.call_args_list))
        self.assertNotIn("ci_retry", controller.data)
        self.assertIn("Arete reran failed jobs for repo#7 checks.", self.body.call_args.args[1])
        controller.finish_publication.assert_called_once()
        draft.assert_called_once()
        gh.gh.assert_called_once()


class WorkerRetryRerunTests(AutomaticCIRerunFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.check_permalink()
        self.attempt_ready = True
        self.launched_runs = []
        self.enterContext(mock.patch.object(pipeline, "set_draft"))

    def held_controller(self):
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        return controller

    def red_job(self, name, job, run):
        return gh.Check(name, "fail", link=f"https://github.com/fixture/repo/runs/{job}", job=job, check_run_id=job,
                        source=f"app:{gh.GITHUB_ACTIONS_APP_ID}",
                        details_url=f"https://github.com/fixture/repo/actions/runs/{run}/job/{job}")

    def watch_two_red_workflows(self, red_again):
        green = gh.Check("checks", "pass", job=201, check_run_id=201, source=f"app:{gh.GITHUB_ACTIONS_APP_ID}")
        reds = [self.red_job("checks", 101, 456), self.red_job("lint", 102, 789)]

        def watch(target, log, *, reruns=()):
            if reruns and not red_again:
                return ci.Watched(target, {green.key: green})
            return ci.Watched(target, {c.key: c for c in reds}, red_workflows={456, 789})

        return self.enterContext(mock.patch.object(ci, "watch", side_effect=watch))

    def two_workflow_reruns(self):
        launch = self.enterContext(mock.patch.object(gh, "rerun_failed_jobs"))
        find = self.enterContext(mock.patch.object(gh, "failed_job_reruns", return_value=[
            gh.WorkflowRerun(456, 2, {"checks": 101}), gh.WorkflowRerun(789, 2, {"lint": 102})]))
        return find, launch

    def test_two_red_workflow_runs_hold_then_a_worker_retry_reruns_once(self):
        self.watch_two_red_workflows(red_again=False)
        find, launch = self.two_workflow_reruns()
        controller = self.held_controller()

        hold = controller.publish()

        self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
        launch.assert_not_called()
        find.assert_not_called()
        self.assertEqual(controller.publish(), {"ending": "done"})
        find.assert_called_once_with(self.checkout.github, self.checkout.pr, self.checkout.lease, [101, 102])
        self.assertEqual(launch.call_args_list, [mock.call(self.checkout.github, 456),
                                                 mock.call(self.checkout.github, 789)])
        self.assertNotIn("ci_failed", controller.data)

    def test_judge_without_a_verdict_holds_then_a_worker_retry_reruns_once(self):
        self.verdicts = {}
        find = self.enterContext(mock.patch.object(
            gh, "failed_job_reruns", return_value=[gh.WorkflowRerun(456, 2, {"checks": 101})]))
        controller = self.held_controller()

        hold = controller.publish()

        self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
        gh.gh.assert_not_called()
        find.assert_not_called()
        self.assertEqual(controller.publish(), {"ending": "done"})
        find.assert_called_once_with(self.checkout.github, self.checkout.pr, self.checkout.lease, [101])
        gh.gh.assert_called_once()
        self.assertEqual(controller.data["ci_retried_heads"], {self.checkout.github: [self.checkout.lease]})

    def test_second_worker_retry_at_the_same_head_makes_no_rerun(self):
        self.watch_two_red_workflows(red_again=True)
        find, launch = self.two_workflow_reruns()
        controller = self.held_controller()

        self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
        self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
        self.assertEqual(launch.call_count, 2)

        with mock.patch.object(flows, "finish") as finish:
            second = controller.publish()

        self.assertIn("CI failed twice on the unchanged head", second["error"])
        finish.assert_called_once()
        find.assert_called_once()
        self.assertEqual(launch.call_count, 2)
        controller.finish_publication.assert_not_called()

    def test_head_with_an_earlier_rerun_request_makes_no_rerun(self):
        self.rerun_error = gh.GhUnsure("GitHub reply was lost")
        find = self.enterContext(mock.patch.object(gh, "failed_job_reruns"))
        controller = self.held_controller()

        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            hold = controller.publish()
            self.assertEqual(hold["failures"], orchestration.CI_FAILURES)
            self.assertEqual(controller.data["ci_rerun_requested_heads"],
                             {self.checkout.github: [self.checkout.lease]})
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)

        find.assert_not_called()
        gh.gh.assert_called_once()
        controller.finish_publication.assert_not_called()


class PublicationCIRefreshTests(AutomaticCIRerunFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.attempt_ready = True
        self.publication = self.controller()
        self.publication.job.opened = self.publication.job.found = self.publication.job.ci_stopped = []
        self.enterContext(mock.patch.object(pipeline, "set_draft"))

    def test_retry_holds_when_a_failed_dependent_job_disappears_from_commit_checks(self):
        original = self.failed[0]
        passing = self.job("checks", 201, "success")
        dependent = self.job("dependent", 202, "failure")
        self.rerun_jobs = [passing, dependent]
        lists_dependent = True
        manual_attempt = None

        def api(args, **options):
            if self.launched and f"/commits/{self.checkout.lease}/check-runs?" in args[1]:
                jobs = [passing, dependent] if lists_dependent else [passing]
                return [{"check_runs": jobs}]
            row = self.api(args, **options)
            if manual_attempt and args[1].endswith("/actions/runs/456"):
                row.update(run_attempt=manual_attempt, conclusion="success")
            return row

        gh.gh_json.side_effect = api
        held = self.publication.publish()
        self.assertEqual(held.get("failures"), orchestration.CI_FAILURES)
        saved = self.publication.data["ci_retry"]["targets"][self.checkout.github]
        self.assertEqual(saved["jobs"], [dependent["id"]])

        lists_dependent = False
        self.workflow_job_pages = [{"total_count": 3, "jobs": [
            {**original, "run_attempt": 1}, {**passing, "run_attempt": 2}, {**dependent, "run_attempt": 2},
        ]}]
        self.publication.data = json.loads(json.dumps(self.publication.data))
        self.assertEqual(self.publication.publish(), held)
        self.assertIn("ci_retry", self.publication.data)
        self.publication.finish_publication.assert_not_called()

        manual_attempt = 3
        page, = self.workflow_job_pages
        page["jobs"].append({**self.job("dependent", 303, "success"), "run_attempt": manual_attempt})
        page["total_count"] = len(page["jobs"])
        self.assertEqual(self.publication.publish(), {"ending": "done"})
        self.publication.finish_publication.assert_called_once()
        gh.gh.assert_called_once()

    def test_retry_finishes_with_a_pass_and_a_skipped_check(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        self.assertEqual(self.publication.publish().get("failures"), orchestration.CI_FAILURES)

        self.rerun_jobs = [self.job("checks", 301, "success"), self.job("optional", 302, "skipped")]
        self.assertEqual(self.publication.publish(), {"ending": "done"})

        self.assertNotIn("ci_retry", self.publication.data)
        self.publication.finish_publication.assert_called_once()
        gh.gh.assert_called_once()


class HeadWorkflowHoldRefreshTests(AutomaticCIRerunFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.attempt_ready = True
        self.head_runs = []
        self.run_attempt = 0
        self.attempt_jobs = []
        self.publication = self.controller()
        self.publication.job.opened = self.publication.job.found = self.publication.job.ci_stopped = []
        self.enterContext(mock.patch.object(pipeline, "set_draft"))
        self.base_api = gh.gh_json.side_effect
        gh.gh_json.side_effect = self.head_api

    def head_api(self, args, **options):
        endpoint, prefix = args[1], f"repos/{self.checkout.github}/"
        if endpoint == prefix + f"actions/runs?head_sha={self.checkout.lease}&per_page=100":
            return [{"workflow_runs": self.head_runs}]
        row = self.base_api(args, **options)
        if self.run_attempt and endpoint == prefix + "actions/runs/456":
            row.update(run_attempt=self.run_attempt, conclusion="success")
        if self.run_attempt and endpoint == prefix + "actions/runs/456/jobs?filter=all&per_page=100":
            return [{"total_count": len(self.attempt_jobs), "jobs": self.attempt_jobs}]
        return row

    def attempt_job(self, name, job, conclusion, attempt):
        return {**self.job(name, job, conclusion), "run_attempt": attempt}

    def move_to_third_attempt(self, *newer):
        self.head_runs = [{"id": 456, "head_sha": self.checkout.lease, "run_attempt": 3, "run_number": 1,
                           "workflow_id": 1}]
        self.run_attempt = 3
        self.rerun_jobs = [self.job("checks", 301, "success")]
        self.attempt_jobs = [self.attempt_job("checks", 101, "failure", 1), self.attempt_job("checks", 201, "failure", 2),
                             self.attempt_job("checks", 301, "success", 3), *newer]

    def test_job_that_first_fails_in_a_newer_attempt_keeps_the_hold(self):
        self.rerun_jobs = [self.job("checks", 201, "failure")]
        held = self.publication.publish()
        self.assertEqual(held.get("failures"), orchestration.CI_FAILURES)

        self.move_to_third_attempt(self.attempt_job("extra", 302, "failure", 3))
        self.assertEqual(self.publication.publish(), held)
        self.publication.finish_publication.assert_not_called()

        self.attempt_jobs[-1] = self.attempt_job("extra", 303, "success", 3)
        self.assertEqual(self.publication.publish(), {"ending": "done"})
        self.publication.finish_publication.assert_called_once()
        gh.gh.assert_called_once()

    def test_classic_automerge_applies_the_same_current_head_reads(self):
        self.assertEqual(self.watch(), "1 of 1 passed")
        self.assertIn((self.checkout.github, self.checkout.lease), self.build.ci_rerun_requested_heads)
        self.move_to_third_attempt(self.attempt_job("extra", 302, "failure", 3))
        self.assertEqual(self.automerge_hold(), self.hold_reason)
        self.merge.assert_not_called()

        self.attempt_jobs[-1] = self.attempt_job("extra", 303, "success", 3)
        self.assertEqual(self.automerge_hold(), "")
        self.merge.assert_called_once()
        gh.gh.assert_called_once()

    def test_classic_automerge_reaches_screening_when_the_old_rerun_has_an_ownership_mismatch(self):
        self.attempt_pr = 8

        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.assertIn("could not read", self.watch())
        self.assertFalse(self.attempt_read)
        self.assertEqual(self.automerge_hold(), "")
        self.merge.assert_called_once()
        gh.gh.assert_called_once()

    def test_push_workflow_listing_this_pr_and_another_sends_one_rerun_request(self):
        original = self.base_api

        def api(args, **options):
            row = original(args, **options)
            if args[1].endswith("/actions/runs/456") and not self.launched:
                row.update(event="push", pull_requests=[{"number": 7}, {"number": 9}])
            return row

        self.base_api = api
        self.assertEqual(self.watch(), "1 of 1 passed")
        gh.gh.assert_called_once()
        self.push_fix.assert_not_called()


class VerifierMeasurementPublicationTests(PublicationFixture):
    def test_rendered_prompt_limits_retries_for_an_unmeasurable_requirement(self):
        rendered = prompt_loader.prompt("orchestrate", api=help_text(), observation="{}")

        self.assertIn(
            "Have the verifier explicitly list that requirement as unverified in its summary and record the stubbed "
            "evidence that covers it, then request publication so both appear in the PR body.\n"
            "When two verifications on the same final tree each report that their environment cannot measure the "
            "same requirement (such as timing that includes sandbox setup), stop retrying verification for that "
            "requirement.\n"
            "Request publication with `unverified_measurement` containing `requirement` and `measurement`. Copy the "
            "actual measurement and its source from the builder or checks even if the verifier reports only the "
            "limitation. The PR body will label the requirement as unverified and show the measurement.\n"
            "Never apply this exception to a requirement any verifier observed fail.\n",
            rendered,
        )

    def test_publication_includes_the_measurement_recorded_only_by_the_builder(self):
        controller, checkout = self.controller, self.checkout
        self.file.write_text("implementation\n")
        self.enterContext(mock.patch.object(factory, "fingerprint",
                                            side_effect=lambda folder: (folder / "file.txt").read_text()))
        self.build.layer.verify = config.Verify(publish_evidence=False)
        repo = config.Repo("fixture", self.root, parts=[config.Part("", checkout.github)])
        job = self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("unverified"), stamp=False)
        requirement = "Each changed TestCase class finishes alone in under 5 seconds."
        job.build_summary = "Builder timed the changed class alone outside the verification sandbox at 4.683 s."
        changes = "The controller stops retrying when two verifier environments cannot measure a requirement."
        job.review = Review.stored({"verdict": "approve", "changes": changes})
        controller.stamp("checks", {"full": True})
        controller.stamp("review", job.review.asdict())
        controller.run.path = "orchestrate"
        controller.catalog.route.return_value = SimpleNamespace(step="verify")
        limitation = "The verifier could not time the class alone because sandbox migrations were included."
        verified = verify.Verified("pass", limitation, checks=[
            {"what": "Rendered controller rule", "how": "Read the rendered prompt", "saw": "Rule present", "passed": True},
        ], unmeasured_requirements=[requirement])
        pr = "https://github.com/fixture/repo/pull/7"
        with (mock.patch.object(pipeline, "check_in_use", return_value=verified) as check,
              mock.patch.object(pipeline, "commit_and_push"),
              mock.patch.object(pipeline, "release_workspace"),
              mock.patch.object(pipeline, "supersede_older_runs"),
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(pipeline.record, "metered_spent", return_value=0),
              mock.patch.object(ci, "watch", side_effect=lambda target, log: ci.Watched(target, {})),
              mock.patch.object(gh, "open_pr_url", return_value=""),
              mock.patch.object(gh, "pr_create", return_value=pr) as create,
              mock.patch.object(gh, "pr_body", side_effect=lambda _: create.call_args.args[4]),
              mock.patch.object(gh, "pr_edit_body") as edit):
            for attempt in (1, 2):
                verification = {"id": f"d000{attempt}-0", "op": "verification.run", "state": "accepted",
                                "request": {"route_id": "fixture", "effort": "", "goal_refs": []}}
                self.assertIsNone(controller.dispatch(verification))
                self.assertEqual(controller.data["evidence"]["verify"]["tree"],
                                 controller.data["evidence"]["checks"]["tree"])
            decision = {"version": 1, "decision_id": "d0003", "state_version": 3, "rationale": limitation,
                        "calls": [{"op": "publication.request", "args": {"unverified_measurement": {
                            "requirement": requirement, "measurement": job.build_summary}}}]}
            call, = orchestration.Catalog.validate(controller.catalog, decision, "d0003", 3, {})["calls"]
            publication = {**self.action, "id": "d0003-0", "request": call["args"]}
            self.assertIsNone(controller.dispatch(publication))

        self.assertEqual(check.call_count, 2)
        self.assertEqual((controller.ending[0], controller.ending[2]), ("pr", pr))
        create.assert_called_once()
        edit.assert_called_once()
        for body in (create.call_args.args[4], edit.call_args.args[1]):
            self.assertIn(f"## Summary\n\n{changes}", body)
            self.assertIn(limitation, body)
            self.assertIn(pipeline.unverified_measurement_section(
                {"requirement": requirement, "measurement": job.build_summary}), body)


class MeasurementPublicationRetryTests(AutomaticCIRerunFixture, unittest.TestCase):
    disclosure = {"requirement": "The class finishes alone in under 5 seconds.",
                  "measurement": "The builder measured 4.683 s."}

    def setUp(self):
        super().setUp()
        self.link = "Closes #7"
        self.run.tracker.pr_link.return_value = self.link
        self.pr_text = gh.outgoing("## Summary\n\nFixture PR", self.link)
        gh.pr_body.side_effect = lambda _: self.pr_text
        self.body.side_effect = self.save_body

    def save_body(self, pr, body, *, link):
        self.assertEqual(pr, self.checkout.pr)
        self.pr_text = gh.outgoing(body, link)

    def test_standing_pr_preserves_unmarked_and_fenced_disclosures(self):
        checkout = self.checkout
        section = pipeline.unverified_measurement_section(self.disclosure)
        lookalike = "## Unverified requirement\n\nMaintainer's requirement.\n\n**Recorded measurement**\n\nOwner: 3 s."
        example = f"   ~~~~markdown\n{section}~~~\n   ~~~~"
        self.pr_text += f"\n\n{example}\n\n{lookalike}"
        self.pr_text = ci.with_section(self.pr_text, ci.section([], 0, "Checks passed."))
        original = self.pr_text

        pipeline.sync_pr_bodies(self.run, self.build.ticket, [checkout], [], [checkout], [], "", "", self.link)
        self.body.assert_not_called()
        self.assertEqual(self.pr_text, original)

        pipeline.sync_pr_bodies(self.run, self.build.ticket, [checkout], [], [checkout], [], "", "", self.link,
                                measurement_section=section)
        self.assertTrue(self.pr_text.startswith(f"{original}\n\n{section.rstrip()}\n\n<!-- arete:"), self.pr_text)

    def test_refreshing_a_standing_pr_measurement_preserves_maintainer_notes_and_ci_stop(self):
        checkout = self.checkout
        earlier_disclosure = {**self.disclosure, "measurement": "The builder measured 4.900 s."}
        old = pipeline.unverified_measurement_section(earlier_disclosure)
        summary = self.pr_text
        notes = "### Rollout notes\n\nKeep the existing rollout order."
        ci_stop = ci.section([], 0, f"{ci.STOPPED} Checks failed on the previous revision.")
        self.pr_text = ci.with_section(f"{summary}\n\n{old}{notes}", ci_stop)
        measurement = pipeline.unverified_measurement_section(self.disclosure)

        stopped = pipeline.sync_pr_bodies(self.run, self.build.ticket, [checkout], [], [checkout], [], "", "",
                                          self.link, measurement_section=measurement)

        self.assertEqual(stopped, [checkout])
        self.assertTrue(self.pr_text.startswith(f"{summary}\n\n{measurement}{notes}\n\n{ci_stop}\n\n<!-- arete:"), self.pr_text)
        ci_pass = ci.section([], 0, "Checks passed.")
        pipeline.publish_ci(self.run, self.build.ticket, [checkout], ci_pass)
        self.assertTrue(self.pr_text.startswith(f"{summary}\n\n{measurement}{notes}\n\n{ci_pass}\n\n<!-- arete:"), self.pr_text)

    def test_refresh_after_repair_removes_the_disclosure_when_the_requirement_is_verified(self):
        checkout = self.checkout
        summary = self.pr_text
        measurement = pipeline.unverified_measurement_section(self.disclosure)
        notes = "### Rollout notes\n\n- Keep the existing rollout order.\n\n## Maintainer checklist\n\n- [ ] Roll out"
        ci_stop = ci.section([], 0, f"{ci.STOPPED} Checks failed on the previous revision.")
        self.pr_text = ci.with_section(f"{summary}\n\n{measurement}{notes}", ci_stop)
        report = "## Checked in use\n\nThe verifier measured the class alone at 4.2 s on the repaired revision."

        stopped = pipeline.sync_pr_bodies(self.run, self.build.ticket, [checkout], [], [checkout], [checkout],
                                          report, "", self.link)
        from arete import outbox

        outbox.send_due()

        self.assertEqual(stopped, [checkout])
        self.assertTrue(self.pr_text.startswith(f"{summary}\n\n{notes}\n\n{ci_stop}\n\n<!-- arete:"), self.pr_text)
        self.comment.assert_called_once()
        self.assertEqual(self.comment.call_args.args[0], checkout.pr)
        self.assertTrue(self.comment.call_args.args[1].startswith(f"Pushed more work for #7.\n\n{report}"))

    def test_same_head_ci_retry_updates_the_disclosure_before_finishing_publication(self):
        self.verdicts = {}
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        measurement = pipeline.unverified_measurement_section(self.disclosure).rstrip()
        earlier = pipeline.unverified_measurement_section({**self.disclosure, "measurement": "Builder measured 4.900 s."})
        notes = "### Rollout notes\n\nKeep the existing rollout order."
        self.pr_text += f"\n\n{earlier}{notes}"

        def reruns(*_):
            self.assertEqual(ci.SECTION.search(self.pr_text).group().strip(), failed_ci)
            self.assertIn(notes, self.pr_text)
            self.assertIn(measurement, self.pr_text)
            return [gh.WorkflowRerun(456, 2, {"checks": 101})]

        def finish():
            self.assertTrue(self.pr_text.startswith(f"{self.link}\n\n## Summary"))
            self.assertIn(measurement, self.pr_text)
            self.assertIn(notes, self.pr_text)
            self.assertEqual(self.pr_text.count(ci.SECTION_START), 1)
            self.assertEqual(self.pr_text.count(ci.SECTION_END), 1)
            return {"ending": "done"}

        controller.finish_publication.side_effect = finish
        with (mock.patch.object(pipeline, "set_draft"),
              mock.patch.object(gh, "failed_job_reruns", side_effect=reruns)):
            self.assertEqual(controller.publish()["failures"], orchestration.CI_FAILURES)
            failed_ci = ci.SECTION.search(self.pr_text).group().strip()
            self.assertNotIn(measurement, self.pr_text)
            with (mock.patch.object(gh, "pr_edit_body", side_effect=gh.GhError("write failed")),
                  self.assertRaisesRegex(ValueError, "could not update the unverified requirement")):
                controller.publish(self.disclosure)
            self.assertTrue(controller.data["ci_failed"])
            gh.gh.assert_not_called()
            controller.finish_publication.assert_not_called()
            self.assertEqual(controller.publish(self.disclosure), {"ending": "done"})

        gh.gh.assert_called_once()
        controller.finish_publication.assert_called_once()

    def test_same_head_ci_retry_removes_only_the_disclosure_for_the_measured_requirement(self):
        self.verdicts = {}
        controller = self.controller()
        controller.job.opened = controller.job.found = controller.job.ci_stopped = []
        measurement = pipeline.unverified_measurement_section(self.disclosure)
        example = f"```markdown\n{measurement}```"
        notes = "### Rollout notes\n\nKeep the existing rollout order."
        original = f"{self.pr_text}\n\n{example}\n\n{notes}"
        published = f"{self.pr_text}\n\n{example}\n\n{measurement}{notes}"
        self.pr_text = published

        def reruns(*_):
            self.assertTrue(self.pr_text.startswith(f"{ci.with_section(original, failed_ci)}\n\n<!-- arete:"), self.pr_text)
            return [gh.WorkflowRerun(456, 2, {"checks": 101})]

        with (mock.patch.object(pipeline, "set_draft"),
              mock.patch.object(gh, "failed_job_reruns", side_effect=reruns)):
            self.assertEqual(controller.publish(self.disclosure)["failures"], orchestration.CI_FAILURES)
            failed_ci = ci.SECTION.search(self.pr_text).group().strip()
            controller.job.verified = verify.Verified.from_agent({
                "verdict": "pass", "summary": "The class finished alone at 4.2 s.", "checks": [
                    {"what": self.disclosure["requirement"], "how": "Run the class alone", "saw": "4.2 s", "passed": True},
                ],
            })
            with (mock.patch.object(gh, "pr_edit_body", side_effect=gh.GhError("write failed")),
                  self.assertRaisesRegex(ValueError, "could not update the unverified requirement")):
                controller.publish()
            self.assertTrue(controller.data["ci_failed"])
            self.assertTrue(self.pr_text.startswith(f"{ci.with_section(published, failed_ci)}\n\n<!-- arete:"), self.pr_text)
            gh.gh.assert_not_called()
            controller.finish_publication.assert_not_called()
            self.assertEqual(controller.publish(), {"ending": "done"})

        self.assertTrue(self.pr_text.startswith(original))
        self.assertEqual(self.pr_text.count(pipeline.MEASUREMENT_START), 1)
        gh.gh.assert_called_once()
        controller.finish_publication.assert_called_once()


class MeasurementCIRetryFallbackTests(AutomaticCIRerunFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.verdicts = {"checks": True}
        self.publication = self.controller()
        self.publication.job.opened = self.publication.job.found = self.publication.job.ci_stopped = []
        self.enterContext(mock.patch.object(pipeline, "set_draft"))
        self.assertEqual(self.publication.publish()["failures"], orchestration.CI_FAILURES)
        self.failed = [self.job("checks", 201, "success")]
        self.body.reset_mock()
        gh.pr_body.reset_mock()

    def assert_ci_refreshed(self, disclosure=None):
        self.assertEqual(self.publication.publish(disclosure), {"ending": "done"})
        self.assertEqual(self.checkout.lease, "original-head")
        self.assertNotIn("ci_failed", self.publication.data)
        self.publication.atomic.assert_called_once()
        self.publication.finish_publication.assert_called_once()
        gh.gh.assert_not_called()
        gh.pr_body.assert_called_with(self.checkout.pr)

    def test_body_read_failure_with_a_measured_requirement_still_refreshes_ci(self):
        self.publication.job.verified = verify.Verified("pass", checks=[
            {"what": "The class finishes alone in under 5 seconds.", "passed": True},
        ])
        gh.pr_body.side_effect = gh.GhError("body unavailable")

        self.assert_ci_refreshed()

        self.body.assert_not_called()

    def test_body_without_a_disclosure_only_refreshes_ci(self):
        self.assert_ci_refreshed({"requirement": "The class finishes alone in under 5 seconds.",
                                  "measurement": "The builder measured 4.683 s."})

        self.body.assert_called_once()
        body = self.body.call_args.args[1]
        self.assertIn("GitHub now reports passing checks on the published head.", body)
        self.assertNotIn(pipeline.UNVERIFIED_REQUIREMENT_HEADING, body)


class LiveOutsideEventPublicationTests(PublicationFixture):
    def test_rendered_prompt_requests_publication_for_one_live_outside_event(self):
        rendered = prompt_loader.prompt("orchestrate", api=help_text(), observation="{}")

        self.assertIn(
            "Ask the owner only for information or permission you cannot obtain safely through workers.\n"
            "When verification can check everything in use except one requirement that depends on a live outside "
            "event the run cannot cause", rendered)
        self.assertIn("do not ask the owner for that event or a decision about publishing without it.", rendered)
        self.assertIn("explicitly list that requirement as unverified in its summary and record the stubbed evidence "
                      "that covers it, then request publication so both appear in the PR body.", rendered)
        self.assertIn("Keep the existing automerge rules and continue to ask for credentials, permissions, "
                      "and decisions the issue leaves open.", rendered)

    def test_publication_request_includes_the_unverified_requirement_and_stubbed_evidence(self):
        controller, checkout = self.controller, self.checkout
        self.file.write_text("implementation\n")
        self.build.layer.verify = config.Verify(publish_evidence=False)
        repo = config.Repo("fixture", self.root, parts=[config.Part("", checkout.github)])
        self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("unverified"))
        controller.run.path = "orchestrate"
        controller.catalog.route.return_value = SimpleNamespace(step="verify")
        verification = {"id": "d0001-0", "op": "verification.run", "state": "accepted",
                        "request": {"route_id": "fixture", "effort": "", "goal_refs": []}}
        publication = {**self.action, "id": "d0002-0"}
        requirement = "A real PR with an unrelated hosted CI timeout gets one rerun and automerges on green."
        stub_observation = "The stub recorded one rerun request and a merge after green CI."
        verified = verify.Verified.from_agent({
            "verdict": "blocked",
            "summary": f"Unverified in use: {requirement}",
            "blocked_by": "The run cannot cause an unrelated timeout on a hosted runner.",
            "checks": [
                {"what": "A PR with green CI completes publication", "how": "Publish with green CI",
                 "saw": "The PR was published", "passed": True},
                {"what": "Rerun an unrelated timeout with a stubbed GitHub response",
                 "how": "Replay a timeout followed by a green rerun", "saw": stub_observation, "passed": True},
            ],
        })
        pr = "https://github.com/fixture/repo/pull/7"
        with (mock.patch.object(pipeline, "check_in_use", return_value=verified),
              mock.patch.object(pipeline, "commit_and_push"),
              mock.patch.object(pipeline, "release_workspace"),
              mock.patch.object(pipeline, "supersede_older_runs"),
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(pipeline.record, "metered_spent", return_value=0),
              mock.patch.object(ci, "watch", side_effect=lambda target, log: ci.Watched(target, {})),
              mock.patch.object(gh, "open_pr_url", return_value=""),
              mock.patch.object(gh, "pr_create", return_value=pr) as create,
              mock.patch.object(gh, "pr_body", side_effect=lambda _: create.call_args.args[4]),
              mock.patch.object(gh, "pr_edit_body") as edit):
            self.assertIsNone(controller.dispatch(verification))
            self.assertIsNone(controller.dispatch(publication))

        self.assertEqual(self.transition.call_args.args[:3], (controller.lease, publication["id"], "succeeded"))
        self.assertEqual((controller.ending[0], controller.ending[2]), ("pr", pr))
        create.assert_called_once()
        edit.assert_called_once()
        body = edit.call_args.args[1]
        self.assertIn(f"Unverified in use: {requirement}", body)
        self.assertIn("**Passed**: A PR with green CI completes publication", body)
        self.assertIn(stub_observation, body)


class UnchangedHeadCIRetryTests(PublicationFixture):
    def setUp(self):
        super().setUp()
        self.record_pushed_head()
        c, controller = self.checkout, self.controller
        pushed_tree = factory.fingerprint(c.wt)
        self.assertTrue(pushed_tree)
        self.enterContext(mock.patch.object(factory, "fingerprint", return_value=pushed_tree))
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        job = self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("pass"))
        job.changed = job.opened = [c.github]
        job.b.layer.trust_level = "automerge"
        controller.stamp("verify", {"verdict": "pass"})

        api = f"repos/{c.github}"
        self.run_path = f"{api}/actions/runs/456"
        self.workflow_runs_path = f"{api}/actions/runs?event=pull_request&head_sha={c.lease}&per_page=100"
        self.jobs_path = f"{self.run_path}/attempts/3/jobs?per_page=100"
        self.failed_job_path = f"{api}/actions/jobs/123"
        self.failed = self.actions_job(123, 456, 2, "failure")
        self.head_checks = [self.failed]
        self.other_pr_check = self.actions_job(200, 789, 1, "success")
        self.original_run = self.actions_run(456, 7, 2, "completed", "failure")
        self.other_pr_run = self.actions_run(789, 8, 1, "completed", "failure")
        self.workflow_runs = [self.original_run]

        def transport(args, **options):
            endpoint = args[1]
            if endpoint == self.failed_job_path:
                return self.failed
            if endpoint == f"{api}/actions/jobs/200":
                return self.other_pr_check
            if endpoint == f"{api}/actions/runs/789":
                return self.other_pr_run
            if endpoint.startswith(f"{api}/actions/jobs/"):
                return next(row for row in self.head_checks if row["id"] == int(endpoint.rsplit("/", 1)[1]))
            if endpoint == self.workflow_runs_path:
                return [{"workflow_runs": self.workflow_runs}]
            if endpoint == self.run_path:
                return self.actions_run(456, 7, *next(self.run_snapshots))
            if endpoint == f"{self.run_path}/attempts/3":
                return self.exact_attempt
            if endpoint == f"{self.run_path}/attempts/2/jobs?per_page=100":
                return [{"jobs": [self.failed]}]
            if endpoint == self.jobs_path:
                return [{"jobs": next(self.job_snapshots)}]
            if endpoint.startswith(f"{api}/commits/{c.lease}/check-runs?"):
                return [{"check_runs": self.head_checks}]
            if endpoint.startswith(f"{api}/commits/base/check-runs?"):
                return [{"check_runs": []}]
            if "/statuses?" in endpoint:
                return [[]]
            self.fail(f"unexpected GitHub endpoint {endpoint}")

        self.enterContext(mock.patch.object(gh, "branch_sha", return_value="base"))
        self.enterContext(mock.patch.object(gh, "pr_merge_details", return_value={
            "state": "OPEN", "headRefOid": c.lease, "baseRefName": c.base, "mergeable": "MERGEABLE",
        }))
        self.enterContext(mock.patch.object(ci, "SETTLE_SECONDS", 0))
        self.sleep = self.enterContext(mock.patch.object(ci.time, "sleep"))
        self.enterContext(mock.patch.object(controller, "ci_failures", return_value="checks failed"))
        self.enterContext(mock.patch.object(pipeline, "publish_ci"))
        self.enterContext(mock.patch.object(pipeline, "release_workspace"))
        self.enterContext(mock.patch.object(pipeline, "record_prs", return_value=c.pr))
        self.github = self.enterContext(mock.patch.object(gh, "gh_json", side_effect=transport))
        self.command = self.enterContext(mock.patch.object(gh, "gh"))
        self.draft = True

        def set_draft(pr, draft):
            self.assertEqual(pr, c.pr)
            self.draft = draft

        self.set_draft = self.enterContext(mock.patch.object(gh, "pr_set_draft", side_effect=set_draft))
        self.enterContext(mock.patch.object(gh, "pr_draft_and_head", side_effect=lambda _: (self.draft, c.lease)))
        self.merge = self.enterContext(mock.patch.object(pipeline, "try_automerge", return_value=None))
        self.record_ci_failure()

        for obj, name in ((job.b, "restage"), (job.b, "require_valid_diff"),
                          (controller, "validate_publication_diff"), (pipeline, "commit_and_push")):
            call = self.enterContext(mock.patch.object(obj, name, side_effect=AssertionError(f"unexpected {name}")))
            self.addCleanup(call.assert_not_called)

    def record_ci_failure(self):
        controller, c = self.controller, self.checkout
        self.assertIn("error", controller.publication_ci([c]))
        self.assertEqual(controller.data["published_tree"], controller.fingerprint())
        self.assertTrue(controller.data["ci_failed"])

    def actions_run(self, run, pr, attempt, status, conclusion, *, workflow_id=99):
        return {"id": run, "head_sha": self.checkout.lease, "workflow_id": workflow_id, "run_number": run,
                "event": "pull_request", "pull_requests": [{"number": pr}],
                "run_attempt": attempt, "status": status, "conclusion": conclusion}

    def actions_job(self, job, run, attempt, conclusion, name="arete-checks"):
        return {"id": job, "run_id": run, "run_attempt": attempt, "head_sha": self.checkout.lease,
                "name": name, "status": "completed", "conclusion": conclusion,
                "app": {"id": gh.GITHUB_ACTIONS_APP_ID, "slug": "github-actions"}}

    def request_retry(self, action=None):
        waits = self.controller.run.waiting.call_args_list[:]
        self.assertIsNone(self.controller.dispatch(action or self.action))
        self.command.assert_called_once_with(["run", "rerun", "456", "--failed", "--repo", self.checkout.github],
                                             write=True)
        self.assertEqual(self.controller.run.waiting.call_args_list, [*waits, mock.call("ci")])

    def complete_retry(self, conclusion):
        self.head_checks.append(self.other_pr_check)
        previous, finished = (2, "completed", "failure"), (3, "completed", conclusion)
        self.run_snapshots = iter([previous, (3, "in_progress", None), finished, finished, finished])
        lagging_jobs = [[], [self.actions_job(124, 456, 2, "success")]] if conclusion == "success" else []
        self.job_snapshots = iter([*lagging_jobs, [self.actions_job(125, 456, 3, conclusion)]])

        def still_waiting(_):
            self.assertTrue(self.draft)
            self.merge.assert_not_called()

        self.sleep.side_effect = still_waiting
        self.request_retry()
        self.assertEqual(self.sleep.call_count, 2 + len(lagging_jobs))

    def test_publication_request_reruns_failed_jobs_and_resumes_publication_after_green_ci(self):
        def merge(*args, **kwargs):
            self.assertFalse(self.draft)

        self.merge.side_effect = merge
        self.complete_retry("success")
        self.merge.assert_called_once()
        self.assertEqual(self.controller.ending[0], "pr")
        self.assertNotIn("ci_failed", self.controller.data)
        self.assertEqual(self.transition.call_args.args[2], "succeeded")

    def test_second_red_on_the_same_head_fails_publication_with_the_exact_reason(self):
        self.complete_retry("failure")
        self.assertEqual(self.controller.data["ci_retry"]["targets"][self.checkout.github]["jobs"], [125])
        self.assert_second_red()

    def test_unchanged_request_resumes_timed_out_rerun_and_reports_its_failure(self):
        self.run_snapshots = iter([(3, "in_progress", None), (3, "completed", "failure")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "failure")]])
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        self.assert_retry_held()

        self.controller.data = json.loads(json.dumps(self.controller.data))
        verify_evidence = self.controller.data["evidence"]["verify"]
        with mock.patch.dict(verify_evidence, tree="stale"):
            stale_action = {**self.action, "id": "d0002-1"}
            self.assertEqual(str(self.controller.dispatch(stale_action)), "publication needs current evidence: verify")
        self.assert_second_red()
        self.assertEqual(self.controller.run.waiting.call_args_list, [mock.call("ci")] * 3)

    def test_unchanged_request_resumes_timed_out_rerun_and_publishes_on_green(self):
        self.run_snapshots = iter([(3, "in_progress", None), (3, "completed", "success")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        self.assert_retry_held()

        self.assertIsNone(self.controller.dispatch({**self.action, "id": "d0002-0"}))
        self.command.assert_called_once()
        self.merge.assert_called_once()
        self.assertFalse(self.draft)
        self.assertNotIn("ci_retry", self.controller.data)

    def assert_second_red(self):
        self.assertIsNone(self.controller.ending)
        self.assertTrue(self.draft)
        next_action = {**self.action, "id": "d0002-0"}
        self.assertIsNone(self.controller.dispatch(next_action))
        reason = f"CI failed twice on the unchanged head {self.checkout.lease}"
        self.assertEqual(self.controller.ending, ("failed", reason, self.checkout.pr))
        self.transition.assert_called_with(self.controller.lease, next_action["id"], "failed", {"error": reason})
        self.command.assert_called_once()
        self.merge.assert_not_called()

    def test_completed_attempt_without_the_replacement_job_keeps_publication_blocked(self):
        self.head_checks.append(self.other_pr_check)
        self.run_snapshots = iter([(3, "completed", "success")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success", name="other-job")]])
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        self.assertTrue(self.controller.data["ci_failed"])
        self.assertIsNone(self.controller.ending)
        self.assertTrue(self.draft)
        self.merge.assert_not_called()

    def test_failed_attempt_without_the_replacement_job_counts_as_second_red(self):
        self.run_snapshots = iter([(3, "completed", "failure")])
        self.job_snapshots = iter([[]])
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        reds = self.controller.ci_failures.call_args.args[0].reds
        self.assertEqual([r.check.description for r in reds], ["Workflow attempt 3 concluded failure"])
        self.assert_second_red()

    def test_newer_pending_attempt_keeps_publication_draft_after_the_requested_attempt_passes(self):
        self.run_snapshots = iter([(4, "in_progress", None)])
        self.exact_attempt = self.actions_run(456, 7, 3, "completed", "success")
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])
        pending = self.actions_job(126, 456, 4, None)
        self.head_checks.append({**pending, "status": "in_progress"})
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        self.assert_retry_held()
        watched, = self.controller.ci_failures.call_args.args[0].seen
        self.assertFalse(watched.read)
        self.assertEqual([check.source for check in watched.in_state("pending")], ["workflow:456"])

    def test_newer_failed_attempt_keeps_publication_draft_after_another_check_finishes(self):
        independent = self.actions_job(300, 789, 1, None, name="independent")
        self.head_checks.append({**independent, "status": "in_progress"})
        self.run_snapshots = iter([(3, "completed", "success"), (4, "completed", "failure")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])

        def finish_checks(_):
            self.head_checks = [self.actions_job(126, 456, 4, "failure"),
                                {**independent, "conclusion": "success"}]

        self.sleep.side_effect = finish_checks
        self.request_retry()
        self.sleep.assert_called_once()
        self.assert_retry_held()
        reds = self.controller.ci_failures.call_args.args[0].reds
        self.assertEqual([r.check.description for r in reds], ["Workflow attempt 4 concluded failure"])

    def test_newer_run_of_the_same_workflow_keeps_publication_draft(self):
        self.run_snapshots = iter([(3, "completed", "success")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])

        def start_newer_run(*args, **kwargs):
            self.workflow_runs.append(self.actions_run(457, 7, 1, "completed", "failure"))

        self.command.side_effect = start_newer_run
        self.request_retry()
        self.assert_retry_held()
        reds = self.controller.ci_failures.call_args.args[0].reds
        self.assertEqual([r.check.source for r in reds], ["workflow:457"])

    def assert_newer_check_from_separate_workflow_holds_publication(self, status, conclusion, state):
        separate = self.actions_run(458, 7, 2, status, conclusion, workflow_id=100)
        self.run_snapshots = iter([(3, "completed", "success")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])

        def rerun_requested(*args, **kwargs):
            self.workflow_runs.append(separate)
            self.head_checks.append({**self.actions_job(127, 458, 2, conclusion), "status": status})

        self.command.side_effect = rerun_requested
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        self.assert_retry_held()
        watched, = self.controller.ci_failures.call_args.args[0].seen
        self.assertEqual([check.job for check in watched.in_state(state)], [127])
        self.assertEqual([check.job for check in watched.in_state("pass")], [125])

    def test_newer_red_check_from_separate_same_name_workflow_keeps_publication_draft(self):
        self.assert_newer_check_from_separate_workflow_holds_publication("completed", "failure", "fail")

    def test_newer_pending_check_from_separate_same_name_workflow_keeps_publication_draft(self):
        self.assert_newer_check_from_separate_workflow_holds_publication("in_progress", None, "pending")

    def assert_retry_held(self):
        self.assertTrue(self.draft)
        self.assertNotIn(mock.call(self.checkout.pr, False), self.set_draft.call_args_list)
        self.merge.assert_not_called()
        self.assertIsNone(self.controller.ending)
        self.assertTrue(self.controller.data.get("ci_failed"))

    def test_newer_same_name_failure_on_another_pr_never_spends_this_prs_retry(self):
        self.other_pr_check["conclusion"] = "failure"
        self.head_checks.append(self.other_pr_check)
        self.record_ci_failure()
        self.assertEqual(self.controller.data["ci_retry"]["targets"][self.checkout.github]["jobs"], [200])
        self.workflow_runs = [self.other_pr_run]
        refusal = self.controller.dispatch(self.action)
        self.assertEqual(str(refusal), "the failed CI has no GitHub Actions jobs to rerun")
        self.command.assert_not_called()
        self.assertFalse(self.controller.data["ci_retried_heads"])

        self.workflow_runs.append(self.original_run)
        self.run_snapshots = iter([(3, "completed", "success")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])
        self.merge.side_effect = lambda *args, **kwargs: setattr(self, "draft", False)
        self.request_retry({**self.action, "id": "d0002-0"})
        self.github.assert_any_call(["api", f"repos/{self.checkout.github}/actions/jobs/200"])
        self.merge.assert_called_once()

    def test_failed_rerun_replaces_a_stale_skipped_dependent_check(self):
        self.head_checks.append(self.actions_job(124, 456, 2, "skipped", name="dependent"))
        self.run_snapshots = iter([(3, "completed", "failure")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success"),
                                    self.actions_job(126, 456, 3, "failure", name="dependent")]])
        self.request_retry()
        reds = self.controller.ci_failures.call_args.args[0].reds
        self.assertEqual([(r.check.name, r.check.job) for r in reds], [("dependent", 126)])
        self.assert_second_red()

    def test_failed_workflow_conclusion_blocks_publication_when_the_rerun_job_passed(self):
        self.run_snapshots = iter([(4, "completed", "success")])
        self.exact_attempt = self.actions_run(456, 7, 3, "completed", "failure")
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "success")]])
        self.request_retry()
        reds = self.controller.ci_failures.call_args.args[0].reds
        self.assertEqual([r.check.description for r in reds], ["Workflow attempt 3 concluded failure"])
        self.assert_second_red()

    def test_confirmed_second_red_is_kept_when_an_independent_check_times_out(self):
        pending = self.actions_job(200, 789, 1, None, name="independent")
        self.head_checks.append({**pending, "status": "in_progress"})
        self.run_snapshots = iter([(3, "completed", "failure")])
        self.job_snapshots = iter([[self.actions_job(125, 456, 3, "failure")]])
        with mock.patch.object(ci, "WAIT_SECONDS", 0):
            self.request_retry()
        watched, = self.controller.ci_failures.call_args.args[0].seen
        self.assertFalse(watched.read)
        self.assertEqual([check.name for check in watched.in_state("pending")], ["independent"])
        self.assertEqual(self.controller.data["ci_retry"]["targets"][self.checkout.github]["jobs"], [125])
        self.assert_second_red()

    def test_publication_retry_requires_current_verification(self):
        self.controller.data["evidence"]["verify"]["tree"] = "stale"
        refusal = self.controller.dispatch(self.action)
        self.assertEqual(str(refusal), "publication needs current evidence: verify")
        self.command.assert_not_called()


class RedPublicationLifecycleTests(PublicationFixture):
    def test_noop_refuses_red_ci_with_an_empty_restaged_diff(self):
        self.record_pushed_head()
        controller = self.controller
        repo = config.Repo("fixture", self.root, parts=[config.Part("", self.checkout.github)])
        self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("pass"), stamp=False)
        controller.data["ci_failed"] = True
        self.assertTrue(self.build.restage().empty)

        action = {**self.action, "op": "run.finish", "request": {"reason": "noop"}}
        with (mock.patch.object(flows, "finish", return_value=("pr", "No change needed.", self.checkout.pr)) as finish,
              self.assertRaisesRegex(ValueError, r"retry CI through publication\.request, repair, or finish failed")):
            controller.perform(action)

        finish.assert_not_called()
        self.assertIsNone(controller.ending)

    def test_publication_retries_a_reported_red_after_a_polling_error(self):
        controller, c = self.controller, self.checkout
        self.file.write_text("implementation\n")
        self.enterContext(mock.patch.object(controller, "fingerprint", return_value="fixture-tree"))
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("pass"))
        controller.merge_lease = None
        controller.stamp("verify", {"verdict": "pass"})
        original_run = controller.flow.run

        def run_step(name, args, kw):
            if name == "pr":
                self.record_pushed_head()
                return factory.Outcome("pass", data={
                    **controller.data["publication"], "prs": {c.github: c.pr}, "opened": [c.github],
                    "pushed": [c.github], "changed": [c.github], "ci_stopped": [], "draft_why": "",
                    "report_body": "", "summary": "Edit fixture", "committed_lines": 2,
                })
            return original_run(name, args, kw)

        red = gh.Check("arete-checks", "fail", job=123, source=f"app:{gh.GITHUB_ACTIONS_APP_ID}")
        base = replace(red, state="pass", job=122, updated="2026-11-21")
        green = replace(red, state="pass", job=125)
        rerun = gh.WorkflowRerun(456, 2, {red.name: red.job})

        def watch(target, log, *, reruns=()):
            if reruns:
                self.assertEqual(reruns, [rerun])
                launch.assert_called_once_with(c.github, rerun.run)
                return ci.Watched(target, {green.key: green})
            return ci.Watched(target, {red.key: red}, read=False)

        controller.flow.run = run_step
        self.enterContext(mock.patch.object(ci, "watch", side_effect=watch))
        self.enterContext(mock.patch.object(gh, "branch_sha", return_value="base"))
        self.enterContext(mock.patch.object(gh, "commit_checks", return_value={base.key: base}))
        self.enterContext(mock.patch.object(gh, "pr_merge_details", side_effect=lambda _: {
            "state": "OPEN", "headRefOid": c.lease, "baseRefName": c.base,
        }))
        self.enterContext(mock.patch.object(gh, "pr_draft_and_head", side_effect=lambda _: (True, c.lease)))
        draft = self.enterContext(mock.patch.object(gh, "pr_set_draft"))
        find_jobs = self.enterContext(mock.patch.object(gh, "failed_job_reruns", return_value=[rerun]))
        launch = self.enterContext(mock.patch.object(gh, "rerun_failed_jobs"))
        report = self.enterContext(mock.patch.object(pipeline, "publish_ci"))
        self.enterContext(mock.patch.object(controller, "ci_failures", return_value="failed check logs"))
        self.enterContext(mock.patch.object(pipeline, "release_workspace"))
        self.enterContext(mock.patch.object(pipeline, "record_prs", side_effect=lambda *_: c.pr))

        controller.dispatch(self.action)
        first_result = self.transition.call_args.args[-1]
        self.assertIn("CI needs an explicit worker diagnosis or repair", first_result["error"])
        self.assertIn("passed on `main`", report.call_args.args[-1])
        self.assertIsNone(controller.ending)
        draft.assert_called_once_with(c.pr, True)
        launch.assert_not_called()
        head = c.lease

        retry = {**self.action, "id": "d0002-0"}
        self.assertIsNone(controller.dispatch(retry))
        self.assertEqual(self.transition.call_args.args[:3], (controller.lease, retry["id"], "succeeded"))
        find_jobs.assert_called_once_with(c.github, c.pr, head, [red.job])
        self.assertEqual(draft.call_args_list, [mock.call(c.pr, True), mock.call(c.pr, False)])
        self.assertEqual((controller.ending[0], controller.ending[2]), ("pr", c.pr))
        self.assertNotIn("ci_failed", controller.data)
        self.assertEqual(self.git("rev-parse", "HEAD"), head)


class SingleWorkerPublicationTests(PublicationFixture):
    def test_single_worker_repair_fails_required_gates_when_publication_is_refused(self):
        branch = "arete/7-edit-fixture"
        self.git("switch", "-qc", branch)
        self.record_pushed_head()
        c, controller, b = self.checkout, self.controller, self.build
        c.resumes = True
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        self.publication_job(repo, branch, verified=verify.Verified("pass"))
        controller.run.repairs = "saved-review"
        b.from_base, b.layer.verify = True, config.Verify()
        controller.policy = config.Orchestration()
        catalog = controller.catalog
        catalog.context["task"] = "Check the saved review findings"
        catalog.settings = {f"model:{role}:0": SimpleNamespace(step=role, effort="low")
                            for role in ("build", "verify", "review")}
        catalog.route.side_effect = lambda key, *_: catalog.settings[key]
        catalog.validate.side_effect = lambda *args: orchestration.Catalog.validate(catalog, *args)

        self.enterContext(support.workspace_state(Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))))
        support.seed_db(paths.STATE_DIR)
        self.transition.return_value = mock.DEFAULT
        del controller.persist

        unchanged = f"nothing changed since the pushed head `{c.lease}`"
        for verified, review, error in (
            ("pass", "approve", unchanged),
            ("fail", "approve", "behavioral verification failed; repair or finish failed"),
            ("pass", "request_changes", unchanged),
        ):
            with self.subTest(verified=verified, review=review):
                controller.run.id = f"fixture-{verified}-{review}"
                controller.lease = ledger.acquire(controller.run.id, "", controller.data)
                with (mock.patch.object(orchestration, "Controller", return_value=controller),
                      mock.patch.object(controller, "prepare", return_value=None),
                      mock.patch.object(controller, "worker_start", return_value={"text": "Head already fixes the findings"}),
                      mock.patch.object(pipeline, "check_in_use", return_value=verify.Verified(verified)),
                      mock.patch.object(pipeline, "_review", return_value=Review.stored({"verdict": review})),
                      mock.patch.object(pipeline.record, "note"),
                      mock.patch.object(pipeline, "release_workspace"),
                      mock.patch.object(pipeline, "commit_and_push", side_effect=AssertionError("unexpected push")) as push,
                      mock.patch.object(gh, "pr_set_draft", side_effect=AssertionError("unexpected draft change")) as draft):
                    ending = orchestration.single_worker(controller.flow)
                publication = ledger.actions(controller.lease)[-1]
                self.assertEqual((publication["op"], publication["state"], publication["result"]["error"]),
                                 ("publication.request", "failed", error))
                self.assertEqual(ending, ("failed", "single-worker execution did not pass its required gates", ""))
                self.assertEqual(self.git("rev-parse", "HEAD"), c.lease)
                push.assert_not_called()
                draft.assert_not_called()


class ClosedPRPublicationTests(PublicationFixture):
    def test_closed_pr_rerun_publishes_with_the_remote_only_lease(self):
        other = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(other / "runtime"))
        self.git("clone", "-q", "--shared", str(self.root), str(other))
        (other / "file.txt").write_text("old closed PR\n")
        util.git(["-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                  "-c", "commit.gpgSign=false", "commit", "-qam", "closed PR"], other)
        lease = util.git(["rev-parse", "HEAD"], other).strip()
        self.assertNotEqual(util.sh(["git", "cat-file", "-e", f"{lease}^{{commit}}"], cwd=self.root).returncode, 0)
        self.git("config", "commit.gpgSign", "false")
        repo = config.Repo("fixture", self.root, parts=[config.Part("", self.checkout.github)])
        branch, controller, b = "arete/7-edit-fixture", self.controller, self.build
        remote = lease
        pushes = []

        from arete import send_push

        def push_branch(cfg, *, repo_name, branch: str, head: str, lease: str = "", use_lease: bool = True, **kw):
            nonlocal remote
            pushes.append((repo_name, branch, lease, use_lease))
            self.assertEqual(remote, lease)
            self.assertEqual((branch, lease, use_lease), ("arete/7-edit-fixture", remote, True))
            remote = head
            return head

        pr = "https://github.com/fixture/repo/pull/8"
        with (mock.patch.object(paths, "WORKTREES_DIR", other / "worktrees"),
              mock.patch.object(workspace, "fetch") as fetch,
              mock.patch.object(workspace, "remote_head", side_effect=lambda src, branch: remote),
              mock.patch.object(gh, "open_pr_url", return_value=""),
              mock.patch.object(gh, "closed_pr_heads", return_value={lease}),
              mock.patch.object(workspace.record, "timed", return_value=nullcontext({})),
              mock.patch.object(send_push, "push_pr_branch", side_effect=push_branch),
              mock.patch.object(pipeline, "release_workspace"),
              mock.patch.object(pipeline, "supersede_older_runs"),
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(pipeline.record, "metered_spent", return_value=0),
              mock.patch.object(ci, "watch", side_effect=lambda target, log: ci.Watched(target, {})) as watch,
              mock.patch.object(gh, "pr_create", return_value=pr) as create,
              mock.patch.object(gh, "pr_body", return_value="Fixture PR"),
              mock.patch.object(gh, "pr_edit_body")):
            self.assertFalse(db.migrate())
            ws, checkouts = workspace.make_workspace(controller.run.id, repo, "main", branch, "7", [])
            self.checkout = c = checkouts[0]
            b.checkouts, b.ws = checkouts, ws
            self.assertEqual(c.lease, lease)
            self.assertFalse(c.resumes)
            self.assertEqual(util.git(["rev-parse", "HEAD"], ws).strip(), self.git("rev-parse", "origin/main"))
            (ws / "file.txt").write_text("new implementation\n")
            job = self.publication_job(repo, branch, verified=verify.Verified("pass"))
            controller.stamp("verify", {"verdict": "pass"})
            controller.dispatch(self.action)

        state = self.transition.call_args.args
        self.assertEqual(state[:3], (controller.lease, self.action["id"], "succeeded"), state[-1])
        self.assertEqual(controller.ending[0], "pr")
        self.assertEqual(controller.ending[2], pr)
        self.assertEqual(util.git(["show", f"{remote}:file.txt"], ws), "new implementation\n")
        self.assertEqual(controller.data["publication"]["heads"], {c.github: remote})
        self.assertEqual(c.lease, remote)
        self.assertEqual(c.publication_baseline, remote)
        self.assertTrue(job.committed)
        self.assertEqual(len(pushes), 1)
        watch.assert_called_once()
        self.assertEqual(watch.call_args.args[0].sha, remote)
        create.assert_called_once()
        fetch.assert_called_once_with(self.root, "main")


class PublicationDiffTests(PublicationFixture):
    def test_unchanged_pushed_tree_refuses_publication_and_keeps_the_run_open(self):
        self.record_pushed_head()
        self.controller.data["ci_failed"] = True
        self.controller.job.verified.checks = [{"passed": True}]
        for from_base, release in ((False, ""), (True, ""), (True, "live-release")):
            with self.subTest(from_base=from_base, release=release):
                self.build.from_base = from_base
                self.controller.run.environment_release = release
                self.controller.dispatch(self.action)
                self.transition.assert_called_with(
                    self.controller.lease, self.action["id"], "failed",
                    {"error": f"nothing changed since the pushed head `{self.checkout.lease}`"})
                self.assertIsNone(self.controller.ending)
                self.assertTrue(self.controller.data["ci_failed"])
                self.assertNotIn("publication_intent", self.controller.data)
        self.controller.atomic.assert_not_called()

    def test_verified_environment_resume_readies_the_existing_draft_without_a_push(self):
        self.record_pushed_head()
        c, controller, b = self.checkout, self.controller, self.build
        c.resumes, b.from_base = True, True
        controller.run.environment_release = "live-release"
        b.layer.verify = config.Verify(publish_evidence=False)
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        self.publication_job(repo, "arete/7-edit-fixture", verified=verify.Verified("blocked"),
                             carried=True, continues="held-run")
        controller.catalog.route.return_value = SimpleNamespace(step="verify")
        controller.dispatch(self.action)
        self.transition.assert_called_with(controller.lease, self.action["id"], "failed",
                                           {"error": "publication needs current evidence: verify"})

        verified = verify.Verified("pass", "Implementation works", checks=[
            {"what": "Use the fixture", "how": "Open the fixture", "saw": "The fixture opened", "passed": True}])
        rerun = {"id": "d0002-0", "op": "verification.run", "state": "accepted",
                 "request": {"route_id": "fixture", "effort": "", "goal_refs": []}}
        publish = {**self.action, "id": "d0003-0"}
        head = c.lease
        with (mock.patch.object(pipeline, "check_in_use", return_value=verified),
              mock.patch.object(flows.run_store, "run_get", return_value={"started": "2026-01-01"}),
              mock.patch.object(pipeline, "pending_feedback", return_value=[]),
              mock.patch.object(workspace, "remote_head", return_value=head),
              mock.patch.object(pipeline, "commit_and_push") as push,
              mock.patch.object(pipeline, "release_workspace"),
              mock.patch.object(pipeline, "supersede_older_runs"),
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(pipeline.record, "metered_spent", return_value=0),
              mock.patch.object(ci, "watch", side_effect=lambda target, log: ci.Watched(target, {})) as watch,
              mock.patch.object(gh, "me", return_value="fixture"),
              mock.patch.object(gh, "pr_discussion", return_value=gh.Discussion([], [], [])),
              mock.patch.object(gh, "pr_body", return_value="Saved draft"),
              mock.patch.object(gh, "pr_edit_body"),
              mock.patch.object(gh, "api_create_comment",
                                return_value=("1", f"{c.pr}#issuecomment-1")) as comment,
              mock.patch.object(gh, "pr_draft_and_head", return_value=(True, head)),
              mock.patch.object(gh, "pr_set_draft") as draft):
            from arete import outbox

            controller.dispatch(rerun)
            controller.dispatch(publish)
            outbox.send_due()
        action_state = self.transition.call_args.args
        self.assertEqual(action_state[:3], (controller.lease, publish["id"], "succeeded"), action_state[-1])
        self.assertEqual(controller.ending[0], "pr")
        self.assertEqual(controller.ending[2], c.pr)
        self.assertEqual(controller.data["publication"]["heads"], {c.github: head})
        self.assertEqual(watch.call_args.args[0].sha, head)
        draft.assert_called_once_with(c.pr, False)
        comment.assert_called_once()
        self.assertIn("Verified and reviewed #7 again; nothing new was pushed.", comment.call_args.args[2])
        push.assert_not_called()
        self.assertEqual(self.git("rev-parse", "HEAD"), head)

    def test_edits_that_undo_the_implementation_still_fail_the_run(self):
        for pushed in (False, True):
            with self.subTest(pushed=pushed):
                if pushed:
                    self.record_pushed_head()
                else:
                    self.file.write_text("implementation\n")
                    self.git("add", "--", "file.txt")
                self.file.write_text("base\n")
                with self.assertRaisesRegex(workspace.RunFailed, "the final orchestrated tree undid every change"):
                    self.controller.dispatch(self.action)
        self.controller.atomic.assert_not_called()


class CarriedRepairFixture(PublicationFixture):
    key = "review:B1"
    acceptance = "Read blue and only revision 1 after rollback."
    rollback = ('setting=$(cat revision.txt) || exit 2; printf "observed %s\\n" "$setting"; '
                'test "$setting" = "1 blue" || { echo ARETE_REGRESSION_FAILED; exit 1; }')

    def setUp(self):
        super().setUp()
        self.revision = self.root / "revision.txt"
        self.revision.write_text("1 blue\n")
        self.extra = self.root / "repair.txt"
        b = self.build
        b.run.configure_mock(repo=config.Repo("fixture", self.root), budget=None, time_for=lambda seconds: seconds,
                             owner_questions_blocked=False, catch_up_repair_held=False, sessions={})
        b.run.settings.return_value = SimpleNamespace(tries=2)
        b.ticket = tracker.Ticket("7", "#7", "Repair rollback")
        b.timeout, b.layer.verify, b.layer.targeted_commands = 5, config.Verify(), {"rollback": self.rollback}
        self.commands = []
        self.enterContext(mock.patch.object(util, "repo_lock", return_value=nullcontext()))
        self.use_fixture_checks()

    def execute_check(self, command, *args, **kw):
        self.commands.append(command)
        return super().execute_check(command, *args, **kw)

    def carry(self, method="check"):
        prior = Review("request_changes", trees=pipeline.verification_trees(self.build), problems=[{
            "severity": "blocker", "category": "issue", "problem": "Rollback leaves the wrong revision.",
            "verification": method, "check": "rollback" if method == "check" else "", "acceptance": self.acceptance,
        }])
        self.build.carry_review(prior, "review")
        return prior

    def establish_rollback_baseline(self):
        fixed = self.revision.read_text()
        self.revision.write_text("2 green\n")
        self.carry()
        self.assertEqual(self.build.check_repair_findings(producer="reviewed"), f"{self.key} (fail)")
        self.revision.write_text(fixed)
        self.commands.clear()

    @staticmethod
    def waiver_answer(status, *others):
        why = "The optional behavior is outside the issue." if status == "waived" else "The diff fixes it."
        return Result(True, structured={"summary": "Reassessed the earlier finding.", "problems": [],
                                        "earlier": [{"id": "B1", "status": status, "why": why}, *others]})

    def waive_in_use(self):
        b = self.build
        earlier = self.carry("in_use")
        b.restage()
        b.run.agent.return_value = self.waiver_answer("waived")
        prior = pipeline._review(b, "", verify.Verified("unverified"), before=earlier)
        self.assertEqual((prior.verdict, b.current_in_use_waivers()), ("approve", {self.key}))
        b.run.agent.reset_mock()
        return prior

    def assert_rollback_failure(self, text):
        for expected in (self.key, self.acceptance, "observed 2 green"):
            self.assertIn(expected, text)


class CiRepairOrderingTests(CarriedRepairFixture):
    def setUp(self):
        super().setUp()
        self.record_pushed_head()
        root = Path(self.enterContext(TemporaryDirectory()))
        self.create_repository(root)
        sibling = workspace.Checkout("sibling", "fixture/sibling", root, root, "main",
                                     pr="https://github.com/fixture/sibling/pull/8")
        sibling.note_pushed_head(util.git(["rev-parse", "HEAD"], root).strip())
        self.build.checkouts.append(sibling)
        self.build.layer.checks = {"full": self.rollback}

    def assert_ci_hold_drafts_only_target(self, expected):
        b, target = self.build, self.checkout
        red = ci.Red(pipeline.ci_target(target), gh.Check("Fixture CI", "fail"), None, "base", caused=True)
        with (mock.patch.object(pipeline, "ci_rounds", side_effect=lambda *_, **__:
                               pipeline.push_ci_fix(b, "candidate", [red], "Fixture CI", 1)),
              mock.patch.object(pipeline, "stopped_by_ci", return_value=False), mock.patch.object(b, "push") as push,
              mock.patch.object(gh, "pr_draft_and_head", return_value=(False, target.lease)) as state,
              mock.patch.object(gh, "pr_set_draft") as draft, mock.patch.object(pipeline, "publish_ci") as report,
              expected as held):
            pipeline.watch_ci(b, mock.Mock(), "candidate", b.checkouts, b.checkouts, "")
        push.assert_not_called()
        state.assert_called_once_with(target.pr)
        draft.assert_called_once_with(target.pr, True)
        self.assertEqual(report.call_args.args[2], [target])
        return held.exception

    def test_exhausted_focused_ci_repair_leaves_ready_sibling_alone(self):
        self.revision.write_text("2 green\n")
        self.carry()
        with mock.patch.object(self.build, "resume", return_value=Result(True)) as worker:
            held = self.assert_ci_hold_drafts_only_target(self.assertRaises(pipeline.CiFixFocusedHold))
        worker.assert_called_once()
        self.assertIn(self.acceptance, held.detail)
        self.assertEqual(self.commands, [self.rollback])

    def test_ci_only_fix_does_not_require_reverification_or_review(self):
        b = self.build
        self.file.write_text("ordinary CI fix\n")
        with (mock.patch.object(pipeline, "check_in_use") as observe, mock.patch.object(pipeline, "_review") as review,
              mock.patch.object(b, "push") as push):
            pipeline.push_ci_fix(b, "candidate", [], "Fixture CI", 1, review=Review("approve"))
        push.assert_called_once()
        observe.assert_not_called()
        review.assert_not_called()

    def test_blocked_verification_holds_sensitive_ci_fix_even_without_carried_findings(self):
        b = self.build
        b.layer.patch = replace(b.layer.patch, sensitive=("revision.txt",))
        gap = verify.Verified("blocked", "Fixture app is not installed.")
        with (mock.patch.object(pipeline, "check_in_use", return_value=gap) as observe,
              mock.patch.object(pipeline, "_review") as review):
            self.assert_ci_hold_drafts_only_target(self.assertRaisesRegex(pipeline.CiFixGateHold, "requires behavioral evidence"))
        observe.assert_called_once()
        review.assert_not_called()

    def test_ci_review_and_verification_holds_leave_ready_sibling_alone(self):
        self.carry("review")
        rejected = Review("request_changes", trees=pipeline.verification_trees(self.build))
        for verdict, reason in [("fail", "in-use pass"), ("blocked", "approving independent review")]:
            with (self.subTest(reason=reason), mock.patch.object(pipeline, "check_in_use", return_value=verify.Verified(verdict)),
                  mock.patch.object(pipeline, "_review", return_value=rejected) as review):
                self.assert_ci_hold_drafts_only_target(self.assertRaisesRegex(pipeline.CiFixGateHold, reason))
                self.assertEqual(review.call_count, int(verdict == "blocked"))


class CatchUpFocusedFixture(CarriedRepairFixture):
    full = CarriedRepairFixture.rollback + " && { printf damage > revision.txt; touch transient.txt; exit 23; }"

    def setUp(self):
        super().setUp()
        self.git("config", "commit.gpgSign", "false")
        self.commit("Initial disposable setting", self.revision.name)
        self.git("switch", "-qc", "candidate")
        self.record_pushed_head()
        self.published = self.checkout.lease
        self.prior = self.approve_published()
        self.git("switch", "-q", "main")
        self.revision.write_text("2 green\n")
        self.commit("Base reintroduces regression", self.revision.name)
        self.base = self.git("rev-parse", "HEAD")
        self.git("update-ref", "refs/remotes/origin/main", self.base)
        self.git("switch", "-q", "candidate")
        self.commands.clear()
        self.build.layer.checks = {"full": self.full}

    def approve_published(self):
        self.establish_rollback_baseline()
        self.assertEqual(self.build.check_repair_findings(producer="published"), "")
        return Review("approve", trees=pipeline.verification_trees(self.build))

    def catch_up(self, *, repair_focused=True):
        return pipeline.catch_up_base(self.build, self.checkout, "candidate", self.base, "", "", self.prior,
                                      repair_focused=repair_focused)

    def repair_with_extra(self, step, prompt, *, role, value="1 blue\n"):
        self.assertEqual((step, role), ("review_regression_fix", "review_repair"))
        self.assertEqual(self.build.repair_receipts[self.key]["outcome"], "fail")
        self.assert_rollback_failure(prompt)
        self.assertEqual(self.commands, [self.rollback])
        self.revision.write_text(value)
        self.extra.write_text("unpublished repair\n")
        return Result(True)

    def assert_unpushed(self, *, checkpoint_failed=False):
        self.assertEqual((self.checkout.lease, self.extra.read_text()), (self.published, "unpublished repair\n"))
        self.assertTrue(self.build.run.catch_up_repair_held)
        self.assertIs(self.build.run.catch_up_owns_checkout, checkpoint_failed)

    def catch_up_before_review(self, expected, *, after_worker=None, value="1 blue\n", repair_focused=True,
                               checkpoint_failed=False):
        def repair(step, prompt, *, role):
            result = self.repair_with_extra(step, prompt, role=role, value=value)
            if after_worker:
                after_worker()
            return result

        with (mock.patch.object(self.build, "resume", side_effect=repair) as worker, mock.patch.multiple(
                pipeline, check_in_use=mock.DEFAULT, _review=mock.DEFAULT, push_caught_up_head=mock.DEFAULT) as gates,
                expected as caught):
            self.catch_up(repair_focused=repair_focused)
        self.assertEqual(worker.call_count, int(repair_focused))
        for gate in gates.values():
            gate.assert_not_called()
        if repair_focused:
            self.assert_unpushed(checkpoint_failed=checkpoint_failed)
            self.assertEqual((self.git("rev-parse", "HEAD"), self.revision.read_text()), (self.checkout.merge, value))
            self.assertFalse((self.root / "transient.txt").exists())
        return caught.exception


class CatchUpFocusedOrderingTests(CatchUpFocusedFixture):
    def test_catch_up_hold_returns_focused_evidence_before_full_checks(self):
        caught = self.catch_up_before_review(self.assertRaises(pipeline.CatchUpGateHold), repair_focused=False)
        self.assertEqual((caught.gate, caught.candidate_restored, self.commands), ("checks", True, [self.rollback]))
        self.assert_rollback_failure(caught.report)

    def test_catch_up_keeps_tracked_and_new_edits_after_focused_exhaustion(self):
        self.assert_held_repair(pipeline.CatchUpFocusedHold, "3 yellow\n", "observed 3 yellow", [])

    def test_catch_up_keeps_tracked_and_new_edits_after_full_check_failure(self):
        self.assert_held_repair(pipeline.CatchUpGateHold, "1 blue\n", "` exit 23", [self.full])

    def assert_held_repair(self, error, value, report, full):
        caught = self.catch_up_before_review(self.assertRaises(error), value=value)
        self.assertEqual((caught.gate, caught.candidate_restored), ("checks", True))
        self.assertIn(report, caught.report)
        self.assertEqual(self.commands, [self.rollback, self.rollback, *full])
        trees = pipeline.verification_trees(self.build)
        self.assertEqual((self.build.repair_receipts[self.key]["tree"], self.git("write-tree")), (trees, trees[self.checkout.prefix]))
        self.assertFalse(self.build.full_checks_current(trees))


class CatchUpPreCommitHoldTests(CatchUpFocusedFixture):
    full = ":"

    def test_stop_before_the_repair_commit_keeps_the_worker_edits_without_push(self):
        stopped = pipeline.Stopped("fixture stop")

        def stop_at_commit(argv, *_args, **_kw):
            if argv[0] == "commit":
                raise stopped
            return mock.DEFAULT

        with mock.patch.object(util, "git_as_owner", wraps=util.git_as_owner, side_effect=stop_at_commit):
            self.assertIs(self.catch_up_before_review(self.assertRaises(pipeline.Stopped)), stopped)
        self.assert_repair_staged()

    def test_result_recording_error_keeps_the_worker_edits_without_push(self):
        message = "fixture result recording failed"
        self.catch_up_before_review(self.assertRaisesRegex(OSError, message), after_worker=mock.Mock(side_effect=OSError(message)))
        self.assertEqual(self.commands, [self.rollback])
        self.assert_repair_staged()

    def test_nested_repo_checkpoint_failure_leaves_worker_edits_in_place_without_push(self):
        scratch = self.root / "scratch-repo"

        def create_scratch_repo():
            self.git("init", "-q", "--template=", str(scratch))
            (scratch / "notes.txt").write_text("local scratch\n")

        self.catch_up_before_review(self.assertRaisesRegex(RuntimeError, "does not have a commit checked out"),
                                    after_worker=create_scratch_repo, checkpoint_failed=True)
        self.assertTrue((scratch / ".git").is_dir())
        self.assertEqual((scratch / "notes.txt").read_text(), "local scratch\n")
        self.assertEqual(self.checkout.onto, self.checkout.merge)
        self.assertEqual(self.commands, [self.rollback])

    def assert_repair_staged(self):
        self.assertCountEqual(self.git("diff", "--cached", "--name-only").splitlines(),
                              [self.revision.name, self.extra.name])


class CatchUpPostCommitHoldTests(CatchUpFocusedFixture):
    full = ":"

    def test_remote_head_move_keeps_the_committed_repair_without_push(self):
        self.check_repaired_head(moved=True)

    def test_current_repair_reaches_verification_and_review_before_push(self):
        self.check_repaired_head(moved=False)

    def check_repaired_head(self, *, moved):
        b, c = self.build, self.checkout
        gates = []

        def checked(gate):
            gates.append(gate)
            trees = pipeline.verification_trees(b)
            self.assertEqual(b.focused_status(), {self.key: "pass"})
            self.assertTrue(b.full_checks_current(trees))
            return trees

        refs = {"state": "OPEN", "isDraft": False, "headRefOid": "other-head" if moved else c.lease, "baseRefName": c.base}
        expected = self.assertRaisesRegex(workspace.RunFailed, "PR head changed after verification") if moved else nullcontext()
        with (mock.patch.object(b, "resume", side_effect=self.repair_with_extra),
              mock.patch.object(pipeline, "check_in_use", side_effect=lambda *_: verify.Verified(
                  "pass", checks=[{"passed": True}], native_trees=checked("verify"))),
              mock.patch.object(pipeline, "_review", side_effect=lambda *_, **__: Review("approve", trees=checked("review"))),
              mock.patch.object(gh, "pr_merge_details", return_value=refs),
              mock.patch.object(pipeline, "push_caught_up_head", side_effect=lambda *_, **__: checked("push")) as push,
              expected):
            self.catch_up()
        if moved:
            push.assert_not_called()
            self.assert_unpushed()
            self.assertEqual((self.git("rev-parse", "HEAD^"), c.onto), (c.merge, c.merge))
        else:
            push.assert_called_once_with(b, c, "candidate", self.git("rev-parse", "HEAD"))
        self.assertEqual(gates, ["verify", "review"] if moved else ["verify", "review", "push"])
        self.assertEqual(self.git("show", f"HEAD:{self.revision.name}"), "1 blue")
        self.assertEqual(self.git("show", f"HEAD:{self.extra.name}"), "unpublished repair")
        self.assertEqual(self.commands, [self.rollback, self.rollback, self.full])


class CatchUpInUseWaiverTests(CatchUpFocusedFixture):
    full = ":"
    approve_published = CarriedRepairFixture.waive_in_use

    def test_unchanged_merge_needs_new_waiver_or_current_observation(self):
        self.assert_waiver_gate("fixed", native=True, hold="independent in-use evidence")

    def test_unchanged_merge_can_renew_waiver_with_a_native_pass(self):
        self.assert_waiver_gate("waived", native=True)

    def test_renewed_waiver_does_not_replace_native_pass(self):
        self.assert_waiver_gate("waived", native=False, hold="no native behavioral pass")

    def assert_waiver_gate(self, answer, *, native, hold=""):
        b, c = self.build, self.checkout

        def observe(*_):
            trees = pipeline.verification_trees(b)
            self.assertTrue(b.full_checks_current(trees))
            self.assertEqual(b.in_use_repair_checks(), {self.key: self.acceptance})
            return verify.Verified("pass", checks=[{
                "what": "General smoke check", "how": "Open the settings view", "saw": "Settings view opened",
                "passed": True,
            }], native_trees=trees if native else {}, observed_trees=trees)

        b.run.agent.return_value = self.waiver_answer(answer)
        expected = self.assertRaisesRegex(pipeline.CatchUpGateHold, hold) if hold else nullcontext()
        refs = {"state": "OPEN", "isDraft": False, "headRefOid": c.lease, "baseRefName": c.base}
        with (mock.patch.object(pipeline, "check_in_use", side_effect=observe),
              mock.patch.object(gh, "pr_merge_details", return_value=refs),
              mock.patch.object(pipeline, "push_caught_up_head") as push, expected):
            self.catch_up()
        b.run.agent.assert_called_once()
        self.assertIn("not evidence on this candidate", b.run.agent.call_args.args[1])
        self.assertEqual(push.call_args_list, [] if hold else [mock.call(b, c, "candidate", c.merge)])


class ReviewSelectorOrderingTests(CarriedRepairFixture):
    def test_legacy_inspection_reaches_independent_review_after_restore(self):
        b, key = self.build, self.key
        job = self.publication_job(b.run.repo, "candidate", verified=verify.Verified("unverified"), stamp=False)
        job.review = Review("request_changes", problems=[{"severity": "blocker", "problem": "Wrong documented owner."}])
        b.carry_review(job.review, "review", restored=True)
        condition = "Confirm the settings documentation names the owning team."
        choice = {"id": key, "verification": "review", "reason": "Prose attribution."}
        b.run.agent.side_effect = [Result(True, structured={"selectors": [item]}) for item in (
            choice, {**choice, "inspection_condition": condition})] + [self.waiver_answer("fixed")]
        self.file.write_text("Settings owner: settings team\n")
        self.assertEqual(b.check_repair_findings(producer="repair"), f"{key} (blocked)")
        self.assertEqual(b.check_repair_findings(producer="repair"), "")
        saved = b.repair_state()
        b.repair_findings.clear()
        b.restore_repair_state(saved)
        b.carry_review(job.review, restored=True)
        self.assertTrue(flows.review(self.controller.flow, attempt=2).passed)
        self.assertIn(f"Acceptance: {condition}", b.run.agent.call_args.args[1])
        self.assertEqual(self.commands, [])


class LateRepairOrderingTests(CarriedRepairFixture):
    def prepare_script(self, full=":", method="check"):
        b = self.build
        if method == "check":
            self.establish_rollback_baseline()
        else:
            self.carry(method)
        b.layer.checks = {"full": full}
        return self.publication_job(b.run.repo, "candidate", verified=verify.Verified("unverified"), stamp=False)

    def run_script(self, repair, review, observe, *, patch=False):
        flow, delivered = self.controller.flow, ("done", "fixture", "")
        loaded = adw.load(None, "patch" if patch else "feature")
        # Build a stripped ADW starting after prepare/plan/build (matching prepared=True).
        post_build = adw.Adw(
            name=loaded.name,
            steps=tuple(s for s in loaded.steps if s.get("do") not in ("prepare", "plan", "patch")
                        and not (s.get("do") == "implement" and s.get("round") == "build")),
            path=loaded.path, level=loaded.level, raw=loaded.raw, sha256=loaded.sha256, version=loaded.version,
        )
        # Seed patch mode when patch=True by running through a thin ADW with a passing non-escalating patch step.
        if patch:
            post_build = adw.Adw(
                name="patch",
                steps=({"do": "prepare", "end": True}, *post_build.steps),
                path=loaded.path, level=loaded.level, raw=loaded.raw, sha256=loaded.sha256, version=loaded.version,
            )
        extra_steps = {}
        if patch:
            extra_steps["prepare"] = lambda fl, tree: factory.Outcome("pass")
            extra_steps["patch"] = lambda fl, tree: factory.Outcome("pass", data={"escalate": ""})
        def fake_step(fl, name, **kw):
            if name == "learn" and kw.get("apply"):
                return factory.Outcome("pass")
            if name in ("pr", "ci", "publish"):
                return factory.Outcome("pass")
            if name in extra_steps:
                return extra_steps[name](fl, kw.get("tree", ""))
            return real_step(fl, name, **kw)
        real_step = flows.step
        with (mock.patch.object(self.build, "resume", side_effect=repair), mock.patch.object(pipeline, "_review", side_effect=review),
              mock.patch.object(pipeline, "check_in_use", side_effect=observe) as verification,
              mock.patch.object(pipeline.record, "note"),
              mock.patch.object(flows, "step", side_effect=fake_step),
              mock.patch.object(flows, "documents", return_value=False),
              mock.patch.object(flows, "ended", return_value=delivered),
              mock.patch.dict(factory.STEPS, {
                  "pr": lambda fl, tree: factory.Outcome("pass"),
                  "ci": lambda fl, tree: factory.Outcome("pass"),
                  "publish": lambda fl: factory.Outcome("pass"),
              })):
            self.assertEqual(adw.drive(post_build)(flow), delivered)
        return verification.call_count

    def test_scripted_late_check_repair_routes_red_regression_before_another_full_suite_or_review(self):
        b, reviews = self.build, []
        full = f"{self.rollback} && test ! -f {self.extra.name}"
        self.prepare_script(full)
        b.run.settings.side_effect = lambda role: SimpleNamespace(tries=3 if role == "review" else 2)
        gap = verify.Verified("blocked", "Fixture app is not installed.")

        def review(*_, **__):
            reviews.append(list(self.commands))
            if len(reviews) == 1:
                return Review("request_changes", problems=[{"severity": "blocker", "problem": "Another fixture bug."}])
            return Review("approve", trees=pipeline.verification_trees(b))

        def repair(step, prompt, *, role):
            if step == "review_fix":
                self.extra.write_text("needs a local check repair\n")
            elif step == "check_repair1_2":
                self.extra.unlink()
                self.revision.write_text("2 green\n")
            else:
                self.assertEqual((step, role), ("review_fix2", "review_repair"))
                self.assertEqual(self.commands[-2:], [full, self.rollback])
                self.assert_rollback_failure(prompt)
                self.revision.write_text("1 blue\n")
            return Result(True)

        self.assertEqual(self.run_script(repair, review, lambda *_: gap), 2)
        self.assertEqual(reviews, [
            [self.rollback, full], [self.rollback, full, self.rollback, full, self.rollback, self.rollback, full]])

    def test_scripted_patch_discloses_permitted_gap_after_repair_and_fresh_gates(self):
        b, full = self.build, "test -f file.txt"
        job = self.prepare_script(full)
        b.layer.verify.allow_patch_gaps = True
        self.file.write_text("initial implementation\n")
        gap = verify.Verified("blocked", blocked_by="Fixture runtime is not installed.", checks=[{
            "what": "Open settings", "how": "Launch viewer", "saw": "Viewer executable not found",
            "passed": False, "cause": "environment"}])
        gates, before = [], pipeline.verification_trees(b)

        def checked_trees(gate):
            trees = pipeline.verification_trees(b)
            self.assertTrue(b.full_checks_current(trees))
            self.assertEqual(b.focused_status(), {self.key: "pass"})
            gates.append((gate, trees))
            return trees

        def observe(*_):
            return verify.Verified("fail", "Incorrect implementation.") if checked_trees("verify") == before else gap

        def repair(step, _prompt, *, role):
            self.assertEqual((step, role), ("verify_fix", "check_repair"))
            self.file.write_text("repaired implementation\n")
            return Result(True)

        self.run_script(repair, lambda *_, **__: Review("approve", trees=checked_trees("review")), observe, patch=True)
        after = pipeline.verification_trees(b)
        self.assertNotEqual(before, after)
        self.assertEqual(gates, [("review", before), ("verify", before), ("verify", after), ("verify", after), ("review", after)])
        self.assertEqual(self.commands, [self.rollback, full, self.rollback, full])
        self.assertEqual(job.verified.verdict, "unverified")
        for detail in (gap.blocked_by, "Viewer executable not found", "it is not a pass"):
            self.assertIn(detail, job.verified.markdown())

    def test_scripted_repair_cannot_publish_after_verifier_changes_tree(self):
        b = self.build
        self.prepare_script(method="review")

        def mutate(*_):
            trees = pipeline.verification_trees(b)
            self.revision.write_text("2 green\n")
            return verify.Verified("pass", checks=[{"passed": True}], observed_trees=trees)

        with (mock.patch.object(pipeline, "check_in_use", side_effect=mutate), mock.patch.object(pipeline, "_review") as review):
            why, _ = flows.final_blocker(self.controller.flow, str(self.root), patch=False, fixed=True, skipped=False,
                                         review_needed=False)
        self.assertIn("requires new behavioral evidence", why)
        self.assertTrue(b.full_checks_current(pipeline.verification_trees(b)))
        review.assert_not_called()


class CiRepairInUseTests(CarriedRepairFixture):
    def test_ci_review_can_renew_stale_waiver_but_cannot_use_it_as_evidence(self):
        b = self.build
        self.record_pushed_head()
        prior = self.waive_in_use()
        saved = b.repair_state()
        self.file.write_text("CI adjustment\n")
        b.layer.checks = {"full": self.rollback}
        gap = verify.Verified("blocked", "Fixture app is not installed.")
        with (mock.patch.object(pipeline, "check_in_use", return_value=gap), mock.patch.object(b, "push") as push):
            b.run.agent.return_value = self.waiver_answer("fixed")
            with self.assertRaisesRegex(pipeline.CiFixGateHold, "lacks a current in-use pass"):
                pipeline.push_ci_fix(b, "candidate", [], "Fixture CI", 1, review=prior)
            self.assertEqual(b.in_use_repair_checks(), {self.key: self.acceptance})
            self.assertIn("not evidence on this candidate", b.run.agent.call_args.args[1])
            push.assert_not_called()
            b.restore_repair_state(saved)
            b.run.agent.return_value = self.waiver_answer("waived")
            pipeline.push_ci_fix(b, "candidate", [], "Fixture CI", 2, review=prior)
        push.assert_called_once()
        self.assertEqual(b.current_in_use_waivers(), {self.key})


class RepairInUseWaiverTests(CarriedRepairFixture):
    def test_only_valid_independent_waiver_removes_its_feedback_publication_hold(self):
        b, c = self.build, self.checkout
        self.record_pushed_head()
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        job = self.publication_job(repo, "candidate", verified=verify.Verified("unverified"), stamp=False)
        b.run.feedback = [{"kind": "review"}]
        b.restage()
        trees = pipeline.verification_trees(b)
        prior = Review("request_changes", trees=trees, problems=[
            {"severity": "blocker", "category": category, "problem": f"Fixture {name} behavior",
             "verification": "in_use", "acceptance": f"Observe {name}."}
            for category, name in [("issue", "optional"), ("data_loss", "required")]])
        b.carry_review(prior, "earlier")
        b.run.agent.side_effect = [self.waiver_answer("waived", {"id": "B2", "status": "waived", "why": "Out of scope."}),
                                   self.waiver_answer("fixed")]
        judged = pipeline._review(b, "", job.verified, before=prior)
        self.assertFalse(judged.approved())
        self.assertEqual(b.in_use_repair_hold(job.verified), "earlier:B2")
        job.review = pipeline._review(b, "", job.verified, step="review2", before=judged)
        self.assertTrue(job.review.approved())
        self.assertEqual(b.in_use_repair_hold(job.verified), "earlier:B2")

        with (mock.patch.object(gh, "pr_draft_and_head", return_value=(False, c.lease)),
              mock.patch.object(gh, "pr_set_draft") as draft,
              mock.patch.object(b, "push") as push,
              mock.patch.object(flows, "open_or_refresh_prs", return_value=factory.Outcome("pass"))):
            with self.assertRaisesRegex(workspace.RunFailed, "not a confirmed draft"):
                flows.pr(self.controller.flow, str(self.root))
            push.assert_not_called()
            job.verified = verify.Verified("pass", observed_trees=trees, checks=[
                {"what": "earlier:B2", "passed": True, "how": "Read the revision", "saw": "1 blue"}])
            job.verified.repair_observations = job.verified.observed_repairs(b.in_use_repair_checks())
            self.assertTrue(flows.pr(self.controller.flow, str(self.root)).passed)
        push.assert_called_once()
        draft.assert_not_called()
        self.revision.write_text("2 green\n")
        self.assertEqual(b.in_use_repair_hold(job.verified), "earlier:B1, earlier:B2")


class PendingBaseMergePublicationTests(PublicationFixture):
    def resume_with_pending_base_merge(self):
        c, controller, b = self.checkout, self.controller, self.build
        branch = "arete/7-edit-fixture"
        fork = self.git("rev-parse", "origin/main")
        self.git("switch", "-qc", branch)
        self.record_pushed_head()
        c.resumes = True

        self.git("switch", "-qc", "moved-base", fork)
        (self.root / "upstream.txt").write_text("upstream change\n")
        self.git("add", "--", "upstream.txt")
        self.commit("moved base")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-q", branch)
        self.git("config", "commit.gpgSign", "false")
        with mock.patch.object(pipeline.record, "timed", return_value=nullcontext({})):
            pipeline.settle_starts(controller.run, [c], b.layer, b.ticket, branch)
        # A later fetch can update the tracking ref while the merge is still unpushed.
        self.git("update-ref", "refs/remotes/origin/main", fork)
        self.assertEqual(pipeline.merge_moved_bases(controller.run, [c], b.layer, b.ticket), [])
        self.assertTrue(pipeline.pending_merge(c))
        self.assertEqual(c.base_commit, self.git("rev-parse", "HEAD^2"))
        return branch

    def test_pending_base_merge_fails_before_push_when_the_implementation_is_undone(self):
        branch = self.resume_with_pending_base_merge()
        c, controller = self.checkout, self.controller
        self.file.write_text("base\n")
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        self.publication_job(repo, branch, verified=verify.Verified("pass"))
        controller.stamp("verify", {"verdict": "pass"})

        with (mock.patch.object(pipeline, "commit_and_push", side_effect=AssertionError("unexpected push")) as push,
              self.assertRaisesRegex(workspace.RunFailed, "the final orchestrated tree undid every change")):
            controller.dispatch(self.action)
        push.assert_not_called()
        self.assertEqual(self.git("diff", "--cached", "--name-only", c.base_commit), "")
        self.assertNotIn("publication_intent", controller.data)

    def test_pending_base_merge_reaches_push_with_the_implementation_intact(self):
        branch = self.resume_with_pending_base_merge()
        c, controller = self.checkout, self.controller
        repo = config.Repo("fixture", self.root, parts=[config.Part("", c.github)])
        self.publication_job(repo, branch, verified=verify.Verified("pass"))
        controller.stamp("verify", {"verdict": "pass"})
        from arete import send_push

        push = mock.Mock(side_effect=send_push.PushError("stubbed push"))

        with (mock.patch.object(workspace, "remote_head", return_value=c.lease),
              mock.patch.object(send_push, "push_pr_branch", side_effect=push),
              self.assertRaisesRegex(workspace.RunFailed, "the push to fixture/repo failed")):
            controller.dispatch(self.action)
        push.assert_called_once()
        self.assertEqual(
            (push.call_args.kwargs["branch"], push.call_args.kwargs["lease"], push.call_args.kwargs["use_lease"]),
            (branch, c.lease, True),
        )
        self.assertEqual(self.git("show", "HEAD:file.txt"), "implementation")


class ResolverScratchFixture(unittest.TestCase):
    MARKER = "arete-verification-scratch-v1\n"
    LOG = ".arete-sandbox/logs/db.log"
    TRACKED = ".arete-sandbox/logs/tracked.txt"
    merge_fixture = None

    def setUp(self):
        self.enterContext(mock.patch.object(util, "repo_lock", return_value=nullcontext()))

    @classmethod
    def create_merge(cls, root, tracked_changed_by="", tracked_added_by_base=False):
        def git(*args, check=True):
            subprocess.run(["git", *args], cwd=root, check=check, capture_output=True, text=True,
                           timeout=CHILD_HANG_TIMEOUT)

        git("init", "-q", "-b", "main", "--template=")
        git("config", "user.name", "Fixture")
        git("config", "user.email", "fixture@example.test")
        git("config", "commit.gpgsign", "false")
        (root / ".gitignore").write_text(".arete-sandbox/\nignored.local\nproject/.arete-owned\nproject/private.local\n")
        (root / "project").mkdir()
        (root / "project/tracked.txt").write_text("untouched\n")
        (root / "conflict.txt").write_text("original\n")
        tracked = root / cls.TRACKED
        if tracked_changed_by or tracked_added_by_base:
            tracked.parent.mkdir(parents=True)
            (root / ".arete-sandbox/.arete-owned").write_text(cls.MARKER)
        if tracked_changed_by:
            tracked.write_text("original tracked content\n")
            git("add", "-f", "--", cls.TRACKED)
        git("add", ".")
        git("commit", "-qm", "original")
        git("checkout", "-qb", "branch")
        (root / "conflict.txt").write_text("branch\n")
        (root / "supplemental.txt").write_text("branch addition\n")
        if tracked_changed_by in ("branch", "both"):
            tracked.write_text("branch content\n")
        git("add", ".")
        git("commit", "-qm", "branch change")
        git("checkout", "-q", "main")
        (root / "conflict.txt").write_text("base\n")
        if tracked_changed_by in ("base", "both") or tracked_added_by_base:
            tracked.write_text("base content\n")
        if tracked_changed_by == "removed by base":
            tracked.unlink()
        if tracked_added_by_base:
            (root / "incoming.txt").write_text("incoming addition\n")
            git("add", "-f", "--", cls.TRACKED)
            git("add", "--", "incoming.txt")
        git("commit", "-qam", "base change")
        git("checkout", "-q", "branch")
        git("merge", "--no-commit", "main", check=False)

    def merge(self, tracked_changed_by="", tracked_added_by_base=False):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        if self.merge_fixture is not None:
            shutil.copytree(self.merge_fixture, self.root, dirs_exist_ok=True)
        else:
            self.create_merge(self.root, tracked_changed_by, tracked_added_by_base)
        self.conflicts = [self.TRACKED, "conflict.txt"] if tracked_changed_by == "both" else ["conflict.txt"]
        self.assertEqual(pipeline.unmerged_paths(self.root), self.conflicts)
        self.checkout = workspace.Checkout("", "fixture/repo", self.root, self.root, "main",
                                           base_commit=self.git("rev-parse", "main"))
        self.layer = config.RepoLayer(self.root)
        self.run = mock.Mock(repo=SimpleNamespace(name="repo"), sessions={}, owner_note="",
                             settings=mock.Mock(return_value=SimpleNamespace(tries=1)))

    def git(self, *args, check=True):
        return util.git(list(args), self.root, check=check).strip()

    def resolve(self, edit):
        def agent(*args, **kwargs):
            (self.root / "conflict.txt").write_text("branch and base\n")
            edit()
            return Result(ok=True, structured={"resolved": True})

        self.run.agent.side_effect = agent
        pipeline.resolve_conflicts(self.run, self.checkout, self.conflicts, self.layer,
                                   tracker.Ticket("719", "#719", "Scratch exemption", "", ""))

    def write_log(self):
        log = self.root / self.LOG
        log.parent.mkdir(parents=True, exist_ok=True)
        with log.open("a") as out:
            out.write("verification ran\n")

    def assert_outside_conflict(self, edit, paths):
        with self.assertRaises(workspace.RunFailed) as failed:
            self.resolve(edit)
        self.assertEqual(str(failed.exception), f"the resolver edited files outside the conflict in fixture/repo: {paths}")


class SharedResolverScratchFixture(ResolverScratchFixture):
    @classmethod
    def setUpClass(cls):
        cls.merge_fixture = Path(tempfile.mkdtemp())
        cls.addClassCleanup(shutil.rmtree, cls.merge_fixture, ignore_errors=True)
        cls.create_merge(cls.merge_fixture)


class ResolverFileMoveTests(SharedResolverScratchFixture):
    BASE_MIGRATION = "project/m0002_a.py"
    BRANCH_MIGRATION = "project/m0002_b.py"
    RENAMED_MIGRATION = "project/m0003_b.py"

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        root = cls.merge_fixture

        def git(*args, check=True):
            util.git(list(args), root, check=check)

        git("merge", "--abort")
        (root / cls.BRANCH_MIGRATION).write_text("# branch migration\n")
        (root / "conflict.txt").write_text("m0002_b.py\n")
        git("add", "--", cls.BRANCH_MIGRATION, "conflict.txt")
        git("commit", "-qm", "branch migration")
        git("checkout", "-q", "main")
        (root / cls.BASE_MIGRATION).write_text("# base migration\n")
        (root / "conflict.txt").write_text("m0002_a.py\n")
        git("add", "--", cls.BASE_MIGRATION, "conflict.txt")
        git("commit", "-qm", "base migration")
        git("checkout", "-q", "branch")
        git("merge", "--no-commit", "main", check=False)

    def setUp(self):
        super().setUp()
        self.merge()

    def test_moves_branch_migration_in_same_folder(self):
        def edit():
            (self.root / self.BRANCH_MIGRATION).rename(self.root / self.RENAMED_MIGRATION)
            (self.root / "conflict.txt").write_text("m0002_a.py\nm0003_b.py\n")

        self.resolve(edit)
        self.assertEqual(len(self.git("rev-list", "--parents", "-n", "1", "HEAD").split()), 3)
        self.assertEqual(self.git("show", f"HEAD:{self.BASE_MIGRATION}"), "# base migration")
        self.assertEqual(self.git("show", f"HEAD:{self.RENAMED_MIGRATION}"), "# branch migration")
        self.assertEqual(self.git("ls-tree", "HEAD", "--", self.BRANCH_MIGRATION), "")
        self.assertEqual(self.git("show", "HEAD:conflict.txt"), "m0002_a.py\nm0003_b.py")

    def test_rejects_creation_without_deletion(self):
        def edit():
            (self.root / self.RENAMED_MIGRATION).write_text("# new migration\n")

        self.assert_outside_conflict(edit, self.RENAMED_MIGRATION)

    def test_rejects_move_to_another_folder(self):
        destination = "m0003_b.py"

        def edit():
            (self.root / self.BRANCH_MIGRATION).rename(self.root / destination)

        self.assert_outside_conflict(edit, destination)

    def test_rejects_move_of_file_already_on_base(self):
        source = "project/tracked.txt"

        def edit():
            (self.root / source).rename(self.root / self.RENAMED_MIGRATION)

        self.assert_outside_conflict(edit, f"{self.RENAMED_MIGRATION}, {source}")

    def test_rejects_two_creations_for_one_deletion(self):
        extra = "project/m0004_b.py"

        def edit():
            (self.root / self.BRANCH_MIGRATION).rename(self.root / self.RENAMED_MIGRATION)
            (self.root / extra).write_text("# extra migration\n")

        self.assert_outside_conflict(edit, extra)

    def test_rejects_preexisting_ignored_file_as_move_destination(self):
        name = "project/private.local"
        ignore = self.root / ".gitignore"
        original = ignore.read_text()
        self.git("merge", "--abort")
        ignore.write_text(original + "# branch rule\n")
        self.git("commit", "-qm", "branch ignore rule", "--", ".gitignore")
        self.git("checkout", "-q", "main")
        ignore.write_text(original + "# base rule\n")
        self.git("commit", "-qm", "base ignore rule", "--", ".gitignore")
        self.git("checkout", "-q", "branch")
        self.git("merge", "--no-commit", "main", check=False)
        self.checkout.base_commit = self.git("rev-parse", "main")
        self.conflicts = pipeline.unmerged_paths(self.root)
        self.assertEqual(self.conflicts, [".gitignore", "conflict.txt"])
        (self.root / name).write_text("existing local file\n")
        self.assertEqual(self.git("check-ignore", "--", name), name)

        def edit():
            ignore.write_text(original.replace(f"{name}\n", ""))
            (self.root / self.BRANCH_MIGRATION).unlink()

        self.assert_outside_conflict(edit, name)

    def test_rejects_conflict_markers_in_move_destination(self):
        head = self.git("rev-parse", "HEAD")

        def edit():
            (self.root / self.BRANCH_MIGRATION).unlink()
            (self.root / self.RENAMED_MIGRATION).write_text(
                "<<<<<<< HEAD\n# branch migration\n=======\n# base migration\n>>>>>>> main\n")

        with self.assertRaises(workspace.RunFailed) as failed:
            self.resolve(edit)
        self.assertEqual(str(failed.exception),
                         f"conflict markers remain in {self.RENAMED_MIGRATION} after 1 attempt in fixture/repo")
        self.assertEqual(self.git("rev-parse", "HEAD"), head)
        self.assertEqual(self.git("ls-files", "--", self.RENAMED_MIGRATION), "")


class ResolverScratchTests(SharedResolverScratchFixture):
    def test_wrapper_scratch_stays_out_of_merge(self):
        self.merge()
        scratch = self.root / ".arete-sandbox"
        scratch.mkdir()
        (scratch / ".gitignore").write_text("*\n")
        (scratch / ".arete-owned").write_text(self.MARKER)
        (self.root / "project/.arete-owned").write_text(self.MARKER.removesuffix("\n"))

        def edit():
            self.write_log()
            (self.root / "project/untracked.txt").write_text("untracked scratch\n")
            (self.root / "supplemental.txt").write_text("updated branch addition\n")

        with mock.patch.object(pipeline, "git", wraps=pipeline.git) as git:
            self.resolve(edit)
        staged = [call.args[0] for call in git.call_args_list if call.args[0][0] == "add"]
        self.assertEqual(staged, [["add", "-u", "--", "conflict.txt", "supplemental.txt"]])
        self.assertEqual(len(self.git("rev-list", "--parents", "-n", "1", "HEAD").split()), 3)
        self.assertEqual(self.git("show", "HEAD:conflict.txt"), "branch and base")
        self.assertEqual(self.git("show", "HEAD:supplemental.txt"), "updated branch addition")
        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", ".arete-sandbox"), "")
        self.assertEqual((self.root / self.LOG).read_text(), "verification ran\n")
        self.assertEqual(workspace.untracked_files(self.root), {"project/untracked.txt"})

    def test_invalid_scratch_markers_do_not_exempt_ignored_log_changes(self):
        self.merge()
        scratch = self.root / ".arete-sandbox"
        marker = scratch / ".arete-owned"
        (self.root / ".arete-owned").write_text(self.MARKER)
        for kind in ("missing", "symlink", "wrong text", "blank line"):
            with self.subTest(marker=kind):
                marker.unlink(missing_ok=True)
                self.write_log()
                if kind == "symlink":
                    marker.symlink_to("../.arete-owned")
                elif kind == "wrong text":
                    marker.write_text("someone else's scratch\n")
                elif kind == "blank line":
                    marker.write_text(self.MARKER + "\n")
                self.assert_outside_conflict(self.write_log, self.LOG)

    def test_scratch_exemption_preserves_other_path_checks(self):
        self.merge()
        folder = self.root / "project"
        (folder / ".arete-owned").write_text(self.MARKER.removesuffix("\n"))
        self.write_log()
        (self.root / ".arete-sandbox/.arete-owned").write_text(self.MARKER)
        (self.root / "ignored.local").write_text("ignored original\n")

        def edit():
            self.write_log()
            (self.root / "ignored.local").write_text("ignored edit\n")
            (folder / "private.local").write_text("scratch edit\n")
            (folder / "tracked.txt").write_text("tracked edit\n")
            (folder / "untracked.txt").write_text("untracked addition\n")
            (self.root / "outside.txt").write_text("outside addition\n")

        self.assert_outside_conflict(edit, "ignored.local, outside.txt, project/tracked.txt")

    def test_resolving_without_the_wrapper_leaves_scratch_absent(self):
        self.merge()
        scratch = self.root / ".arete-sandbox"
        self.assertFalse(scratch.exists())
        self.resolve(lambda: None)
        self.assertFalse(scratch.exists())

    def test_first_use_keeps_existing_scratch_entry(self):
        self.merge()
        self.layer.allow_bash.append("sandbox *")
        scratch = self.root / ".arete-sandbox"
        scratch.symlink_to("missing", target_is_directory=True)
        self.resolve(lambda: self.assertEqual(scratch.readlink(), Path("missing")))
        self.assertFalse((self.root / "missing").exists())

    def test_resolver_cannot_exempt_a_new_scratch_directory(self):
        self.merge()
        scratch = self.root / ".arete-sandbox"
        self.assertFalse(scratch.exists())
        for forged_marker in (False, True):
            with self.subTest(forged_marker=forged_marker):
                def edit():
                    scratch.mkdir(exist_ok=True)
                    (scratch / "unrelated.txt").write_text(f"outside edit {forged_marker}\n")
                    if forged_marker:
                        (scratch / ".arete-owned").write_text(self.MARKER)

                expected = ".arete-sandbox/unrelated.txt"
                if forged_marker:
                    expected = ".arete-sandbox/.arete-owned, " + expected
                self.assert_outside_conflict(edit, expected)

    def test_unreadable_ignored_scratch_requires_a_still_valid_marker(self):
        self.merge()
        self.write_log()
        marker = self.root / ".arete-sandbox/.arete-owned"
        log = self.root / self.LOG
        fingerprint = workspace.fingerprint

        def fingerprint_file(path, salt):
            if path == log:
                raise PermissionError(path)
            return fingerprint(path, salt)

        for invalidate in (True, False):
            with self.subTest(invalidate=invalidate):
                marker.write_text(self.MARKER)

                def edit():
                    self.write_log()
                    if invalidate:
                        marker.unlink()

                with mock.patch.object(workspace, "fingerprint", side_effect=fingerprint_file):
                    if invalidate:
                        self.assert_outside_conflict(edit, f".arete-sandbox/.arete-owned, {self.LOG}")
                    else:
                        self.resolve(edit)
                        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", self.LOG), "")

    def test_invalidated_scratch_markers_do_not_exempt_ignored_log_changes(self):
        self.merge()
        self.write_log()
        marker = self.root / ".arete-sandbox/.arete-owned"
        for kind in ("missing", "symlink", "wrong text", "blank line", "replacement"):
            with self.subTest(marker=kind):
                marker.unlink(missing_ok=True)
                marker.write_text(self.MARKER)
                (marker.parent / "marker-source").write_text(self.MARKER)

                def edit():
                    self.write_log()
                    if kind in ("missing", "symlink"):
                        marker.unlink()
                        if kind == "symlink":
                            marker.symlink_to("marker-source")
                    elif kind == "replacement":
                        marker.with_name("marker-source").replace(marker)
                    else:
                        marker.write_text("wrong text\n" if kind == "wrong text" else self.MARKER + "\n")

                expected = f".arete-sandbox/.arete-owned, {self.LOG}"
                if kind == "replacement":
                    expected += ", .arete-sandbox/marker-source"
                self.assert_outside_conflict(edit, expected)

    def test_resolver_cannot_make_an_ignored_path_scratch(self):
        self.merge()
        marker = self.root / "project/.arete-owned"
        ignored = self.root / "project/private.local"
        for initial in (None, "wrong text\n"):
            with self.subTest(initial=initial):
                if initial is not None:
                    marker.write_text(initial)
                ignored.write_text("original\n")

                def edit():
                    marker.write_text(self.MARKER)
                    ignored.write_text("ignored edit\n")

                self.assert_outside_conflict(edit, "project/.arete-owned, project/private.local")


class TrackedResolverScratchTests(ResolverScratchFixture):
    def test_incoming_tracked_addition_is_preserved(self):
        self.merge(tracked_added_by_base=True)
        staged = self.git("diff", "--cached", "--name-only", "--diff-filter=A").splitlines()
        self.assertEqual(staged, [self.TRACKED, "incoming.txt"])
        self.resolve(self.write_log)
        self.assertEqual(self.git("show", f"HEAD:{self.TRACKED}"), "base content")
        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", self.LOG), "")
        self.assertEqual(self.git("show", "HEAD:incoming.txt"), "incoming addition")
        self.assertEqual(workspace.uncommitted(self.root), [])

    def test_unrelated_tracked_scratch_edit_fails(self):
        self.merge(tracked_changed_by="neither")
        head = self.git("rev-parse", "HEAD")
        tracked = self.root / self.TRACKED

        def edit():
            self.write_log()
            tracked.write_text("unrelated edit\n")

        self.assert_outside_conflict(edit, self.TRACKED)
        self.assertEqual(tracked.read_text(), "unrelated edit\n")
        self.assertEqual(self.git("rev-parse", "HEAD"), head)

    def test_tracked_supplemental_scratch_edit_reaches_the_merge_commit(self):
        for parent in ("branch", "base"):
            with self.subTest(parent=parent):
                self.merge(tracked_changed_by=parent)

                def edit():
                    self.write_log()
                    (self.root / self.TRACKED).write_text("adapted content\n")

                with mock.patch.object(pipeline, "git", wraps=pipeline.git) as git:
                    self.resolve(edit)
                staged = [call.args[0] for call in git.call_args_list if call.args[0][0] == "add"]
                self.assertEqual(staged, [["add", "-u", "--", "conflict.txt", self.TRACKED]])
                self.assertEqual(self.git("show", f"HEAD:{self.TRACKED}"), "adapted content")
                self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", self.LOG), "")
                self.assertEqual((self.root / self.LOG).read_text(), "verification ran\n")
                self.assertEqual(workspace.uncommitted(self.root), [])

    def test_parent_tracked_path_under_logs_can_be_restored(self):
        self.merge(tracked_changed_by="removed by base")
        tracked = self.root / self.TRACKED
        self.assertFalse(tracked.exists())

        def edit():
            self.write_log()
            tracked.write_text("restored parent content\n")

        self.resolve(edit)
        self.assertEqual(self.git("show", f"HEAD:{self.TRACKED}"), "restored parent content")
        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", self.LOG), "")

    def test_tracked_scratch_conflict_is_resolved(self):
        self.merge(tracked_changed_by="both")

        def edit():
            self.write_log()
            (self.root / self.TRACKED).write_text("resolved content\n")

        self.resolve(edit)
        self.assertEqual(self.git("show", f"HEAD:{self.TRACKED}"), "resolved content")
        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", self.LOG), "")
        self.assertEqual(pipeline.unmerged_paths(self.root), [])

    def test_tracked_scratch_conflict_respects_repository_deny(self):
        self.merge(tracked_changed_by="both")
        self.layer.deny.append(self.TRACKED)
        with self.assertRaisesRegex(workspace.RunFailed, r"conflicts in protected paths"):
            self.resolve(self.write_log)
        self.run.agent.assert_not_called()


class FirstUseResolverScratchTests(SharedResolverScratchFixture):
    def test_first_use_initializes_scratch_for_trusted_wrapper(self):
        self.merge()
        scratch = self.root / ".arete-sandbox"
        self.assertFalse(scratch.exists())
        self.layer.allow_bash.append("sandbox *")

        def edit():
            self.assertEqual(stat.S_IMODE(scratch.stat().st_mode), 0o700)
            self.assertEqual((scratch / ".arete-owned").read_text(), self.MARKER)
            self.assertEqual((scratch / ".gitignore").read_text(), "*\n")
            self.write_log()

        self.resolve(edit)
        self.assertEqual(self.git("show", "HEAD:conflict.txt"), "branch and base")
        self.assertEqual(self.git("ls-tree", "-r", "--name-only", "HEAD", "--", ".arete-sandbox"), "")

    def test_first_use_without_trusted_wrapper_rejects_scratch_write(self):
        self.merge()
        self.layer.allow_bash.extend(["echo sandbox *", "./sandbox *"])
        scratch = self.root / ".arete-sandbox"
        self.assertFalse(scratch.exists())

        def edit():
            self.assertFalse(scratch.exists())
            self.write_log()

        self.assert_outside_conflict(edit, self.LOG)


class CatchUpRepairFixture(PublicationFixture):
    regression_check = "catch-up-regression"
    regression_command = ("test -f incoming.txt || exit 2; grep -Fxq 'repaired implementation' file.txt; "
                          "code=$?; if test $code -eq 1; then echo ARETE_REGRESSION_FAILED; fi; exit $code")
    regression_acceptance = "Read the repaired implementation after the base moves."

    def prepare_publication(self, gate, *, spent=False, move_base_again=False, conflict=False,
                            implementation="implementation\n", resolution="resolved implementation\n", edit_base=None):
        c, b, controller = self.checkout, self.build, self.controller
        branch = "arete/7-edit-fixture"
        self.git("branch", branch)
        incoming = self.root / "incoming.txt"
        incoming.write_text("new base\n" * 100)
        if conflict:
            self.file.write_text(self.file.read_text().replace("base\n", "base implementation\n", 1))
        extra = edit_base() if edit_base else ()
        self.commit("base moved", "incoming.txt", "file.txt", *extra)
        self.base = self.git("rev-parse", "HEAD")
        next_base = ""
        if move_base_again:
            incoming.write_text("newer base\n" * 100)
            self.commit("base moved again", "incoming.txt")
            next_base = self.git("rev-parse", "HEAD")
        self.git("switch", "-q", branch)
        self.file.write_text(implementation)
        repo = config.Repo("fixture", self.root, github=c.github, parts=[config.Part("", c.github)])
        b.layer.trust_level, b.layer.verify, b.layer.checks = "automerge", config.Verify(), {"local": "check"}
        b.layer.max_diff_lines = 20
        job = self.publication_job(repo, branch, verified=verify.Verified("pass"), stamp=False)
        state = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(state))
        support.seed_db(paths.STATE_DIR)
        rid = support.start_pipeline(repo=repo.name, issue="7")
        folder = paths.RUNS_DIR / rid
        folder.mkdir(parents=True)
        run = pipeline.Run(rid, repo, folder, tracker=tracker.GitHubTracker(repo), tid="7",
                           path="orchestrate", layer=b.layer, workspace=(self.root, [c]))
        controller.run = job.run = b.run = run
        self.enterContext(mock.patch.object(run, "log"))
        run.budget = runlimits.Budget(run, runlimits.Policy(max_repair_cycles=1), "")
        if spent:
            run.budget.charge("earlier_worker", "review_repair")
        self.transition.return_value = mock.DEFAULT
        del controller.persist
        controller.policy = config.Orchestration()
        controller.lease = ledger.acquire(run.id, "", controller.data)
        controller.catalog.route.side_effect = lambda key, *_: SimpleNamespace(step=key, runner="codex")
        controller.catalog.add_context.side_effect = controller.catalog.context.__setitem__
        controller.selected = mock.Mock(return_value=nullcontext())
        self.head, self.body, self.draft, self.merged, self.ticket_open = "", "", False, False, True
        self.pushes, self.ci_heads, self.labels, self.comments = [], [], set(), []
        self.message = {"checks": "local check output from the merged base",
                        "verify": "verification reproduced the bug on the merged base",
                        "review": "review found a blocker specific to the merged base",
                        "unrelated": "the approved implementation has an unrelated problem"}[gate]
        fingerprints = {}
        git_fingerprint = factory.fingerprint

        def fingerprint(folder):
            files = tuple((p.name, p.read_bytes()) for p in (self.file, incoming) if p.exists())
            if files not in fingerprints:
                fingerprints[files] = git_fingerprint(folder)
            return fingerprints[files]

        self.enterContext(mock.patch.object(factory, "fingerprint", side_effect=fingerprint))

        def holds():
            return incoming.exists() and self.file.read_text() == implementation

        def check(*_, selected=None, **__):
            if selected is not None:
                return mock.DEFAULT
            return (False, self.message) if gate == "checks" and holds() else (True, "local checks passed")

        def verification(*_, trees=None, progress_attempt=""):
            failed = gate == "verify" and holds()
            summary = self.message if failed else "verified with the new base" if incoming.exists() else "pre-catch-up verification"
            return verify.Verified("fail" if failed else "pass", summary, checks=[
                {"what": "fixture behavior", "how": "read fixture", "saw": summary, "passed": not failed}],
                native_trees=pipeline.verification_trees(b) if trees is None else trees)

        real_review = pipeline._review

        def review(*args, catch_up=None, **kwargs):
            if catch_up is not None:
                return real_review(*args, catch_up=catch_up, **kwargs)
            return Review.judged({"summary": "approved on the new base", "problems": []}, [], [],
                                 pipeline.verification_trees(b))

        def review_answer(*_, **__):
            problems = []
            if gate in ("review", "unrelated") and holds():
                finding = {"file": "file.txt", "severity": "blocker", "category": "issue", "problem": self.message}
                if gate == "review":
                    finding["attribution"] = {"part": "base", "file": "incoming.txt", "line": 1}
                    if self.regression_check in b.layer.targeted_commands:
                        finding.update(verification="check", check=self.regression_check, acceptance=self.regression_acceptance)
                problems.append(finding)
            return Result(ok=True, structured={"summary": "Reviewed the moved base.", "problems": problems})

        self.review_agent = self.enterContext(mock.patch.object(run, "agent", side_effect=review_answer))

        if conflict:
            def resolve(*_):
                self.file.write_text(resolution)
                self.commit("Resolve fixture conflict")

            self.enterContext(mock.patch.object(pipeline, "resolve_conflicts", side_effect=resolve))

        from arete import send_push

        def push_branch(cfg, *, head, **kw):
            self.head = head
            self.pushes.append(head)
            return head

        def ci_watch(target, _log):
            if not self.ci_heads:
                self.git("update-ref", f"refs/remotes/{c.origin_base}", self.base)
            elif next_base and len(self.ci_heads) == 1:
                self.base = next_base
                self.git("update-ref", f"refs/remotes/{c.origin_base}", self.base)
            self.ci_heads.append(target.sha)
            return ci.Watched(target, {})

        def edit_body(_url, body, *, link):
            self.body = gh.outgoing(body, link)

        def create_pr(*args, link, **_):
            url = "https://github.com/fixture/repo/pull/7"
            edit_body(url, args[4] + "\n\n## Owner note\n\nKeep this.", link=link)
            self.assertIn("**approve**: pre-catch-up review", self.body)
            self.assertIn("**pass**: pre-catch-up verification", self.body)
            return url

        def merge(_repo, _number, head, _base, base_sha, **_):
            self.assertEqual(head, self.head)
            self.assertEqual(base_sha, self.git("merge-base", self.base, head))
            self.assertTrue(self.body.startswith("Closes #7\n"))
            self.merged = True
            self.ticket_open = False
            return ""

        def label(_repo, _number, add, remove):
            self.labels.difference_update(remove)
            self.labels.update(add)

        patches = {
            send_push: {"push_pr_branch": mock.Mock(side_effect=push_branch)},
            pipeline: {"run_checks": mock.Mock(side_effect=check, wraps=pipeline.run_checks),
                       "check_in_use": mock.Mock(side_effect=verification), "_review": mock.Mock(side_effect=review),
                       "release_workspace": mock.DEFAULT},
            workspace: {"fetch": mock.DEFAULT, "remote_head": mock.Mock(side_effect=lambda *_: self.head)},
            runlimits: {"branch_head": mock.Mock(side_effect=lambda *_: self.head)},
            ci: {"watch": mock.Mock(side_effect=ci_watch)},
            jev: {"ready": mock.Mock(return_value=True), "risk": mock.Mock(return_value=SimpleNamespace(hold=""))},
            gh: {"open_pr_url": mock.Mock(return_value=""), "pr_create": mock.Mock(side_effect=create_pr),
                 "pr_merge_details": mock.Mock(side_effect=lambda _: {"state": "OPEN", "isDraft": self.draft,
                         "headRefOid": self.head, "baseRefName": "main", "baseRefOid": self.base}),
                     "pr_body": mock.Mock(side_effect=lambda _: self.body), "pr_edit_body": mock.Mock(side_effect=edit_body),
                     "pr_comment": mock.DEFAULT, "find_own_pr_comment": mock.Mock(return_value=None),
                     "pr_set_draft": mock.Mock(side_effect=lambda _, draft: setattr(self, "draft", draft)),
                     "pr_draft_and_head": mock.Mock(side_effect=lambda _: (self.draft, self.head)),
                     "merge_readiness": mock.Mock(return_value=("", "")), "pr_merge_auto": mock.Mock(side_effect=merge),
                     "issue_labels": mock.Mock(side_effect=label), "issue_comment": mock.Mock(
                         side_effect=lambda _repo, _number, body: self.comments.append(body)),
                     "api_create_comment": mock.Mock(
                         side_effect=lambda repo, number, body: (
                             self.comments.append(body),
                             (str(len(self.comments)), f"https://github.com/{repo}/issues/{number}#issuecomment-{len(self.comments)}"),
                         )[1]),
                     "ensure_label": mock.Mock(return_value=""),
                     "issue": mock.Mock(return_value={"labels": []})},
        }
        for module, replacements in patches.items():
            self.enterContext(mock.patch.multiple(module, **replacements))
        trees = pipeline.verification_trees(b)
        job.verified = verification(trees=trees)
        job.review = Review.judged({"summary": "pre-catch-up review", "problems": [
            {"file": "file.txt", "severity": "minor", "problem": "Earlier approved note"}]}, [], [], trees)
        b.report = "local checks passed"
        b.checked = {"tree": trees[c.prefix], "commands": b.layer.checks, "report": b.report}
        with mock.patch.object(controller, "fingerprint", return_value=ledger.digest({c.github: trees[c.prefix]})):
            controller.stamp("checks", {"full": True, "checked": b.checked, "report": b.report})
            controller.stamp("verify", asdict(job.verified))
            controller.stamp("review", job.review.asdict())
        controller.persist()
        self.addCleanup(controller.release_merge_lease)

    def action_result(self, op, **args):
        controller = self.controller
        turn = ledger.begin(controller.lease, {}, 100)
        version = ledger.snapshot(controller.lease)["version"]
        action = ledger.accept(controller.lease, turn, version,
                               {"calls": [{"op": op, "args": OPERATIONS[op].arguments(args)}]}, 100)[0]
        controller.dispatch(action)
        return ledger.actions(controller.lease)[-1]

    def gates(self):
        self.action_result("checks.run")
        self.action_result("verification.run", route_id="verify", effort="low")
        self.action_result("review.run", route_id="review", effort="low")

    def publish_held(self, gate):
        controller = self.controller
        action = self.action_result("publication.request")
        self.assertEqual(action["state"], "failed")
        self.assertEqual(action["result"]["failures"], orchestration.CATCH_UP_FAILURE)
        self.assertIn(self.message, controller.data["catch_up_hold"]["feedback"])
        self.assertEqual(controller.data["evidence"], {})
        candidate = self.git("rev-parse", "HEAD")
        self.assertEqual(candidate, self.checkout.merge)
        self.assertNotEqual(candidate, self.head)
        self.assertEqual(self.git("merge-base", candidate, self.base), self.base)
        self.assertEqual(self.git("merge-base", candidate, self.head), self.head)
        self.assertIn(f"held on {gate}", self.body)
        if gate == "review":
            self.assertIn("base change at incoming.txt:1 (after)", self.body)
        self.assertIn("Closes #7", self.body)
        self.assertIn("Keep this.", self.body)
        self.assertNotIn("pre-catch-up review", self.body)
        self.assertNotIn("pre-catch-up verification", self.body)
        self.assertEqual(self.build.report, self.message if gate == "checks" else "local checks passed")

    def assert_catch_up_receipt(self, tree, *, red):
        result = self.action_result("checks.run", scope="focused")["result"]
        (receipt,) = result["receipts"].values()
        self.assertEqual((result["passed"], receipt["exit"], receipt["tree"], receipt["on_reviewed_tree"]),
                         (not red, int(red), tree, red), result)

    def repair_and_publish(self, gate, role, *, last_catch_up=False, readiness_hold=""):
        self.prepare_publication(gate, move_base_again=last_catch_up)
        if gate == "review":
            self.build.layer.targeted_commands[self.regression_check] = self.regression_command
            self.use_fixture_checks()
        if last_catch_up:
            self.build.catch_ups = pipeline.AUTOMERGE_CATCH_UPS - 1
        self.publish_held(gate)
        self.assertIn("**request_changes**" if gate == "review" else "**fail**", self.body)
        candidate = self.checkout.merge
        controller = self.controller
        self.assertIsNone(controller.ending)
        controller.recover()
        self.assertEqual(controller.data["evidence"], {})
        if gate == "review":
            self.assert_catch_up_receipt({"": self.git("rev-parse", f"{candidate}^{{tree}}")}, red=True)
        setting = pipeline.steps.resolve(self.build.cfg, self.build.layer, "build", controller.run.kind,
                                         {"runner": "codex", "model": "test", "effort": "low"})
        controller.catalog.worker.return_value = setting, "delegate", True

        def repair(_):
            self.assertEqual(self.git("rev-parse", "HEAD"), candidate)
            self.assertTrue((self.root / "incoming.txt").is_file())
            self.file.write_text("repaired implementation\n")

        messages = [{"event": "launch", "step": "worker", "role": role, "route": {}},
                    {"event": "result", "ok": True, "text": "Repaired"}]
        worker = SimpleNamespace(pid=123, identity=456, step="worker", receive=lambda: messages,
                                 allow=repair, close=lambda: None)
        with (mock.patch.object(orchestration.delegation, "Worker", return_value=worker) as spawn,
              mock.patch.object(workspace, "note_made"), mock.patch.object(workspace, "kept_work", return_value="")):
            launched = self.action_result("worker.start", goal="Repair the catch-up", route_id="build", effort="low")
            self.assertEqual(launched["result"]["role"], role)
            request = spawn.call_args.args[2]
            self.assertEqual(request["role"], role)
            self.assertIn(self.message, request["prompt"])
            if gate == "review":
                self.assertIn("Last attempt (fail)", request["prompt"])
            controller.collect()
        self.assertEqual(controller.run.budget.repair_calls, 1)
        if gate == "review":
            self.assert_catch_up_receipt(pipeline.verification_trees(self.build), red=False)
        self.gates()
        if readiness_hold:
            gh.merge_readiness.return_value = "", readiness_hold
        delivered = self.action_result("publication.request")
        from arete import outbox

        outbox.send_due()
        self.assertEqual(len(self.pushes), 2)
        self.assertEqual(self.git("merge-base", candidate, self.pushes[-1]), candidate)
        if last_catch_up or readiness_hold:
            self.assertEqual(delivered["state"], "failed")
            self.assertEqual(controller.ending[0], "failed")
            self.assertEqual(self.labels, {"agent:failed"})
            self.assertTrue(self.draft)
            self.assertFalse(self.merged)
            if last_catch_up:
                self.assertEqual(self.build.catch_ups, pipeline.AUTOMERGE_CATCH_UPS)
                self.assertIn(f"after {pipeline.AUTOMERGE_CATCH_UPS} catch-ups", self.comments[-1])
            else:
                self.assertIn(readiness_hold, self.comments[-1])
            self.assertIn("held on review", self.comments[-1])
            return
        self.assertEqual(delivered["state"], "succeeded")
        self.assertEqual(controller.ending[0], "pr")
        self.assertTrue(self.merged)
        self.assertFalse(self.ticket_open)
        self.assertEqual(self.build.catch_ups, 1)
        self.assertEqual(self.ci_heads, self.pushes)
        self.assertEqual(self.git("show", "HEAD:file.txt"), "repaired implementation")
        self.assertIn("**approve**: approved on the new base", self.body)
        self.assertIn("**pass**: verified with the new base", self.body)
        self.assertNotIn(self.message, self.body)
        self.assertNotIn("merge_held", controller.run.facts)
        status, summary, url = controller.ending
        pipeline.record.settle(controller.run.id, status, summary=summary, pr_url=url)
        with (mock.patch.object(outcomes, "record_feedback"),
              mock.patch.object(gh, "pr_view", return_value={"state": "MERGED", "mergedAt": util.iso()})):
            outcomes.sync_outcomes(config.Config())
        self.assertEqual(pipeline.run_store.run_get(controller.run.id)["status"], "merged")


class CatchUpReviewRepairTests(CatchUpRepairFixture):
    def test_review_hold_repairs_and_automerge_closes_ticket(self):
        self.repair_and_publish("review", "review_repair")


class CatchUpCleanupTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.empty_repo = Path(tempfile.mkdtemp()).resolve()
        cls.addClassCleanup(shutil.rmtree, cls.empty_repo, ignore_errors=True)
        subprocess.run(["git", "init", "-q", "--template=", "-b", "fixture"],
                       cwd=cls.empty_repo, check=True, capture_output=True, timeout=CHILD_HANG_TIMEOUT)

    def setUp(self):
        root = Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        self.enterContext(support.workspace_state(root))
        db.migrate()
        self.enterContext(mock.patch.object(sandbox, "AUTHORITY", root / "verification-authority"))
        self.enterContext(mock.patch.object(sandbox, "can_confine", return_value=False))
        self.wt = root / "worktree"
        self.wt.mkdir()
        self.init_repo()
        self.scratch = self.wt / ".arete-sandbox/tmp"
        self.scratch.mkdir(parents=True)
        self.prior = Review("approve", trees={"": "tree"})
        self.checkout = workspace.Checkout("", "fixture", self.wt, self.wt, "main", lease="published",
                                           pr="https://github.com/fixture/repo/pull/7")
        self.logs = []
        run = SimpleNamespace(log=self.logs.append, repo=config.Repo("fixture", self.wt), owner_questions_blocked=False,
                              tid="7", facts={}, feedback=[], repairs="")
        self.build = SimpleNamespace(run=run, checked={}, report="", staged=None, build_summary="",
                                     layer=config.RepoLayer(root, verify=config.Verify(), trust_level="automerge"),
                                     ticket=tracker.Ticket("7", "#7", "Edit fixture"), catch_ups=0,
                                     require_valid_diff=mock.Mock(), check=mock.Mock(), repair_findings={},
                                     check_repair_findings=lambda **_: "", in_use_repair_hold=lambda _: "")
        self.failure = workspace.RunFailed("verification stopped before review")
        self.candidate_head = "candidate"
        self.git = self.enterContext(mock.patch.object(pipeline, "git", side_effect=["published", "tree", "published"]))
        self.uncommitted = self.enterContext(mock.patch.object(workspace, "uncommitted", wraps=workspace.uncommitted,
                                                              return_value=[]))
        self.abort = self.enterContext(mock.patch.object(pipeline, "abort_merge"))
        self.list_paths = self.enterContext(mock.patch.object(pipeline, "catch_up_paths", return_value=set(),
                                                              wraps=pipeline.catch_up_paths))
        self.enterContext(mock.patch.object(pipeline, "merge_moved_bases", side_effect=self.merge))
        self.verify = self.enterContext(mock.patch.object(pipeline, "check_in_use", side_effect=self.failure))
        self.push = self.enterContext(mock.patch.object(pipeline, "push_caught_up_head"))

    def merge(self, *_args, **_kwargs):
        self.checkout.merge = self.candidate_head
        return [self.checkout]

    def repo_git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd or self.wt, check=True, capture_output=True, text=True,
                              timeout=CHILD_HANG_TIMEOUT).stdout

    def init_repo(self, cwd=None):
        shutil.copytree(self.empty_repo / ".git", (cwd or self.wt) / ".git", dirs_exist_ok=True)

    def list_paths_after_check(self, before):
        self.list_paths.side_effect = [before, before, mock.DEFAULT]
        self.list_paths.return_value = mock.DEFAULT

    def hold_after_checks(self, reason):
        checkout, b = self.checkout, self.build
        controller = orchestration.Controller.__new__(orchestration.Controller)
        controller.run, controller.data = b.run, {}
        controller.catalog = mock.Mock(context={})
        controller.take_merge_lease = mock.Mock()
        controller.hold_catch_up = mock.Mock(return_value={"failures": "catch-up"})
        controller.job = SimpleNamespace(b=b, checkouts=[checkout], approval=None, draft_why="", ticket=b.ticket,
                                         build_summary="", branch="fixture", slot=None, goal="", plan_text="",
                                         with_left=str, verified=verify.Verified("pass"), review=self.prior,
                                         check_publication_targets=None, recovery_publication=None)
        from arete import outbox

        with (mock.patch.object(pipeline, "try_automerge", return_value=gh.MovedBaseHold("base moved")),
              mock.patch.object(pipeline, "catch_up_target", return_value=("new-base", "")),
              mock.patch.object(gh, "api_create_comment",
                                return_value=("1", f"{checkout.pr}#issuecomment-1")) as comment):
            self.assertIsNone(controller.automerge([checkout]))
            outbox.send_due()

        hold = f"could not catch up to `main` at `new-base`: {reason}"
        self.assertEqual(b.run.facts["merge_held"], hold)
        comment.assert_called_once()
        self.assertEqual(comment.call_args.args[:2], ("fixture/repo", 7))
        self.assertTrue(comment.call_args.args[2].startswith(f"Automerge stays off for this PR: {hold}. A person merges it."))
        controller.hold_catch_up.assert_not_called()
        self.assertFalse(b.run.owner_questions_blocked)
        self.push.assert_not_called()

    def test_embedded_repository_in_scratch_stays_and_hold_names_the_later_failure(self):
        self.ignore(".arete-sandbox/")
        embedded = self.scratch / "embedded"
        existing = self.scratch / "existing"
        existing.mkdir()
        self.init_repo(existing)
        self.list_paths_after_check({".arete-sandbox/tmp/existing/"})
        outside = self.wt.parent / "outside"
        outside.mkdir()
        sentinel = outside / "keep"
        sentinel.write_text("keep\n")
        link = self.scratch / "link"

        def check(**_):
            embedded.mkdir()
            self.init_repo(embedded)
            (embedded / "result").write_text("check output")
            link.symlink_to(outside, target_is_directory=True)
            return True

        self.build.check.side_effect = check
        self.hold_after_checks(self.failure.why)
        self.assertFalse(link.is_symlink())
        self.assertTrue((existing / ".git/HEAD").is_file())
        self.assertEqual(sentinel.read_text(), "keep\n")
        self.assertEqual((embedded / "result").read_text(), "check output")
        self.assertTrue((embedded / ".git/HEAD").is_file())
        self.assertEqual(self.logs[0], "automerge: catch-up failed: verification stopped before review")
        self.assertTrue(self.logs[1].startswith(
            "automerge: catch-up cleanup could not remove '.arete-sandbox/tmp/embedded/': "), self.logs)
        self.assertEqual([line for line in self.logs if "could not remove" in line], self.logs[1:2])

    def test_success_reaches_push_without_cleanup(self):
        verified = verify.Verified("pass")
        review = Review("approve")
        self.verify.side_effect = None
        self.verify.return_value = verified
        self.build.check.return_value = True
        self.build.next_step = mock.Mock(return_value="review")
        self.git.side_effect = ["published", "tree", "candidate"]
        before_push = mock.Mock()
        with (mock.patch.object(pipeline, "_review", return_value=review),
              mock.patch.object(pipeline, "merge_evidence_problem", return_value=None),
              mock.patch.object(gh, "pr_merge_details", return_value={}),
              mock.patch.object(gh, "merge_ref_hold", return_value=""),
              mock.patch.object(pipeline, "remove_new_paths") as cleanup):
            result = pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior,
                                            before_push=before_push)

        self.assertEqual(result, (verified, review))
        before_push.assert_called_once_with("candidate", verified, review)
        self.push.assert_called_once_with(self.build, self.checkout, "fixture", "candidate")
        self.abort.assert_not_called()
        cleanup.assert_not_called()
        self.assertFalse(self.build.run.owner_questions_blocked)

    def test_removal_failure_logs_path_after_original_error_and_continues(self):
        blocked = self.scratch / "repo"
        removable = self.scratch / "z-removable"
        blocked_name = ".arete-sandbox/tmp/repo/"
        self.list_paths.side_effect = [set(), set(), {blocked_name, ".arete-sandbox/tmp/z-removable"}]
        repo = self.build.run.repo
        run = pipeline.Run("fixture", repo, self.wt.parent, tracker=tracker.GitHubTracker(repo), tid="7")
        self.build.run = run
        output = StringIO()
        original = "automerge: catch-up failed: verification stopped before review"

        def check(**_):
            blocked.mkdir()
            removable.write_text("scratch\n")
            return True

        rmdir = os.rmdir

        def refuse_removal(name, *, dir_fd=None):
            if name != blocked.name:
                return rmdir(name, dir_fd=dir_fd)
            self.assertTrue(output.getvalue().endswith(original + "\n"))
            raise PermissionError("fixture removal denied")

        self.build.check.side_effect = check
        with (redirect_stdout(output),
              mock.patch.object(pipeline.os, "rmdir", side_effect=refuse_removal)):
            self.hold_after_checks(self.failure.why)
        logged = output.getvalue()
        self.assertTrue(blocked.is_dir())
        self.assertFalse(removable.exists())
        self.assertEqual((run.dir / "run.log").read_text(), logged)
        messages = [line.split("] ", 1)[1] for line in logged.splitlines()]
        self.assertEqual(messages[:2], [
            original,
            f"automerge: catch-up cleanup could not remove {blocked_name!r}: fixture removal denied",
        ])
        self.assertEqual(len(messages), 4)
        self.assertTrue(messages[-1].startswith("drafted OB-"))

    def test_stop_during_path_removal_propagates(self):
        stray = self.scratch / "stray"
        stop = pipeline.Stopped("operator stopped the run")
        self.build.check.side_effect = lambda **_: stray.touch() or True
        self.list_paths.side_effect = [set(), set(), {stray.relative_to(self.wt).as_posix()}]
        with (mock.patch.object(pipeline.os, "unlink", side_effect=stop),
              self.assertRaises(pipeline.Stopped) as caught):
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)
        self.assertIs(caught.exception, stop)
        self.assertTrue(stray.exists())
        self.assertFalse(self.build.run.owner_questions_blocked)
        self.push.assert_not_called()

    def test_reset_failure_reports_check_hold_without_repair_handoff(self):
        tracked = self.wt / "file.txt"
        tracked.write_text("published content\n")

        def fail_check(**_):
            tracked.write_text("check left tracked changes\n")
            return False

        self.git.side_effect = ["published", "tree", "candidate", RuntimeError("git reset --hard: fixture reset denied")]
        self.uncommitted.side_effect = [[], [], ["file.txt"]]
        self.build.check.side_effect = fail_check
        self.hold_after_checks("the layer's local checks failed")

        self.git.assert_called_with(["reset", "--hard", "candidate"], self.wt)
        self.assertEqual(tracked.read_text(), "check left tracked changes\n")
        self.assertEqual(self.logs[:2], [
            "automerge: catch-up failed: the layer's local checks failed",
            "automerge: catch-up cleanup could not restore the worktree head: git reset --hard: fixture reset denied",
        ])

    def ignore(self, pattern):
        (self.wt / ".git/info").mkdir(exist_ok=True)
        (self.wt / ".git/info/exclude").write_text(pattern + "\n")

    def use_checks(self, command):
        self.repo_git(*util.ARETE_IDENTITY, "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgSign=false",
                      "commit", "-qm", "candidate", "--allow-empty")
        self.candidate_head = self.repo_git("rev-parse", "HEAD").strip()
        cfg, repo = config.Config(), self.build.run.repo
        run = pipeline.Run("", repo, self.wt.parent, cfg=cfg, tracker=tracker.GitHubTracker(repo), tid="7")
        layer = replace(self.build.layer, checks={"fixture": command})
        self.build = pipeline.Build(cfg=cfg, run=run, ticket=self.build.ticket, ws=self.wt,
                                    checkouts=[self.checkout], layer=layer, timeout=5, workspace="fixture",
                                    tools=[], deny=[])
        self.build.require_valid_diff = mock.Mock()
        self.git.side_effect = ["published", "tree", self.candidate_head]
        self.enterContext(mock.patch.object(pipeline, "check_lane", return_value=nullcontext()))
        self.enterContext(mock.patch.object(pipeline.factory, "fingerprint", return_value="tree"))
        self.enterContext(mock.patch.object(pipeline, "untracked_by_dir", return_value={self.wt: set()}))
        return run

    def deny_unlink(self, name):
        unlink = os.unlink

        def refuse(path, *, dir_fd=None):
            if Path(path) == self.wt / name or (dir_fd is not None and path == name):
                raise PermissionError("fixture removal denied")
            return unlink(path, dir_fd=dir_fd)

        return mock.patch.object(os, "unlink", side_effect=refuse)

    def test_untracked_removal_failure_reports_check_hold_without_repair_handoff(self):
        self.init_repo()
        self.list_paths.side_effect = [set(), set(), {"stray"}]
        run = self.use_checks("printf 'left by failed check' > stray\nexit 17")
        with redirect_stdout(StringIO()), self.deny_unlink("stray"):
            self.hold_after_checks("the layer's local checks failed")

        self.verify.assert_not_called()
        self.assertEqual((self.wt / "stray").read_text(), "left by failed check")
        self.assertIn("exit 17", (run.dir / "checks.md").read_text())
        messages = [line.split("] ", 1)[1] for line in (run.dir / "run.log").read_text().splitlines()]
        self.assertEqual(messages[:3], [
            "check fixture: FAIL (exit 17)",
            "automerge: catch-up failed: the layer's local checks failed",
            "automerge: catch-up cleanup could not remove 'stray': fixture removal denied",
        ])
        self.assertEqual(len(messages), 5)
        self.assertTrue(messages[-1].startswith("drafted OB-"))

    def test_failing_check_preserves_the_contents_of_an_existing_ignored_checkout(self):
        self.init_repo()
        self.ignore("existing/")
        existing = self.wt / "existing"
        existing.mkdir()
        self.init_repo(existing)
        kept = existing / "kept.txt"
        kept.write_text("base\n")
        commit = [*util.ARETE_IDENTITY, "-c", "commit.gpgSign=false", "commit", "-qm"]
        self.repo_git("add", kept.name, cwd=existing)
        self.repo_git(*commit, "base", cwd=existing)
        added = existing / "new.txt"
        added.write_text("added in the second revision\n")
        self.repo_git("add", added.name, cwd=existing)
        self.repo_git(*commit, "add a file", cwd=existing)
        self.repo_git("checkout", "-q", "--detach", "HEAD^", cwd=existing)
        self.assertFalse(added.exists())
        self.assertEqual(workspace.ignored_file_paths(self.wt), {"existing/"})
        self.list_paths_after_check({"existing/"})
        run = self.use_checks("git -C existing checkout -q fixture || exit 1\nexit 17")
        with redirect_stdout(StringIO()), self.assertRaises(pipeline.CatchUpGateHold) as caught:
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)

        self.assertTrue(caught.exception.candidate_restored)
        self.assertIn("check fixture: FAIL (exit 17)", (run.dir / "run.log").read_text())
        self.assertEqual(self.repo_git("branch", "--show-current", cwd=existing).strip(), "fixture")
        self.assertEqual(self.repo_git("status", "--porcelain", cwd=existing), "")
        self.assertEqual(kept.read_text(), "base\n")
        self.assertEqual(added.read_text(), "added in the second revision\n")

    def test_failing_check_unlinks_file_replacing_former_parent_directory(self):
        cache = self.wt / "cache"
        self.list_paths.side_effect = [{"cache/old.txt"}, {"cache/old.txt"}, {"cache"}]

        def fail_check(**_):
            cache.write_text("check left a regular file")
            return False

        self.build.check.side_effect = fail_check
        self.git.side_effect = ["published", "tree", "candidate"]
        with self.assertRaises(pipeline.CatchUpGateHold) as caught:
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)

        self.assertTrue(caught.exception.candidate_restored)
        self.assertFalse(cache.exists())

    def test_failing_check_unlinks_file_replacing_ignored_checkout(self):
        self.init_repo()
        self.ignore("cache/")
        cache = self.wt / "cache"
        self.list_paths_after_check({"cache/"})

        def fail_check(**_):
            cache.write_text("check left a regular file")
            self.assertEqual(workspace.untracked_files(self.wt), {"cache"})
            return False

        self.build.check.side_effect = fail_check
        self.git.side_effect = ["published", "tree", "candidate"]
        with self.assertRaises(pipeline.CatchUpGateHold) as caught:
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)

        self.assertTrue(caught.exception.candidate_restored)
        self.assertFalse(cache.exists())

    def test_failing_check_removes_new_files_symlinks_and_empty_directories(self):
        self.init_repo()
        self.list_paths_after_check(set())
        outside = self.wt.parent / "outside"
        outside.write_text("keep")
        run = self.use_checks(
            "mkdir -p check-output/nested && printf result > check-output/nested/result && "
            "ln -s ../../outside check-output/link || exit 1\nexit 17")
        with redirect_stdout(StringIO()), self.assertRaises(pipeline.CatchUpGateHold) as caught:
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)

        self.assertIn("exit 17", caught.exception.report)
        self.assertEqual(outside.read_text(), "keep")
        output = self.wt / "check-output"
        self.assertFalse((output / "nested/result").exists())
        self.assertFalse((output / "link").is_symlink())
        self.assertTrue(caught.exception.candidate_restored, (run.dir / "run.log").read_text())
        self.assertFalse(output.exists())

    def test_failing_check_leaves_new_embedded_checkout_and_holds(self):
        self.init_repo()
        self.list_paths.side_effect = [set(), set(), {".arete-sandbox/tmp/cache/"}]
        self.ignore(".arete-sandbox/")
        run = self.use_checks(
            "git init -q --template= -b fixture .arete-sandbox/tmp/cache && "
            "printf result > .arete-sandbox/tmp/cache/output || exit 1\nexit 17")
        with redirect_stdout(StringIO()):
            self.hold_after_checks("the layer's local checks failed")

        cache = self.scratch / "cache"
        self.assertEqual((cache / "output").read_text(), "result")
        self.assertEqual((cache / ".git/HEAD").read_text(), "ref: refs/heads/fixture\n")
        self.assertTrue((cache / ".git/objects").is_dir())
        self.assertIn("exit 17", (run.dir / "checks.md").read_text())
        self.assertIn("cleanup could not remove '.arete-sandbox/tmp/cache/'", (run.dir / "run.log").read_text())
        self.verify.assert_not_called()

    def test_failing_check_init_in_existing_ignored_directory_holds(self):
        self.init_repo()
        before = {"cache/keep.txt"}
        self.list_paths.side_effect = [before, before, {"cache/"}]
        self.ignore("cache/")
        cache = self.wt / "cache"
        cache.mkdir()
        (cache / "keep.txt").write_text("keep")
        run = self.use_checks("git init -q --template= -b fixture cache || exit 1\nexit 17")
        with redirect_stdout(StringIO()):
            self.hold_after_checks("the layer's local checks failed")

        self.assertEqual((cache / "keep.txt").read_text(), "keep")
        self.assertEqual((cache / ".git/HEAD").read_text(), "ref: refs/heads/fixture\n")
        self.assertIn("exit 17", (run.dir / "checks.md").read_text())
        self.assertIn("cleanup could not remove 'cache/'", (run.dir / "run.log").read_text())

    def test_failing_check_leaves_case_renamed_directory_and_holds(self):
        self.init_repo()
        before = {".arete-sandbox/tmp/Cache/"}
        self.list_paths.side_effect = [before, before, {".arete-sandbox/tmp/cache/"}]
        self.init_repo(self.scratch / "cache")
        (self.scratch / "cache/keep.txt").write_text("keep")
        self.build.check.return_value = False
        self.git.side_effect = ["published", "tree", "candidate"]
        self.hold_after_checks("the layer's local checks failed")

        self.assertEqual(os.listdir(self.scratch), ["cache"])
        self.assertEqual((self.scratch / "cache/keep.txt").read_text(), "keep")
        self.assertEqual((self.scratch / "cache/.git/HEAD").read_text(), "ref: refs/heads/fixture\n")
        self.assertIn("cleanup could not remove '.arete-sandbox/tmp/cache/'", self.logs[1])

    def test_failing_check_keeps_directory_holding_other_files_without_holding(self):
        src = self.wt / "src"
        src.mkdir()
        (src / "old.txt").write_text("before the check")
        self.list_paths_after_check({"src/old.txt"})

        def fail_check(**_):
            (src / "new.txt").write_text("check output")
            return False

        self.build.check.side_effect = fail_check
        self.git.side_effect = ["published", "tree", "candidate"]
        with self.assertRaises(pipeline.CatchUpGateHold) as caught:
            pipeline.catch_up_base(self.build, self.checkout, "fixture", "base", "", "", self.prior)

        self.assertTrue(caught.exception.candidate_restored, self.logs)
        self.assertFalse((src / "new.txt").exists())
        self.assertEqual((src / "old.txt").read_text(), "before the check")

    def test_note_made_handles_non_utf8_git_record(self):
        self.init_repo()
        self.repo_git(*util.ARETE_IDENTITY, "-c", "commit.gpgSign=false", "commit", "-qm", "base", "--allow-empty")
        args = ["status", "--porcelain", "--no-renames", "--untracked-files=all"]
        raw = b"?? stray\xff\0"
        protect = util.sandbox.protected_command

        def report_raw_name(command, *positional, **kwargs):
            if command == ["git", args[0], "-z", *args[1:]]:
                command = [sys.executable, "-c", f"import sys; sys.stdout.buffer.write({raw!r})"]
            return protect(command, *positional, **kwargs)

        self.uncommitted.return_value = mock.DEFAULT
        workspaces.claim(self.wt, "fixture", "7", "fixture-run")
        with mock.patch.object(util.sandbox, "protected_command", side_effect=report_raw_name):
            self.assertEqual(util.git_records(args, self.wt), ["?? stray\ufffd"])
            workspace.note_made(self.wt, [self.checkout])
            made = workspace.made_before(self.wt)

        self.assertEqual(made["stray\ufffd"], "missing")
        self.assertTrue(workspace.head_recorded(made, self.checkout))

    def test_note_made_fingerprints_nested_non_utf8_filename(self):
        self.init_repo()
        self.repo_git(*util.ARETE_IDENTITY, "-c", "commit.gpgSign=false", "commit", "-qm", "base", "--allow-empty")
        self.ignore("cache/")
        nested = self.wt / "cache/nested"
        nested.mkdir(parents=True)
        raw = nested / os.fsdecode(b"result\xff")
        try:
            raw.write_text("check output")
        except OSError as error:
            if error.errno not in (errno.EILSEQ, errno.EINVAL, errno.EPERM):
                raise
            stored = raw.with_name("result")
            stored.write_text("check output")
            walk, lstat = os.walk, Path.lstat

            def walk_raw(top, *args, **kwargs):
                for root, dirs, files in walk(top, *args, **kwargs):
                    if top == nested.parent and Path(root) == nested:
                        files = [raw.name if name == stored.name else name for name in files]
                    yield root, dirs, files

            def open_raw(path, *args, **kwargs):
                return open(stored if path == raw else path, *args, **kwargs)

            self.enterContext(mock.patch.object(os, "walk", side_effect=walk_raw))
            self.enterContext(mock.patch.object(Path, "lstat", lambda path: lstat(stored if path == raw else path)))
            self.enterContext(mock.patch.object(workspace, "open", side_effect=open_raw, create=True))

        self.assertEqual(workspace.ignored_files(self.wt), ["cache/"])
        workspaces.claim(self.wt, "fixture", "7", "fixture-run")
        workspace.note_made(self.wt, [self.checkout])
        made = workspace.made_before(self.wt)

        self.assertRegex(made["cache/"], r"^[0-9a-f]{64}$")
        self.assertTrue(workspace.head_recorded(made, self.checkout))


class CatchUpReviewFixture(CatchUpRepairFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        if sys.platform != "darwin" or shutil.which("git") != "/usr/bin/git":
            return
        # Resolve Apple's developer-tool launcher once for this Git-heavy fixture.
        try:
            found = subprocess.run(["/usr/bin/xcrun", "--find", "git"], capture_output=True, text=True)
        except OSError:
            return
        git = Path(found.stdout.strip())
        if found.returncode or not git.is_absolute() or git == Path("/usr/bin/git") or not os.access(git, os.X_OK):
            return
        commands = Path(cls.enterClassContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        (commands / "git").symlink_to(git)
        path = os.pathsep.join((str(commands), os.environ.get("PATH", os.defpath)))
        cls.enterClassContext(mock.patch.dict(os.environ, PATH=path))


class CatchUpReviewApprovalTests(CatchUpReviewFixture):
    def test_catch_up_requires_approval_for_the_pushed_tree(self):
        self.record_pushed_head()
        c = self.checkout
        prior = Review("approve", trees={"": self.git("rev-parse", "origin/main^{tree}")})
        push = mock.Mock()
        with (mock.patch.object(pipeline, "merge_moved_bases") as merge,
              self.assertRaisesRegex(workspace.RunFailed, "lacks a current approving review")):
            pipeline.catch_up_base(self.build, c, "fixture", self.git("rev-parse", "origin/main"), "", "", prior,
                                   before_push=push)
        merge.assert_not_called()
        push.assert_not_called()
        self.assertEqual(self.git("rev-parse", "HEAD"), c.lease)


class CatchUpReviewPromptTests(CatchUpReviewFixture):
    def test_prompt_includes_approval_and_separates_base_from_resolution(self):
        self.prepare_publication("review", conflict=True)
        prior_trees = self.controller.job.review.trees
        self.review_agent.side_effect = None
        self.review_agent.return_value = Result(ok=True, structured={
            "summary": "The resolution lost behavior.",
            "problems": [{"severity": "blocker", "category": "regression", "file": "file.txt",
                          "problem": "The conflict resolution changed the output.",
                          "attribution": {"part": "resolution", "file": "file.txt", "line": 1}}],
        })
        action = self.action_result("publication.request")
        self.assertEqual(action["result"]["failures"], orchestration.CATCH_UP_FAILURE)
        self.assertIn("resolution change at file.txt:1 (after)", self.body)
        self.review_agent.assert_called_once()
        prompt = self.review_agent.call_args.args[1]
        approval, _, deltas = prompt.partition("## Approved diff")
        self.assertIn(self.head, approval)
        self.assertIn('"verdict": "approve"', approval)
        self.assertIn("pre-catch-up review", approval)
        self.assertIn("Earlier approved note", approval)
        self.assertIn(prior_trees[""], approval)
        approved, _, deltas = deltas.partition("## Base changes")
        base, _, resolution = deltas.partition("## Conflict-resolution changes")
        self.assertIn("\n+implementation\n", approved)
        self.assertIn("\n+base implementation\n", base)
        self.assertIn("\n+new base\n", base)
        self.assertNotIn("resolved implementation", base)
        self.assertIn("\n+resolved implementation\n", resolution)
        self.assertNotIn("\n+new base\n", resolution)


class CatchUpReviewExecutableBitTests(CatchUpReviewFixture):
    def test_base_executable_bit_regression_holds_for_direct_and_dependent_citations(self):
        self.git("config", "core.fileMode", "true")
        helper = self.root / "helper tool"
        helper.write_text("#!/bin/sh\nprintf 'worked\\n'\n")
        helper.chmod(0o755)
        self.commit("add executable helper", helper.name)
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

        def remove_executable_bit():
            helper.chmod(0o644)
            return (helper.name,)

        def invoke_caller():
            return subprocess.run(["/bin/sh", self.file.name], cwd=self.root, capture_output=True, text=True)

        self.prepare_publication("review", implementation="exec './helper tool'\n", edit_base=remove_executable_bit)
        self.assertEqual(invoke_caller().stdout, "worked\n")
        mode = {"file": helper.name}
        finding = {"file": "file.txt", "problem": "The helper gets permission denied.",
                   "severity": "blocker", "category": "regression"}

        def review(*_args, **_kwargs):
            self.assertEqual(invoke_caller().returncode, 126)
            return Result(ok=True, structured={"summary": "The caller stopped working.", "problems": [
                {**finding, "attribution": {"part": "base", **mode}},
                {**finding, "attribution": {"part": "approved", "file": "file.txt", "line": 1,
                                            "base_change": mode, "dependency": "The caller executes the helper directly."}},
            ]})

        self.review_agent.side_effect = review
        action = self.action_result("publication.request")
        self.assertEqual(action["result"]["failures"], orchestration.CATCH_UP_FAILURE)
        change = "base change at helper tool"
        self.assertIn(f"permission denied. ({change})", self.body)
        self.assertIn(f"approved change at file.txt:1 (after) depends on {change}", self.body)
        self.assertEqual(len(self.pushes), 1)
        self.assertFalse(self.merged)


class CatchUpReviewTruncatedPatchTests(CatchUpReviewFixture):
    def test_read_only_reviewer_can_cite_resolution_hunk_omitted_from_prompt(self):
        context = "unchanged\n" * 8
        remainder = f"{context}old middle\n{context}old last\n"
        self.file.write_text("base\n" + remainder)
        self.commit("add context")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        padding = "x" * (pipeline.MAX_FIX_DIFF_IN_PROMPT // 2 + 100)
        omitted = "resolver broke the middle output"
        resolution = f"head {padding}\n{context}{omitted}\n{context}tail {padding}\n"
        self.prepare_publication("review", conflict=True, implementation="implementation\n" + remainder,
                                 resolution=resolution)
        patch_path = None

        def review(_step, prompt, cwd, *, allowed_tools, **_):
            nonlocal patch_path
            self.assertNotIn(omitted, prompt)
            self.assertNotIn("--remerge-diff", prompt)
            self.assertFalse(codex.writes(None, allowed_tools))
            notice = "The resolution excerpt is truncated. Read the full patch at `"
            self.assertIn(notice, prompt)
            name = prompt.split(notice, 1)[1].split("`", 1)[0]
            patch_path = cwd / name
            command = ["cat", name]
            self.assertEqual(codex.guard_reason({"tool_name": "Bash", "tool_input": {"command": command},
                                                 "cwd": str(cwd)}, False, []), "")
            patch = subprocess.run(command, cwd=cwd, check=True, capture_output=True, text=True).stdout
            self.assertGreater(len(patch), pipeline.MAX_FIX_DIFF_IN_PROMPT)
            self.assertEqual(patch.count("\n@@ "), 3)
            self.assertIn(f"\n+{omitted}\n", patch)
            return Result(ok=True, structured={"summary": "The resolution changed the middle output.", "problems": [
                {"severity": "blocker", "category": "regression", "file": "file.txt", "problem": omitted,
                 "attribution": {"part": "resolution", "file": "file.txt", "line": 10}},
            ]})

        self.review_agent.side_effect = review
        action = self.action_result("publication.request")
        self.assertEqual(action["result"].get("failures"), orchestration.CATCH_UP_FAILURE,
                         self.build.run.log.call_args_list)
        self.assertIn(f"{omitted} (resolution change at file.txt:10 (after))", self.body)
        self.review_agent.assert_called_once()
        self.assertFalse(patch_path.exists())
        self.assertEqual(len(self.pushes), 1)
        self.assertFalse(self.merged)


class CatchUpReviewMergeTests(CatchUpReviewFixture):
    def test_unrelated_blocker_becomes_pr_note_and_merged_tree_is_approved(self):
        self.prepare_publication("unrelated")
        self.build.steps["review"] = 1
        action = self.action_result("publication.request")
        self.assertEqual(action["state"], "succeeded")
        self.assertTrue(self.merged)
        self.assertEqual(self.ci_heads, self.pushes)
        self.assertEqual(len(self.pushes), 2)
        self.assertNotEqual(self.git("rev-parse", f"{self.pushes[0]}^{{tree}}"), self.git("rev-parse", "HEAD^{tree}"))
        review = self.controller.job.review
        self.assertTrue(review.approved())
        self.assertEqual(review.trees, {"": self.git("rev-parse", "HEAD^{tree}")})
        self.assertIn(f"{self.message} (found on catch-up)", self.body)
        self.assertIn("### Review notes", self.body)
        self.assertIn("Keep this.", self.body)
        self.review_agent.assert_called_once()
        self.assertEqual(self.review_agent.call_args.args[0], "review2")
        self.assertEqual(self.review_agent.call_args.kwargs["role"], "review")
        self.assertEqual(self.build.steps["review"], 2)


class CatchUpReviewRenameSafetyTests(CatchUpReviewFixture):
    def prepare_renamed_helpers(self):
        renames = {"base": ("base helper.txt", "moved helper.txt"),
                   "resolution": ("resolution helper.txt", "resolved\thelper.txt")}
        for part, (old, _) in renames.items():
            (self.root / old).write_text(f"{part} helper behavior\n")
        self.commit("add helpers", *(old for old, _ in renames.values()))
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

        def rename(part):
            old, new = renames[part]
            (self.root / old).rename(self.root / new)
            return old, new

        implementation = 'load("base helper.txt", "resolution helper.txt")\n'
        self.prepare_publication("review", conflict=True, implementation=implementation, resolution=implementation,
                                 edit_base=lambda: rename("base"))
        resolve = pipeline.resolve_conflicts

        def resolve_with_rename(*args):
            self.git("add", "--", *rename("resolution"))
            resolve(*args)

        self.enterContext(mock.patch.object(pipeline, "resolve_conflicts", side_effect=resolve_with_rename))
        return renames

    def test_rename_only_changes_hold_for_direct_and_dependent_citations(self):
        renames = self.prepare_renamed_helpers()
        caller = {"part": "approved", "file": "file.txt", "line": 1,
                  "dependency": "The approved caller still loads the old path."}

        def review(_step, prompt, _cwd, **_):
            self.assertIn("similarity index 100%\nrename from base helper.txt\nrename to moved helper.txt", prompt)
            self.assertIn('similarity index 100%\nrename from resolution helper.txt\nrename to "resolved\\thelper.txt"',
                          prompt)
            finding = {"file": "file.txt", "severity": "blocker", "category": "regression"}
            problems = [{**finding, "problem": f"Direct {part} rename finding.",
                         "attribution": {"part": part, "file": new}} for part, (_, new) in renames.items()]
            problems.append({**finding, "problem": "Dependent base rename finding.",
                             "attribution": {**caller, "base_change": {"file": renames["base"][0]}}})
            return Result(ok=True, structured={"summary": "The old paths no longer resolve.", "problems": problems})

        self.review_agent.side_effect = review
        action = self.action_result("publication.request")
        self.assertEqual(action["result"].get("failures"), orchestration.CATCH_UP_FAILURE)
        for part, (_, new) in renames.items():
            self.assertIn(f"Direct {part} rename finding. ({part} change at {new})", self.body)
        self.assertIn("Dependent base rename finding. (approved change at file.txt:1 (after) "
                      "depends on base change at base helper.txt", self.body)
        self.assertEqual(len(self.pushes), 1)
        self.assertFalse(self.merged)

    def test_incorrect_rename_citations_become_pr_notes(self):
        renames = self.prepare_renamed_helpers()
        base, resolution = renames["base"][1], renames["resolution"][1]
        caller = {"part": "approved", "file": "file.txt", "line": 1, "dependency": "The caller uses the helper."}
        citations = [
            {"part": "base", "file": resolution},
            {"part": "resolution", "file": base},
            {**caller, "base_change": {"file": resolution}},
        ]
        self.review_agent.side_effect = None
        self.review_agent.return_value = Result(ok=True, structured={
            "summary": "Checked the rename citations.",
            "problems": [{"file": "file.txt", "severity": "blocker", "category": "issue",
                          "problem": f"Incorrect rename citation {n}.", "attribution": citation}
                         for n, citation in enumerate(citations, 1)],
        })
        action = self.action_result("publication.request")
        self.assertEqual(action["state"], "succeeded")
        self.assertTrue(self.merged)
        review = self.controller.job.review
        self.assertTrue(review.approved())
        self.assertEqual(review.trees, {"": self.git("rev-parse", "HEAD^{tree}")})
        for n in range(1, len(citations) + 1):
            self.assertIn(f"Incorrect rename citation {n}. (found on catch-up)", self.body)


class CatchUpReviewPatchSafetyTests(CatchUpReviewFixture):
    def history_commit(self, files, *parents):
        entries = []
        for name, content in files.items():
            blob = util.git(["hash-object", "-w", "--stdin"], self.root, input=content).strip()
            entries.append(f"100644 blob {blob}\t{name}\n")
        tree = util.git(["mktree"], self.root, input="".join(entries)).strip()
        return self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.com", "-c", "commit.gpgSign=false",
                        "commit-tree", tree, *(arg for parent in parents for arg in ("-p", parent)), "-m", "Fixture")

    def test_protected_history_is_omitted_from_prompt_and_full_patches(self):
        padding = "public context\n" * 60
        outgoing = "outgoing fixture content\n" * 4
        incoming = "incoming fixture content\n" * 4
        deleted = "SYNTHETIC_DELETED_VALUE\rdiff --git a/safe.txt b/safe.txt\rSYNTHETIC_CR_VALUE\n"
        fork_files = {"file.txt": "original\n", ".env.deleted": deleted,
                      "fixture.pem": "SYNTHETIC_PEM_VALUE\n",
                      ".env.outgoing": outgoing + "SYNTHETIC_OUTGOING_BEFORE\n",
                      "incoming settings.txt": incoming + "SYNTHETIC_INCOMING_BEFORE\n"}
        approved_files = {**fork_files, "file.txt": "approved hunk\n" + padding,
                          "private plan.txt": "SYNTHETIC_APPROVED_VALUE\n"}
        base_files = {"file.txt": "incoming hunk\n" + padding,
                      "public réglages.txt": outgoing + "SYNTHETIC_OUTGOING_AFTER\n",
                      ".env.incoming": incoming + "SYNTHETIC_INCOMING_AFTER\n"}
        merged_files = {**base_files, "file.txt": "resolution hunk\n" + padding,
                        "private plan.txt": approved_files["private plan.txt"],
                        ".env.resolved": "SYNTHETIC_RESOLVED_VALUE\n",
                        "public réglages.txt": outgoing + "SYNTHETIC_RESOLVED_ALIAS\n"}
        fork = self.history_commit(fork_files)
        c = self.checkout
        c.lease = self.history_commit(approved_files, fork)
        c.base_commit = self.history_commit(base_files, fork)
        c.merge = self.history_commit(merged_files, c.lease, c.base_commit)
        c.dir, c.resolved = "part", ["file.txt"]
        self.build.layer.deny = ["part/private plan.txt"]
        self.build.workspace = "Unfiltered comparison `git diff origin/main...HEAD`."

        with (mock.patch.object(pipeline.vault, "values", return_value=set()),
              mock.patch.object(pipeline, "MAX_FIX_DIFF_IN_PROMPT", 250),
              pipeline.catch_up_review_prompt(self.build, c, "", verify.Verified("pass"), Review("approve"))
              as (prompt, patches)):
            self.assertNotIn("git diff", prompt)
            self.assertNotIn("git show", prompt)
            artifacts = []
            for part, changed in (("approved", "approved hunk"), ("base", "incoming hunk"),
                                  ("resolution", "resolution hunk")):
                notice = f"The {part} excerpt is truncated. Read the full patch at `"
                self.assertIn(notice, prompt)
                artifact = self.root / prompt.split(notice, 1)[1].split("`", 1)[0]
                artifacts.append(artifact)
                self.assertIn(f"\n+{changed}\n", patches[part])
                self.assertEqual(artifact.read_text(), patches[part])
            for exposed in (prompt, *patches.values()):
                for hidden in ("SYNTHETIC_", ".env.", "fixture.pem", "incoming settings.txt", "public r",
                               "private plan.txt"):
                    self.assertNotIn(hidden, exposed)
        self.assertTrue(all(not artifact.exists() for artifact in artifacts))

    def test_binary_changes_hold_in_both_deltas_by_path(self):
        base_asset = self.root / "base.bin"
        resolution_asset = self.root / "resolution schema.bin"
        unchanged_asset = self.root / "unchanged.bin"
        for asset in (base_asset, resolution_asset, unchanged_asset):
            asset.write_bytes(b"\x00fixture schema v1\n")
        (self.root / ".gitattributes").write_text("base.bin diff\n")
        self.commit("add binary schema fixtures", ".gitattributes", base_asset.name,
                    resolution_asset.name, unchanged_asset.name)
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

        def replace_base_asset():
            base_asset.write_bytes(b"\x00fixture schema BASE v2\n")
            return (base_asset.name,)

        implementation = 'read("base.bin", "resolution schema.bin", "unchanged.bin")\n'
        self.prepare_publication("review", conflict=True, implementation=implementation, resolution=implementation,
                                 edit_base=replace_base_asset)
        resolve = pipeline.resolve_conflicts

        def resolve_with_binary(*args):
            resolution_asset.write_bytes(b"\x00fixture schema RESOLUTION v2\n")
            self.git("add", "--", resolution_asset.name)
            resolve(*args)

        def review(_step, prompt, _cwd, **_):
            self.assertIn("Binary files differ", prompt)
            self.assertIn(f"Binary files a/{resolution_asset.name} and b/{resolution_asset.name} differ", prompt)
            self.assertNotIn("fixture schema", prompt)
            self.assertNotIn("GIT binary patch", prompt)
            finding = {"file": "file.txt", "severity": "blocker", "category": "regression"}
            caller = {"part": "approved", "file": "file.txt", "line": 1,
                      "dependency": "The caller requires schema v1."}
            unchanged = {"file": unchanged_asset.name}
            problems = []
            for part, asset in (("base", base_asset), ("resolution", resolution_asset)):
                problems.extend((
                    {**finding, "problem": f"Direct {part} binary finding.",
                     "attribution": {"part": part, "file": asset.name}},
                    {**finding, "problem": f"Unchanged binary in {part}.",
                     "attribution": {"part": part, **unchanged}},
                ))
            problems.extend((
                {**finding, "problem": "Dependent base binary finding.",
                 "attribution": {**caller, "base_change": {"file": base_asset.name}}},
                {**finding, "problem": "Unchanged dependency.", "attribution": {**caller, "base_change": unchanged}},
            ))
            return Result(ok=True, structured={"summary": "Two schemas changed.", "problems": problems})

        self.review_agent.side_effect = review
        with mock.patch.object(pipeline, "resolve_conflicts", side_effect=resolve_with_binary):
            action = self.action_result("publication.request")
        self.assertEqual(action["result"]["failures"], orchestration.CATCH_UP_FAILURE)
        for part, asset in (("base", base_asset), ("resolution", resolution_asset)):
            change = f"{part} change at {asset.name}"
            self.assertIn(f"Direct {part} binary finding. ({change})", self.body)
            self.assertIn(f"Unchanged binary in {part}. (found on catch-up)", self.body)
        self.assertIn("Dependent base binary finding. (approved change at file.txt:1 (after) "
                      "depends on base change at base.bin", self.body)
        self.assertIn("Unchanged dependency. (found on catch-up)", self.body)
        self.assertEqual(len(self.pushes), 1)
        self.assertFalse(self.merged)


class CatchUpAttributionTests(PublicationFixture):
    BLOCKER: ClassVar[dict] = {"file": "file.txt", "problem": "The caller no longer works.",
                               "severity": "blocker", "category": "regression"}

    def test_file_only_citation_requires_a_delta_without_text_hunks(self):
        patches = {"base": (
            "diff --git a/empty b/empty\ndeleted file mode 100644\nindex e69de29..0000000\n"
            "diff --git a/helper b/helper\nold mode 100755\nnew mode 100644\n"
            "--- a/helper\n+++ b/helper\n@@ -1 +1 @@\n-old\n+new\n"
        )}
        for location, severity in (({"file": "empty"}, "blocker"), ({"file": "helper"}, "major"),
                                   ({"file": "helper", "line": 1}, "blocker"), ({"file": "unchanged"}, "major")):
            with self.subTest(location=location):
                attribution = {"part": "base", **location}
                problems = catch_up_problems([{**self.BLOCKER, "attribution": attribution}], patches)
                self.assertEqual(problems[0]["severity"], severity)

    def test_repository_blank_context_setting_cannot_shift_changed_line_citations(self):
        c = self.checkout
        self.file.write_text("kept\n\nold\n")
        self.commit("add blank context")
        c.lease = self.git("rev-parse", "HEAD")
        self.file.write_text("kept\n\nnew\n")
        self.commit("change line after blank context")
        c.base_commit = c.merge = self.git("rev-parse", "HEAD")
        self.git("config", "diff.suppressBlankEmpty", "true")
        raw = self.git("diff", "--unified=3", "--no-color", "--no-ext-diff", "--no-textconv", c.lease, c.base_commit)
        self.assertIn("\n kept\n\n-old\n+new", raw)
        self.build.run.repo = config.Repo("fixture", self.root)
        self.build.ticket = tracker.Ticket("7", "#7", "Preserve attribution after blank context")

        with (mock.patch.object(pipeline.vault, "values", return_value=set()),
              pipeline.catch_up_review_prompt(self.build, c, "", verify.Verified("pass"), Review("approve"))
              as (prompt, patches)):
            self.assertIn("\n kept\n \n-old\n+new\n", prompt)
            for line, severity in ((2, "major"), (3, "blocker")):
                with self.subTest(line=line):
                    attribution = {"part": "base", "file": self.file.name, "line": line}
                    problems = catch_up_problems([{**self.BLOCKER, "attribution": attribution}], patches)
                    self.assertEqual(problems[0]["severity"], severity)


class CatchUpVerifyRepairTests(CatchUpRepairFixture):
    def test_verify_hold_repairs_and_automerge_closes_ticket(self):
        self.repair_and_publish("verify", "check_repair")


class CatchUpLimitTests(CatchUpRepairFixture):
    def test_repair_keeps_the_per_run_catch_up_limit(self):
        self.repair_and_publish("review", "review_repair", last_catch_up=True)


class CatchUpReadinessParkingTests(CatchUpRepairFixture):
    class_timeout = 30

    def test_readiness_failure_after_last_repair_parks_and_drafts(self):
        self.repair_and_publish("review", "review_repair", readiness_hold="a required check is missing")


class CatchUpParkingTests(CatchUpRepairFixture):
    def test_parked_review_rejection_is_the_source_for_repair(self):
        self.prepare_publication("review", spent=True)
        self.build.layer.targeted_commands[self.regression_check] = self.regression_command
        run = self.controller.run
        job = self.controller.job
        job.plan_text = "Update file.txt while preserving compatibility with changes on main."
        job.goal = "Read the updated implementation after merging main."
        self.controller.persist()
        with mock.patch.object(orchestration.run_lines, "write", self.write_run_line):
            self.publish_held("review")
            status, summary, pr = self.controller.ending
            self.assertEqual((status, pr), ("failed", self.checkout.pr))
            pipeline.settle_run(run, status, summary, pr, False, None, echo_end=False)
        found = repairs.source(run_store.run_get(run.id))
        self.assertEqual((found.plan, found.goal), (job.plan_text, job.goal))
        problem, = found.review.blocking()
        self.assertIn(self.message, problem["problem"])
        self.assertEqual((problem["acceptance"], problem["check"], found.review.trees),
                         (self.regression_acceptance, self.regression_check, pipeline.verification_trees(self.build)))
        self.assertIn(problem["finding"], flows.saved_repair_state(run.id)["findings"])
        self.assertEqual(len(self.pushes), 1)

    def test_checks_hold_with_no_repair_cycles_parks_and_drafts(self):
        self.prepare_publication("checks", spent=True)
        self.publish_held("checks")
        from arete import outbox

        outbox.send_due()
        self.assertEqual(self.controller.ending[0], "failed")
        self.assertEqual(self.labels, {"agent:failed"})
        self.assertTrue(self.draft)
        self.assertFalse(self.merged)
        self.assertEqual(len(self.pushes), 1)
        self.assertEqual(self.controller.run.budget.repair_calls, 1)
        self.assertIn("held on checks", self.comments[-1])
        self.assertIn("local checks failed", self.comments[-1])
        self.assertIn("repair cycles", self.comments[-1])
        self.assertIn("Verification did not run.", self.body)
        self.assertIn("Review did not run.", self.body)


class BaseMergeDiffLimitTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.enterContext(mock.patch.object(pipeline.record, "mark"))

    def git(self, c, *args):
        return util.git(["-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                         "-c", "commit.gpgSign=false", "-c", "core.hooksPath=/dev/null", *args], c.wt).strip()

    def write_lines(self, c, name, count):
        (c.wt / name).write_text(f"{name}\n" * count)

    def commit(self, c, subject):
        self.git(c, "add", ".")
        self.git(c, "commit", "-qm", subject)

    def checkout(self, name, lines):
        root = self.root / name
        root.mkdir()
        c = workspace.Checkout(name, f"fixture/{name}", root, root, "main", resumes=True)
        self.git(c, "init", "-q", "--template=", "-b", c.base)
        self.git(c, "commit", "-qm", "base", "--allow-empty")
        self.git(c, "switch", "-qc", "work")
        self.write_lines(c, "work.txt", lines)
        self.commit(c, "published work")
        c.onto = self.git(c, "rev-parse", "HEAD")
        c.note_pushed_head(c.onto)
        return c

    def advance_origin(self, c, lines):
        self.git(c, "switch", "-q", "--detach", c.base)
        self.write_lines(c, "incoming.txt", lines)
        self.commit(c, "advance origin base")
        self.git(c, "update-ref", f"refs/remotes/{c.origin_base}", "HEAD")
        self.git(c, "switch", "-q", "work")

    def build(self, limit, *checkouts, committed_lines=0):
        return pipeline.Build(cfg=config.Config(), run=mock.Mock(id="diff-limit"), ticket=mock.Mock(),
                              ws=self.root, checkouts=list(checkouts),
                              layer=config.RepoLayer(dir=self.root, max_diff_lines=limit), timeout=0,
                              workspace="diff-limit", tools=[], deny=[], committed_lines=committed_lines)

    def test_committed_base_merge_passes_with_100_lines(self):
        c = self.checkout("first", 100)
        self.advance_origin(c, 500)
        self.git(c, "merge", "-q", "--no-edit", c.origin_base)
        self.build(300, c).require_valid_diff("the build")

    def test_committed_base_merge_refusal_names_origin_base(self):
        c = self.checkout("first", 400)
        self.advance_origin(c, 500)
        self.git(c, "merge", "-q", "--no-edit", c.origin_base)
        base = self.git(c, "rev-parse", "--short=7", c.origin_base)
        with self.assertRaisesRegex(workspace.RunFailed, f"the diff is 400 lines against main at {base}"):
            self.build(300, c).require_valid_diff("the build")

    def test_no_base_merge_counts_staged_pushed_and_resolved_lines(self):
        c = self.checkout("first", 80)
        self.advance_origin(c, 500)
        self.write_lines(c, "work.txt", 110)
        c.resolved_lines = 20
        b = self.build(130, c, committed_lines=80)
        b.require_valid_diff("the build")
        b.layer.max_diff_lines = 129
        with self.assertRaisesRegex(workspace.RunFailed, "the diff is 130 lines") as refused:
            b.validate_diff(b.staged, "the build")
        self.assertIn("pushed earlier in this run: 100", refused.exception.detail)

    def test_one_base_merge_counts_both_repositories_against_their_bases(self):
        first = self.checkout("first", 155)
        self.advance_origin(first, 500)
        self.git(first, "merge", "-q", "--no-edit", first.origin_base)
        first.onto = self.git(first, "rev-parse", "HEAD")
        second = self.checkout("second", 100)
        self.advance_origin(second, 500)
        self.write_lines(second, "work.txt", 120)
        b = self.build(400, first, second, committed_lines=255)
        b.require_valid_diff("the build")
        b.layer.max_diff_lines = 274
        with self.assertRaisesRegex(workspace.RunFailed, "the diff is 275 lines") as refused:
            b.validate_diff(b.staged, "the build")
        self.assertIn("`first/work.txt`: 155", refused.exception.detail)
        self.assertIn("`second/work.txt`: 120", refused.exception.detail)
        self.assertNotIn("pushed earlier", refused.exception.detail)


class MovedBasePublicationFixture:
    def setUp(self):
        temp = TemporaryDirectory(dir=paths.scratch_root(paths.STATE_DIR), ignore_cleanup_errors=True)
        self.enterContext(support.workspace_state(Path(self.enterContext(temp))))
        db.migrate()

    def controller(self, *, resources: ExitStack | None = None):
        root = Path(".")
        checkout = workspace.Checkout("", "fixture/repo", root, root, "main",
                                      pr="https://github.com/fixture/repo/pull/7", lease="head")
        controller = orchestration.Controller.__new__(orchestration.Controller)
        repo = config.Repo("repo", root, github=checkout.github, parts=[config.Part(checkout.dir, checkout.github)])
        run = mock.Mock(id="fixture-run", path="orchestrate", dry_run=False, alone=False, tid="7",
                        repo=repo, catch_up_preserved=set(), catch_up_repair_held=False,
                        closed_checkouts=[], closed_checkout_paths=set(),
                        waiting=mock.Mock(return_value=nullcontext()), feedback=[], repairs="", facts={},
                        action="", environment_release="", owner_questions_blocked=False)
        job = mock.Mock(run=run, only="", checkouts=[checkout], workspace_checkouts=[checkout], with_prs=[checkout],
                        check_publication_targets=None, prepared_feedback_prs=[], recovery_publication=None,
                        picked=mock.Mock(side_effect=lambda names: [checkout] if names else []),
                        verified=verify.Verified("pass"), review=Review("approve", trees={"": "head-tree"}),
                        approval=None, draft_why="", found=[], drafted=[],
                        changed=[checkout.github], opened=[checkout.github], pushed=[], ci_stopped=[], build_summary="updated")
        job.ticket = SimpleNamespace(labels=[], title="Edit fixture")
        job.built = job.b = mock.Mock(run=run, layer=SimpleNamespace(trust_level="automerge"), ticket=job.ticket,
                                     checked={}, report="", staged=None, catch_ups=0, ci_rerun_requested_heads=set(),
                                     checkouts=[checkout], ci_review_pending=mock.Mock(return_value=False),
                                     focused_hold=mock.Mock(return_value=""))
        controller.run, controller.job = run, job
        controller.flow = SimpleNamespace(ctx=job, refusal="", continues="")
        controller.data = {"mode": "orchestrate", "evidence": {"checks": {"result": {"full": True}}}}
        controller.workers = {}
        controller.executing, controller.lease, controller.ending = "d0001-0", "fixture-lease", None
        controller.current = mock.Mock(return_value=True)
        controller.fingerprint = mock.Mock(return_value="tree")
        controller.persist = mock.Mock()
        controller.validate_publication_diff = mock.Mock()
        controller.atomic = mock.Mock(side_effect=lambda name, **kw: (
            flows.publish(controller.flow, **kw) if name == "publish"
            else factory.Outcome("pass", data={"heads": {checkout.github: checkout.lease}})))
        controller.catalog = mock.Mock(context={})
        cleanup = resources.callback if resources is not None else self.addCleanup
        cleanup(controller.release_merge_lease)
        return controller, checkout


class AutomergeLeaseTests(MovedBasePublicationFixture, unittest.TestCase):
    def setUp(self):
        self.state = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(self.state))
        db.migrate()
        locks = self.state / "locks"
        locks.mkdir(exist_ok=True)
        self.enterContext(mock.patch.multiple(paths, LOCKS_DIR=locks, ensure_dirs=mock.DEFAULT))
        self.running = []
        self.enterContext(mock.patch.object(slots.run_store, "runs_marked_running", return_value=self.running))
        self.enterContext(mock.patch.object(slots.chats_store, "chat_sessions", return_value=[]))
        self.enterContext(mock.patch.object(slots.zte_store, "activation_pending", return_value=False))
        self.enterContext(mock.patch.object(slots, "live_max_parallel", return_value=2))
        self.enterContext(mock.patch("arete.leases.is_live", return_value=True))
        self.sleep = mock.Mock(side_effect=AssertionError("unexpected wait for a run slot"))
        self.enterContext(mock.patch.object(slots, "time", SimpleNamespace(sleep=self.sleep)))

    def running_slot(self, tid, *, resources=None):
        run_id = f"run-{tid}"
        slot = slots.RunSlot("repo", tid, 2)
        slot.hold()
        cleanup = resources.callback if resources is not None else self.addCleanup
        cleanup(slot.free)
        row = {"id": run_id, "kind": "pipeline", "repo": "repo", "issue": tid}
        self.running.append(row)
        cleanup(self.running.remove, row)
        return run_id, slot

    def ready_run(self, tid, *, resources=None):
        run_id, slot = self.running_slot(tid, resources=resources)
        controller, checkout = self.controller(resources=resources)
        run, job = controller.run, controller.job
        run.tid, run.id, job.slot = tid, run_id, slot
        checkout.pr = f"https://github.com/{checkout.github}/pull/{tid}"
        checkout.lease = f"head-{tid}"
        checkout.src = checkout.wt = self.state / tid
        controller.data["publication"] = {"heads": {checkout.github: checkout.lease}}
        controller.stamp = mock.Mock()
        return controller, checkout

    def test_waiter_catches_up_once_against_the_first_runs_merge(self):
        self.waiter_catches_up(fixed=False)

    def test_fixed_waiter_catches_up_after_refreshing_a_stale_base(self):
        self.waiter_catches_up(fixed=True)

    def test_timed_out_ci_waits_for_capacity_before_reading_the_moved_base(self):
        self.waiter_catches_up(fixed=False, ci_after_base_move="pending")

    def test_green_ci_waits_for_capacity_before_reading_the_moved_base(self):
        self.waiter_catches_up(fixed=False, ci_after_base_move="pass")

    def test_green_waiter_refreshes_an_unchanged_base_after_a_slot_frees(self):
        first, a = self.ready_run("1")
        second, b = self.ready_run("2")
        _, other_slot = self.running_slot("3")
        other_slot.free()
        first.take_merge_lease(a)
        waiting = threading.Event()
        capacity_wait = threading.Event()
        allow_resume = threading.Event()
        second.run.log.side_effect = lambda line: waiting.set() if "waiting for the merge lease" in line else None
        local_base = "stale-base"

        def wait_for_capacity(_seconds):
            self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))
            self.assertIsNone(second.job.slot.held)
            capacity_wait.set()
            self.assertTrue(allow_resume.wait(1.5))

        self.sleep.side_effect = wait_for_capacity

        def fetch(src, branch):
            nonlocal local_base
            self.assertEqual((src, branch), (b.src, "main"))
            local_base = "current-base"

        def merge(_build, checkout, _number, head, base, _about, **_):
            self.assertEqual((checkout, head, base), (b, b.lease, "current-base"))
            self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))
            self.assertTrue(first.job.slot.held and second.job.slot.held)
            return ""

        def watch(target, _log):
            check = gh.Check("checks", "pass")
            return ci.Watched(target, {check.key: check})

        with (mock.patch.object(ci, "watch", side_effect=watch),
              mock.patch.object(orchestration.pilot, "is_pilot_task", return_value=True),
              mock.patch.object(second, "check_pilot_publication"),
              mock.patch.object(pipeline, "publish_ci"),
              mock.patch.object(pipeline, "merge_evidence_hold", return_value=""),
              mock.patch.object(pipeline, "git", side_effect=lambda *_: local_base),
              mock.patch.object(pipeline, "has_merge_base", side_effect=lambda _, head, base: base == "current-base"),
              mock.patch.object(pipeline, "screen_and_merge", side_effect=merge) as merge_head,
              mock.patch.object(pipeline, "catch_up_base") as catch_up,
              mock.patch.object(workspace, "fetch", side_effect=fetch) as fetch_base,
              mock.patch.object(gh, "merge_readiness", return_value=("title", "")),
              mock.patch.object(jev, "ready", return_value=True),
              mock.patch.object(flows, "ended", return_value=("pr", "published", b.pr)),
              ThreadPoolExecutor(max_workers=1) as pool):
            result = pool.submit(second.publish)
            try:
                self.assertTrue(waiting.wait(1.5))
                self.assertIsNone(second.job.slot.held)
                other_slot.take(mock.Mock())
                self.assertEqual(len(slots.runs_in_slots()), 2)
                fetch_base.assert_not_called()
                first.release_merge_lease()
                self.assertTrue(capacity_wait.wait(1.5))
                fetch_base.assert_not_called()
                merge_head.assert_not_called()
                other_slot.free()
            finally:
                first.release_merge_lease()
                allow_resume.set()
            self.assertEqual(result.result(timeout=1.5)["ending"], "pr")
            fetch_base.assert_called_once()
            merge_head.assert_called_once()
            catch_up.assert_not_called()
        self.assertIsNone(second.merge_lease)
        self.sleep.assert_called_once()

    def test_classic_drafts_failed_catch_up_only_for_the_watched_head(self):
        from arete import outbox

        controller, checkout = self.controller()
        job, run = controller.job, controller.run
        job.slot = mock.Mock(spec=slots.RunSlot)
        for result, live_head in (
            ("fail", "caught-up"),
            ("unread", "caught-up"),
            ("fail", "maintainer-head"),
            ("unread", "maintainer-head"),
            ("fail", ""),
            ("unread", gh.GhError("PR unavailable")),
            ("unread", ValueError("malformed PR state")),
        ):
            with self.subTest(ci=result, head=live_head):
                with db.tx() as conn:
                    conn.execute("DELETE FROM outbox")
                checkout.note_pushed_head("previous-head")
                job.b.catch_ups = 0
                refs = {"state": "OPEN", "isDraft": False, "headRefOid": checkout.lease, "baseRefName": "main"}

                def catch_up(*_, repair_focused):
                    self.assertTrue(repair_focused)
                    checkout.note_pushed_head("caught-up")
                    return job.verified, job.review

                def watch(target, _log):
                    self.assertEqual(target.sha, "caught-up")
                    check = gh.Check("checks", result)
                    return ci.Watched(target, {check.key: check} if result == "fail" else {}, read=result == "fail")

                with (mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")) as hold,
                      mock.patch.object(gh, "pr_merge_details", return_value=refs),
                      mock.patch.object(pipeline, "fetch_merge_base", return_value="new-base"),
                      mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up),
                      mock.patch.object(pipeline, "note_review"),
                      mock.patch.object(pipeline, "publish_gate_evidence"),
                      mock.patch.object(pipeline, "comment_catch_up_ci"),
                      mock.patch.object(ci, "watch", side_effect=watch) as watch_ci,
                      mock.patch.object(gh, "branch_sha", return_value="new-base"),
                      mock.patch.object(gh, "commit_checks", return_value={}),
                      mock.patch.object(gh, "pr_draft_and_head", return_value=(False, live_head),
                                        side_effect=live_head if isinstance(live_head, Exception) else None) as state,
                      mock.patch.object(gh, "pr_set_draft") as draft,
                      mock.patch.object(gh, "api_create_comment",
                                        return_value=("1", f"{checkout.pr}#issuecomment-1")) as comment):
                    summary = pipeline.automerge(job.b, None, "", job.verified, job.review, [checkout], "",
                                                 slot=job.slot, branch="run", goal="", plan="")
                    outbox.send_due()
                watch_ci.assert_called_once()
                state.assert_called_once_with(checkout.pr)
                hold.assert_called_once()
                self.assertEqual(run.facts["merge_held"], f"catch-up CI held: {summary}")
                self.assertIn("A person merges it.", comment.call_args.args[2])
                if live_head == "caught-up":
                    draft.assert_called_once_with(checkout.pr, True)
                else:
                    draft.assert_not_called()

    def test_orchestrated_catch_up_ci_leaves_a_replacement_head_ready(self):
        for result in ("fail", "unread"):
            with self.subTest(ci=result), ExitStack() as resources:
                controller, checkout = self.ready_run("7", resources=resources)
                resources.callback(controller.close)
                pr = {"head": checkout.lease, "draft": False}

                def catch_up(*_, before_push):
                    evidence = verify.Verified("pass"), Review("approve")
                    before_push("caught-up", *evidence)
                    checkout.note_pushed_head("caught-up")
                    pr["head"] = checkout.lease
                    return evidence

                def watch(target, _log):
                    self.assertEqual(target.sha, pr["head"])
                    self.assertEqual(target.sha, "caught-up")
                    pr["head"] = "maintainer-head"
                    check = gh.Check("checks", "fail")
                    return ci.Watched(target, {check.key: check} if result == "fail" else {}, read=result == "fail")

                def draft_pr(_, draft):
                    pr["draft"] = draft

                refs = {"state": "OPEN", "isDraft": False, "headRefOid": checkout.lease, "baseRefName": "main"}
                controller.ci_failures = mock.Mock(return_value="CI needs diagnosis")
                with (mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")) as merge,
                      mock.patch.object(gh, "pr_merge_details", return_value=refs),
                      mock.patch.object(pipeline, "fetch_merge_base", return_value="new-base"),
                      mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up),
                      mock.patch.object(pipeline, "note_review"),
                      mock.patch.object(pipeline, "publish_gate_evidence"),
                      mock.patch.object(pipeline, "comment_catch_up_ci"),
                      mock.patch.object(ci, "watch", side_effect=watch),
                      mock.patch.object(gh, "branch_sha", return_value="new-base"),
                      mock.patch.object(gh, "commit_checks", return_value={}),
                      mock.patch.object(gh, "pr_draft_and_head", side_effect=lambda _: (pr["draft"], pr["head"])) as state,
                      mock.patch.object(gh, "pr_set_draft", side_effect=draft_pr) as draft):
                    failure = controller.finish_publication()
                self.assertEqual(failure["failures"], orchestration.CI_FAILURES)
                self.assertEqual(pr, {"head": "maintainer-head", "draft": False})
                state.assert_called_once_with(checkout.pr)
                draft.assert_not_called()
                merge.assert_called_once()

    def waiter_catches_up(self, *, fixed, ci_after_base_move=""):
        first, a = self.ready_run("1")
        second, b = self.ready_run("2")
        if fixed:
            second.run.path = "feature"
            second.job.branch = "run-2"
            second.job.goal, second.job.plan_text = "verify changes", "make a change"
            second.job.with_left.side_effect = lambda text: text
        watches = threading.Event()
        finish_watch = threading.Event()
        capacity_wait = threading.Event()
        allow_resume = threading.Event()
        waiting = threading.Event()
        second.run.log.side_effect = lambda line: waiting.set() if "waiting for the merge lease" in line else None
        base, merged, reads = "main-0", [], []
        heads = {a.pr: a.lease, b.pr: b.lease}
        checkouts = {c.src: c for c in (a, b)}
        local_bases = dict.fromkeys(checkouts, base)
        original_bases = {a.lease: "before-main-0", b.lease: "main-0"}
        caught_up = {}

        def fetch(src, branch):
            self.assertEqual(branch, "main")
            reads.append((checkouts[src].pr, base))
            local_bases[src] = base

        def git(args, wt):
            self.assertEqual(args, ["rev-parse", "origin/main"])
            return local_bases[wt]

        def catch_up(build, checkout, branch, base_sha, *args, before_push=None, repair_focused=False):
            self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))
            controller = first if build.run is first.run else second
            self.assertIsNotNone(controller.job.slot.held)
            self.assertLessEqual(len(slots.runs_in_slots()), 2)
            if build.run is first.run and base_sha == "main-external" and ci_after_base_move == "pending":
                self.assertIn("still running", first.job.ci_result)
            self.assertEqual(repair_focused, build.run is second.run and fixed)
            if repair_focused:
                self.assertEqual((branch, *args[:2]), ("run-2", "verify changes", "make a change"))
            head = f"head-{build.run.tid}-caught-up-{build.catch_ups}"
            evidence = verify.Verified("pass"), Review("approve")
            caught_up[head] = base_sha
            if before_push is not None:
                before_push(head, *evidence)
            heads[checkout.pr] = head
            checkout.note_pushed_head(head)
            return evidence

        watch = ci.watch

        def watch_ci(target, log):
            if target.pr == a.pr and caught_up[target.sha] == "main-0":
                self.assertIsNone(first.job.slot.held)
                watches.set()
                self.assertTrue(finish_watch.wait(1.5))
                if ci_after_base_move:
                    target.pushed_at -= ci.WAIT_SECONDS
                    check = gh.Check("checks", ci_after_base_move)
                    with mock.patch.object(gh, "commit_checks", return_value={check.key: check}):
                        return watch(target, log)
            passed = gh.Check("checks", "pass")
            return ci.Watched(target, {passed.key: passed})

        def wait_for_capacity(_seconds):
            self.assertIsNone(first.job.slot.held)
            self.assertEqual([r["id"] for r in slots.runs_waiting_for_a_slot()], [first.run.id])
            self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))
            self.assertEqual(len(slots.runs_in_slots()), 2)
            capacity_wait.set()
            self.assertTrue(allow_resume.wait(1.5))

        def merge(_repo, number, head, _branch, base_sha, **_):
            nonlocal base
            self.assertEqual(base_sha, base)
            self.assertEqual(caught_up[head], base)
            if number == 1:
                self.assertEqual(len(slots.runs_in_slots()), 2)
                third_slot.free()
            merged.append(number)
            base = f"main-after-{number}"
            return ""

        def publish(controller, *, fixed=False):
            try:
                if fixed:
                    return flows.publish(controller.flow).data
                result = controller.finish_publication()
                self.assertIsNone(controller.merge_lease)
                return result
            finally:
                controller.job.slot.free()
                controller.close()

        patches = {
            pipeline: {"merge_evidence_hold": mock.Mock(return_value=""), "git": mock.Mock(side_effect=git),
                           "has_merge_base": mock.Mock(side_effect=lambda _, head, sha: caught_up.get(head, original_bases.get(head)) == sha),
                           "catch_up_base": mock.Mock(side_effect=catch_up), "checkout_patch": mock.Mock(return_value="diff"),
                           "publish_gate_evidence": mock.DEFAULT, "comment_catch_up_ci": mock.DEFAULT, "note_review": mock.DEFAULT},
            workspace: {"fetch": mock.Mock(side_effect=fetch)},
            gh: {"pr_merge_details": mock.Mock(side_effect=lambda pr, repo="": {
                "state": "OPEN", "isDraft": False, "headRefOid": heads[f"https://github.com/{repo}/pull/{pr}" if repo else pr],
                "baseRefName": "main", "baseRefOid": base, "mergeStateStatus": "CLEAN", "mergeable": "MERGEABLE"}),
                "merge_ci_passed": mock.Mock(return_value=True), "pr_merge_auto": mock.Mock(side_effect=merge),
                "pr_comment": mock.DEFAULT},
            jev: {"ready": mock.Mock(return_value=True), "risk": mock.Mock(return_value=SimpleNamespace(hold=""))},
            ci: {"watch": mock.Mock(side_effect=watch_ci)},
            flows: {"ended": mock.Mock(return_value=("pr", "published", ""))},
        }
        for module, replacements in patches.items():
            self.enterContext(mock.patch.multiple(module, **replacements))
        with ThreadPoolExecutor(max_workers=2) as pool:
            first_result = pool.submit(publish, first)
            try:
                self.assertTrue(watches.wait(1.5))
                with slots.admitting():
                    self.assertEqual(slots.slots_free_to_start(2), 1)
                    _, third_slot = self.running_slot("3")
                if ci_after_base_move:
                    self.sleep.side_effect = wait_for_capacity
                    base = "main-external"
                    finish_watch.set()
                    self.assertTrue(capacity_wait.wait(1.5))
                if fixed:
                    second.job.slot.free()
                second_result = pool.submit(publish, second, fixed=fixed)
                self.assertTrue(waiting.wait(1.5))
                self.assertIsNone(second.job.slot.held)
                self.assertEqual([r["id"] for r in slots.runs_waiting_for_merge_lease()], [second.run.id])
                self.assertEqual(slots.slots_free_to_start(3), 0)
                self.assertEqual(reads, [(a.pr, "main-0"), (a.pr, "main-0")])
                pipeline.comment_catch_up_ci.assert_not_called()
                self.assertEqual(merged, [])
                self.assertEqual((first.job.b.catch_ups, second.job.b.catch_ups), (1, 0))
            finally:
                finish_watch.set()
                allow_resume.set()
            self.assertEqual(first_result.result(timeout=1.5)["ending"], "pr")
            self.assertEqual(second_result.result(timeout=1.5)["ending"], "pr")
        self.assertEqual(merged, [1, 2])
        self.assertEqual((first.job.b.catch_ups, second.job.b.catch_ups), (2 if ci_after_base_move else 1, 1))
        self.assertEqual({sha for pr, sha in reads if pr == b.pr}, {"main-after-1"})
        self.assertEqual(slots.runs_waiting_for_merge_lease(), [])
        gh.pr_comment.assert_not_called()

    def test_each_catch_up_ci_result_waits_for_a_free_slot(self):
        for n, result in enumerate(("pass", "fail", "unread"), 1):
            with self.subTest(ci=result):
                controller, checkout = self.ready_run(f"{n}1")
                controller.take_merge_lease(checkout)
                occupied = []

                def watch(target, _log):
                    self.assertIsNone(controller.job.slot.held)
                    occupied.extend(self.running_slot(f"{n}{i}")[1] for i in (2, 3))
                    check = gh.Check("checks", result)
                    return ci.Watched(target, {check.key: check} if result != "unread" else {}, read=result != "unread")

                def free_capacity(_seconds):
                    self.assertIsNone(controller.job.slot.held)
                    self.assertEqual([r["id"] for r in slots.runs_waiting_for_a_slot()], [controller.run.id])
                    self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))
                    self.assertEqual(len(slots.runs_in_slots()), 2)
                    occupied[-1].free()

                def failure_logs(_round):
                    self.assertIsNotNone(controller.job.slot.held)
                    self.assertEqual(len(slots.runs_in_slots()), 2)
                    return "CI failed"

                self.sleep.reset_mock()
                self.sleep.side_effect = free_capacity
                controller.ci_failures = mock.Mock(side_effect=failure_logs)
                try:
                    with (mock.patch.object(ci, "watch", side_effect=watch),
                          mock.patch.object(gh, "branch_sha", return_value="main"),
                          mock.patch.object(gh, "commit_checks", return_value={}),
                          mock.patch.object(gh, "pr_draft_and_head", return_value=(False, checkout.lease)),
                          mock.patch.object(pipeline, "comment_catch_up_ci"),
                          mock.patch.object(pipeline, "set_draft")):
                        failure = controller.publication_ci([checkout], caught_up=True)
                    self.assertEqual(len(slots.runs_in_slots()), 2)
                    self.sleep.assert_called_once()
                    if result == "pass":
                        self.assertIsNone(failure)
                        controller.ci_failures.assert_not_called()
                    else:
                        self.assertEqual(failure["failures"], orchestration.CI_FAILURES)
                        controller.ci_failures.assert_called_once()
                finally:
                    controller.close()
                    controller.job.slot.free()
                    for slot in occupied:
                        slot.free()

    def test_dead_process_releases_the_lease(self):
        child = """
import os
import signal
from types import SimpleNamespace
from arete import slots, util
run = SimpleNamespace(repo=SimpleNamespace(name='repo'), tid='1')
lease = slots.take_merge_lease(run, 'fixture/repo')
print(util.lock_is_held('automerge-fixture%2Frepo'), flush=True)
os.kill(os.getpid(), signal.SIGKILL)
"""
        env = {**os.environ, "ARETE_STATE_DIR": str(self.state), "ARETE_LOG_DIR": str(self.state / "logs"),
               "ARETE_WORKTREES_DIR": str(self.state / "worktrees")}
        done = subprocess.run([sys.executable, "-c", child], capture_output=True, text=True,
                              timeout=CHILD_HANG_TIMEOUT, env=env)
        self.assertEqual((done.returncode, done.stdout.strip()), (-signal.SIGKILL, "True"), done.stderr)
        self.assertFalse(util.lock_is_held("automerge-fixture%2Frepo"))
        run = SimpleNamespace(repo=SimpleNamespace(name="repo"), tid="2")
        with slots.take_merge_lease(run, "fixture/repo"):
            self.assertTrue(util.lock_is_held("automerge-fixture%2Frepo"))


class CatchUpPublicationFailureTests(MovedBasePublicationFixture, unittest.TestCase):
    def test_publication_ci_after_a_catch_up_repair_parks_only_when_spent(self):
        spent = "the repair chain used its 1 repair cycles"
        for limit in ("", spent):
            with self.subTest(limit=limit), ExitStack() as resources:
                controller, checkout = self.controller(resources=resources)
                controller.data["catch_up_hold"] = {"reason": "Catch-up held on review"}
                controller.job.verified = verify.Verified("pass", checks=[{"passed": True}])
                controller.job.review = Review.stored({"verdict": "approve"})
                controller.run.budget.repair_limit_reason.return_value = limit
                controller.ci_failures = mock.Mock(return_value="CI check failed on the repaired head")
                with (mock.patch.object(ci, "watch", side_effect=lambda target, _: ci.Watched(target, {}, read=False)),
                      mock.patch.object(pipeline, "publish_gate_evidence"),
                      mock.patch.object(pipeline, "publish_ci"),
                      mock.patch.object(pipeline, "own_draft_state", return_value=True),
                      mock.patch.object(pipeline, "set_draft") as draft,
                      mock.patch.object(pipeline, "park_run", return_value=("failed", "parked", checkout.pr)) as park):
                    failure = controller.publish()
                self.assertEqual(failure["failures"], orchestration.CI_FAILURES)
                self.assertTrue(controller.data["ci_failed"])
                self.assertTrue(controller.data["catch_up_hold"])
                controller.catalog.add_context.assert_called_once_with(
                    orchestration.CI_FAILURES, "CI check failed on the repaired head")
                draft.assert_called_once_with(controller.run, checkout, True)
                if limit:
                    self.assertEqual(controller.ending, park.return_value)
                    self.assertIn(spent, park.call_args.args[1])
                    self.assertIn(failure["ci"], park.call_args.args[1])
                    self.assertIn("Catch-up held on review", controller.run.say.call_args.args[0])
                else:
                    self.assertIsNone(controller.ending)
                    park.assert_not_called()

    def test_final_readiness_failure_parks_except_preserved_catch_up_handoffs(self):
        for error, parked in (
            (workspace.RunFailed("the published head already contains the fetched base"), True),
            (pipeline.ConflictUnresolved(workspace.RunFailed("a protected file conflicts"), ["file.txt"]), False),
            (pipeline.CatchUpNeedsInput("a catch-up worker needs owner input"), False),
        ):
            with self.subTest(error=error), ExitStack() as resources:
                controller, checkout = self.controller(resources=resources)
                controller.data["catch_up_hold"] = {"reason": "Catch-up held on verify"}
                controller.run.budget.repair_limit_reason.return_value = "the repair chain used its 1 repair cycles"
                refs = {"state": "OPEN", "isDraft": False, "headRefOid": checkout.lease, "baseRefName": "main"}
                with (mock.patch.object(gh, "pr_merge_details", return_value=refs),
                      mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")),
                      mock.patch.object(pipeline, "fetch_merge_base", return_value="moved-base"),
                      mock.patch.object(pipeline, "catch_up_base", side_effect=error),
                      mock.patch.object(pipeline, "report_automerge") as report,
                      mock.patch.object(controller, "park_catch_up", return_value=("failed", "parked", checkout.pr)) as park,
                      mock.patch.object(flows, "ended", return_value=("pr", "held", checkout.pr))):
                    controller.finish_publication()
                self.assertEqual(controller.job.b.catch_ups, 1)
                if parked:
                    self.assertEqual(controller.ending, park.return_value)
                    self.assertIn(error.why, park.call_args.args[0])
                    report.assert_not_called()
                else:
                    self.assertEqual(controller.ending[0], "pr")
                    self.assertIn(error.why, report.call_args.args[2])
                    park.assert_not_called()


class ParkedTicketCommentTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.tracker = mock.Mock(comment=mock.Mock(return_value=""), states=("failed",),
                                 label=mock.Mock(return_value=""), move=mock.Mock(return_value=""),
                                 ref=mock.Mock(return_value="#842"))
        budget = mock.Mock()
        budget.park.return_value = {"pr_url": ""}
        self.run = pipeline.Run("parked-run", config.Repo("fixture", folder), folder,
                                tracker=self.tracker, tid="842", budget=budget)
        self.enterContext(mock.patch.object(record, "note"))
        self.reason = "the repair chain used its 3 repair cycles"
        self.retry = ("Change this ticket's title or body to retry; the next poll starts it again on the kept branch. "
                      "Run `parked-run`.")

    def save_review(self, name, *problems):
        (self.run.dir / name).write_text(json.dumps({"structured": {"problems": problems}}))

    def assert_comment(self, *review_lines):
        pipeline.record_park(self.run, self.reason, {})
        self.tracker.comment.assert_called_once()
        ticket, body = self.tracker.comment.call_args.args
        self.assertEqual(ticket, "842")
        self.assertEqual([line for line in body.splitlines() if line], [
            f"{tracker.ARETE_TAG} Parked: {self.reason}.", *review_lines, self.retry,
        ])

    def test_comments_with_blocking_files_in_numeric_round_order(self):
        self.run.feedback = [{"pr_url": "https://github.com/fixture/repo/pull/7"}]
        self.enterContext(mock.patch.object(self.run, "say_on_prs"))
        self.save_review("review10.json", {"file": "", "severity": "major"})
        self.save_review("review2.json", {"file": "arete/z.py", "severity": "major", "problem": "PROBE-THREE"})
        self.save_review("review.json",
                         {"file": "arete/x.py:12", "severity": "blocker", "problem": "PROBE-ONE", "category": "issue"},
                         {"file": "tests/y.py", "severity": "minor", "problem": "PROBE-TWO"})
        (self.run.dir / "review-other.json").write_text("invalid JSON")
        self.assert_comment("- Review 1 held on `arete/x.py:12` (blocker)",
                            "- Review 2 held on `arete/z.py` (major)",
                            "- Review 10 held on (no file) (major)")

    def test_comments_without_review_files_in_this_run(self):
        earlier = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        (earlier / "review.json").write_text(json.dumps({"structured": {"problems": [
            {"file": "old.py", "severity": "blocker"},
        ]}}))
        self.assert_comment()

    def test_comments_without_review_lines_when_one_review_is_invalid(self):
        for invalid_round in ("review.json", "review2.json"):
            with self.subTest(invalid_round=invalid_round):
                for name in ("review.json", "review2.json"):
                    self.save_review(name, {"file": "arete/x.py", "severity": "blocker"})
                (self.run.dir / invalid_round).write_text("invalid JSON")
                self.assert_comment()
                self.tracker.comment.reset_mock()

    def test_dry_run_does_not_comment(self):
        self.run.dry_run = True
        pipeline.record_park(self.run, self.reason, {})
        self.tracker.comment.assert_not_called()


class CatchUpRecoveryTests(MovedBasePublicationFixture, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state = Path(tempfile.mkdtemp(prefix="arete-catch-up-"))
        cls.addClassCleanup(shutil.rmtree, cls.state, ignore_errors=True)
        cls.enterClassContext(mock.patch.multiple(paths, STATE_DIR=cls.state, DB_FILE=cls.state / "arete.db",
                                                  RUNS_DIR=cls.state / "runs", LOCKS_DIR=cls.state / "locks",
                                                  LOG_DIR=cls.state / "logs", WORKTREES_DIR=cls.state / "worktrees"))
        cls.enterClassContext(mock.patch.object(db.dbstats.Timing, "finished"))
        connect = db.connect_db

        def scratch_connection(*args, **kwargs):
            conn = connect(*args, **kwargs)
            if not kwargs.get("readonly"):
                conn.execute("PRAGMA journal_mode=MEMORY")
            conn.execute("PRAGMA synchronous=OFF")
            return conn

        cls.enterClassContext(mock.patch.object(db, "connect_db", scratch_connection))
        cls.enterClassContext(mock.patch.multiple(util, flush_fd=mock.DEFAULT, flush_folder=mock.DEFAULT))
        with mock.patch.object(db.migrations, "load", return_value=db._CHAIN):
            db.migrate()

    def setUp(self):
        with db.tx() as conn:
            conn.execute("DELETE FROM outbox")
        self.ctrl, self.checkout = self.controller()
        job, c = self.ctrl.job, self.checkout
        self.repo = config.Repo(self._testMethodName, self.state, github=c.github, parts=[config.Part("", c.github)])
        self.run = self.new_run()
        self.ctrl.run = job.run = job.b.run = self.run
        job.ticket = job.b.ticket = tracker.Ticket("7", "#7", "Edit fixture")
        self.ctrl.data.update(publication_intent={}, publication={"heads": {c.github: c.lease}})
        self.ctrl.lease = ledger.acquire(self.run.id, "", self.ctrl.data)
        self.ctrl.prepare = mock.Mock(return_value=None)
        self.ctrl.observe = mock.Mock(side_effect=lambda: {"state_version": ledger.snapshot(self.ctrl.lease)["version"]})
        self.ctrl.take_merge_lease = mock.Mock()
        self.ctrl.publication_ci = mock.Mock(return_value=None)
        self.ctrl.stamp = mock.Mock()
        self.body = ("Closes #7\n\n## Checked in use\n\nEarlier verification.\n\n## Review\n\nEarlier review.\n\n"
                     "## Owner note\n\nKeep this.")
        self.head, self.draft = c.lease, False
        self.edit = self.enterContext(mock.patch.object(gh, "gh", side_effect=self.edit_body))
        self.enterContext(mock.patch.object(gh, "pr_body", side_effect=lambda _: self.body))
        self.enterContext(mock.patch.object(gh, "pr_draft_and_head", side_effect=lambda _: (self.draft, self.head)))
        self.enterContext(mock.patch.object(gh, "pr_set_draft", side_effect=lambda _, draft: setattr(self, "draft", draft)))
        issue = {"number": 7, "title": job.ticket.title, "author": {"login": "fixture"},
                 "labels": [{"name": tracker.LABEL}], "state": "OPEN"}
        self.enterContext(mock.patch.object(gh, "issue", return_value=issue))
        self.enterContext(mock.patch.object(gh, "issue_labels", return_value=""))
        self.enterContext(mock.patch.object(gh, "ensure_label", return_value=""))
        self.comment = self.enterContext(mock.patch.object(gh, "issue_comment", return_value=""))
        self.enterContext(mock.patch.object(
            gh,
            "api_create_comment",
            side_effect=lambda repo, number, body: (
                self.comment(repo, number, body),
                ("1", f"https://github.com/{repo}/issues/{number}#issuecomment-1"),
            )[1],
        ))
        real_drive = self.ctrl.drive

        def drive_and_flush(*a, **kw):
            from arete import outbox

            try:
                return real_drive(*a, **kw)
            finally:
                outbox.send_due()

        self.ctrl.drive = drive_and_flush
        self.push = self.enterContext(mock.patch.object(pipeline, "commit_and_push"))
        self.enterContext(mock.patch.object(pipeline, "git", side_effect=AssertionError("unexpected git call")))
        self.enterContext(mock.patch.object(pipeline, "catch_up_target", return_value=("new-base", "")))

    def new_run(self):
        rid = support.start_pipeline(repo=self.repo.name, issue="7")
        folder = paths.RUNS_DIR / rid
        folder.mkdir(parents=True)
        run = pipeline.Run(rid, self.repo, folder, tracker=tracker.GitHubTracker(self.repo), tid="7")
        self.enterContext(mock.patch.object(run, "log"))
        self.enterContext(mock.patch.object(run, "enter"))
        return run

    def edit_body(self, args, *, input):
        url = args[2]
        self.assertEqual(url, self.checkout.pr)
        self.assertEqual(args, ["pr", "edit", url, "--body-file", "-"])
        self.assertIsInstance(input, gh.Outgoing)
        self.body = str(input)

    def catch_up_hold(self):
        verified = verify.Verified("fail", "Verification failed on the new base.")
        error = pipeline.CatchUpGateHold("verify", "verification found a blocker", "candidate", "", verified=verified)
        with mock.patch.object(pipeline, "catch_up_base", side_effect=error):
            result = self.ctrl.catch_up(self.checkout)
        self.assertEqual(result["failures"], orchestration.CATCH_UP_FAILURE)

    def use_last_repair(self):
        self.catch_up_hold()
        self.run.budget = runlimits.Budget(self.run, runlimits.Policy(max_repair_cycles=1), "")
        self.run.budget.charge("repair", "review_repair")
        self.assertTrue(self.run.budget.repair_limit_reason())

    def assert_parked_for(self, limit):
        status, summary, _ = self.ctrl.drive()
        self.assertEqual(status, "failed")
        self.assertIn(limit, summary)
        self.assertTrue(self.draft)
        self.comment.assert_called_once()
        ticket_comment = self.comment.call_args.args[2]
        self.assertIn("Catch-up to `main` at `new-base` held on verify", ticket_comment)
        self.assertIn(limit, ticket_comment)

    def test_last_repair_parks_at_decision_limit(self):
        self.use_last_repair()
        self.ctrl.policy = config.Orchestration(max_decisions=1)
        ledger.begin(self.ctrl.lease, {}, self.ctrl.policy.max_decisions)
        self.assert_parked_for("1 decision allowance")

    def test_decision_limit_stops_repair_before_retaining_workspace(self):
        self.use_last_repair()
        self.ctrl.policy = config.Orchestration(max_decisions=1)
        worker = self.start_writing_worker()

        def close():
            self.assertFalse(self.draft)
            self.comment.assert_not_called()

        def keep_edits(run):
            self.assertIs(run, self.run)
            worker.close.assert_called_once_with()
            self.assertFalse(self.ctrl.workers)
            self.assertEqual(ledger.actions(self.ctrl.lease)[0]["state"], "interrupted")

        held = {".": {"head": "retained-head", "onto": "candidate"}}
        worker.close.side_effect = close
        with (mock.patch.object(pipeline, "keep_edits", side_effect=keep_edits) as keep,
              mock.patch.object(pipeline, "kept_heads", return_value=held)):
            self.assert_parked_for("1 decision allowance")
        keep.assert_called_once_with(self.run)
        parked = runlimits.metadata(self.run.id, "parked.json")
        self.assertEqual(parked["kept"], held)
        self.assertIn("held on verify", parked["reason"])
        self.assertIn("1 decision allowance", parked["reason"])

    def test_decision_limit_parks_even_when_worker_cleanup_fails(self):
        self.use_last_repair()
        self.ctrl.policy = config.Orchestration(max_decisions=1)
        self.run.workspace = self.state, [self.checkout]
        self.run.feedback = [{"body": "Please revise."}]
        worker = self.start_writing_worker()
        error = RuntimeError("worker producer group did not become quiescent")

        def close():
            self.assertFalse(self.draft)
            self.comment.assert_not_called()
            raise error

        worker.close.side_effect = close
        with (mock.patch.object(pipeline, "keep_edits") as keep,
              mock.patch.object(util, "group_alive", return_value=True), self.assertRaises(RuntimeError) as raised):
            self.ctrl.drive()
        self.assertIs(raised.exception, error)
        worker.close.assert_called_once_with()
        self.assertEqual(ledger.actions(self.ctrl.lease)[0]["state"], "running")
        self.assertTrue(self.draft)
        self.comment.assert_called_once()
        ticket_comment = self.comment.call_args.args[2]
        reason = runlimits.metadata(self.run.id, "parked.json")["reason"]
        for text in ("Catch-up to `main` at `new-base` held on verify", "1 decision allowance"):
            self.assertIn(text, ticket_comment)
            self.assertIn(text, reason)
        keep.assert_not_called()

    def test_decision_limit_retains_workspace_when_stopped_workers_ledger_update_fails(self):
        self.catch_up_hold()
        checkout = self.checkout
        checkout.wt = self.state / "retained-repair"
        checkout.wt.mkdir()
        (checkout.wt / ".git").touch()
        checkout.onto = "candidate"
        error = RuntimeError("ledger update failed")
        errors = []

        def drive(flow):
            run = flow.ctx.run
            self.ctrl.run = self.ctrl.job.run = self.ctrl.job.b.run = run
            run.workspace = checkout.wt, [checkout]
            self.ctrl.lease = ledger.acquire(run.id, "", self.ctrl.data)
            self.ctrl.policy = config.Orchestration(max_decisions=1)
            worker = self.start_writing_worker()

            def interrupt(*_):
                worker.close.assert_called_once_with()
                self.assertFalse(self.draft)
                self.comment.assert_not_called()
                raise error

            with (mock.patch.object(ledger, "transition", side_effect=interrupt),
                  mock.patch.object(util, "group_alive", return_value=False)):
                try:
                    return self.ctrl.drive()
                except RuntimeError as raised:
                    errors.append(raised)
                    raise

        with (mock.patch.object(pipeline, "commit_kept") as commit,
              mock.patch.object(pipeline, "git", return_value="retained-head\n"),
              mock.patch.object(workspace, "note_made") as note_made):
            self.assertEqual(self.run_ticket_again(drive), 1)
        run = self.ctrl.run
        self.assertEqual(errors, [error])
        commit.assert_any_call(run.id, checkout, run.layer)
        note_made.assert_called_once_with(checkout.wt, [checkout], mock.ANY, preserve=set(), excluded=set())
        self.assertTrue(self.draft)
        hold_comments = [call.args[2] for call in self.comment.call_args_list if "held on verify" in call.args[2]]
        self.assertEqual(len(hold_comments), 1)
        self.assertIn("1 decision allowance", hold_comments[0])
        parked = runlimits.metadata(run.id, "parked.json")
        self.assertIn("1 decision allowance", parked["reason"])
        self.assertEqual(parked["kept"], {".": {"head": "retained-head", "onto": "candidate"}})

    def test_outer_cleanup_retains_workspace_when_writing_worker_survives(self):
        self.catch_up_hold()
        checkout = self.checkout
        checkout.wt = self.state / "surviving-repair"
        checkout.wt.mkdir()
        error = RuntimeError("worker producer group did not become quiescent")

        def drive(flow):
            run = flow.ctx.run
            self.ctrl.run = self.ctrl.job.run = self.ctrl.job.b.run = run
            run.workspace = checkout.wt, [checkout]
            self.ctrl.lease = ledger.acquire(run.id, "", self.ctrl.data)
            self.ctrl.policy = config.Orchestration(max_decisions=1)
            worker = self.start_writing_worker()

            def close():
                self.assertFalse(self.draft)
                self.comment.assert_not_called()
                raise error

            worker.close.side_effect = close
            with self.assertRaises(RuntimeError) as raised:
                self.ctrl.drive()
            self.assertIs(raised.exception, error)
            worker.close.assert_called_once_with()
            raise raised.exception

        with (mock.patch.object(util, "group_alive", return_value=True),
              mock.patch.object(pipeline, "keep_edits") as keep,
              mock.patch.object(workspace, "note_made") as note_made):
            self.assertEqual(self.run_ticket_again(drive), 1)

        run = self.ctrl.run
        self.assertTrue(self.draft)
        parked = runlimits.metadata(run.id, "parked.json")
        hold_comments = [call.args[2] for call in self.comment.call_args_list if "held on verify" in call.args[2]]
        self.assertEqual(len(hold_comments), 1)
        for text in ("Catch-up to `main` at `new-base` held on verify", "1 decision allowance"):
            self.assertIn(text, hold_comments[0])
            self.assertIn(text, parked["reason"])
        self.assertIn(f"crashed: RuntimeError: {error}", (run.dir / "run.log").read_text())
        keep.assert_called_once_with(run)
        note_made.assert_called_once_with(checkout.wt, [checkout], mock.ANY, preserve=set(), excluded=set())

    def test_budget_expiry_during_limit_cleanup_preserves_catch_up_park(self):
        self.use_last_repair()

        def drive(flow):
            run = flow.ctx.run
            self.ctrl.run = self.ctrl.job.run = self.ctrl.job.b.run = run
            self.ctrl.lease = ledger.acquire(run.id, "", self.ctrl.data)
            self.ctrl.policy = config.Orchestration(max_decisions=1)
            worker = self.start_writing_worker()
            error = runlimits.Parked(run.budget.reason())
            worker.close.side_effect = error
            with self.assertRaises(runlimits.Parked) as raised:
                self.ctrl.drive()
            self.assertIs(raised.exception, error)
            worker.close.assert_called_once_with()
            raise raised.exception

        with mock.patch.object(util, "group_alive", return_value=True):
            self.assertEqual(self.run_ticket_again(drive), 1)

        self.assertTrue(self.draft)
        self.comment.assert_called_once()
        ticket_comment = self.comment.call_args.args[2]
        reason = runlimits.metadata(self.ctrl.run.id, "parked.json")["reason"]
        for text in ("Catch-up to `main` at `new-base` held on verify", "1 decision allowance"):
            self.assertIn(text, ticket_comment)
            self.assertIn(text, reason)

    def start_writing_worker(self):
        lease = self.ctrl.lease
        turn = ledger.begin(lease, {}, self.ctrl.policy.max_decisions)
        action, = ledger.accept(lease, turn, ledger.snapshot(lease)["version"],
                                {"calls": [{"op": "worker.start", "args": {}}]}, self.ctrl.policy.max_actions)
        ledger.transition(lease, action["id"], "running", {"writing": True, "role": "check_repair"})
        worker = mock.Mock(writing=True, effective={})
        worker.receive.return_value = []
        worker.proc.poll.return_value = None
        self.ctrl.workers[action["id"]] = worker
        return worker

    def test_time_limit_reports_hold_when_writer_shutdown_fails(self):
        self.catch_up_hold()
        error = RuntimeError("worker producer group did not become quiescent")

        def drive(flow):
            run = flow.ctx.run
            self.ctrl.run = self.ctrl.job.run = self.ctrl.job.b.run = run
            self.ctrl.lease = ledger.acquire(run.id, "", self.ctrl.data)
            self.ctrl.policy = config.Orchestration()
            self.ctrl.last_progress = 0
            worker = self.start_writing_worker()
            def close():
                from arete import outbox

                self.assertTrue(self.draft)
                outbox.send_due()
                self.comment.assert_called_once()
                raise error

            worker.close.side_effect = close
            self.ctrl.decide = mock.Mock(side_effect=lambda: self.ctrl.wait_workers(0))
            with mock.patch.object(run.budget, "run_deadline", return_value=0):
                try:
                    return self.ctrl.drive()
                finally:
                    worker.close.assert_called_once_with()

        with (mock.patch.object(pipeline, "commit_kept") as keep,
              mock.patch.object(pipeline, "git", side_effect=AssertionError("unexpected workspace read")) as kept,
              mock.patch.object(workspace, "note_made") as note_made):
            self.assertEqual(self.run_ticket_again(drive), 1)
        run = self.ctrl.run
        self.assertTrue(self.draft)
        hold_comments = [call.args[2] for call in self.comment.call_args_list if "held on verify" in call.args[2]]
        self.assertEqual(len(hold_comments), 1)
        self.assertIn("Catch-up to `main` at `new-base` held on verify", hold_comments[0])
        self.assertIn("minute budget", hold_comments[0])
        self.assertIn(f"crashed: RuntimeError: {error}", (run.dir / "run.log").read_text())
        keep.assert_not_called()
        kept.assert_not_called()
        note_made.assert_not_called()

    def test_last_repair_parks_at_action_limit(self):
        self.use_last_repair()
        self.ctrl.policy = config.Orchestration(max_actions=1)
        lease = self.ctrl.lease
        turn = ledger.begin(lease, {}, self.ctrl.policy.max_decisions)
        calls = [{"op": "checks.run", "args": {}}]
        version = ledger.snapshot(lease)["version"]
        action, = ledger.accept(lease, turn, version, {"calls": calls}, self.ctrl.policy.max_actions)
        ledger.transition(lease, action["id"], "succeeded", {})
        self.run.action = action["id"]
        self.ctrl.catalog.validate.side_effect = lambda response, *args, **kw: response
        self.assert_parked_for("1 action allowance")

    def controller_batches(self, *batches):
        self.ctrl.catalog.validate.side_effect = lambda response, *_: response
        replies = [[{"ok": True, "structured": {"calls": calls}}] for calls in batches]
        worker = mock.Mock(pid=1, identity=None, receive=mock.Mock(side_effect=replies))
        self.enterContext(mock.patch.object(orchestration.delegation, "Worker", return_value=worker))
        self.enterContext(mock.patch.object(orchestration.delegation, "request", return_value={}))
        self.enterContext(mock.patch.object(self.run, "settings", return_value=mock.Mock(chain=())))

    def test_oversized_gate_batch_can_retry_with_four_actions(self):
        self.use_last_repair()
        self.ctrl.policy = config.Orchestration(max_actions=4, max_decisions=2)
        self.ctrl.policy_sha = mock.Mock(return_value="policy")
        self.ctrl.data["acceptance"] = "current"
        calls = [{"op": "checks.run", "args": {}},
                 {"op": "verification.run", "args": {"route_id": "model:verify:0", "effort": "low"}},
                 {"op": "review.run", "args": {"route_id": "model:review:0", "effort": "low"}},
                 {"op": "publication.request", "args": {}}]
        observation = {"op": "run.observe", "args": {"after": 0, "limit": 20}}
        self.controller_batches([observation, *calls], calls)

        def perform(action):
            if action["op"] == "publication.request":
                self.ctrl.ending = ("pr", "gates passed", self.checkout.pr)
            return {}

        with mock.patch.object(self.ctrl, "perform", side_effect=perform):
            self.assertEqual(self.ctrl.drive(), ("pr", "gates passed", self.checkout.pr))
        actions = ledger.actions(self.ctrl.lease)
        self.assertEqual([(a["turn"], a["op"], a["state"]) for a in actions],
                         [("d0002", call["op"], "succeeded") for call in calls])
        self.assertFalse(self.draft)
        self.comment.assert_not_called()

    def fail_body_edit(self):
        self.edit.side_effect = gh.GhError("edit rejected")
        self.catch_up_hold()
        pending, = pipeline.run_store.pr_gate_refreshes(self.repo.name, "7")
        self.assertEqual((pending["run_id"], pending["head"]), (self.run.id, self.head))
        self.assertIn("Earlier verification.", self.body)
        failures = [call.args[0] for call in self.run.log.call_args_list if "could not update" in call.args[0]]
        self.assertEqual(len(failures), 1)
        self.assertIn("edit rejected", failures[0])
        self.edit.side_effect = self.edit_body

    def assert_body_refreshed(self, log_lines):
        self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])
        self.assertIn("Verification failed on the new base.", self.body)
        self.assertIn("Review did not run.", self.body)
        self.assertIn("Catch-up to `main` at `new-base` held on verify", self.body)
        self.assertIn("## Owner note\n\nKeep this.", self.body)
        self.assertTrue(self.body.startswith("Closes #7\n"))
        self.assertNotIn("Earlier review.", self.body)
        retries = [line for line in log_lines if "retrying gate evidence" in line]
        self.assertEqual(len(retries), 1)
        self.push.assert_not_called()

    def test_later_publish_retries_body_without_pushing(self):
        self.fail_body_edit()
        job = self.ctrl.job
        job.changed = job.opened = job.pushed = []
        self.assertTrue(flows.publish(self.ctrl.flow).passed)
        self.assert_body_refreshed(call.args[0] for call in self.run.log.call_args_list)

    def test_pending_refresh_copies_every_other_byte_of_the_current_body(self):
        self.fail_body_edit()
        owner_note = "## Owner note\n\nKeep this. @body-owner https://body.internal\nCloses #8\r\n- Fixes #9 "
        self.body = self.body.replace("## Owner note\n\nKeep this.", owner_note)
        self.body = self.body.replace("Earlier review.", "Earlier review.\n\n<!-- Closes #8 -->")
        job = self.ctrl.job
        job.changed = job.opened = job.pushed = []

        self.assertTrue(flows.publish(self.ctrl.flow).passed)

        self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])
        self.assertTrue(self.body.startswith("Closes #7\n\n## Checked in use\n\n"))
        self.assertIn("Verification failed on the new base.", self.body)
        self.assertTrue(self.body.endswith(f"\n\n{owner_note}"))
        self.assertNotIn("<!--", self.body)
        self.assertEqual(self.body.count("Closes #8"), 1)
        self.push.assert_not_called()

    def test_later_publish_retries_body_before_merge_callback(self):
        self.fail_body_edit()
        job = self.ctrl.job
        job.changed = job.opened = job.pushed = []

        def merge(candidates):
            self.assertEqual(candidates, [])
            self.assert_body_refreshed(call.args[0] for call in self.run.log.call_args_list)

        callback = mock.Mock(side_effect=merge)
        self.assertTrue(flows.publish(self.ctrl.flow, merge=callback).passed)
        callback.assert_called_once()

    def test_classic_publication_retries_body_after_startup_retry_fails(self):
        self.fail_body_edit()
        self.edit.reset_mock()
        self.edit.side_effect = gh.GhError("startup edit rejected")
        checkout = self.checkout
        checkout.wt = self.state
        layer = config.RepoLayer(self.state, factory_path="classic", trust_level="automerge")
        staged = pipeline.Staged(counts={"file.txt": 1}, changed=[checkout])
        verified, review = verify.Verified("pass"), Review("approve")

        def watch_ci(*args, **kwargs):
            self.edit.assert_called_once()
            self.assertIn("Earlier verification.", self.body)
            self.edit.side_effect = self.edit_body
            return "passed"

        def merge(b, candidate, *_args, **_kwargs):
            self.assertIs(candidate, checkout)
            self.assertEqual(self.edit.call_count, 2)
            self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])
            self.assertIn("Verification failed on the new base.", self.body)
            self.assertIn("## Owner note\n\nKeep this.", self.body)
            self.push.assert_called_once()

        self.enterContext(mock.patch.object(config, "load_layer", return_value=layer))
        self.enterContext(mock.patch.object(tracker.GitHubTracker, "prepare"))
        self.enterContext(mock.patch.object(gh, "pr_comment"))
        self.enterContext(mock.patch.object(workspace, "make_workspace", return_value=(self.state, [checkout])))
        self.enterContext(mock.patch.object(workspace, "note_made"))
        self.enterContext(mock.patch.multiple(pipeline, settle_starts=mock.DEFAULT, _learn=mock.DEFAULT,
                                              release_workspace=mock.DEFAULT))
        self.enterContext(mock.patch.object(pipeline, "git", return_value=self.head))
        self.enterContext(mock.patch.object(pipeline, "stage", return_value=staged))
        self.enterContext(mock.patch.object(pipeline.Run, "agent",
                                            side_effect=[Result(True, structured={"plan": "Edit the file."}),
                                                         Result(True, text="Edited the file.")]))
        self.enterContext(mock.patch.object(pipeline.Build, "check_with_repairs", return_value=(True, 1)))
        self.enterContext(mock.patch.object(pipeline.Build, "require_valid_diff"))
        self.enterContext(mock.patch.object(pipeline, "verify_in_use", return_value=verified))
        self.enterContext(mock.patch.object(pipeline, "_review", return_value=review))
        self.enterContext(mock.patch.object(pipeline, "watch_ci", side_effect=watch_ci))
        self.enterContext(mock.patch.object(slots, "take_merge_lease", return_value=nullcontext()))
        merge_attempt = self.enterContext(mock.patch.object(pipeline, "try_automerge", side_effect=merge))

        result = self.run_ticket_again()
        row = pipeline.run_store.newest_whole_run(self.repo.name, "7")
        log = (paths.RUNS_DIR / row["id"] / "run.log").read_text()
        self.assertEqual(result, 0, log)
        merge_attempt.assert_called_once()
        self.assertEqual(self.edit.call_count, 2)
        self.push.assert_called_once()

    def test_controller_retries_new_evidence_before_merge(self):
        self.publish_repaired_catch_up(retry_fails=False)

    def test_controller_keeps_new_evidence_pending_when_retry_fails(self):
        self.publish_repaired_catch_up(retry_fails=True)

    def publish_repaired_catch_up(self, *, retry_fails):
        self.catch_up_hold()
        job = self.ctrl.job
        self.ctrl.data["evidence"]["checks"] = {"result": {"full": True}}
        job.verified = verify.Verified("pass", "Repaired head verified.", checks=[
            {"passed": True, "what": "repair", "how": "run the check", "saw": "passed"}])
        job.review = Review("approve", "Repaired head approved.")
        self.edit.reset_mock()

        def edit_body(*args, **kwargs):
            if self.edit.call_count == 1 or retry_fails:
                raise gh.GhError("edit rejected")
            self.edit_body(*args, **kwargs)

        def merge(*_args, **_kwargs):
            self.assertEqual(self.edit.call_count, 2)
            pending = pipeline.run_store.pr_gate_refreshes(self.repo.name, "7")
            if retry_fails:
                row, = pending
                self.assertEqual(row["head"], self.head)
                self.assertIn("Repaired head verified.", row["evidence"]["checked"])
                self.assertIn("Verification failed on the new base.", self.body)
            else:
                self.assertEqual(pending, [])
                self.assertIn("Repaired head verified.", self.body)
                self.assertIn("Repaired head approved.", self.body)

        self.edit.side_effect = edit_body
        with (mock.patch.object(pipeline, "try_automerge", side_effect=merge) as merge_attempt,
              mock.patch.object(flows, "ended", return_value=("pr", "published", self.checkout.pr))):
            self.assertEqual(self.ctrl.publish()["ending"], "pr")
        merge_attempt.assert_called_once()
        self.assertEqual(bool(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7")), retry_fails)
        self.assertEqual([call.args[0] for call in self.ctrl.atomic.call_args_list], ["pr", "publish"])
        self.push.assert_not_called()
        log_lines = [call.args[0] for call in self.run.log.call_args_list]
        self.assertEqual(sum("retrying gate evidence" in line for line in log_lines), 1)
        self.assertEqual(sum("could not update gate evidence" in line for line in log_lines), 2 if retry_fails else 1)

    def test_new_run_of_ticket_retries_saved_body_refresh(self):
        self.fail_body_edit()
        drive = mock.Mock(return_value=("noop", "fixture done", ""))
        self.assertEqual(self.run_ticket_again(drive), 0)
        drive.assert_called_once()
        run = drive.call_args.args[0].ctx.run
        self.assertNotEqual(run.id, self.run.id)
        self.assert_body_refreshed((run.dir / "run.log").read_text().splitlines())

    def test_new_run_retries_screened_evidence_after_verify_url_changes(self):
        old_host = "old-verifier.example.com"
        old_url = f"https://{old_host}/health"
        attempts = []

        def reject_edit(args, *, input):
            url = args[2]
            self.assertEqual(url, self.checkout.pr)
            attempts.append(input)
            raise gh.GhError("edit rejected")

        with (mock.patch.object(outbound, "extra_hosts", set()),
              mock.patch.object(outbound, "keep_configured_private")):
            outbound.keep_verify_private(old_url)
            self.edit.side_effect = reject_edit
            pipeline.publish_gate_evidence(self.run, self.ctrl.job.ticket, self.checkout,
                                           verify.Verified("fail", f"Checked {old_url}."),
                                           Review("request_changes", f"Could not verify {old_host}."))
            pending, = pipeline.run_store.pr_gate_refreshes(self.repo.name, "7")
            first, = attempts
            self.assertNotIn(old_host, first)

            outbound.extra_hosts.clear()
            outbound.keep_verify_private("https://new-verifier.example.com/health")
            self.assertEqual(outbound.screen(old_url), old_url)
            self.edit.side_effect = self.edit_body
            self.assertEqual(self.run_ticket_again(lambda _: ("noop", "fixture done", "")), 0)

        self.assertNotIn(old_host, self.body)
        self.assertNotIn(old_host, json.dumps(pending["evidence"]))
        self.assertIn("Checked [private address]/health.", self.body)
        self.assertIn("Could not verify [private address].", self.body)
        self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])
        self.push.assert_not_called()

    def run_ticket_again(self, drive=None):
        pipeline.record.settle(self.run.id, "failed")
        script = pipeline.Script("orchestrate", drive) if drive is not None else None
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        with (mock.patch.object(config, "load", return_value=config.Config(repos=[self.repo])),
              mock.patch.multiple(pipeline.scratch, process_ids=dict, service_labels=dict, RUN_BASELINES={}, RUN_LABELS={}),
              redirect_stdout(StringIO())):
            return pipeline.run_issue(self.repo.name, "7", script=script)

    def test_newer_gate_results_replace_the_pending_hold(self):
        self.fail_body_edit()
        c = self.checkout
        self.head = "repaired-head"
        c.note_pushed_head(self.head)
        self.body = self.body.replace("Keep this.", "Updated while refresh was pending.")
        pipeline.publish_gate_evidence(self.run, self.ctrl.job.ticket, c,
                                       verify.Verified("pass", "Repaired head verified."),
                                       Review("approve", "Repaired head approved."))
        self.assertIn("Repaired head verified.", self.body)
        self.assertIn("Repaired head approved.", self.body)
        self.assertIn("Updated while refresh was pending.", self.body)
        self.assertNotIn("Verification failed on the new base.", self.body)
        self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])

    def test_passing_catch_up_refreshes_evidence_and_retries_merge_as_before(self):
        c = self.checkout
        current = verify.Verified("pass", "Verified on the new base."), Review("approve", "Reviewed on the new base.")

        def catch_up(*_, before_push):
            before_push("caught-up", *current)
            self.head = "caught-up"
            c.note_pushed_head(self.head)
            return current

        with (mock.patch.object(pipeline, "try_automerge", side_effect=[gh.MovedBaseHold("base moved"), None]) as merge,
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up)):
            self.assertIsNone(self.ctrl.automerge([c]))
        self.assertEqual(merge.call_count, 2)
        self.assertEqual(merge.call_args.args[2:4], current)
        self.ctrl.publication_ci.assert_called_once_with([c], caught_up=True)
        self.assertFalse(self.draft)
        self.assertEqual(self.ctrl.data["publication"]["heads"][c.github], "caught-up")
        self.assertIn("Verified on the new base.", self.body)
        self.assertIn("Reviewed on the new base.", self.body)
        self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])

    def test_failed_refresh_during_catch_up_is_retried_before_merge(self):
        c = self.checkout
        current = verify.Verified("pass", "Verified on the new base."), Review("approve", "Reviewed on the new base.")

        def catch_up(*_, before_push):
            before_push("caught-up", *current)
            self.head = "caught-up"
            c.note_pushed_head(self.head)
            self.edit.side_effect = gh.GhError("edit rejected")
            return current

        def watch(*_, **_kw):
            self.assertIn("Earlier verification.", self.body)
            self.edit.side_effect = self.edit_body

        def merge(*_, **_kw):
            if merge_attempt.call_count == 1:
                return gh.MovedBaseHold("base moved")
            self.assertIn("Verified on the new base.", self.body)
            self.assertEqual(pipeline.run_store.pr_gate_refreshes(self.repo.name, "7"), [])

        self.ctrl.publication_ci.side_effect = watch
        with (mock.patch.object(pipeline, "try_automerge", side_effect=merge) as merge_attempt,
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up)):
            self.assertIsNone(self.ctrl.automerge([c]))
        self.assertEqual(merge_attempt.call_count, 2)
        self.assertEqual(self.edit.call_count, 2)
        self.push.assert_not_called()


class MeasurementCatchUpPublicationTests(MovedBasePublicationFixture, unittest.TestCase):
    def test_fresh_verification_on_moved_base_replaces_the_old_disclosure(self):
        self.publish_with_catch_up("measured")

    def test_fresh_verification_on_moved_base_preserves_a_still_unmeasured_requirement(self):
        self.publish_with_catch_up("unmeasured")

    def test_observed_failure_on_moved_base_holds_publication(self):
        self.publish_with_catch_up("failed")

    def publish_with_catch_up(self, result):
        controller, checkout = self.controller()
        job, run = controller.job, controller.run
        run.budget = None
        job.ticket = tracker.Ticket("7", "#7", "Fixture")
        run.tracker.pr_link.return_value = "Closes #7"
        controller.data["acceptance"] = "fixture"
        controller.policy_sha = mock.Mock(return_value="policy")
        disclosure = {"requirement": "The class finishes alone in under 5 seconds.",
                      "measurement": "The builder measured 4.683 s on the original tree."}
        failed = result == "failed"
        unmeasured = result == "unmeasured"
        if unmeasured:
            summary = "The sandbox timing still includes migrations, so it cannot measure the class alone."
            check = {"what": "Rendered controller rule", "how": "Load the prompt", "saw": "Rule present", "passed": True}
        else:
            timing = "5.4 s" if failed else "4.2 s"
            summary = f"The verifier measured the class alone at {timing} on the new base."
            check = {"what": disclosure["requirement"], "how": "Run the class alone", "saw": timing, "passed": not failed}
        fresh = verify.Verified.from_agent({"verdict": "fail" if failed else "pass", "summary": summary, "checks": [check],
                                            "unmeasured_requirements": [disclosure["requirement"]] if unmeasured else []})
        review = Review("approve", "Reviewed on the new base.")
        ci_text = ci.section([], 0, "Checks passed.")
        notes = "### Rollout notes\n\nKeep the existing rollout order."
        lookalike = "## Unverified requirement\n\nMaintainer's requirement.\n\n**Recorded measurement**\n\nOwner: 3 s."
        body = ""

        def edit(pr, text, *, link):
            nonlocal body
            self.assertEqual(pr, checkout.pr)
            body = gh.outgoing(text, link)

        def atomic(name, **kwargs):
            if name == "publish":
                return flows.publish(controller.flow, **kwargs)
            section = kwargs["measurement_section"]
            initial = "## Checked in use\n\nVerifier environment could not measure the class."
            example = f"```markdown\n{section}```"
            edit(checkout.pr, f"{initial}\n\n{section}{notes}\n\n{lookalike}\n\n"
                 f"## Review\n\nEarlier review.\n\n{example}\n\n{ci_text}", link="Closes #7")
            return factory.Outcome("pass", data={"heads": {checkout.github: checkout.lease}})

        def catch_up(*_, before_push):
            self.assertIn(disclosure["measurement"], body)
            if failed:
                raise pipeline.CatchUpGateHold("verify", "standalone timing failed", "candidate", "", verified=fresh,
                                               review=review)
            before_push("caught-up", fresh, review)
            checkout.note_pushed_head("caught-up")
            controller.fingerprint.return_value = "new-tree"
            return fresh, review

        controller.atomic.side_effect = atomic
        with (mock.patch.object(controller, "publication_ci", return_value=None) as watch,
              mock.patch.object(pipeline.slots, "take_merge_lease"),
              mock.patch.object(pipeline, "try_automerge", side_effect=[gh.MovedBaseHold("base moved"), None]) as merge,
              mock.patch.object(pipeline, "catch_up_target", return_value=("new-base", "")),
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up),
              mock.patch.object(pipeline, "own_draft_state", return_value=False),
              mock.patch.object(pipeline, "note_review"),
              mock.patch.multiple(pipeline.run_store, save_pr_gate_refresh=mock.Mock(return_value=False),
                                  clear_pr_gate_refresh=mock.DEFAULT),
              mock.patch.object(gh, "pr_body", side_effect=lambda _: body),
              mock.patch.object(gh, "pr_edit_body", side_effect=edit),
              mock.patch.object(flows, "ended")):
            publication = controller.publish(disclosure)

        checked = fresh.markdown()
        if failed:
            self.assertEqual(publication["failures"], orchestration.CATCH_UP_FAILURE)
            merge.assert_called_once()
            watch.assert_called_once_with([checkout])
            self.assertEqual(checkout.lease, "head")
            checked = ("Catch-up to `main` at `new-base` held on verify: standalone timing failed. "
                       f"Checked candidate `candidate` and kept it in the worktree for repair.\n\n{checked}")
        else:
            self.assertEqual(publication["ending"], "pr")
            self.assertEqual(merge.call_count, 2)
            self.assertEqual(merge.call_args.args[2:4], (fresh, review))
            self.assertEqual(watch.call_args_list, [mock.call([checkout]), mock.call([checkout], caught_up=True)])
            self.assertEqual(controller.data["evidence"]["verify"]["tree"], "new-tree")
        section = pipeline.unverified_measurement_section(disclosure)
        example = f"```markdown\n{section}```"
        retained = section if unmeasured else ""
        expected_body = (f"Closes #7\n\n## Checked in use\n\n{checked}\n\n{retained}{notes}\n\n"
                         f"{lookalike}\n\n{review.markdown().rstrip()}\n\n{example}\n\n{ci_text}")
        self.assertTrue(body.startswith(f"{expected_body}\n\n<!-- arete:"), body)


class MovedBasePublicationTests(MovedBasePublicationFixture, unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()
        self.enterContext(support.workspace_state(root))
        db.migrate()

    def test_conflict_after_a_rerun_passes_reaches_catch_up(self):
        controller, checkout = self.controller()
        clean = {"state": "OPEN", "headRefOid": checkout.lease, "mergeable": "MERGEABLE"}
        conflict = {**clean, "mergeable": "CONFLICTING"}
        failed = {"id": 1, "app": {"id": 1}, "name": "checks", "status": "completed", "conclusion": "failure"}
        passed = {**failed, "id": 2, "conclusion": "success"}
        with (mock.patch.object(gh, "pr_merge_details", side_effect=[clean, conflict]),
              mock.patch.object(gh, "gh_json", side_effect=[[{"check_runs": [failed]}], [[]],
                                                           [{"check_runs": [passed, failed]}], [[]]]),
              mock.patch.object(ci.time, "monotonic", return_value=0),
              mock.patch.object(ci.time, "sleep") as sleep,
              mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")),
              mock.patch.object(controller, "catch_up", return_value="could not catch up") as catch_up,
              mock.patch.object(pipeline, "report_automerge"),
              mock.patch.object(pipeline, "publish_ci") as report,
              mock.patch.object(pipeline, "set_draft") as draft,
              mock.patch.object(flows, "ended")):
            result = controller.publish()
        self.assertEqual(result["ending"], "pr")
        sleep.assert_called_once()
        catch_up.assert_called_once_with(checkout)
        self.assertIn("Passed: `checks`", report.call_args.args[3])
        self.assertIn("merge conflict", report.call_args.args[3])
        self.assertTrue(any("stopped waiting" in call.args[0] and "merge conflict" in call.args[0]
                            for call in controller.run.log.call_args_list))
        draft.assert_not_called()

    def test_catch_up_ci_failure_uses_publication_diagnosis_even_if_another_app_passed(self):
        controller, checkout = self.controller()
        refs = {"state": "OPEN", "isDraft": False, "headRefOid": "head", "baseRefName": "main",
                "baseRefOid": "moved-base"}

        def catch_up(*args, before_push):
            evidence = verify.Verified("pass"), Review.stored({"verdict": "approve"})
            before_push("new-head", *evidence)
            checkout.lease = "new-head"
            return evidence

        def transport(args, **kwargs):
            if "/statuses?" in args[1]:
                return [[]]
            checks = [{"id": n, "app": {"id": n}, "name": "build", "status": "completed", "conclusion": conclusion}
                      for n, conclusion in enumerate(("failure", "success"), 1)] if "/new-head/" in args[1] else []
            return [{"check_runs": checks}]

        def details(pr, **kwargs):
            return {**refs, "headRefOid": checkout.lease, "mergeable": "CONFLICTING"}

        with (mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")) as gate,
              mock.patch.object(gh, "pr_merge_details", side_effect=details),
              mock.patch.object(pipeline, "fetch_merge_base", return_value="moved-base"),
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up),
              mock.patch.object(controller, "stamp"),
              mock.patch.object(ci, "watch", wraps=ci.watch) as watched,
              mock.patch.object(gh, "branch_sha", return_value="moved-base"),
              mock.patch.object(gh, "gh_json", side_effect=transport),
              mock.patch.object(pipeline, "publish_ci") as report,
              mock.patch.object(pipeline, "publish_gate_evidence"),
              mock.patch.object(controller, "ci_failures", return_value="failed check logs"),
              mock.patch.object(gh, "pr_draft_and_head", side_effect=lambda _: (False, checkout.lease)),
              mock.patch.object(pipeline, "set_draft") as draft,
              mock.patch.object(gh, "find_own_pr_comment", return_value=None),
              mock.patch.object(gh, "api_create_comment", return_value=("1", "url")) as comment):
            from arete import outbox

            result = controller.publish()
            outbox.send_due()
        self.assertEqual(result["failures"], orchestration.CI_FAILURES)
        self.assertTrue(controller.data["ci_failed"])
        self.assertEqual(controller.data["publication"]["heads"][checkout.github], "new-head")
        self.assertNotIn("publication_intent", controller.data)
        self.assertEqual([call.args[0].sha for call in watched.call_args_list], ["head", "new-head"])
        controller.catalog.add_context.assert_called_once_with(orchestration.CI_FAILURES, "failed check logs")
        draft.assert_called_once_with(controller.run, checkout, True)
        gate.assert_called_once()
        report.assert_called_once()
        comment.assert_called_once()
        self.assertIn("head `new-head`", comment.call_args.args[2])
        self.assertIn("Failed", comment.call_args.args[2])

    def test_next_poll_reconciles_only_the_recorded_catch_up_push(self):
        first, checkout = self.controller()
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        checkout.src = checkout.wt = root
        (root / ".git").touch()
        refs = {"state": "OPEN", "isDraft": False, "baseRefName": "main", "baseRefOid": "moved-base"}
        verified = verify.Verified("pass", checks=[{"passed": True}], native_trees={"": "new-tree"})
        review = Review.stored({"verdict": "approve", "trees": {"": "new-tree"}})
        first.job.b.checked = {"tree": "new-tree", "commands": {"local": "check"}}
        first.job.b.catch_ups = 1

        def catch_up(b, c, branch, *args, before_push):
            c.merge, c.base_commit = "new-head", "moved-base"
            before_push(c.merge, verified, review)
            pipeline.push_caught_up_head(b, c, branch, c.merge)

        with (mock.patch.object(gh, "pr_merge_details", return_value={**refs, "headRefOid": "head"}),
              mock.patch.object(pipeline, "fetch_merge_base", return_value="moved-base"),
              mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")),
              mock.patch.object(pipeline, "catch_up_base", side_effect=catch_up),
              mock.patch.object(first, "publication_ci", return_value=None),
              mock.patch.object(pipeline, "commit_and_push", side_effect=OSError("lost push reply")) as push,
              mock.patch.object(pipeline.time, "sleep"),
              self.assertRaises(pipeline.CatchUpPushUnconfirmed) as unconfirmed):
            first.publish()
        first.release_merge_lease()
        self.assertTrue(unconfirmed.exception.retryable)
        self.assertEqual(push.call_count, 3)
        ticket = tracker.Ticket("7", "#7", "Restore context", "Issue body", "Owner clarification", kind="fix")
        prepared = {"layer": str(root), "ticket": vars(ticket), "checkouts": [checkout.to_row()],
                    "branch": "fix", "attachments": "Saved attachment", "expertise": "Saved expertise",
                    "triage": "", "add_dirs": []}
        saved = json.dumps({**first.data, "prepared": prepared, "catch_ups": first.job.b.catch_ups,
                            "verified": {"verdict": "pass"}, "checked": first.job.b.checked,
                            "run_settings": "settings", "overrides": {}, "step_overrides": {}})
        action = {"id": first.executing, "op": "publication.request", "state": "reconciliation-required"}
        question = {"id": "d0001-1", "op": "owner.ask", "state": "accepted"}

        for initial, tree in (("new-head", "new-tree"), ("head", "new-tree"), ("unrelated-head", "new-tree"),
                              ("head", "different-tree")):
            with self.subTest(pr_head=initial, tree=tree), ExitStack() as resources:
                resumed, _ = self.controller(resources=resources)
                resumed.flow.continues = first.run.id
                resumed.run.tracker.get.return_value = ticket
                resumed.data = json.loads(saved)
                resumed.job = resumed.flow.ctx = flows.Job(config.Config(), resumed.run, root, built=resumed.job.b)
                resumed.run.add_dirs, resumed.run.story, resumed.run.workspace = [], [], None
                resumed.run.settings.return_value = SimpleNamespace(chain=[])
                remote = initial

                def retry(all_checkouts, changed, branch, message, *, before_push):
                    nonlocal remote
                    self.assertEqual(remote, "head")
                    self.assertEqual(changed[0].lease, "head")
                    self.assertIn("catch_up", resumed.data["publication_intent"])
                    remote = before_push(changed[0])

                def ci_gate(pushed, *, caught_up):
                    self.assertTrue(caught_up)
                    candidate = resumed.job.checkouts[0]
                    self.assertEqual(pushed, [candidate])
                    self.assertEqual(candidate.lease, remote)
                    self.assertNotIn("catch_up", resumed.data["publication_intent"])
                    self.assertEqual(resumed.job.verified, verified)
                    self.assertEqual(resumed.job.review, review)
                    self.assertEqual(resumed.catalog.read("task", 0, 8000)["text"],
                                     "Restore context\n\nIssue body\n\nOwner clarification")
                    self.assertEqual(resumed.catalog.read("expertise", 0, 8000)["text"], "Saved expertise")
                    self.assertEqual(resumed.catalog.read("attachments", 0, 8000)["text"], "Saved attachment")
                    return {"error": "CI failed"}

                def lineage(*, settling=""):
                    self.assertEqual(settling, "")
                    resumed.catalog = orchestration.Catalog(resumed.job)

                with (mock.patch.object(orchestration.ledger, "find", return_value={"data": resumed.data}),
                      mock.patch.object(orchestration.ledger, "actions", return_value=[action, question]),
                      mock.patch.object(orchestration.ledger, "transition") as transition,
                      mock.patch.multiple(resumed, lineage=mock.Mock(side_effect=lineage),
                                          write_lineage_event=mock.DEFAULT, quiescent=mock.DEFAULT, stamp=mock.DEFAULT),
                      mock.patch.object(orchestration.run_lines, "write"),
                      mock.patch.multiple(pipeline, checked_layer=mock.Mock(return_value=SimpleNamespace(
                          checks={"local": "check"})), check_script=mock.Mock(return_value=([], [])), note_prs=mock.DEFAULT,
                                          publish_gate_evidence=mock.DEFAULT),
                      mock.patch.object(resumed, "publication_ci", side_effect=ci_gate) as watched,
                      mock.patch.object(pipeline, "catch_up_base") as merge,
                      mock.patch.multiple(workspace, uncommitted=mock.Mock(return_value=[]),
                                          scratch_left=mock.Mock(return_value=[])),
                      mock.patch.object(util, "git", return_value="new-head"),
                      mock.patch.object(pipeline, "git", return_value=tree),
                      mock.patch.object(gh, "pr_merge_details", side_effect=lambda *_: {**refs, "headRefOid": remote}),
                      mock.patch.object(pipeline, "commit_and_push", side_effect=retry) as retried):
                    resumed.job.b.layer = pipeline.checked_layer(None, root)
                    self.assertEqual(flows.guard(resumed.job, first.run.id), "")
                    if tree != "new-tree":
                        with self.assertRaisesRegex(factory.Refused, "native behavioral pass"):
                            resumed.prepare()
                    elif initial == "unrelated-head":
                        with self.assertRaises(pipeline.CatchUpPushUnconfirmed) as refused:
                            resumed.prepare()
                        self.assertFalse(refused.exception.retryable)
                    else:
                        self.assertIsNone(resumed.prepare())
                        watched.assert_called_once()
                        self.assertNotIn("publication_intent", resumed.data)
                        self.assertEqual([call.args[1:3] for call in transition.call_args_list],
                                         [(question["id"], "cancelled"), (first.executing, "failed")])
                        self.assertEqual(transition.call_args.kwargs["expected"], ("reconciliation-required",))
                    if initial == "unrelated-head" or tree != "new-tree":
                        self.assertIn("catch_up", resumed.data["publication_intent"])
                        watched.assert_not_called()
                        transition.assert_not_called()
                    self.assertEqual(resumed.job.b.catch_ups, 2)
                    self.assertEqual(retried.call_count, int(initial == "head" and tree == "new-tree"))
                    merge.assert_not_called()

    def test_collision_file_survives_the_final_pr_hold(self):
        for kind in ("ignored", "untracked"):
            with self.subTest(kind=kind), ExitStack() as resources:
                self.check_collision_hold(kind, resources)

    def check_collision_hold(self, kind, resources):
        controller, checkout = self.controller(resources=resources)
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        checkout.wt = controller.job.ws = root / "checkout"
        path = checkout.wt / "ignored" / "data.txt"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"owner's file")
        (checkout.wt / ".git").touch()
        for file in (path, checkout.wt / ".git"):
            self.addCleanup(file.unlink, missing_ok=True)
        refs = {"state": "OPEN", "isDraft": False, "headRefOid": "head", "baseRefName": "main",
                "baseRefOid": "moved-base"}

        def git(args, *_, **kw):
            if args == ["rev-parse", "head^{tree}"]:
                return "head-tree"
            return {"rev-parse": "head", "rev-list": "1", "merge-tree": "merged-tree"}.get(args[0], "")

        def git_records(args, wt):
            if args[0] == "diff" or (args[0] == "ls-files" and ("--ignored" in args) == (kind == "ignored")):
                return ["ignored/data.txt"]
            if args[0] == "status":
                if kind == "ignored" and "--ignored=matching" in args:
                    return ["!! ignored/"]
                if kind == "untracked" and "--untracked-files=all" in args:
                    return ["?? ignored/data.txt"]
            return []

        def remove_checkout(*_):
            path.unlink()
            return workspace.Release("removed")

        with (mock.patch.object(gh, "pr_merge_details", return_value=refs), mock.patch.object(gh, "pr_comment"),
              mock.patch.object(pipeline, "fetch_merge_base", return_value="moved-base"),
              mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")),
              mock.patch.object(controller, "publication_ci", return_value=None),
              mock.patch.object(pipeline, "git", side_effect=git), mock.patch.object(workspace, "git", side_effect=git),
              mock.patch.object(util, "git_records", side_effect=git_records),
              mock.patch.object(util, "repo_lock", return_value=nullcontext()),
              mock.patch.object(pipeline.record, "timed", return_value=nullcontext({})),
              mock.patch.object(pipeline, "abort_merge"), mock.patch.object(util, "git_as_owner") as merge,
              mock.patch.object(workspace, "scratch_left", return_value=[]),
              mock.patch.object(workspace, "remove_workspace", side_effect=remove_checkout) as remove,
              mock.patch.object(pipeline, "record_prs", return_value=checkout.pr),
              mock.patch.object(flows, "ended", side_effect=lambda flow, outcome: flows.respond(flow, **outcome.data))):
            try:
                self.assertEqual(controller.publish()["ending"], "pr")
            finally:
                controller.release_merge_lease()
            self.assertEqual(path.read_bytes(), b"owner's file")
            self.assertEqual(workspace.workspace_blockers(checkout.wt, [checkout]),
                             ["ignored/" if kind == "ignored" else "ignored/data.txt"])
        self.assertIn("`main` at `moved-base`", controller.run.facts["merge_held"])
        self.assertIn(f"{kind} file `ignored/data.txt`", controller.run.facts["merge_held"])
        merge.assert_not_called()
        remove.assert_not_called()

    def test_resolver_question_cleans_its_ignored_file_and_names_moved_base(self):
        controller, checkout = self.controller()
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        checkout.wt = controller.job.ws = root / "checkout"
        ignored = checkout.wt / "ignored"
        ignored.mkdir(parents=True)
        (checkout.wt / ".git").touch()
        existing, created = ignored / "kept", ignored / "resolver"
        existing_untracked, untracked = checkout.wt / "kept", checkout.wt / "resolver"
        for path in (existing, created, existing_untracked, untracked, checkout.wt / ".git"):
            self.addCleanup(path.unlink, missing_ok=True)
        existing.write_bytes(b"keep me")
        existing_untracked.write_bytes(b"keep me too")
        pipeline.claim_workspace(controller.run, checkout.wt, [checkout])
        refs = {"state": "OPEN", "isDraft": False, "headRefOid": "head", "baseRefName": "main",
                "baseRefOid": "moved-base"}

        def resolve(*args, **kwargs):
            self.assertTrue(controller.run.owner_questions_blocked)
            created.write_text("remove me")
            untracked.write_text("remove me too")
            raise owner_asks.Asked([], [], "publish", "resolve", NO_SESSION)

        def git_records(args, wt):
            files = (existing, created) if "--ignored" in args else (existing_untracked, untracked)
            names = [str(path.relative_to(wt)) for path in files if path.exists()]
            if args[0] == "ls-files":
                return names
            if "--ignored=matching" in args:
                return ["!! ignored/"]
            return [f"?? {name}" for name in names] if "--untracked-files=all" in args else []

        def check_removal(ws, checkouts, made, *, excluded, force, edits):
            self.assertEqual(
                workspace.workspace_blockers(ws, checkouts, edits=edits, made=made, excluded=excluded, force=force), [])
            return workspace.Release("removed")

        with (mock.patch.object(gh, "pr_merge_details", return_value=refs), mock.patch.object(gh, "pr_comment"),
              mock.patch.object(pipeline, "fetch_merge_base", return_value="moved-base"),
              mock.patch.object(pipeline, "merge_hold", return_value=gh.MovedBaseHold("base moved")),
              mock.patch.object(controller, "publication_ci", return_value=None),
              mock.patch.object(pipeline, "git", side_effect=lambda args, *_: (
                  "head-tree" if args == ["rev-parse", "head^{tree}"] else "head")),
              mock.patch.object(workspace, "git", return_value="head"),
              mock.patch.object(util, "git_records", side_effect=git_records),
              mock.patch.object(util, "repo_lock", return_value=nullcontext()),
              mock.patch.object(pipeline, "merge_moved_bases", side_effect=resolve),
              mock.patch.object(pipeline, "abort_merge") as abort,
              mock.patch.object(pipeline, "commit_and_push") as push,
              mock.patch.object(workspace, "scratch_left", return_value=[]),
              mock.patch.object(workspace, "remove_workspace", wraps=workspace.remove_workspace) as remove,
              mock.patch.object(workspace, "remove_checkouts", side_effect=check_removal),
              mock.patch.object(pipeline, "record_prs", return_value=checkout.pr),
              mock.patch.object(flows, "ended", side_effect=lambda flow, outcome: flows.respond(flow, **outcome.data))):
            self.assertEqual(controller.publish()["ending"], "pr")
        hold = controller.run.facts["merge_held"]
        self.assertIn("`main` at `moved-base`", hold)
        self.assertIn("needs owner input", hold)
        self.assertNotIn("publication_intent", controller.data)
        self.assertFalse(created.exists())
        self.assertFalse(untracked.exists())
        self.assertEqual(existing.read_bytes(), b"keep me")
        self.assertEqual(existing_untracked.read_bytes(), b"keep me too")
        self.assertFalse(controller.run.owner_questions_blocked)
        remove.assert_called_once_with(checkout.wt, [checkout], by=controller.run.id)
        abort.assert_called_once_with(checkout.wt)
        push.assert_not_called()


class ServeDeploymentFixture(unittest.TestCase):
    class_timeout = 30

    @classmethod
    def setUpClass(cls):
        cls._seed = Path(tempfile.mkdtemp(prefix="arete-deploy-seed-")).resolve()
        cls.addClassCleanup(shutil.rmtree, cls._seed, ignore_errors=True)
        origin = cls._seed / "origin.git"
        writer = cls._seed / "writer"
        checkout = cls._seed / "checkout"
        cls._run_git(cls._seed, "init", "-q", "--bare", "-b", "main", str(origin))
        cls._run_git(cls._seed, "init", "-q", "-b", "main", str(writer))
        cls._run_git(writer, "remote", "add", "origin", str(origin))
        package = writer / "arete"
        package.mkdir()
        (package / "fixture.py").write_text("version = 1\n")
        (package / "other.py").write_text("other = 1\n")
        (package / "shared.py").write_text("shared = 1\n")
        cls._run_git(writer, "add", ".")
        cls._run_git(writer, "commit", "-qm", "initial code", "--allow-empty")
        cls._seed_start = cls._run_git(writer, "rev-parse", "HEAD")
        cls._run_git(writer, "push", "-q", "origin", "main")
        cls._run_git(cls._seed, "clone", "-q", str(origin), str(checkout))
        layer = cls._seed / "layer"
        layer.mkdir()
        (layer / "config.toml").write_text('[git.required_check]\ncontext = "deployment-check"\napp_id = 17\n')

    @staticmethod
    def _run_git(cwd, *args):
        return subprocess.check_output(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                                       "-c", "commit.gpgsign=false", *args], cwd=cwd, text=True,
                                       timeout=CHILD_HANG_TIMEOUT).strip()

    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        shutil.copytree(self._seed, root, dirs_exist_ok=True)
        old_origin = str(self._seed / "origin.git")
        new_origin = str(root / "origin.git")
        for repo_dir in (root / "writer", root / "checkout"):
            cfg_path = repo_dir / ".git" / "config"
            cfg_path.write_text(cfg_path.read_text().replace(old_origin, new_origin))
        self.writer = root / "writer"
        self.checkout = root / "checkout"
        self.state = root / "state"
        self.start = self._seed_start
        layer = root / "layer"
        self.repo = config.Repo("arete", self.checkout, github="fixture/arete", layer=layer)
        self.cfg = config.Config(repos=[self.repo])
        self.enterContext(mock.patch.multiple(paths, PACKAGE_DIR=self.checkout / "arete", STATE_DIR=self.state,
                                             DB_FILE=self.state / "arete.db", LOCKS_DIR=self.state / "locks",
                                             RUNS_DIR=self.state / "runs", LOG_DIR=root / "logs",
                                             WORKTREES_DIR=root / "worktrees"))
        support.seed_db(self.state)
        self.server = object.__new__(serve.Server)
        self.server.checkout_update = threading.Lock()
        self.server.deploy_refusals = set()
        self.server.say = mock.Mock()
        self.ci_state = ("completed", "success")
        self.gh_json = gh.gh_json
        self.ci = self.enterContext(mock.patch.object(gh, "gh_json", side_effect=self.ci_response))
        self.gate = self.enterContext(mock.patch.object(gh, "merge_ci_passed", wraps=gh.merge_ci_passed))

    def git(self, cwd, *args):
        return self._run_git(cwd, *args)

    def commit(self, cwd, subject):
        self.git(cwd, "add", ".")
        self.git(cwd, "commit", "-qm", subject, "--allow-empty")
        return self.git(cwd, "rev-parse", "HEAD")

    def publish(self, subject):
        head = self.commit(self.writer, subject)
        self.git(self.writer, "push", "-q", "origin", "main")
        return head

    def ci_response(self, args, **kwargs):
        if args[:2] == ["repo", "view"]:
            self.assertEqual(args[2], self.repo.github)
            return {"defaultBranchRef": {"name": "main"}}
        endpoint = args[1]
        self.assertTrue(endpoint.startswith(f"repos/{self.repo.github}/commits/"), endpoint)
        head, query = endpoint.split("/")[4:6]
        if query.startswith("statuses?"):
            return [[]]
        self.assertTrue(query.startswith("check-runs?"), endpoint)
        status, conclusion = self.ci_state
        return [{"check_runs": [{"head_sha": head, "name": "deployment-check", "app": {"id": 17},
                                 "status": status, "conclusion": conclusion}]}]

    def deploy(self):
        self.server.deploy(self.cfg)
        return self.git(self.checkout, "rev-parse", "HEAD")


class ServeDeploymentTests(ServeDeploymentFixture):
    def setUp(self):
        super().setUp()
        self.tip = self.publish("merged code")

    def test_upgrade_uses_incumbent_standalone_and_restart_retains_full_admission(self):
        source = Path(serve_guard.__file__).read_bytes()
        guard = self.writer / "arete" / "serve_guard.py"
        guard.write_bytes(source)
        incumbent = self.publish("stable guard")
        self.assertEqual(self.deploy(), incumbent)
        file = self.state / serve_guard.RECEIPT
        serve_guard.write(file, {**serve_guard.read(file), "healthy": True})
        installed = install.serve_guard_file()
        installed.write_text("raise SystemExit('obsolete standalone')\n")
        incoming_guard = source + b"\n# next independently accepted startup guard\n"
        guard.write_bytes(incoming_guard)
        incoming = self.publish("new release")
        binding = [{"ticket": "goal", "policy": "f" * 64, "change": incoming}]
        with (mock.patch.object(codebase, "RELEASE", incumbent), mock.patch.object(serve.release_proof, "on_tip", return_value=binding),
              mock.patch.object(serve.release_proof, "known_good", return_value=True)):
            self.assertEqual(self.deploy(), incoming)
        self.assertEqual(installed.read_bytes(), source)
        data = {**serve_guard.read(file), "future_obligation": {"requires": ["more-evidence"]}}
        serve_guard.write(file, data)
        argv = install.serve_command()
        argv[-1] = "pass"
        subprocess.run(argv, check=True, timeout=CHILD_HANG_TIMEOUT)
        restarted = serve_guard.read(file)
        self.assertEqual(restarted["starts"], 1)
        self.assertEqual(restarted["release_checks"], binding)
        self.assertEqual(restarted["future_obligation"], data["future_obligation"])
        self.server.cfg, self.server.started_head, self.server.with_dashboard = self.cfg, incoming[:12], False
        self.server.note_once = self.server.say
        with (mock.patch.object(codebase, "RELEASE", incoming),
              mock.patch.object(serve.release_proof, "assess", side_effect=["blocked", "verified"])):
            self.server.acknowledge_deploy(True)
            self.assertEqual(installed.read_bytes(), source)
            self.server.acknowledge_deploy(True)
        self.assertTrue(serve_guard.read(file)["healthy"])
        self.assertEqual(serve_guard.read(file)["future_obligation"], data["future_obligation"])
        self.assertEqual(installed.read_bytes(), incoming_guard)

    def test_ci_rerun_goes_pending_while_waiting_for_repo_lock(self):
        attempting = threading.Event()
        repo_lock = util.repo_lock

        @contextmanager
        def observe_lock(src):
            attempting.set()
            with repo_lock(src):
                yield

        with mock.patch.object(util, "repo_lock", observe_lock):
            self.check_ci_rerun_while_waiting(repo_lock(self.checkout), attempting)

    def test_ci_rerun_goes_pending_while_waiting_for_checkout_guard(self):
        attempting = threading.Event()
        guard = self.server.checkout_update

        @contextmanager
        def observe_guard():
            attempting.set()
            with guard:
                yield

        self.server.checkout_update = observe_guard()
        self.check_ci_rerun_while_waiting(guard, attempting)

    def check_ci_rerun_while_waiting(self, held, attempting):
        with ThreadPoolExecutor(1) as worker, mock.patch.object(util, "git", wraps=util.git) as git:
            with held:
                deployment = worker.submit(self.deploy)
                self.assertTrue(attempting.wait(3))
                self.gate.assert_not_called()
                self.assertFalse(any(call.args[0][0] == "api" for call in self.ci.call_args_list))
                self.assertFalse(any(call.args[0] == ["rev-parse", "--verify", "refs/remotes/origin/main"]
                                     for call in git.call_args_list))
                self.ci_state = ("in_progress", None)
            self.assertEqual(deployment.result(timeout=5), self.start)
        self.gate.assert_called_once_with(self.repo.github, self.tip,
                                          required={"context": "deployment-check", "app_id": 17})
        self.assertIn("CI pending", self.server.say.call_args.args[0])

    def test_network_loss_under_repo_lock_allows_cleanup_and_heartbeat(self):
        checking = threading.Event()
        cleaning = threading.Event()
        repo_lock, sh = util.repo_lock, util.sh
        wt = self.state.parent / "kept"
        checkout = workspace.Checkout("", self.repo.github, self.checkout, wt, "main")
        beat = self.state / "serve.json"

        @contextmanager
        def observe_lock(src):
            if checking.is_set():
                cleaning.set()
            with repo_lock(src):
                yield

        def serve_request(command, **kwargs):
            if command[0] != "gh":
                return sh(command, **kwargs)
            if command[1] == "repo":
                return subprocess.CompletedProcess(command, 0, json.dumps(self.ci_response(command[1:])), "")
            checking.set()
            self.assertTrue(cleaning.wait(5))
            self.assertLessEqual(kwargs["timeout"], serve.DEPLOY_API_TIMEOUT)
            return subprocess.CompletedProcess(command, 1, "", "connection reset")

        def clean():
            self.assertEqual(workspace.remove_workspace(wt, [checkout]).state, "removed")

        with mock.patch.object(config, "load_or_problem", return_value=(self.cfg, "")):
            server = serve.Server()
        server.say = self.server.say
        server.tick = clean
        server.deploy_when_due = mock.Mock()
        server.watch_alerts = mock.Mock()
        with (mock.patch.object(gh, "gh_json", self.gh_json), mock.patch.object(util, "sh", side_effect=serve_request),
              mock.patch.object(util, "repo_lock", observe_lock),
              mock.patch.object(util, "wait_for_network", return_value=False) as wait,
              mock.patch.object(serve.control, "BEAT_FILE", beat),
              mock.patch.object(serve.loop_store, "pending", return_value=[]),
              mock.patch.object(serve.run_store, "runs_marked_running", return_value=[]),
              ThreadPoolExecutor(2) as worker):
            deployment = worker.submit(server.deploy, self.cfg)
            self.assertTrue(checking.wait(5))
            tick = worker.submit(server.run_pass)
            deployment.result(timeout=5)
            tick.result(timeout=5)
            wait.assert_not_called()
        self.assertEqual(self.git(self.checkout, "rev-parse", "HEAD"), self.start)
        heartbeat = json.loads(beat.read_text())
        self.assertEqual(heartbeat["ticks"], 1)
        self.assertTrue(heartbeat["tick_ok"], heartbeat["failing"])
        self.assertIn("CI unavailable", server.say.call_args.args[0])

    def test_origin_ref_moving_during_ci_is_rechecked(self):
        def pass_ci(*args, **kwargs):
            newer = self.publish("another merge")
            self.git(self.checkout, "fetch", "-q", "origin", "main")
            self.assertEqual(self.git(self.checkout, "rev-parse", "origin/main"), newer)
            return True

        self.gate.side_effect = pass_ci
        self.assertEqual(self.deploy(), self.start)
        self.gate.assert_called_once_with(self.repo.github, self.tip,
                                          required={"context": "deployment-check", "app_id": 17})


class ServeDeploymentPilotTests(ServeDeploymentFixture):
    def test_live_pilot_receipt_blocks_until_held_or_spent(self):
        first_tip = self.publish("merged code")
        receipt = self.state / "pilot-doc-fix" / "task" / "receipt.json"
        receipt.parent.mkdir(parents=True)
        receipt.write_text(json.dumps({"phase": "waiting_for_owner_merge"}))
        self.assertEqual(self.deploy(), self.start)
        self.assertEqual(self.deploy(), self.start)
        self.gate.assert_not_called()
        self.server.say.assert_called_once()
        self.assertIn("live pilot receipt", self.server.say.call_args.args[0])
        for terminal in ("held", "spent", "healthy"):
            with self.subTest(terminal=terminal):
                tip = first_tip if terminal == "held" else self.publish(f"merge after {terminal}")
                receipt.write_text(json.dumps({"phase": terminal}))
                self.assertEqual(self.deploy(), tip)


class ServeDeploymentRefusalTests(ServeDeploymentFixture):
    def test_refusal_logs_once_per_tip_and_reason(self):
        tip = self.publish("merged code")
        for status, conclusion in (("queued", None), ("completed", "failure"), ("queued", None)):
            self.ci_state = (status, conclusion)
            self.assertEqual(self.deploy(), self.start)
        other = self.publish("second merge")
        self.assertEqual(self.deploy(), self.start)
        messages = [call.args[0] for call in self.server.say.call_args_list]
        self.assertEqual([message.split(" left alone for ")[1] for message in messages],
                         [f"{tip} (CI pending)", f"{tip} (CI failed)", f"{other} (CI pending)"])
        self.ci_state = ("completed", "success")
        self.assertEqual(self.deploy(), other)
        self.assertIn(f"fast forwarded to {other} (second merge)", self.server.say.call_args.args[0])


class SelfDeployRollbackTests(unittest.TestCase):
    class_timeout = CHILD_HANG_TIMEOUT + 30

    def git(self, *args):
        return subprocess.check_output(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                                       "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                                       cwd=self.checkout,
                                       text=True, timeout=CHILD_HANG_TIMEOUT).strip()

    def prepare_state(self):
        root = Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        self.checkout = root / "checkout"
        self.state = root / "state"
        self.github = "fixture/arete"
        self.ref = "refs/remotes/origin/main"
        self.previous, self.tip = "1" * 40, "2" * 40
        self.enterContext(mock.patch.multiple(paths, HOME=root, PACKAGE_DIR=self.checkout / "arete",
                                             STATE_DIR=self.state, CONFIG_DIR=root / "config",
                                             CONFIG_FILE=root / "config" / "config.toml",
                                             LOCKS_DIR=self.state / "locks", DB_FILE=self.state / "arete.db",
                                             RUNS_DIR=self.state / "runs", LOG_DIR=root / "logs",
                                             WORKTREES_DIR=root / "worktrees", SERVER_FILE=self.state / "server.json",
                                             ISOLATED=False))
        self.enterContext(mock.patch.object(serve.control, "BEAT_FILE", self.state / paths.SERVE_BEAT_FILE.name))
        self.server = object.__new__(serve.Server)
        self.server.workspace_contract_children = set()
        self.server.deploy_refusals = set()
        self.server.say = mock.Mock()
        self.server.workspace_sweep = None

    def prepare_checkout(self, candidate):
        self.prepare_state()
        self.checkout.mkdir()
        self.git("init", "-q", "-b", "main")
        package = self.checkout / "arete"
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "cli.py").write_text("def main():\n    print('last good started')\n    return 0\n")
        self.git("add", "arete")
        self.git("commit", "-qm", "working entry point")
        for name, body in candidate.items():
            file = self.checkout / name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(body)
        self.git("add", ".")
        self.git("commit", "-qm", "new code", "--allow-empty")
        self.tip, self.previous = self.git("log", "-2", "--format=%H").splitlines()

    def receipt(self):
        return serve_guard.read(self.state / serve_guard.RECEIPT)

    def write_receipt(self, **updates):
        created_at = updates.pop("created_at", time.time())
        receipt = serve_guard.Receipt(str(self.checkout), "main", self.previous, self.tip, self.github, created_at,
                                      **updates)
        serve_guard.write(self.state / serve_guard.RECEIPT, asdict(receipt))

    def start(self):
        plist = install.serve_plist()
        return subprocess.run(plist["ProgramArguments"], cwd=plist["WorkingDirectory"],
                              env=plist["EnvironmentVariables"], capture_output=True, text=True,
                              timeout=CHILD_HANG_TIMEOUT)

    def run_secret_start(self, check, *, failure=None):
        root = self.checkout.parent
        env = api_check.isolated_env(root)
        env["ARETE_DRIVE_FLUSH"] = "0"
        paths.CONFIG_FILE.write_text('[secrets]\nstore = "pve_store"\nstore_dir = "../store"\n')
        legacy = paths.CONFIG_DIR / "pi.env"
        legacy.write_text("OPENAI_API_KEY=offline-deploy-key\n")
        entry = f"""
from pathlib import Path
from unittest import mock
from arete import api_check, paths, secretstore, serve, serve_guard
from arete.store import db

paths.PACKAGE_DIR = Path({str(self.checkout / 'arete')!r})
legacy = paths.PI_KEYS_FILE

def check_start(server):
    assert 'stage:secret-move' not in server.failing, server.failing
{indent(check.strip(), '    ')}
    raise SystemExit(0)

with (api_check.offline(),
      mock.patch.object(db.migrations, 'load', return_value=db._CHAIN[:db.SECRET_REGISTRY_SCHEMA]),
      mock.patch.object(serve.codebase, 'load'),
      mock.patch.object(serve, 'code_stamp', return_value=frozenset({{('HEAD', {self.tip[:12]!r})}})),
      mock.patch.object(serve.install, 'rotate_own_log', return_value=[]),
      mock.patch.object(serve, 'start_notes', return_value=[]),
      mock.patch.object(serve.dashboard, 'serve'),
      mock.patch.object(serve.Server, 'run_pass', check_start)):
    serve.run()
"""
        done = subprocess.run(api_check.child_command(api_check.SOURCE, entry), cwd=root, env=env,
                              capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual(done.returncode, int(failure is not None), done.stdout + done.stderr)
        if failure is not None:
            self.assertEqual(done.stderr.strip(), failure)
        return legacy

    def test_unhealthy_start_leaves_legacy_secret_for_code_only_rollback(self):
        self.prepare_checkout({})
        self.write_receipt(starts=serve_guard.START_LIMIT - 1)
        self.assertFalse(serve_guard.count_start(self.state, self.checkout, paths.LOG_DIR))
        legacy = self.run_secret_start("""
assert legacy.is_file()
server.move_secrets_when_due()
assert legacy.is_file()
assert server.secret_moved_at is None
assert secretstore.get('global', 'OPENAI_API_KEY') is None
raise SystemExit('candidate failed before health')
""", failure="candidate failed before health")
        with redirect_stdout(StringIO()):
            self.assertTrue(serve_guard.count_start(self.state, self.checkout, paths.LOG_DIR))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
        self.assertEqual(self.receipt()["rollback"], "code_only")
        self.assertEqual(legacy.read_bytes(), b"OPENAI_API_KEY=offline-deploy-key\n")

    def test_deploy_secret_move_retries_after_health_is_persisted(self):
        self.prepare_checkout({})
        self.write_receipt(starts=1)
        self.run_secret_start("""
assert legacy.is_file()
with mock.patch.object(serve, 'dashboard_answers', side_effect=[False, True]) as probe:
    server.acknowledge_deploy(False)
    probe.assert_not_called()
    server.acknowledge_deploy(True)
    server.move_secrets_when_due()
    assert legacy.is_file()
    assert serve_guard.pending(paths.STATE_DIR, paths.PACKAGE_DIR.parent) is not None
    server.acknowledge_deploy(True)
assert serve_guard.pending(paths.STATE_DIR, paths.PACKAGE_DIR.parent) is None
server.move_secrets_when_due()
assert not legacy.exists(), server.secret_migration
assert secretstore.read('global', 'OPENAI_API_KEY') == b'offline-deploy-key'
""")
        self.assertTrue(self.receipt()["healthy"])

    def test_ordinary_start_moves_secret_without_waiting_for_a_tick(self):
        self.prepare_state()
        self.run_secret_start("""
assert not legacy.exists(), server.secret_migration
assert secretstore.read('global', 'OPENAI_API_KEY') == b'offline-deploy-key'
""")

    def test_import_rejection_counts_as_a_failed_start(self):
        self.prepare_state()
        self.write_receipt()
        self.server.code = frozenset({("HEAD", self.previous[:12])})
        stamp = frozenset({("HEAD", self.tip[:12])})
        self.server.code_seen = stamp
        self.server.code_note = ""
        failure = subprocess.CompletedProcess([], 1, "", "ImportError: broken candidate initializer")
        attempted_at = time.time()

        def failed_probe(*args, **kwargs):
            clock.return_value = attempted_at + 60
            return failure

        with (mock.patch.object(serve, "code_stamp", return_value=stamp),
              mock.patch.object(serve_guard.time, "time", return_value=attempted_at) as clock,
              mock.patch.object(util, "sh", side_effect=failed_probe),
              mock.patch.object(serve_guard, "at_tip", return_value=True),
              mock.patch.object(self.server, "busy_with", return_value=""),
              mock.patch.object(self.server, "restart_for_new_code") as restart):
            self.server.load_new_code()
        restart.assert_not_called()
        self.assertIn("broken candidate initializer", self.server.code_note)
        self.assertEqual((self.receipt()["starts"], self.receipt()["started_at"]), (1, attempted_at))
        self.assertFalse(serve_guard.hold_path(self.state, self.tip).exists())

    def test_launchd_rolls_back_after_three_failed_starts_and_holds_the_tip(self):
        token = "ghp_abcdefghijklmnopqrstuvwxyzABCDEFGHIJ"
        password = "synthetic-password-that-must-stay-local"
        self.prepare_checkout({"arete/__init__.py": f"raise ImportError('cannot import module token={token} "
                                                  f"password={password}')\n"})
        untracked = self.checkout / "arete" / "local.py"
        untracked.write_text("local = True\n")
        install.write_serve_guard()
        self.write_receipt(starts=2)
        observed = self.receipt()
        self.assertEqual((observed["previous"], observed["tip"], observed["starts"]),
                         (self.previous, self.tip, 2))

        self.write_receipt(healthy=True, starts=3, created_at=0)
        serve_guard.startup(self.state, self.checkout, paths.LOG_DIR)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.tip)
        self.assertEqual(self.receipt()["starts"], 3)
        self.assertFalse(serve_guard.hold_path(self.state, self.tip).exists())
        serve_guard.write(self.state / serve_guard.RECEIPT, observed)

        log = Path(install.serve_plist()["StandardErrorPath"])
        log.parent.mkdir(parents=True, exist_ok=True)
        failed = self.start()
        self.assertNotEqual(failed.returncode, 0, failed.stdout)
        self.assertIn("ImportError: cannot import module", failed.stderr)
        log.write_text(failed.stderr)
        self.assertEqual(self.receipt()["starts"], 3)
        restored = self.start()
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertIn(f"deploy: rolled back to {self.previous} because 3 unhealthy starts", restored.stdout)
        self.assertIn("last good started", restored.stdout)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
        self.assertEqual(untracked.read_text(), "local = True\n")
        self.assertEqual(self.receipt()["starts"], 3)
        self.assertEqual(self.receipt()["rollback"], "code_only")
        self.assertIsNone(serve_guard.pending(self.state, self.checkout))
        self.assertEqual(serve.deploy_refusal(self.checkout, "main", self.tip), "held after startup rollback")

        held = serve_guard.read(serve_guard.hold_path(self.state, self.tip))
        self.assertIn(token, held["log_tail"])
        with (mock.patch.object(serve.codebase, "checkout_head", return_value=self.previous[:12]),
              mock.patch.object(gh, "gh", return_value=f"https://github.com/{self.github}/issues/52") as github):
            serve.report_rollbacks(self.checkout, self.server.say)
            serve.report_rollbacks(self.checkout, self.server.say)
        self.assertEqual(serve_guard.read(serve_guard.hold_path(self.state, self.tip))["issue"], 52)
        github.assert_called_once()
        self.assertEqual(github.call_args.args[0][:4], ["issue", "create", "--repo", self.github])
        self.assertEqual(github.call_args.args[0][8:], ["--label", "agent"])
        body = github.call_args.kwargs["input"]
        self.assertIn("Redacted serve.log tail", body)
        self.assertIn("ImportError: cannot import module", body)
        for private in (token, password, str(self.checkout)):
            self.assertNotIn(private, body)

    def test_terminal_wrapper_checks_receipt_before_loading_cli_commands(self):
        source = Path(serve_guard.__file__).parent
        self.prepare_checkout({f"arete/{name}": (source / name).read_text()
                               for name in ("cli.py", "local_paths.py", "serve_guard.py")})
        wrapper = paths.HOME / "arete-cli"
        wrapper.write_text(f"import sys\nsys.path.insert(0, {str(self.checkout)!r})\n"
                           "from arete.cli import main\nraise SystemExit(main())\n")
        self.write_receipt(starts=3, started_at=time.time())
        restored = subprocess.run([sys.executable, "-I", "-S", str(wrapper), "serve"],
                                  cwd=self.checkout, env=install.serve_plist()["EnvironmentVariables"],
                                  capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertIn("last good started", restored.stdout)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
        with (mock.patch.object(serve.codebase, "checkout_head", return_value=self.previous[:12]),
              mock.patch.object(gh, "issue_create", return_value=52) as ticket):
            serve.report_rollbacks(self.checkout, self.server.say)
        self.assertIn(serve_guard.MISSING_TAIL, ticket.call_args.args[2])

    def test_unstarted_deploy_waits_for_chat_before_opening_health_window(self):
        self.prepare_state()
        self.write_receipt(created_at=time.time() - 6 * 60)
        self.server.code = frozenset({("HEAD", self.previous[:12])})
        stamp = frozenset({("HEAD", self.tip[:12])})
        self.server.code_seen = stamp
        self.server.code_note = ""
        self.server.migration_stamp = None
        self.server.polls, self.server.jobs = {}, {}
        self.server.oncall = self.server.sweep = None
        self.server.lock = self.enterContext(tempfile.TemporaryFile())
        with (mock.patch.object(serve, "code_stamp", return_value=stamp),
              mock.patch.object(util, "sh", return_value=subprocess.CompletedProcess([], 0, "", "")) as run,
              mock.patch.object(serve.chat, "any_busy", return_value=True) as busy,
              mock.patch.object(serve.capture, "checking", return_value=False),
              mock.patch.object(serve, "reap_children"),
              mock.patch.object(serve.os, "environ", serve.os.environ.copy()),
              mock.patch.object(serve.os, "execv", side_effect=OSError("restart candidate")) as restart):
            self.server.load_new_code()
            run.assert_not_called()
            restart.assert_not_called()
            self.server.say.assert_called_once_with("new code waits to load: a chat message is still running")
            self.assertEqual(self.receipt()["starts"], 0)
            busy.return_value = False
            with self.assertRaisesRegex(OSError, "restart candidate"):
                self.server.load_new_code()
            restart.assert_called_once()

        with mock.patch.object(serve_guard, "at_tip", return_value=True):
            self.assertFalse(serve_guard.count_start(self.state, self.checkout, paths.LOG_DIR))
        receipt = serve_guard.pending(self.state, self.checkout)
        self.assertEqual(receipt.starts, 1)
        self.assertGreater(receipt.started_at, receipt.created_at + serve_guard.AGE_LIMIT)
        self.assertFalse(receipt.expired())
        self.assertFalse(serve_guard.hold_path(self.state, self.tip).exists())
        with (mock.patch.object(serve_guard.time, "time", return_value=receipt.started_at + serve_guard.AGE_LIMIT),
              mock.patch.object(serve_guard, "at_tip", return_value=True),
              mock.patch.object(serve_guard, "rollback", return_value=True) as rollback):
            self.assertTrue(serve_guard.count_start(self.state, self.checkout, paths.LOG_DIR))
        rollback.assert_called_once_with(self.state, self.checkout, paths.LOG_DIR, receipt, serve_guard.AGE_FAILURE)

    def test_new_green_commit_deploys_after_config_rejection(self):
        self.prepare_state()
        self.write_receipt()
        self.server.checkout_update = threading.Lock()
        self.server.code = frozenset({("HEAD", self.previous[:12])})
        stamp = frozenset({("HEAD", self.tip[:12])})
        self.server.code_seen = stamp
        self.server.code_note = ""
        self.server.started_head = self.previous[:12]
        good = subprocess.CompletedProcess([], 0, "", "")
        bad_config = subprocess.CompletedProcess([], 1, "", "invalid candidate config")
        with (mock.patch.object(serve, "code_stamp", return_value=stamp),
              mock.patch.object(util, "sh", side_effect=[good, bad_config]),
              mock.patch.object(self.server, "busy_with", return_value=""),
              mock.patch.object(serve_guard, "at_tip", return_value=True),
              mock.patch.object(config, "load_or_problem", return_value=(config.Config(), ""))):
            self.server.load_new_code()
        self.assertIn("invalid candidate config", self.server.code_problem)
        self.server.acknowledge_deploy(True)
        self.assertEqual(self.receipt()["starts"], 1)
        self.assertFalse(self.receipt()["healthy"])

        newer = "3" * 40
        repo = config.Repo("arete", self.checkout, github=self.github)
        cfg = config.Config(arete_repo=repo.name, repos=[repo])
        self.checkout.mkdir()

        def git(args, *_args, **_kwargs):
            return {("rev-parse", "--show-toplevel"): str(self.checkout),
                    ("rev-parse", "--verify", self.ref): newer,
                    ("rev-parse", "--verify", "HEAD"): self.tip,
                    ("branch", "--show-current"): "main",
                    ("--no-replace-objects", "merge-base", self.tip, newer): self.tip,
                    ("--no-replace-objects", "show", "-s", "--format=%s", newer): "new candidate"}.get(tuple(args), "")

        with (mock.patch.object(util, "git", side_effect=git),
              mock.patch.object(serve, "pilot_deploy_refusal", return_value=""),
              mock.patch.object(util, "deploy_recovery", return_value=SimpleNamespace(head=self.tip)),
              mock.patch.object(util, "deploy_fast_forward") as fast_forward,
              mock.patch.object(gh, "default_branch", return_value="main"),
              mock.patch.object(gh, "deployment_ci_refusal", return_value="") as ci_gate):
            self.server.deploy_if_ready(cfg)
        self.assertEqual(ci_gate.call_args.args[1], newer)
        fast_forward.assert_called_once_with(self.checkout, newer)
        self.assertEqual((self.receipt()["previous"], self.receipt()["tip"], self.receipt()["starts"]),
                         (self.previous, newer, 0))

    def test_deploy_requires_a_full_tick_and_dashboard_readiness(self):
        self.prepare_state()
        self.server.with_dashboard = False
        cfg = config.Config()
        with mock.patch.object(self.server, "deploy") as deploy:
            self.server.deploy_if_ready(cfg)
        deploy.assert_called_once_with(cfg)
        self.write_receipt(starts=1)
        stamp = frozenset({("HEAD", self.tip[:12])})
        with (mock.patch.object(serve, "code_stamp", return_value=stamp),
              mock.patch.object(serve.codebase, "RELEASE", self.previous)):
            self.server = serve.Server()
        self.addCleanup(self.server.pool.shutdown)
        self.assertEqual(self.server.code, stamp)
        self.write_receipt()
        self.server.with_dashboard = True

        self.server.contracts_waiting = False
        self.server.code_problem = ""
        self.server.every_loop = self.server.live = []
        self.server.failing, self.server.logged = {}, {}
        actions = ("reap", "release_claims", "forget_unpolled_errors", "watch_oncall", "zte_when_due",
                   "unblock_when_due", "dispatch", "approvals", "rotate_when_due", "prune_when_due", "sweep_when_due",
                   "sweep_workspaces_when_due", "expire_asks", "release_closed_when_due", "remind")
        with (mock.patch.multiple(self.server, load=mock.Mock(return_value=True),
                                  **dict.fromkeys(actions, mock.DEFAULT)) as stages,
              mock.patch.object(db, "ensure_schema"),
              mock.patch.object(serve.loop_store, "loop_states", return_value={}),
              mock.patch.object(serve.codebase, "RELEASE", ""),
              mock.patch.object(serve_guard, "at_tip", return_value=True),
              mock.patch.object(serve, "dashboard_answers", side_effect=[False, True]) as probe):
            self.server.acknowledge_deploy(self.server.tick())
            probe.assert_not_called()
            self.write_receipt(starts=1)
            stages["dispatch"].side_effect = RuntimeError("queue failure")
            self.server.acknowledge_deploy(self.server.tick())
            self.assertIn("stage:dispatch", self.server.failing)
            self.assertFalse(self.receipt()["healthy"])
            probe.assert_not_called()
            stages["dispatch"].side_effect = None
            self.server.acknowledge_deploy(self.server.tick())
            self.assertFalse(self.receipt()["healthy"])
            healthy_at_deploy = mock.Mock()
            with mock.patch.multiple(self.server, load_new_code=mock.DEFAULT, reap_inherited=mock.DEFAULT,
                                     watch_alerts=mock.DEFAULT, beat=mock.DEFAULT,
                                     deploy_when_due=lambda: healthy_at_deploy(self.receipt()["healthy"])):
                self.server.run_pass()
            healthy_at_deploy.assert_called_once_with(True)
        self.assertTrue(self.receipt()["healthy"])

    def test_pending_deploy_delivers_tick_alert_at_normal_threshold(self):
        self.prepare_state()
        self.write_receipt(starts=1, created_at=time.time() - serve_guard.AGE_LIMIT)
        self.server = serve.Server()
        self.addCleanup(self.server.pool.shutdown)
        self.server.cfg = config.Config()
        self.server.say = mock.Mock()
        dispatch = mock.Mock(return_value=True, side_effect=RuntimeError("queue failure"))
        self.server.tick = lambda: self.server.guard("stage:dispatch", dispatch) is True
        with (mock.patch.object(serve_guard, "at_tip", return_value=True),
              mock.patch.multiple(self.server, load_new_code=mock.DEFAULT, deploy_when_due=mock.DEFAULT,
                                  reap_inherited=mock.DEFAULT, beat=mock.DEFAULT,
                                  busy_with=mock.Mock(return_value="a chat message is still running")),
              mock.patch.multiple(serve.incident_store, alert_get=mock.DEFAULT, alert_set=mock.DEFAULT,
                                  alert_clear=mock.DEFAULT) as incidents,
              mock.patch.object(serve.alerts, "notify") as notify):
            incidents["alert_get"].return_value = None
            for _ in range(serve.ALERT_TICKS - 1):
                self.server.run_pass()
            self.assertIsNone(self.server.alert_last)
            self.server.run_pass()
            self.server.alert_last.result(timeout=1)
            incidents["alert_set"].assert_called_once_with(serve.ALERT_KEY, None)
            self.assertIn("stage:dispatch: RuntimeError: queue failure", notify.call_args.args[1])
            self.server.run_pass()
            self.server.alert_last.result(timeout=1)
            notify.assert_called_once()
            self.assertFalse(self.receipt()["healthy"])
            incidents["alert_get"].return_value = {"issue": None}
            dispatch.side_effect = None
            self.server.run_pass()
            self.server.alert_last.result(timeout=1)
            incidents["alert_clear"].assert_called_once_with(serve.ALERT_KEY)

    def test_desktop_notify_is_disabled_only_by_zero(self):
        with (mock.patch.object(serve.alerts.sys, "platform", "darwin"),
              mock.patch.object(util, "sh") as shell,
              mock.patch.dict(os.environ)):
            os.environ.pop("ARETE_DESKTOP_NOTIFY", None)
            serve.alerts.notify("title", "message")
            shell.assert_called_once_with(
                ["osascript", *serve.alerts.NOTIFY_SCRIPT, "--", "message", "title"],
                timeout=10, keeps=("launch",))
            shell.reset_mock()
            os.environ["ARETE_DESKTOP_NOTIFY"] = "0"
            serve.alerts.notify("title", "message")
            shell.assert_not_called()
            os.environ["ARETE_DESKTOP_NOTIFY"] = "1"
            serve.alerts.notify("title", "message")
            shell.assert_called_once()

    def test_stack_env_disables_desktop_notifications(self):
        for env in ({}, {"ARETE_DESKTOP_NOTIFY": "1"}):
            with self.subTest(env=env):
                self.assertEqual(stack_env(env)["ARETE_DESKTOP_NOTIFY"], "0")

    def test_structured_spent_question_does_not_notify(self):
        from tests.test_process_limits import OwnerAnswerBudgetFixture

        fixture = OwnerAnswerBudgetFixture()
        self.addCleanup(fixture.doClassCleanups)
        fixture.setUpClass()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        with (mock.patch.object(serve.alerts.sys, "platform", "darwin"),
              mock.patch.object(util, "sh") as shell,
              mock.patch.dict(os.environ), redirect_stdout(StringIO())):
            os.environ.pop("ARETE_DESKTOP_NOTIFY", None)
            fixture.spent_question(structured=True)
        for call in shell.call_args_list:
            self.assertNotIn(call.args[0][0], {"osascript", "notify-send"})

    def test_rollback_leaves_contract_and_expansion_in_the_database(self):
        self.prepare_checkout({})
        self.write_receipt(starts=3)
        with redirect_stdout(StringIO()):
            with mock.patch.object(db.migrations, "load", return_value=db._CHAIN[:9]):
                self.assertFalse(db.migrate())
            with mock.patch.object(db.migrations, "load", return_value=db._CHAIN[:11]):
                self.assertFalse(db.migrate())
            with closing(db.connect_db(paths.DB_FILE)) as conn:
                applied = conn.execute("SELECT phase FROM schema_migrations WHERE n >= 10 ORDER BY n").fetchall()
                self.assertEqual(applied, [("contract",), ("expand",)])
            contents = paths.DB_FILE.read_bytes()
            self.assertTrue(serve_guard.count_start(self.state, self.checkout, paths.LOG_DIR))
        self.assertEqual(paths.DB_FILE.read_bytes(), contents)
        self.assertEqual(self.receipt()["rollback"], "code_only")
        self.assertEqual(list((self.state / serve_guard.HOLDS).iterdir()),
                         [serve_guard.hold_path(self.state, self.tip)])
        with (mock.patch.object(db.migrations, "load", return_value=db._CHAIN[:9]),
              self.assertRaisesRegex(db.migrations.Refused, r"m0010_foundation_remote_turns_contract\.py")):
            db.migrate(contracts=False)

    def test_older_chain_migrates_and_writes_after_expand(self):
        self.prepare_state()
        older, newer = db._CHAIN[:4], db._CHAIN[:5]
        with mock.patch.object(db.migrations, "load", return_value=newer), redirect_stdout(StringIO()):
            self.assertFalse(db.migrate())
        contents = paths.DB_FILE.read_bytes()
        needed = max(m.n for m in older if m.phase != "contract")

        with (mock.patch.object(db.migrations, "load", return_value=older),
              mock.patch.multiple(db, LATEST=older[-1].n, NEEDED=needed, _CHECKED=set())):
            self.assertFalse(db.migrate(contracts=False))
            self.assertEqual(paths.DB_FILE.read_bytes(), contents)
            with closing(db.checked_connection(timeout=0)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], newer[-1].n)
                with conn:
                    conn.execute("INSERT INTO schema_meta VALUES ('rollback_fixture', 'written by older code')")
            with closing(db.checked_connection(timeout=0)) as conn:
                self.assertEqual(conn.execute("SELECT value FROM schema_meta WHERE key = 'rollback_fixture'").fetchone(),
                                 ("written by older code",))

        for column in ("name", "sha256"):
            with self.subTest(column=column), closing(db.connect_db(paths.DB_FILE)) as conn:
                conn.execute(f"UPDATE schema_migrations SET {column} = 'changed' WHERE n = 1")
                with self.assertRaisesRegex(db.migrations.Refused, r"m0001_foundation_ledger\.py.*sha256 differs"):
                    db.migrations.validate(conn, older, newer[-1].n)

    def test_older_chain_refuses_newer_backfill_by_name(self):
        self.prepare_state()
        with mock.patch.object(db.migrations, "load", return_value=db._CHAIN[:6]), redirect_stdout(StringIO()):
            self.assertFalse(db.migrate())
        for end in (4, 5):
            with (self.subTest(end=end), mock.patch.object(db.migrations, "load", return_value=db._CHAIN[:end]),
                  self.assertRaisesRegex(db.migrations.Refused, r"m0006_runs_budget_backfill\.py")):
                db.migrate(contracts=False)

    def test_dashboard_readiness_preserves_normal_access_checks(self):
        self.prepare_state()
        address = "127.0.0.1"
        node = tailnet.Node((address,), frozenset({address}), address)
        logins = tailnet.Logins(SimpleNamespace(whois=lambda _: "visitor@example.test"))
        server = SimpleNamespace(node=node, logins=logins, inside_serve=True)

        def connect(conn):
            browser, app = socketpair()
            browser.settimeout(conn.timeout)

            def handle():
                with app:
                    dashboard.Handler(app, (address, 0), server)

            worker = threading.Thread(target=handle, daemon=True)
            worker.start()
            conn.sock = browser
            self.addCleanup(worker.join, 1)

        def get(path, headers):
            with closing(http.client.HTTPConnection(address, 1234, timeout=1)) as conn:
                conn.request("GET", path, headers=headers)
                with conn.getresponse() as response:
                    response.read()
                    return response.status

        tailnet.record_server(node, 1234, tailnet.Front("http", []))
        with (mock.patch.object(http.client.HTTPConnection, "connect", connect),
              mock.patch.object(principals, "for_login", return_value=None) as for_login,
              mock.patch.object(dashboard.api, "meta", return_value={"schema": {"version": db.LATEST}}) as meta):
            self.assertTrue(serve.dashboard_answers())
            for_login.assert_not_called()
            self.assertEqual(get(dashboard.READY_PATH, {}), 403)
            self.assertEqual(get("/api/meta", {dashboard.READY_HEADER: dashboard.READY_TOKEN}), 403)
            meta.assert_called_once()
            meta.return_value = {"schema": {"version": db.NEEDED - 1}}
            self.assertFalse(serve.dashboard_answers())

    def test_guard_imports_only_standard_library(self):
        tree = ast.parse(Path(serve_guard.__file__).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                self.assertTrue(all(alias.name.split(".")[0] in sys.stdlib_module_names for alias in node.names))
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(node.level, 0)
                self.assertIn(node.module.split(".")[0], sys.stdlib_module_names)


class ServeDeploymentMergeTests(ServeDeploymentFixture):
    @unittest.skipUnless(sandbox.can_confine(False), "requires macOS sandbox-exec")
    @unittest.skipIf(sandbox.can_confine(False) and sandbox.sandboxed(),
                     "sandbox-exec cannot install a profile inside the test runner's sandbox")
    def test_deploy_fast_forwards_engine_file_in_real_sandbox(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        tip = self.publish("engine update")
        self.git(self.checkout, "fetch", "-q", "origin", "main")
        with self.assertRaisesRegex(RuntimeError, "Operation not permitted"):
            util.git(["merge", "--ff-only", tip], self.checkout, retry=False)
        self.assertEqual(self.git(self.checkout, "rev-parse", "HEAD"), self.start)
        self.assertEqual(self.deploy(), tip)
        self.assertEqual((self.checkout / "arete" / "fixture.py").read_text(), "version = 2\n")
        self.assertIn(f"fast forwarded to {tip} (engine update)", self.server.say.call_args.args[0])

    def test_approved_deploy_skips_hooks_and_logs_once(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        tip = self.publish("engine update")
        hooks = self.state.parent / "hooks"
        hooks.mkdir()
        hook = hooks / "post-merge"
        hook.write_text("#!/bin/sh\necho called > hook-ran\n")
        hook.chmod(0o755)
        self.git(self.checkout, "config", "core.hooksPath", str(hooks))

        self.assertEqual(self.deploy(), tip)
        self.assertEqual(self.deploy(), tip)
        self.assertFalse((self.checkout / "hook-ran").exists())
        self.assertEqual(self.git(self.checkout, "status", "--porcelain"), "")
        checkout = paths.short_path(self.checkout)
        self.assertEqual([call.args[0] for call in self.server.say.call_args_list], [
            f"deploy: {checkout} Git hooks disabled for fast forward to {tip}",
            f"deploy: {checkout} fast forwarded to {tip} (engine update)",
        ])

    def test_approved_deploy_skips_default_hooks_without_logging(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        tip = self.publish("engine update")
        hooks = self.checkout / ".git" / "hooks"
        hooks.mkdir(exist_ok=True)
        hook = hooks / "post-merge"
        hook.write_text("#!/bin/sh\necho called > hook-ran\n")
        hook.chmod(0o755)

        with mock.patch.dict("os.environ", {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}):
            self.assertEqual(self.deploy(), tip)

        self.assertFalse((self.checkout / "hook-ran").exists())
        self.server.say.assert_called_once_with(
            f"deploy: {paths.short_path(self.checkout)} fast forwarded to {tip} (engine update)")

    def test_failed_fast_forward_restores_tracked_paths_and_retries(self):
        package = self.writer / "arete"
        (package / "fixture.py").write_text("version = 2\n")
        (package / "new.py").write_text("added = True\n")
        (package / "link").symlink_to("new.py")
        (package / "filtered.txt").write_bytes(b"line one\nline two\n")
        (self.writer / ".gitattributes").write_text("arete/filtered.txt text eol=crlf\n")
        tip = self.publish("engine update")
        untracked = self.checkout / "untracked.txt"
        untracked.write_text("owner's file\n")
        lock = self.checkout / ".git" / "refs" / "heads" / "main.lock"
        lock.touch()
        restore_paths = util.restore_deploy_paths

        def restore(src, base, recovery):
            self.assertEqual((src / "arete" / "fixture.py").read_text(), "version = 2\n")
            self.assertTrue((src / "arete" / "new.py").is_file())
            self.assertTrue((src / "arete" / "link").is_symlink())
            self.assertEqual((src / "arete" / "filtered.txt").read_bytes(), b"line one\r\nline two\r\n")
            return restore_paths(src, base, recovery)

        try:
            with mock.patch.object(util, "restore_deploy_paths", side_effect=restore) as restored:
                self.assertEqual(self.deploy(), self.start)
                restored.assert_called_once()
                self.assertIsNone(serve_guard.pending(paths.STATE_DIR, self.checkout))
        finally:
            lock.unlink()
        self.assertEqual(self.git(self.checkout, "status", "--porcelain"), "?? untracked.txt")
        self.assertEqual((self.checkout / "arete" / "fixture.py").read_text(), "version = 1\n")
        self.assertEqual(untracked.read_text(), "owner's file\n")
        self.assertEqual(self.deploy(), tip)
        messages = [call.args[0] for call in self.server.say.call_args_list]
        restores = [message for message in messages if " recovery for " in message]
        self.assertEqual(len(restores), 1, messages)
        self.assertIn(f"recovery for {tip}", restores[0])
        self.assertIn("main.lock", restores[0])
        self.assertIn("remaining paths: ?? untracked.txt", restores[0])


class ServeDeploymentRecoveryTests(ServeDeploymentFixture):
    def test_interrupted_merge_removes_only_tip_additions_absent_before_the_merge(self):
        additions = ("fresh [1].py", "filtered.txt", "pre-existing.py", "pre-existing-dir.py", "pre-existing-link")
        content = "added = True\n"
        for name in additions:
            (self.writer / "arete" / name).write_text(content)
        (self.writer / "arete" / "fresh-link").symlink_to("missing-target")
        tip = self.publish("tip additions")
        package = self.checkout / "arete"
        (package / "pre-existing.py").write_text(content)
        (package / "pre-existing-link").symlink_to("owner-target")
        occupied = package / "pre-existing-dir.py"
        occupied.mkdir()
        (occupied / "keep").write_text("existing directory content")
        unrelated = package / "unrelated.py"
        unrelated.write_text(content)

        def interrupt(src, checked_tip):
            self.assertEqual((src, checked_tip), (self.checkout, tip))
            (package / additions[0]).write_text(content)
            (package / additions[1]).write_bytes(b"added = True\r\n")
            (package / "fresh-link").symlink_to("missing-target")
            self.assertEqual(self.git(src, "diff", "--cached", "--name-only"), "")
            raise RuntimeError("interrupted before writing the index")

        with mock.patch.object(util, "deploy_fast_forward", side_effect=interrupt):
            self.assertEqual(self.deploy(), self.start)

        self.assertFalse((package / additions[0]).exists())
        self.assertFalse((package / additions[1]).exists())
        self.assertFalse((package / "fresh-link").is_symlink())
        self.assertEqual((package / "pre-existing.py").read_text(), content)
        self.assertEqual((package / "pre-existing-link").readlink(), Path("owner-target"))
        self.assertEqual((occupied / "keep").read_text(), "existing directory content")
        self.assertEqual(unrelated.read_text(), content)
        messages = [call.args[0] for call in self.server.say.call_args_list]
        restores = [message for message in messages if " recovery for " in message]
        self.assertEqual(len(restores), 1, messages)
        self.assertIn(tip, restores[0])
        self.assertIn("interrupted before writing the index", restores[0])
        self.assertIn("?? arete/pre-existing-dir.py/keep", restores[0])
        self.assertIn("?? arete/pre-existing-link", restores[0])

    def test_partial_merge_restores_missing_and_truncated_paths_and_leaves_unrelated_paths(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        (self.writer / "arete" / "shared.py").write_text("shared = 2\n")
        tip = self.publish("engine update")

        def interrupt(src, checked_tip):
            self.assertEqual(checked_tip, tip)
            package = src / "arete"
            (package / "fixture.py").unlink()
            (package / "shared.py").write_bytes(b"sha")
            (package / "other.py").write_text("other = 'staged by owner'\n")
            self.git(src, "add", "arete/other.py")
            (package / "other.py").write_text("other = 'also edited by owner'\n")
            raise RuntimeError("write interrupted")

        with mock.patch.object(util, "deploy_fast_forward", side_effect=interrupt):
            self.assertEqual(self.deploy(), self.start)

        package = self.checkout / "arete"
        self.assertEqual((package / "fixture.py").read_text(), "version = 1\n")
        self.assertEqual((package / "shared.py").read_text(), "shared = 1\n")
        self.assertEqual((package / "other.py").read_text(), "other = 'also edited by owner'\n")
        self.assertEqual(self.git(self.checkout, "show", ":arete/other.py"), "other = 'staged by owner'")
        [recovery] = [call.args[0] for call in self.server.say.call_args_list if " recovery for " in call.args[0]]
        self.assertIn("remaining paths: MM arete/other.py", recovery)
        with mock.patch.object(util, "deploy_fast_forward") as merge:
            self.assertEqual(self.deploy(), self.start)
            merge.assert_not_called()
        self.assertIn(f"left alone for {tip} (dirty)", self.server.say.call_args.args[0])


class DeployProcessTimeoutTests(unittest.TestCase):
    def test_deploy_escalates_and_bounds_reaping_when_child_stays_running(self):
        process = mock.MagicMock(pid=123, stdin=None)
        shutdown = mock.Mock()
        expired = subprocess.TimeoutExpired(["git"], 30)
        process.communicate.side_effect = expired
        process.wait = shutdown.wait
        shutdown.wait.side_effect = subprocess.TimeoutExpired(["git"], 1)

        with (mock.patch.object(subprocess, "Popen", return_value=process),
              mock.patch.object(util.os, "killpg", shutdown.killpg),
              self.assertRaisesRegex(util.DeployStillRunning, "could not confirm Git stopped")):
            util.run_whole_tree(["git"], 30, None, graceful_timeout=True)

        self.assertEqual(shutdown.mock_calls, [
            mock.call.killpg(123, signal.SIGTERM),
            mock.call.wait(timeout=util.DEPLOY_TERMINATION_GRACE),
            mock.call.killpg(123, signal.SIGKILL),
            mock.call.wait(timeout=util.DEPLOY_TERMINATION_GRACE),
        ])
        process.__exit__.assert_not_called()
        process.stdout.close.assert_called_once_with()
        process.stderr.close.assert_called_once_with()


class ServeDeploymentTimeoutTests(ServeDeploymentFixture):
    def test_killed_merge_recovers_partial_writes_and_its_leftover_lock(self):
        self.check_killed_merge_lock(held=True)

    def test_killed_merge_leaves_an_unproven_lock_in_place(self):
        self.check_killed_merge_lock(held=False)

    def check_killed_merge_lock(self, *, held):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        (self.writer / "arete" / "fresh.py").write_text("added = True\n")
        tip = self.publish("interrupted checkout")
        script = self.state.parent / "interrupted-merge.py"
        ready = self.state.parent / "merge-started"
        script.write_text("""\
import os
import signal
import sys
from pathlib import Path

signal.signal(signal.SIGTERM, signal.SIG_IGN)
fd = os.open('.git/index.lock', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, b'partial index')
if sys.argv[1] == 'False':
    os.close(fd)
Path('arete/fixture.py').write_text('version = ')
Path('arete/fresh.py').write_text('added = True\\n')
Path(sys.argv[2]).touch()
signal.pause()
""")
        package = self.checkout / "arete"
        lock = self.checkout / ".git" / "index.lock"
        protected_command = sandbox.protected_command
        communicate = subprocess.Popen.communicate
        merges = []

        def substitute_merge(cmd, *args, **kwargs):
            if "--ff-only" in cmd:
                cmd = [sys.executable, str(script), str(held), str(ready)]
            return protected_command(cmd, *args, **kwargs)

        def expire_after_writes(proc, input=None, timeout=None):
            if str(script) in proc.args:
                merges.append(proc)
                deadline = time.monotonic() + 5
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(ready.exists())
                self.assertEqual(lock.read_bytes(), b"partial index")
                self.assertEqual((package / "fixture.py").read_text(), "version = ")
                return communicate(proc, input=input, timeout=0)
            timeout = CHILD_HANG_TIMEOUT if timeout is None else timeout
            return communicate(proc, input=input, timeout=max(CHILD_HANG_TIMEOUT, timeout))

        with (mock.patch.object(util, "DEPLOY_TERMINATION_GRACE", 0.1),
              mock.patch.object(sandbox, "protected_command", substitute_merge),
              mock.patch.object(subprocess.Popen, "communicate", expire_after_writes)):
            self.assertEqual(self.deploy(), self.start)

        [merge] = merges
        self.assertEqual(merge.returncode, -signal.SIGKILL)
        [recovery] = [call.args[0] for call in self.server.say.call_args_list if " recovery for " in call.args[0]]
        self.assertIn(f"recovery for {tip}", recovery)
        self.assertIn("timed out", recovery)
        if held:
            self.assertFalse(lock.exists())
            self.assertEqual((package / "fixture.py").read_text(), "version = 1\n")
            self.assertFalse((package / "fresh.py").exists())
            self.assertEqual(self.git(self.checkout, "status", "--porcelain"), "")
            self.assertNotIn("remaining paths", recovery)
        else:
            self.assertEqual(lock.read_bytes(), b"partial index")
            self.assertEqual((package / "fixture.py").read_text(), "version = ")
            self.assertIn("Git index is locked", recovery)

    def test_unconfirmed_merge_shutdown_skips_recovery(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        tip = self.publish("engine update")
        error = util.DeployStillRunning("could not confirm Git stopped after deploy timeout")
        with (mock.patch.object(util, "deploy_fast_forward", side_effect=error),
              mock.patch.object(self.server, "restore_deploy") as restore):
            self.assertEqual(self.deploy(), self.start)

        restore.assert_not_called()
        self.assertEqual(serve_guard.pending(self.state, self.checkout).tip, tip)
        self.assertIn(f"left alone for {tip} ({error})", self.server.say.call_args.args[0])

    def test_timed_out_merge_releases_its_lock_and_retries(self):
        (self.writer / "arete" / "fixture.py").write_text("version = 2\n")
        (self.writer / "arete" / "fresh.py").write_text("added = True\n")
        (self.writer / ".gitattributes").write_text("z-delayed.txt filter=delay\n")
        (self.writer / "z-delayed.txt").write_text("tip content\n")
        tip = self.publish("delayed checkout")
        lock = self.checkout / ".git" / "index.lock"
        ready = self.state.parent / "filter-started"
        filter_code = "import pathlib, signal, sys; pathlib.Path(sys.argv[1]).touch(); signal.pause()"
        self.git(self.checkout, "config", "filter.delay.smudge", shlex.join([sys.executable, "-c", filter_code,
                                                                             str(ready)]))
        self.git(self.checkout, "config", "filter.delay.required", "true")
        self.git(self.checkout, "config", "checkout.workers", "1")
        communicate = subprocess.Popen.communicate
        wait = subprocess.Popen.wait
        interrupted = False
        cleanup_waits = []

        def expire_while_git_holds_lock(proc, input=None, timeout=None):
            nonlocal interrupted
            if "--ff-only" in proc.args:
                deadline = time.monotonic() + 5
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(ready.exists())
                self.assertTrue(lock.exists())
                self.assertTrue((self.checkout / "arete" / "fresh.py").is_file())
                interrupted = True
                return communicate(proc, input=input, timeout=0)
            timeout = CHILD_HANG_TIMEOUT if timeout is None else timeout
            return communicate(proc, input=input, timeout=max(CHILD_HANG_TIMEOUT, timeout))

        def observe_cleanup(proc, timeout=None):
            if interrupted and "--ff-only" in proc.args:
                cleanup_waits.append(timeout)
            return wait(proc, timeout=timeout)

        with (mock.patch.object(subprocess.Popen, "communicate", expire_while_git_holds_lock),
              mock.patch.object(subprocess.Popen, "wait", observe_cleanup)):
            self.assertEqual(self.deploy(), self.start)
        self.assertEqual(cleanup_waits, [util.DEPLOY_TERMINATION_GRACE] * 2)
        self.assertFalse(lock.exists())
        self.assertEqual(self.git(self.checkout, "status", "--porcelain"), "")
        [recovery] = [call.args[0] for call in self.server.say.call_args_list if " recovery for " in call.args[0]]
        self.assertIn("timed out", recovery)

        lock.write_text("another Git process")
        self.assertEqual(self.deploy(), self.start)
        self.assertEqual(lock.read_text(), "another Git process")
        self.assertIn("Git index is locked", self.server.say.call_args_list[-2].args[0])
        lock.unlink()
        self.git(self.checkout, "config", "filter.delay.smudge", "cat")
        self.assertEqual(self.deploy(), tip)


class StopDeployProcessPermissionTests(unittest.TestCase):
    def test_permission_error_after_exit_on_term_still_waits_twice(self):
        proc = mock.Mock(pid=4242)
        proc.wait.return_value = 0
        with mock.patch.object(util.os, "killpg", side_effect=[None, PermissionError]) as killpg:
            util._stop_deploy_process(proc, None)

        self.assertEqual(killpg.call_args_list, [
            mock.call(proc.pid, signal.SIGTERM),
            mock.call(proc.pid, signal.SIGKILL),
        ])
        self.assertEqual(proc.wait.call_args_list, [
            mock.call(timeout=util.DEPLOY_TERMINATION_GRACE),
        ] * 2)

    def test_permission_error_while_still_running_raises(self):
        proc = mock.Mock(pid=4242)
        proc.wait.side_effect = [subprocess.TimeoutExpired("git", 1)]
        with (mock.patch.object(util.os, "killpg", side_effect=[None, PermissionError]) as killpg,
              self.assertRaisesRegex(util.DeployStillRunning, "could not confirm Git stopped")):
            util._stop_deploy_process(proc, None)

        self.assertEqual(killpg.call_args_list, [
            mock.call(proc.pid, signal.SIGTERM),
            mock.call(proc.pid, signal.SIGKILL),
        ])
        proc.wait.assert_called_once_with(timeout=util.DEPLOY_TERMINATION_GRACE)


class CommandConfinementTests(unittest.TestCase):
    def test_guard_denies_reads_from_eval_skill_folder(self):
        root = paths.PACKAGE_DIR.parent / "fixture"
        state = root / "state"
        cwd = root / "eval-checkout"
        skill = state / "eval-skills" / "other-arm" / "skills" / "example" / "helper.md"
        payload = {"cwd": str(cwd), "tool_name": "Read", "tool_input": {"file_path": str(skill)}}
        output = StringIO()
        with (mock.patch.object(paths, "STATE_DIR", state),
              mock.patch.object(sys, "stdin", StringIO(json.dumps(payload))), redirect_stdout(output)):
            self.assertEqual(guard.main(), 0)
        self.assertEqual(json.loads(output.getvalue())["hookSpecificOutput"]["permissionDecision"], "deny")

    def test_only_deploy_merge_drops_the_engine_write_deny(self):
        src = paths.PACKAGE_DIR.parent
        tip = "a" * 40
        recovery = util.DeployRecovery("b" * 40, (b"arete/util.py",), (b"arete/added.py",), (b"arete/added.py",))
        with (mock.patch.object(sandbox, "can_confine", return_value=True),
              mock.patch.object(sandbox, "sandboxed", return_value=False),
              mock.patch.object(util, "_deploy_index_lock", return_value=src / "index.lock"),
              mock.patch.object(util, "_deploy_path_mode", return_value=stat.S_IFREG),
              mock.patch.object(util, "run_whole_tree", return_value=subprocess.CompletedProcess([], 0, "", ""))
              as run):
            util.sh(["true"], cwd=src)
            util.git(["status"], src)
            util.deploy_fast_forward(src, tip)
            util._restore_deploy_tracked(src, recovery)
            util._remove_deploy_additions(src, recovery)
            worker = sandbox.write_confinement(src, [])

        shell, git, deploy, restore, remove = (call.args[0] for call in run.call_args_list)
        engine = f"ENGINE={sandbox.real_path(paths.PACKAGE_DIR)}"
        deny_engine = '(deny file-write* (subpath (param "ENGINE")))'
        for command in (shell, git, worker):
            self.assertEqual(command[0], "/usr/bin/sandbox-exec")
            self.assertIn(engine, command)
            self.assertIn(f"RUNTIME={sandbox.real_path(sys.prefix)}", command)
            profile = command[command.index("-p") + 1]
            self.assertIn(deny_engine, profile)
            self.assertIn('(deny file-write* (subpath (param "RUNTIME")))', profile)
        profile_index = git.index("-p") + 1
        engine_index = git.index(engine)
        self.assertEqual(deploy[:deploy.index("-p") + 2], [
            *git[:engine_index - 1], *git[engine_index + 1:profile_index], git[profile_index].replace(deny_engine, ""),
        ])
        self.assertEqual(deploy[-6:], ["merge", "-q", "--ff-only", "--no-autostash", "--no-overwrite-ignore", tip])
        self.assertIn("core.hooksPath=/dev/null", deploy)
        recovery_profile = git[profile_index].replace(
            deny_engine, '(deny file-write* (require-all (subpath (param "ENGINE")) '
                         '(require-not (literal (param "RESTORE0")))))',
        )
        for command, filename in ((restore, "util.py"), (remove, "added.py")):
            self.assertIn(engine, command)
            exception = f"RESTORE0={sandbox.real_path(paths.PACKAGE_DIR) / filename}"
            self.assertEqual([arg for arg in command if arg.startswith("RESTORE")], [exception])
            self.assertEqual(command[command.index("-p") + 1], recovery_profile)


@unittest.skipUnless(sandbox.can_confine(False), "requires macOS sandbox-exec")
@unittest.skipIf(sandbox.can_confine(False) and sandbox.sandboxed(),
                 "sandbox-exec cannot install a profile inside the test runner's sandbox")
class CredentialConfinementTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.workspace = root / "work"
        local_client = self.workspace / "local/arete-client"
        self.live = local_client.with_name("arete") / "client" / "live.token"
        self.default = self.workspace / "default/arete/client/live.token"
        state = self.workspace / ".arete-sandbox/state"
        state.mkdir(parents=True)
        self.enterContext(mock.patch.multiple(paths, CLIENT_DIR=local_client, TOKEN_CLIENT_DIR=state / "client",
                                             DEFAULT_TOKEN_CLIENT_DIR=self.default.parent,
                                             WORKTREES_DIR=root, STATE_DIR=state, SERVER_FILE=state / "server.json"))

    def test_pi_shell_cannot_read_or_write_live_client_tokens(self):
        from arete import pi_shell

        for token in (self.live, self.default):
            token.parent.mkdir(parents=True)
            token.write_text("live fixture")
        (self.workspace / "control").write_text("control")
        until = time.monotonic() + 4
        shell = pi_shell.Shell(self.workspace, (), guard.Floor((), (), ()), ("Bash",), (), {}, (), False, until)
        with mock.patch.object(pi_shell, "runtime_roots", return_value=()):
            profile = shell.profile(threading.Event(), until)
        for token in (self.live, self.default):
            live = shlex.quote(str(token))
            for operation in (f"cat {live}", f"printf changed > {live}"):
                result = subprocess.run([*profile, "/bin/sh", "-c", f"cat control && ( {operation} )"],
                                        cwd=self.workspace, capture_output=True, text=True, timeout=3)
                self.assertEqual(result.stdout, "control", result.stderr)
                self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertEqual(token.read_text(), "live fixture")

    def test_verifier_service_can_replace_scratch_client_tokens(self):
        from arete import scratch

        attempt = SimpleNamespace(workspace=str(self.workspace))
        command = ("set -eu; umask 077; cd .arete-sandbox; mkdir -p state/client; "
                   "printf old > state/client/t.token; printf new > state/client/t.token.new; "
                   "mv state/client/t.token.new state/client/t.token; cat state/client/t.token")
        result = subprocess.run(scratch.service_command(attempt, command), cwd=self.workspace,
                                capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual((result.returncode, result.stdout), (0, "new"), result.stderr)


class CredentialAuthorityRootTests(unittest.TestCase):
    def test_live_client_directory_is_protected_and_verification_state_is_available(self):
        root = Path("/fixture")
        client_dir = root / "xdg/arete-client"
        live = client_dir.with_name("arete") / "client"
        scratch = root / ".arete-sandbox/state/client"
        with mock.patch.multiple(paths, CLIENT_DIR=client_dir, TOKEN_CLIENT_DIR=live):
            self.assertIn(live, sandbox.authority_roots())
            with mock.patch.object(paths, "TOKEN_CLIENT_DIR", scratch):
                roots = sandbox.authority_roots()
                self.assertIn(live, roots)
                self.assertFalse(any(scratch.is_relative_to(path) for path in roots))


class CodexReadOnlyTempTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.worktree = self.root / "worktree"
        self.added = self.root / "added"
        self.authority = self.root / "authority"
        self.parent_tmp = self.root / "parent-tmp"
        for folder in (self.worktree, self.added, self.authority, self.parent_tmp):
            folder.mkdir()
        self.report = self.root / "report.json"
        fake = self.root / "codex"
        script = self.root / "fake.py"
        script.write_text(f"""\
import json, os, sys
from pathlib import Path

env = {{name: os.environ.get(name) for name in ('TMPDIR', 'TMP', 'TEMP')}}
folder = Path(env['TMPDIR'])
contents = sorted(p.name for p in folder.iterdir()) if folder.is_dir() else None
if folder.name.startswith('arete-codex-tmp-'):
    (folder / 'created-by-fake').touch()
Path({str(self.report)!r}).write_text(json.dumps({{'argv': sys.argv[1:], 'env': env, 'contents': contents}}))
print(json.dumps({{'type': 'thread.started', 'thread_id': 'fixture'}}))
sys.exit(int(sys.stdin.read()))
""")
        fake.write_text(f'#!/bin/sh\nexec {shlex.join([sys.executable, str(script)])} "$@"\n')
        fake.chmod(0o700)
        self.enterContext(mock.patch.object(codex, "binary", return_value=str(fake)))
        self.enterContext(mock.patch.object(codex, "home", return_value=self.root / "codex-home"))
        self.enterContext(mock.patch.object(sandbox, "authority_roots", return_value=(self.authority,)))
        self.enterContext(mock.patch.object(tempfile, "gettempdir", return_value=str(self.parent_tmp)))
        self.enterContext(mock.patch.dict(os.environ, TMPDIR=str(self.parent_tmp)))

    def run_codex(self, status=0, tools=None):
        return codex.run(str(status), self.worktree, tools=tools or ["Read", "Glob", "Grep"],
                         add_dirs=[self.added], auth=accounts.Auth(), timeout=3)

    def settings(self, argv):
        return tomllib.loads("\n".join(value for flag, value in zip(argv, argv[1:], strict=False) if flag == "-c"))

    def grants(self, settings, profile):
        self.assertEqual(settings["default_permissions"], profile)
        return {path for path, mode in settings["permissions"][profile]["filesystem"].items() if mode == "write"}

    def test_read_only_call_gets_a_fresh_directory_and_cleans_it_up_after_either_exit(self):
        alias = self.root / "tmp-alias"
        alias.symlink_to(self.parent_tmp, target_is_directory=True)
        seen = set()
        for status in (0, 1):
            with (self.subTest(status=status),
                  mock.patch.object(tempfile, "gettempdir", return_value=str(alias))):
                result = self.run_codex(status)
                self.assertEqual(result.ok, status == 0, result.error)
                if status:
                    self.assertEqual(result.error, "exit 1")
                report = json.loads(self.report.read_text())
                folder = Path(report["env"]["TMPDIR"])
                self.assertEqual(folder.parent.resolve(), self.parent_tmp.resolve())
                self.assertTrue(folder.name.startswith("arete-codex-tmp-"))
                self.assertNotIn(folder, seen)
                seen.add(folder)
                self.assertEqual(report["contents"], [])
                self.assertEqual(report["env"], dict.fromkeys(("TMPDIR", "TMP", "TEMP"), str(folder)))
                settings = self.settings(report["argv"])
                self.assertEqual(self.grants(settings, "read_only"), {str(folder.absolute()), str(folder.resolve())})
                self.assertTrue({"TMPDIR", "TMP", "TEMP"} <= set(settings["shell_environment_policy"]["include_only"]))
                self.assertFalse(folder.exists())

    def test_writing_call_uses_the_parent_temp_directory(self):
        result = self.run_codex(tools=["Read", "Edit"])
        self.assertTrue(result.ok, result.error)
        report = json.loads(self.report.read_text())
        expected = {str(p) for root in (self.worktree, self.added) for p in (root.absolute(), root.resolve())}
        self.assertEqual(self.grants(self.settings(report["argv"]), "workspace_write"), expected)
        self.assertEqual(report["env"]["TMPDIR"], str(self.parent_tmp))
        self.assertEqual(report["contents"], [])

    def assert_temp_dir_rejected(self, parent):
        with (mock.patch.object(tempfile, "gettempdir", return_value=str(parent)),
              mock.patch.object(tempfile, "mkdtemp", wraps=tempfile.mkdtemp) as mkdtemp,
              mock.patch.dict(os.environ, TMPDIR=str(parent))):
            base = codex.command(self.worktree, tools=["Read", "Glob", "Grep"], add_dirs=[self.added])
            env = codex.agent_env()
            result = self.run_codex()
        self.assertTrue(result.ok, result.error)
        mkdtemp.assert_called_once_with(prefix="arete-codex-tmp-")
        report = json.loads(self.report.read_text())
        settings = self.settings(report["argv"])
        self.assertEqual(self.grants(settings, "read_only"), set())
        self.assertEqual(settings, self.settings(base))
        self.assertEqual(report["env"], {name: env.get(name) for name in ("TMPDIR", "TMP", "TEMP")})
        self.assertEqual(report["contents"], [])
        self.assertEqual(list(parent.iterdir()), [])

    def test_read_only_call_rejects_temp_directories_under_protected_roots(self):
        alias = self.root / "alias"
        alias.symlink_to(self.authority, target_is_directory=True)
        for root in (self.worktree, self.added, alias):
            with self.subTest(root=root):
                parent = root / "tmp"
                parent.mkdir()
                self.assert_temp_dir_rejected(parent)

    def test_read_only_call_checks_filesystem_identity_of_different_case_roots(self):
        for root in (self.worktree, self.added, self.authority):
            with self.subTest(root=root):
                alternate = root.with_name(root.name.upper())
                parent = alternate / "nested" / "tmp"
                parent.mkdir(parents=True)
                if alternate.samefile(root):
                    self.assert_temp_dir_rejected(parent)
                    continue
                with mock.patch.object(tempfile, "gettempdir", return_value=str(parent)):
                    result = self.run_codex()
                self.assertTrue(result.ok, result.error)
                report = json.loads(self.report.read_text())
                folder = Path(report["env"]["TMPDIR"])
                self.assertEqual(folder.parent, parent)
                self.assertEqual(self.grants(self.settings(report["argv"]), "read_only"), set(codex.both(folder)))
                self.assertFalse(folder.exists())

                stat_path = Path.stat
                alias_paths = {alternate, alternate.resolve()}

                def alias_stat(path, **kwargs):
                    return stat_path(root if path in alias_paths else path, **kwargs)

                with mock.patch.object(Path, "stat", alias_stat):
                    self.assert_temp_dir_rejected(parent)

    def test_read_only_call_rejects_the_data_volume_spelling_of_the_worktree(self):
        worktree = self.worktree.resolve()
        alternate = Path("/System/Volumes/Data") / worktree.relative_to(worktree.anchor)
        if not alternate.is_dir() or not alternate.samefile(worktree):
            self.skipTest("worktree has no macOS Data-volume alias")
        parent = alternate / "nested" / "tmp"
        parent.mkdir(parents=True)
        self.assert_temp_dir_rejected(parent)

    def test_trusted_scratch_uses_the_parent_temp_directory(self):
        producer = codex.verification_scratch.PRODUCING
        token = producer.set(mock.sentinel.attempt)
        try:
            with mock.patch.object(codex, "launch", return_value=subprocess.CompletedProcess(
                    [], 0, '{"type":"thread.started","thread_id":"fixture"}', "")) as launch:
                result = self.run_codex()
        finally:
            producer.reset(token)
        self.assertTrue(result.ok, result.error)
        argv, _, _, env, *_ = launch.call_args.args
        self.assertEqual(self.grants(self.settings(argv), "read_only"), set())
        self.assertEqual(env["TMPDIR"], str(self.parent_tmp))
        self.assertEqual(list(self.parent_tmp.iterdir()), [])

    def test_cleans_up_after_timeout_and_launch_error(self):
        for error, message in ((subprocess.TimeoutExpired("codex", 3), "timed out"),
                               (FileNotFoundError("fixture"), "codex not found")):
            with self.subTest(error=error):
                def fail(argv, cwd, prompt, env, *args, **kwargs):
                    self.assertTrue(Path(env["TMPDIR"]).is_dir())
                    raise error

                with mock.patch.object(codex, "launch", side_effect=fail) as launch:
                    result = self.run_codex()
                self.assertFalse(result.ok)
                self.assertIn(message, result.error)
                folder = Path(launch.call_args.args[3]["TMPDIR"])
                self.assertEqual(folder.parent, self.parent_tmp)
                self.assertFalse(folder.exists())

    def test_cleanup_error_is_logged_without_changing_the_result(self):
        with (mock.patch.object(shutil, "rmtree", side_effect=PermissionError("fixture")),
              self.assertLogs(codex.__name__, level="WARNING") as logs):
            result = self.run_codex()
        self.assertTrue(result.ok, result.error)
        self.assertIn("Could not remove Codex temporary directory", logs.output[0])
        self.assertIn("fixture", logs.output[0])


class DeploymentCiTests(unittest.TestCase):
    def test_ci_lookup_and_classification_share_a_single_attempt_budget(self):
        now = 0
        timeouts = []
        repo, tip = "fixture/arete", "a" * 40
        required = {"context": "deployment-check", "app_id": 17}

        def sh(command, *, timeout, **kwargs):
            nonlocal now
            timeouts.append(timeout)
            now += 3
            endpoint = command[2]
            if "check_name=" in endpoint:
                return subprocess.CompletedProcess(command, 1, "", "connection reset")
            if "/statuses?" in endpoint:
                return subprocess.CompletedProcess(command, 0, "[[]]", "")
            self.assertIn("/check-runs?", endpoint)
            result = [{"check_runs": [{"head_sha": tip, "name": required["context"], "app": {"id": required["app_id"]},
                                       "status": "in_progress", "conclusion": None}]}]
            return subprocess.CompletedProcess(command, 0, json.dumps(result), "")

        with (mock.patch.object(util, "sh", side_effect=sh),
              mock.patch.object(util, "wait_for_network", return_value=False) as wait,
              mock.patch.object(gh, "time", SimpleNamespace(monotonic=lambda: now))):
            self.assertEqual(gh.deployment_ci_refusal(repo, tip, required, timeout=9), "CI unavailable")
            self.assertEqual(timeouts, [9, 6, 3])
            wait.assert_not_called()
            self.assertEqual(gh.deployment_ci_refusal(repo, tip, required, timeout=6), "CI unavailable")
            self.assertEqual(timeouts, [9, 6, 3, 6, 3])
            wait.assert_not_called()
            with self.assertRaises(gh.GhError):
                gh.gh_json(["api", "unrelated?check_name=fixture"])
            wait.assert_called_once_with()
            self.assertEqual(timeouts[-1], 120)


class ServeStatusTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.env = api_check.isolated_env(self.root)

    def break_candidate_import(self, module):
        candidate = self.root / "arete"
        shutil.copytree(Path(serve.__file__).parent, candidate, ignore=shutil.ignore_patterns("__pycache__"))
        (candidate / module).write_text('raise RuntimeError("broken deployment fixture")\n')

    def check_revisions(self, env, state_dir, *args):
        running, checkout = "a" * 12, "b" * 12
        state_dir.mkdir(parents=True, exist_ok=True)
        (state_dir / "serve.json").write_text(json.dumps({
            "at": "2026-11-21T00:00:00Z", "engine": running, "checkout_head": checkout,
        }))
        installed = Path(sysconfig.get_path("scripts")) / "arete"
        child_env = {**env, "PYTHONPATH": str(self.root), "PYTHONDONTWRITEBYTECODE": "1"}
        stacked = stack_env(child_env)
        child_env.update(PYTHONPATH=stacked["PYTHONPATH"], ARETE_DESKTOP_NOTIFY=stacked["ARETE_DESKTOP_NOTIFY"])
        result = subprocess.run([str(installed), "status", *args], cwd=self.root, env=child_env,
                                capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertIn("broken deployment fixture", result.stderr)
        self.assertIn(
            f"last recorded serve heartbeat at 2026-11-21T00:00:00Z, running code {running}, checkout HEAD {checkout}",
            result.stderr.splitlines(),
        )
        self.assertFalse((state_dir / "arete.db").exists())

    def test_installed_status_reads_revisions_when_candidate_common_raises(self):
        self.break_candidate_import("commands/common.py")
        self.check_revisions(self.env, Path(self.env["ARETE_STATE_DIR"]), "--limit", "1")

    def test_installed_status_reads_revisions_when_candidate_paths_raises(self):
        self.break_candidate_import("paths.py")
        self.check_revisions(self.env, Path(self.env["ARETE_STATE_DIR"]))

    def test_installed_status_finds_default_state_when_candidate_paths_raises(self):
        self.break_candidate_import("paths.py")
        del self.env["ARETE_CONFIG_DIR"], self.env["ARETE_STATE_DIR"]
        self.check_revisions(self.env, Path(self.env["HOME"]) / ".local/share/arete")

    def test_installed_status_finds_scratch_state_when_candidate_paths_raises(self):
        self.break_candidate_import("paths.py")
        scratch = self.root / ".arete-scratch-0123456789abcdef"
        scratch.mkdir(mode=0o700)
        del self.env["ARETE_CONFIG_DIR"], self.env["ARETE_STATE_DIR"]
        self.check_revisions({**self.env, "ARETE_VERIFY_SCRATCH": str(scratch)}, scratch / "state")


class DBStatsRetentionTests(unittest.TestCase):
    def setUp(self):
        logs = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(mock.patch.object(paths, "LOG_DIR", logs))
        self.enterContext(mock.patch.object(dbstats, "SUMMARIES", {}))
        self.folder = logs / "dbstats"
        self.now = datetime(2026, 11, 22, 18, tzinfo=UTC)

    def write_summary(self, hours_ago):
        hour = (self.now - timedelta(hours=hours_ago)).isoformat()
        dbstats.retain("database", hour, {"mode": "read", "caller": "test", "process_kind": "cli",
                                         "total_ms": 12, "begin_ms": 2, "commit_ms": 0, "error": ""})
        return self.folder / f"database-{dbstats.INCARNATION}-{hour[:13]}.json"

    def test_prune_uses_filename_hour_and_keeps_the_cutoff(self):
        kept = {self.write_summary(hours) for hours in (1, 47, 48)}
        self.write_summary(49)
        unreadable = self.folder / "database-incarnation-2025-11-20T99.json"
        unreadable.write_text("{}")
        self.assertEqual(dbstats.prune(self.now), 1)
        self.assertEqual(set(self.folder.iterdir()), kept | {unreadable})

    def test_transaction_totals_opens_only_filenames_in_the_window(self):
        self.write_summary(2)
        self.write_summary(0)
        included = self.write_summary(1)
        wrong_content_hour = self.folder / included.name.replace(dbstats.INCARNATION, "other")
        wrong_content_hour.write_text(self.write_summary(3).read_text())

        with mock.patch.object(Path, "open", autospec=True, side_effect=Path.open) as opened:
            totals = dbstats.transaction_totals(self.now - timedelta(hours=1), self.now, "database")

        self.assertCountEqual([call.args[0] for call in opened.call_args_list], [included, wrong_content_hour])
        self.assertEqual(totals, {"transaction_count": 1, "p95_ms": 12, "max_ms": 12,
                                  "transactions_by_kind": {"cli": 1}})

    def test_serve_reports_dbstats_prune_and_continues_after_failure(self):
        policy = serve.retention.default_policy()
        measured = serve.retention_store.Measured(0, {}, {}, {}, {})
        rows_plan = serve.retention_store.RowsPruned(0, 0, 0, False)
        files_plan = serve.retention_store.FilesPruned(0, 0, 0, 0, ())
        for result, error, messages in (
            (2, None, [mock.call("dbstats: removed 2 files")]),
            (0, None, []),
            (None, OSError("cannot unlink"), [mock.call("dbstats prune failed: OSError: cannot unlink")]),
        ):
            with self.subTest(result=result, error=error):
                server = mock.Mock(cfg=SimpleNamespace(), pool=None)
                with (
                    mock.patch.object(serve.backup, "snapshot", return_value=None),
                    mock.patch.object(serve.retention, "load", return_value=policy),
                    mock.patch.object(dbstats, "prune", return_value=result, side_effect=error) as prune,
                    mock.patch.object(serve.retention_store, "measure", return_value=measured) as measure,
                    mock.patch.object(serve.retention_store, "prune_rows", return_value=rows_plan) as prune_rows,
                    mock.patch.object(serve.retention_store, "prune_files", return_value=files_plan) as prune_files,
                    mock.patch.object(serve.tool_events, "rotate_events") as rotate,
                ):
                    serve.Server.prune_data(server)

                prune.assert_called_once_with()
                measure.assert_called_once_with()
                prune_rows.assert_called_once_with(policy, measured)
                prune_files.assert_called_once_with()
                rotate.assert_called_once_with(policy.events_file.days)
                self.assertEqual(server.say.call_args_list, messages)


class ServeLoopCountsTests(unittest.TestCase):
    def test_serve_line_labels_loop_counts(self):
        from arete.commands.common import serve_line

        beat = {"alive": True, "pid": 123, "loops": 2, "off": 0}
        cases = (
            (0, 2, "0 loop runs running, 2 loop fires waiting"),
            (1, 1, "1 loop run running, 1 loop fire waiting"),
            (None, None, "unknown loop runs running, unknown loop fires waiting"),
        )
        for running, pending, expected in cases:
            with self.subTest(running=running, pending=pending):
                self.assertIn(expected, serve_line(dict(beat, running=running, pending=pending)))

    def test_web_serve_sentence_labels_loop_counts(self):
        source = (Path(__file__).resolve().parents[1] / "arete" / "web" / "loops.js").read_text()
        self.assertRegex(source, r"Serve is up since[^\n]*loop runs? running, [^\n]*loop fires? waiting")


class ServeTicketCountsTests(unittest.TestCase):
    def test_serve_line_labels_ticket_counts(self):
        from arete.commands.common import serve_line

        beat = {"alive": True, "pid": 123, "loops": 2, "off": 0, "running": 1, "pending": 2}
        for tickets, expected in ((3, "3 ticket runs live"), (1, "1 ticket run live"),
                                  (None, "unknown ticket runs live")):
            with self.subTest(tickets=tickets):
                self.assertIn(f"2 loop fires waiting, {expected}", serve_line(dict(beat, tickets=tickets)))
        self.assertNotIn("ticket run", serve_line(beat))

    def test_beat_counts_live_tickets_and_loop_runs(self):
        server = object.__new__(serve.Server)
        server.db_lock = threading.Lock()
        server.db_future = None
        server.db_health = {}
        server.contracts_waiting = False
        server.workspace_contract_children = set()
        server.secret_migration = {}
        server.every_loop = server.live = []
        server.failing = server.errors = {}
        server.started = util.now()
        server.ticks = 0
        server.reloaded = False
        server.cfg = SimpleNamespace(ignored=())
        server.config_problem = server.code_problem = ""
        server.authority_problem = ""
        rows = [
            {"kind": "pipeline", "repo": "fixture", "issue": 1},
            {"kind": "pipeline", "repo": "fixture", "issue": 2},
            {"kind": "loop"},
        ]
        with (mock.patch.object(serve.loop_store, "pending", return_value=[]),
              mock.patch.object(serve.codebase, "checkout_head", return_value="fixture"),
              mock.patch.object(serve.run_store, "runs_marked_running", return_value=rows) as running,
              mock.patch.object(util, "lock_is_held", return_value=True),
              mock.patch("arete.leases.is_live", return_value=True),
              mock.patch.object(util, "write_json") as write):
            server.beat()
            running.assert_called_once_with()
            beat = write.call_args.args[1]
            self.assertEqual((beat["tickets"], beat["running"]), (2, 1))

            running.side_effect = OSError("run store unavailable")
            server.beat()
            beat = write.call_args.args[1]
            self.assertEqual((beat["tickets"], beat["running"]), (None, None))

    def test_web_serve_sentence_labels_ticket_counts(self):
        source = (Path(__file__).resolve().parents[1] / "arete" / "web" / "loops.js").read_text()
        self.assertRegex(source, r'Serve is up since[^;]*loop fires waiting[^;]*"ticket run"')


class SavedRunPolicyTests(unittest.TestCase):
    def test_pre_upgrade_lineage_accepts_unchanged_policy_and_refuses_changes(self):
        repo = config.Repo("fixture", Path("/fixture/repo"), github="fixture/repo")
        cfg = config.Config(repos=[repo], loop_dirs=[])
        run = pipeline.AgentRun("saved-run", repo, Path("/fixture/run"), cfg=cfg, kind="fix")
        controller = object.__new__(orchestration.Controller)
        controller.run = run
        controller.job = SimpleNamespace(cfg=cfg, run=run, ticket=tracker.Ticket("1", "#1", "Fixture"),
                                         expertise="", attachments="")
        # Generated by Controller.lineage() at 65efb2d3a8a8 with this fixture.
        saved_policy = "ab6163c172351fe95614fa84a09973fb8fa04bad4bbb9c0dffc4cce50369b70d"
        controller.data = {"policy_sha": saved_policy}
        controller.continuation_blocker = lambda **_: ""
        original = "[limits]\nmax_diff_lines = 200\n"
        with tempfile.NamedTemporaryFile() as file:
            source = Path(file.name)
            source.write_text(original)
            controller.job.layer = run.layer = config.load_layer(repo.layer_dir, source_file=source)
            self.assertEqual(controller.lineage()[0]["policy_sha"], saved_policy)
            source.write_text('[serve]\nworkspace_snapshots = "/fixture/legacy"\n')
            migration_input = config.load(source).workspace_snapshots
            self.assertEqual(migration_input, Path("/fixture/legacy"))
            controller.job.cfg.workspace_snapshots = migration_input
            self.assertEqual(controller.lineage()[0]["policy_sha"], saved_policy)

            for changed in ("[limits]\nmax_diff_lines = 201\n",
                            original + '[git.required_check]\ncontext = "deployment-check"\napp_id = 17\n'):
                with self.subTest(layer=changed):
                    source.write_text(changed)
                    controller.job.layer = run.layer = config.load_layer(repo.layer_dir, source_file=source)
                    with self.assertRaisesRegex(factory.Refused, "policy_sha changed"):
                        controller.lineage()
        self.assertEqual(controller.data["policy_sha"], saved_policy)


class ResumePolicyTests(unittest.TestCase):
    def setUp(self):
        repo = config.Repo("fixture", Path("/fixture/repo"), github="fixture/repo")
        self.cfg = config.Config(repos=[repo], loop_dirs=[], max_parallel=4,
                                 steps={"build": {"model": "gpt-5.4"}})
        self.layer = config.RepoLayer(repo.layer_dir)
        run = pipeline.AgentRun("saved-run", repo, Path("/fixture/run"), cfg=self.cfg, layer=self.layer, kind="fix")
        self.controller = object.__new__(orchestration.Controller)
        self.controller.run = run
        self.controller.job = SimpleNamespace(cfg=self.cfg, layer=self.layer, run=run,
                                              ticket=tracker.Ticket("1", "#1", "Fixture"), expertise="", attachments="")
        self.controller.continuation_blocker = lambda **_: ""
        self.controller.data = {}
        self.controller.data = self.controller.lineage()[0]

    def legacy_policy(self):
        return orchestration.policy_fingerprint(self.cfg, self.layer, self.controller.run.closed_context)

    def test_resume_after_max_parallel_changes(self):
        self.cfg.max_parallel = 3
        lineage, changed = self.controller.lineage()
        self.assertEqual(lineage["policy_sha"], self.controller.data["policy_sha"])
        self.assertEqual(changed, {})

    def test_resume_with_unchanged_legacy_policy(self):
        legacy = self.legacy_policy()
        self.assertNotEqual(legacy, self.controller.data["policy_sha"])
        self.controller.data["policy_sha"] = legacy
        lineage, changed = self.controller.lineage()
        self.assertEqual(lineage["policy_sha"], legacy)
        self.assertEqual(changed, {})

    def test_resume_refuses_changed_step_model(self):
        original = self.controller.data["policy_sha"]
        legacy = self.legacy_policy()
        self.cfg.steps["build"]["model"] = "gpt-5.4-mini"
        for saved in (original, legacy):
            with self.subTest(saved=saved), self.assertRaisesRegex(factory.Refused, "policy_sha changed"):
                self.controller.data["policy_sha"] = saved
                self.controller.lineage()

    def test_legacy_policy_requires_an_exact_config_match(self):
        legacy = self.legacy_policy()
        self.controller.fingerprint = lambda: "tree"
        self.controller.data.update(policy_sha=legacy, acceptance="accepted", evidence={
            "checks": {"tree": "tree", "policy": legacy, "acceptance": "accepted"},
        })
        self.assertTrue(self.controller.current("checks"))

        self.cfg.max_parallel = 3
        self.assertFalse(self.controller.current("checks"))
        with self.assertRaisesRegex(factory.Refused, "policy_sha changed"):
            self.controller.lineage()


class AuthorizationPolicyTests(unittest.TestCase):
    PILOT_TASK = "t-" + "a" * 32
    ZTE_TASK = "t-" + "b" * 40

    def setUp(self):
        from arete import pilot, zte, zte_delivery

        self.pilot, self.zte, self.zte_delivery = pilot, zte, zte_delivery
        self.repo = config.Repo("fixture", Path("/fixture/repo"), github="fixture/repo")
        self.cfg = config.Config(repos=[self.repo], loop_dirs=[])
        self.layer = config.RepoLayer(self.repo.layer_dir, factory_path="orchestrated")

    def controller(self, tid):
        run = pipeline.AgentRun("saved-run", self.repo, Path("/fixture/run"), cfg=self.cfg, layer=self.layer, kind="fix")
        run.tid = tid
        controller = object.__new__(orchestration.Controller)
        controller.run = run
        controller.job = SimpleNamespace(cfg=self.cfg, layer=self.layer, run=run)
        return controller

    def test_authorized_runs_keep_the_full_config_hash(self):
        full = orchestration.policy_fingerprint(self.cfg, self.layer, ())
        resume = orchestration.policy_fingerprint(self.cfg, self.layer, (), resume=True)
        self.assertNotEqual(full, resume)
        with mock.patch.object(self.zte, "reserved", side_effect=lambda tid: tid == self.ZTE_TASK):
            self.assertEqual(self.controller(self.PILOT_TASK).policy_sha(), full)
            self.assertEqual(self.controller(self.ZTE_TASK).policy_sha(), full)
            self.assertEqual(self.controller("12").policy_sha(), resume)
            self.cfg.jev.risk_hold = 0.2
            self.assertNotEqual(self.controller(self.PILOT_TASK).policy_sha(), full)
            self.assertEqual(self.controller("12").policy_sha(), resume)

    def test_lowering_risk_hold_blocks_one_shot_pilot_publication(self):
        controller = self.controller(self.PILOT_TASK)
        receipt = {"policy": orchestration.policy_fingerprint(self.cfg, self.layer, ())}
        with mock.patch.object(self.pilot, "live_receipt", return_value=receipt), \
                mock.patch.object(self.pilot, "scheduled_run", return_value={"id": "saved-run"}), \
                mock.patch.object(config, "load", side_effect=lambda: self.cfg), \
                mock.patch.object(config, "load_layer", return_value=self.layer):
            controller.check_pilot_publication()
            self.cfg.jev.risk_hold = 0.2
            with self.assertRaises(runlimits.Parked):
                controller.check_pilot_publication()

    def test_lowering_risk_hold_blocks_the_standing_delivery_squash(self):
        admitted = orchestration.policy_fingerprint(self.cfg, self.layer, ())
        delivery = SimpleNamespace(phase="pr_ready", base="base", data={
            "branch": "arete/task", "head": "head", "tree": "tree", "config": admitted})
        policy = mock.MagicMock(issue=None, close_after_health=False)
        client = mock.MagicMock()
        client.ci.return_value = "proof"

        @contextmanager
        def lock(_name):
            yield True

        def send():
            self.zte_delivery.send_authorized(delivery, policy, client, None, "proof", "risk", {})

        with mock.patch.object(self.zte, "wall_deadline", return_value=float("inf")), \
                mock.patch.object(self.zte_delivery, "ready_to_squash", return_value=True), \
                mock.patch.object(util, "lock", lock), \
                mock.patch.object(config, "load", side_effect=lambda: self.cfg), \
                mock.patch.object(self.zte, "settings", side_effect=lambda cfg, _: (
                    self.repo, self.layer, orchestration.policy_fingerprint(cfg, self.layer, ()))):
            self.cfg.jev.risk_hold = 0.2
            with self.assertRaisesRegex(self.pilot.Held, "ZTE configuration changed"):
                send()
        client.squash.assert_not_called()


class AskConfigTests(unittest.TestCase):
    def test_expire_days_is_a_finite_number_of_at_most_ten_years(self):
        for entry in ("expire_days = inf", "expire_days = nan", "expire_days = 999999", "expire_days = 0",
                      "expire_days = true", 'expire_days = "7"'):
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                config.ask_table(tomllib.loads(entry))
        self.assertEqual(config.ask_table({}).expire_days, 7)
        self.assertEqual(config.ask_table(tomllib.loads("expire_days = 0.5")).expire_days, 0.5)
        longest = config.ask_table({"expire_days": config.MAX_ASK_EXPIRE_DAYS}).expire_days
        self.assertTrue(util.iso(util.now() - timedelta(days=longest)))


class JourneyVerificationTests(unittest.TestCase):
    def setUp(self):
        self.example = Path(__file__).resolve().parents[1] / "docs/examples/product-verification"
        self.ticket = tracker.Ticket("1", "#1", "Check journey:verifier-prompt-inputs")
        self.run = mock.Mock(tid=1, repo=config.Repo("arete", self.example), dir=self.example,
                             add_dirs=[], owner_note="")
        self.run.time_for.side_effect = lambda seconds: seconds
        self.run.agent.return_value = SimpleNamespace(ok=True, structured={
            "verdict": "pass", "summary": "The configured journey passed.", "checks": [],
        })
        self.work = pipeline.TicketWork(config.Config(), self.run, self.ticket, self.example, [],
                                        config.load_layer(self.example), 60, "test workspace")
        self.scratch = self.enterContext(mock.patch.object(verify.scratch, "make"))
        self.scratch.return_value = SimpleNamespace(root=str(self.example / "scratch"))
        self.enterContext(mock.patch.object(verify.scratch, "end", return_value=("", [], [])))
        self.enterContext(mock.patch.object(pipeline, "run_folder", return_value=self.example / "evidence"))
        self.enterContext(mock.patch.object(pipeline, "restore_worktrees"))

    def verify(self):
        return pipeline.use_product(self.work, "verify", "verify", goal="Check the CLI output.", summary="",
                                    diff="")

    def passing_driver(self):
        process = mock.Mock(returncode=0, communicate=mock.Mock(return_value=("Driver observed valid prompt", "")))
        self.enterContext(mock.patch.object(verify.scratch, "service_command", return_value=["driver"]))
        self.enterContext(mock.patch.object(verify.scratch, "spawn", return_value=process))
        self.enterContext(mock.patch.object(util, "stop_group"))

    def test_fault_cli_guidance_only_for_the_wrapped_dashboard(self):
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.run.dir = root
        self.run.agent.return_value.structured["checks"] = [
            {"what": "Inspect the fixture", "how": "Open the app", "saw": "The fixture opened", "passed": True},
        ]
        wrapper = root / "verification-runtime/harness/sandbox"
        wrapped = "sandbox uv run arete dashboard --port {port}"
        self.enterContext(mock.patch.object(verify, "serving", return_value=nullcontext("http://127.0.0.1:4242")))
        self.enterContext(mock.patch.object(verify.browser, "free_port", return_value=4242))

        for start in ("uv run arete dashboard --port {port}", "./sandbox uv run arete dashboard", wrapped,
                      f"{wrapper} uv run arete dashboard --port {{port}}"):
            with self.subTest(start=start):
                self.work.layer.verify = config.Verify(start=start, allow_bash=[f"{wrapper} *"])
                self.assertEqual(self.verify().verdict, "pass")
                prompt = self.run.agent.call_args.args[1]
                if start in (wrapped, f"{wrapper} uv run arete dashboard --port {{port}}"):
                    for command in ("arm", "drop-streams", "event", "clear"):
                        self.assertIn(f"{wrapper} uv run arete verify-fault {command}", prompt)
                    self.assertIn("Do not use page scripts or write directly to the store", prompt)
                else:
                    self.assertNotIn("verify-fault", prompt)

    def test_focused_verification_skips_only_previously_observed_configured_commands(self):
        self.work.layer.verify.probes = {"existing": "kept-command", "new": "new-command"}
        self.run.agent.return_value.structured["checks"] = [
            {"what": "fixed clock", "how": "view timeline", "saw": "expected time", "passed": True}]
        with mock.patch.object(verify, "run_probes", return_value=verify.Verified(
            "pass", checks=[{"what": "new", "how": "new-command", "saw": "ok", "passed": True}])) as probes:
            result = pipeline.use_product(self.work, "verify", "verify", goal="Check fixed clock", summary="", diff="",
                                          covered_commands=("existing", "journey:verifier-prompt-inputs"))
        self.assertEqual(probes.call_args.args[0].probes, {"new": "new-command"})
        self.assertEqual(probes.call_args.kwargs["journey_drivers"], {})
        self.assertEqual(result.verdict, "pass")

    def test_passing_driver_cannot_supply_missing_verifier_checks(self):
        self.ticket.body = "Also inspect the catalog."
        self.work.layer.trust_level = "automerge"
        self.run.agent.return_value.runner = "codex"
        self.enterContext(mock.patch.object(pipeline, "verification_trees", return_value={"": "candidate"}))
        self.passing_driver()

        result = self.verify()

        self.assertEqual(result.verdict, "blocked")
        self.assertEqual(result.blocked_by, "the verifier said pass but listed no checks")
        self.assertEqual(result.native_trees, {})
        self.assertIn("Driver observed valid prompt", self.run.save.call_args.args[1])

    def test_merge_check_replays_numbered_verifier_step_without_the_driver(self):
        self.passing_driver()
        self.run.agent.return_value.structured["checks"] = [
            {"what": "1. Inspect the catalog", "how": "echo catalog", "saw": "catalog", "passed": True},
            {"what": "journey:verifier-prompt-inputs", "how": "echo prompt", "saw": "prompt", "passed": True},
        ]

        result = self.verify()
        self.assertEqual(result.verdict, "pass")
        report = self.run.save.call_args.args[1]
        self.assertIn(self.work.layer.verify.drivers["prompt-inputs"], report)
        self.assertIn("Driver observed valid prompt", report)
        item = {"run_id": "build", "pr": 646}
        with tempfile.NamedTemporaryFile(suffix=".md") as saved:
            path = Path(saved.name)
            path.write_text(report)
            with mock.patch.object(mergecheck, "reports", return_value=("build", path, None)):
                classic = mergecheck.report_steps(item)
            recorded = [check for check in result.checks if check.get("driver") is True]
            with mock.patch.object(mergecheck, "reports", return_value=("build", path, recorded)):
                steps = mergecheck.report_steps(item)

        self.assertEqual([step.goal(n) for n, step in enumerate(classic, 1)], [
            "1. [build step 1] Inspect the catalog: echo catalog",
            "2. [build step 2] journey:verifier-prompt-inputs: echo prompt",
        ])
        self.assertEqual(steps, [
            *classic, mergecheck.Step("build", 3, "journey:verifier-prompt-inputs", "", 646, driver=True),
        ])

    def test_linked_map_cannot_redirect_an_owner_configured_binding(self):
        with (tempfile.NamedTemporaryFile(suffix=".toml") as source,
              tempfile.NamedTemporaryFile(suffix=".toml") as linked):
            config_file, map_file = Path(source.name), Path(linked.name)
            configured = (self.example / "config.toml").read_text().replace("feature-map.toml", map_file.name)
            config_file.write_text(configured + '\nother = "echo other"\n')
            map_file.write_text((self.example / "feature-map.toml").read_text())
            journey = config.load_layer(self.example, source_file=config_file).verify.feature_map["verifier-prompt-inputs"]
            self.assertEqual(journey.driver, "prompt-inputs")

            with map_file.open("a") as stream:
                stream.write('driver = "other"\n')
            with self.assertRaisesRegex(ValueError, r"bind drivers in \[verify\.journey_drivers\]"):
                config.load_layer(self.example, source_file=config_file)

    def test_orchestrated_plan_worker_sees_the_configured_journey(self):
        checkout = workspace.Checkout("", "arete", self.example, self.example, "main")
        job = flows.Job(self.work.cfg, self.run, self.example, ticket=self.ticket, layer=self.work.layer,
                        checkouts=[checkout])
        controller = orchestration.Controller.__new__(orchestration.Controller)
        controller.job, controller.run, controller.lease = job, self.run, "fixture"
        controller.workers, controller.data, controller.policy = {}, {}, config.Orchestration()
        controller.catalog = mock.Mock()
        setting = SimpleNamespace(step="plan", tools=("Read",), runner="codex", model="fixture")
        controller.catalog.worker.return_value = setting, "plan", False
        args = {"depends_on": [], "tool_bundle": "read", "context_refs": [], "goal": "Plan", "inputs": {}}
        with (mock.patch.object(orchestration.ledger, "actions", return_value=[]),
              mock.patch.object(orchestration.ledger, "transition"),
              mock.patch.object(orchestration.delegation, "Worker"),
              mock.patch.object(orchestration.delegation, "request") as request):
            controller.worker_start({"id": "plan-1"}, args)

        prompt = request.call_args.args[2]
        self.assertIn("## Product feature map\n", prompt)
        self.assertIn("`journey:verifier-prompt-inputs` (configured driver available)", prompt)
        self.assertIn("Read the verification prompt's JSON record.", prompt)

    def test_stored_evidence_requires_the_same_ticket_selection_with_a_map(self):
        job = flows.Job(self.work.cfg, self.run, self.example, ticket=self.ticket, layer=self.work.layer,
                        goal="Check the CLI output.")
        passing = factory.Outcome("pass", data={"policy": job.policy("verify", {})})
        self.ticket.body = "Repeat journey:verifier-prompt-inputs."
        self.assertTrue(job.accepts("verify", passing, {}))
        self.ticket.title, self.ticket.body = "Check prompt inputs", ""
        self.assertFalse(job.accepts("verify", passing, {}))

        job.layer.verify = config.Verify(url="")
        passing.data["policy"] = job.policy("verify", {})
        self.ticket.body = "Check journey:verifier-prompt-inputs."
        self.assertTrue(job.accepts("verify", passing, {}))

    def test_requested_driver_runs_after_probes_in_journey_order_and_reports_observations(self):
        self.ticket.body = "Also check journey:another-journey and journey:verifier-prompt-inputs."
        self.run.agent.return_value.structured["checks"] = [
            {"what": "Inspect the catalog", "how": "echo catalog", "saw": "catalog", "passed": True},
        ]
        configured = self.work.layer.verify
        configured.feature_map["another-journey"] = replace(configured.feature_map["verifier-prompt-inputs"],
                                                           driver="another-driver")
        configured.drivers["another-driver"] = "echo {port} {scratch}"
        self.enterContext(mock.patch.object(verify.browser, "free_port", return_value=4242))
        configured.probes["ready"] = "echo ready"
        spawn = self.enterContext(mock.patch.object(verify.scratch, "spawn"))
        spawn.side_effect = [mock.Mock(returncode=0, communicate=mock.Mock(return_value=(out, "")))
                             for out in ("ready", "first output", "second output")]
        confined = self.enterContext(mock.patch.object(verify.scratch, "service_command", side_effect=lambda _, cmd: [cmd]))
        self.enterContext(mock.patch.object(util, "stop_group"))

        result = self.verify()

        self.assertEqual(result.verdict, "pass")
        self.assertEqual([c["what"] for c in result.checks], [
            "ready", "journey:another-journey", "journey:verifier-prompt-inputs", "Inspect the catalog",
        ])
        self.assertEqual(result.checks[2]["saw"], "exit 0: second output")
        self.assertEqual([call.args[1] for call in confined.call_args_list],
                         ["echo ready", f"echo 4242 {self.scratch.return_value.root}",
                          configured.drivers["prompt-inputs"]])
        self.assertTrue(all(call.kwargs["actor_confined"] for call in spawn.call_args_list))
        self.assertIn("Expected outcome", self.run.agent.call_args.args[1])
        self.assertIn("exit 0: second output", self.run.agent.call_args.args[1])
        self.assertIn("exit 0: second output", self.run.save.call_args.args[1])

    def test_assertion_failure_and_unavailable_command_have_distinct_results(self):
        self.enterContext(mock.patch.object(verify.scratch, "service_command", return_value=["driver"]))
        spawn = self.enterContext(mock.patch.object(verify.scratch, "spawn"))
        self.enterContext(mock.patch.object(util, "stop_group"))
        for code, stdout, stderr, verdict in ((1, "", "unexpected product response: EPERM", "fail"),
                                               (1, "", "sandbox-exec: confinement unavailable", "blocked"),
                                               (127, "", "driver: command not found", "blocked")):
            with self.subTest(code=code, stderr=stderr):
                spawn.return_value = mock.Mock(returncode=code, communicate=mock.Mock(return_value=(stdout, stderr)))

                result = self.verify()

                self.assertEqual(result.verdict, verdict)
                self.assertEqual(result.finished, verdict == "fail")
                self.assertIn("journey:verifier-prompt-inputs", result.summary)
                self.assertEqual(result.checks[0]["saw"], f"exit {code}: {stdout or stderr}")
        self.run.agent.assert_not_called()

    def test_driver_timeout_reports_the_journey_and_stops_the_process_group(self):
        self.enterContext(mock.patch.object(verify.scratch, "service_command", return_value=["driver"]))
        process = mock.Mock()
        process.communicate.side_effect = subprocess.TimeoutExpired("driver", 1)
        self.enterContext(mock.patch.object(verify.scratch, "spawn", return_value=process))
        stop = self.enterContext(mock.patch.object(util, "stop_group"))

        result = self.verify()

        self.assertEqual(result.verdict, "blocked")
        self.assertIn("journey:verifier-prompt-inputs", result.blocked_by)
        self.assertIn("Timed out waiting for the driver", result.checks[0]["saw"])
        stop.assert_called_once_with(process)
        self.run.agent.assert_not_called()

    def test_driver_requires_trusted_scratch(self):
        self.scratch.side_effect = sandbox.ConfinementUnavailable("fixture authority unavailable")
        with mock.patch.object(verify, "run_probes") as commands:
            result = self.verify()
        self.assertEqual(result.verdict, "blocked")
        self.assertEqual(result.blocked_by, "fixture authority unavailable")
        self.assertIn("journey:verifier-prompt-inputs", result.summary)
        commands.assert_not_called()
        self.run.agent.assert_not_called()

    def test_map_guides_the_verifier_without_scheduling_an_unrequested_driver(self):
        self.ticket.title = "Check the verifier prompt inputs"
        self.run.agent.return_value.structured["checks"] = [
            {"what": "Verify prompt inputs", "how": "Open the prompt listing", "saw": "Valid prompt", "passed": True},
        ]
        with mock.patch.object(verify, "run_probes") as commands:
            result = self.verify()
        self.assertEqual(result.verdict, "pass")
        self.assertIn("journey:verifier-prompt-inputs", self.run.agent.call_args.args[1])
        commands.assert_not_called()

    def test_unknown_reference_blocks_only_when_map_is_configured(self):
        self.ticket.title = "Check journey:missing"
        result = self.verify()
        self.assertEqual(result.verdict, "blocked")
        self.assertEqual(result.blocked_by, "journey:missing")
        self.scratch.assert_not_called()
        self.run.agent.assert_not_called()

        self.work.layer.verify = config.Verify(url="")
        self.scratch.side_effect = OSError("fixture authority unavailable")
        self.run.agent.return_value.structured["checks"] = [
            {"what": "Ordinary CLI check", "how": "echo ready", "saw": "ready", "passed": True},
        ]
        with mock.patch.object(verify, "run_probes") as commands:
            result = self.verify()
        self.assertEqual(result.verdict, "pass")
        self.assertEqual(result.checks[0]["what"], "Ordinary CLI check")
        self.assertNotIn("Product feature map", self.run.agent.call_args.args[1])
        commands.assert_not_called()


class MergeCheckJourneyTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.runs = self.root / "runs"
        self.report = self.runs / "verified" / "verify.md"
        self.report.parent.mkdir(parents=True)
        self.item = {"run_id": "verified", "pr": 678, "key": "fixture/pull/678", "repo": "fixture", "merged_at": "now"}
        self.provenance = {}
        self.enterContext(mock.patch.object(paths, "RUNS_DIR", self.runs))
        self.enterContext(mock.patch.object(factory, "chain", side_effect=self.history))

    def history(self, run_id):
        if run_id not in self.provenance:
            return [[{"run": run_id}]]
        return [[{"run": run_id, "event": "step_end", "step": "verify", "result": "pass",
                  "data": {"verified": self.provenance[run_id]}}]]

    def save_report(self, path, verified):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(verified.markdown())
        self.provenance[path.parent.name] = asdict(replace(verified, saved=str(path)))
        recorded = [check for check in verified.checks if check.get("driver") is True]
        path.with_name(f"{path.stem}-probes.json").write_text(json.dumps({"checks": recorded}))

    def prepare_replay(self, exit_code, *, output="merged checkout output", later_drivers=None, grade=None,
                       cleanup_error=False, probe_exit=None):
        exit_codes = {} if exit_code is None else {"checkout": exit_code, **(later_drivers or {})}
        ordinary = {"what": "Inspect the catalog", "how": "echo catalog", "saw": "catalog", "passed": True}
        self.save_report(self.report, verify.Verified("pass", checks=[
            {"what": f"journey:{name}", "how": "exit 99", "saw": "old output", "passed": True, "driver": True}
            for name in exit_codes
        ] or [ordinary]))
        self.items = [self.item]
        if grade is not None and exit_codes:
            self.items.append({**self.item, "run_id": "ordinary", "pr": 679, "key": "fixture/pull/679"})
            self.save_report(self.runs / "ordinary" / "verify.md", verify.Verified("pass", checks=[ordinary]))
        repo = config.Repo("fixture", self.root, pipeline=True)
        layer = config.RepoLayer(self.root, base_branch="main", verify=config.Verify(
            url="", drivers={name: f"cat product.txt; exit {code} # {name}" for name, code in exit_codes.items()},
            feature_map={name: journeys.Journey(("Read product output",), "Product is ready", name)
                         for name in exit_codes},
        ))
        self.cfg = config.Config(repos=[repo])
        self.layer = layer
        self.worktree = None
        self.enterContext(mock.patch.object(config, "load_layer", return_value=layer))
        self.enterContext(mock.patch.object(mergecheck, "changed", return_value={"product.txt"}))
        self.enterContext(mock.patch.object(paths, "WORKTREES_DIR", self.root))
        self.enterContext(mock.patch.object(mergecheck, "merged", return_value=self.items))
        self.enterContext(mock.patch.object(mergecheck, "loop_dir", return_value=self.root / "loop"))
        self.enterContext(mock.patch.object(mergecheck.record, "new_id", side_effect=["replay", "retry", "last"]))
        self.enterContext(mock.patch.object(mergecheck.record, "start"))
        self.settle = self.enterContext(mock.patch.object(mergecheck.record, "settle"))

        def git(args, cwd):
            if args[:2] == ["rev-parse", "--verify"]:
                self.assertEqual(args[2], "origin/main^{commit}")
                return "merged-sha"
            if args[:2] == ["worktree", "add"]:
                self.assertEqual((args[2], args[4]), ("--detach", "merged-sha"))
                self.worktree = Path(args[3])
                self.worktree.mkdir()
            if args[:2] == ["worktree", "remove"] and cleanup_error:
                raise RuntimeError("worktree removal failed")
            return ""

        def spawn(command, *, actor_confined, **kwargs):
            self.assertTrue(actor_confined)
            self.assertEqual(kwargs["cwd"], self.worktree)
            code = int(command[-1].split(" # ", 1)[0].rsplit("exit ", 1)[1])
            return mock.Mock(returncode=code, communicate=mock.Mock(return_value=(output + "\n", "")))

        def agent(run, *_args, **_kwargs):
            run.invoked = True
            return SimpleNamespace(ok=True, structured=grade)

        self.run_dir = self.runs / "replay-fixture"
        self.enterContext(mock.patch.object(mergecheck.util, "git", side_effect=git))
        self.enterContext(mock.patch.object(mergecheck.verifier_suites, "held", return_value=False))
        self.enterContext(mock.patch.object(pipeline, "untracked_by_dir", return_value={}))
        self.enterContext(mock.patch.object(pipeline, "restore_worktrees"))
        self.enterContext(mock.patch.object(verify.scratch, "make",
                                           return_value=SimpleNamespace(root=str(self.root / "scratch"))))
        self.enterContext(mock.patch.object(verify.scratch, "end", return_value=("", [], [])))
        self.enterContext(mock.patch.object(util, "stop_group"))
        self.enterContext(mock.patch.object(verify.scratch, "service_command",
                                           side_effect=lambda _, command: ["/bin/sh", "-c", command]))
        self.spawn = self.enterContext(mock.patch.object(verify.scratch, "spawn", side_effect=spawn))
        self.agent = self.enterContext(mock.patch.object(mergecheck.CheckRun, "agent", autospec=True, side_effect=agent))
        if probe_exit is not None:
            layer.verify.probes["ready"] = f"exit {probe_exit}"

    def replay_driver(self, exit_code, **kwargs):
        self.prepare_replay(exit_code, **kwargs)
        repo = self.cfg.repo("fixture")
        replay = mergecheck.plan(self.cfg, repo, self.items, self.items, self.run_dir.name)
        return replay, mergecheck.execute(self.cfg, replay, self.run_dir.name)

    def consume(self, events):
        with (redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr,
              mock.patch.object(config, "load", return_value=self.cfg),
              mock.patch.object(mergecheck.sys, "stdin", StringIO(json.dumps(events)))):
            code = mergecheck.command(SimpleNamespace(cmd="merge-check", repo="fixture", dry_run=False))
        return code, stdout.getvalue(), stderr.getvalue()

    def checked(self):
        return json.loads((self.root / "loop/.state/checked.json").read_text())["fixture"]

    def test_classic_driver_only_report_holds_as_on_main_even_with_a_probe_artifact(self):
        self.prepare_replay(1)
        self.provenance.pop("verified")

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn("no usable, uniquely numbered checks", stderr)
        self.assertEqual(self.checked(), [])
        self.spawn.assert_not_called()
        self.agent.assert_not_called()

    def test_classic_report_with_a_driver_row_replays_the_ordinary_step(self):
        self.prepare_replay(1, grade={
            "verdict": "pass", "summary": "Catalog checked.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "catalog", "passed": True}],
        })
        self.provenance.clear()
        self.report.write_text(self.report.read_text() + "\n" +
                               (self.runs / "ordinary" / "verify.md").read_text())
        self.items.pop()

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout), {"value": 1})
        self.assertEqual(self.checked(), [self.item["key"]])
        self.spawn.assert_not_called()
        self.agent.assert_called_once()

    def test_driver_only_failure_names_the_journey_and_its_observation(self):
        self.prepare_replay(1)

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("journey:checkout", finding["summary"])
        self.assertIn("local merge-check record for replay-fixture", finding["summary"])
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [self.item["key"]])
        self.assertEqual(json.loads((self.run_dir / "driver-failures.json").read_text()), {
            "1": {"what": "journey:checkout", "saw": "exit 1: merged checkout output\n"},
        })
        self.spawn.assert_called_once()
        self.agent.assert_not_called()

    def test_failure_block_and_pending_driver_preserve_the_regression_and_retry_the_batch(self):
        self.prepare_replay(1, later_drivers={"inventory": 127, "shipping": 0})
        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, mergecheck.INCOMPLETE_EXIT)
        self.assertEqual(self.checked(), [])
        result = json.loads((self.run_dir / "result.json").read_text())
        self.assertEqual(result["verdict"], "fail")
        self.assertEqual([(c["what"], c.get("cause")) for c in result["checks"]], [
            ("journey:checkout", "change"), ("journey:inventory", "environment"),
            ("journey:shipping", None),
        ])
        finding = json.loads(stdout)
        self.assertIn("journey:checkout", finding["summary"])
        self.assertIn("journey:inventory", stderr)
        self.assertNotIn("merged checkout output", stdout + stderr)
        self.assertEqual(json.loads((self.run_dir / "driver-failures.json").read_text()), {
            "1": {"what": "journey:checkout", "saw": "exit 1: merged checkout output\n"},
        })
        self.assertEqual(self.spawn.call_count, 3)
        self.assertIn("journey:checkout: exit 1: merged checkout output", self.settle.call_args.kwargs["summary"])
        self.agent.assert_not_called()

        loop = SimpleNamespace(name="merge-check", command=["arete", "merge-check"], repo="", dir=self.root,
                               timeout_minutes=30, emits=[{}])
        run = SimpleNamespace(loop=loop, id="loop", trial=False, cfg=self.cfg, events=self.items,
                              device=SimpleNamespace(remote=False), log=mock.Mock(), log_file=self.root / "loop.log")
        with (mock.patch.object(loop_run, "run_command", return_value=(code, stdout + stderr)),
              mock.patch.object(loop_run, "new_findings", side_effect=lambda _, findings: findings) as results,
              mock.patch.object(loop_run.delivery, "deliver") as deliver,
              mock.patch.object(loop_run, "hand_on")):
            status, summary = loop_run.command_loop(run)
        self.assertEqual(status, "failed")
        self.assertIn("journey:inventory", summary)
        self.assertEqual(results.call_args.args[1], [finding])
        self.assertEqual(deliver.call_args.args[2], [finding])
        self.assertEqual(deliver.call_args.args[3]["summary"], "")

        self.layer.verify.drivers["inventory"] = "cat product.txt; exit 0 # inventory"
        code, stdout, _ = self.consume([])
        self.assertEqual(code, 0)
        self.assertEqual(self.checked(), [self.item["key"]])
        self.assertEqual(json.loads(stdout.splitlines()[0])["fingerprint"], finding["fingerprint"])
        self.assertEqual(json.loads(stdout.splitlines()[1]), {"value": 0})
        self.assertEqual(self.spawn.call_count, 6)
        self.assertTrue(self.spawn.call_args.args[0][-1].endswith("# shipping"))

    def test_environment_block_without_a_driver_failure_holds_replay(self):
        marker = "synthetic private application output"
        _, replay = self.replay_driver(127, output=marker)

        self.assertIn("journey:checkout", replay.blocked_by)
        self.assertNotIn(marker, replay.blocked_by)
        self.assertEqual(replay.failed, [])
        result = json.loads((self.run_dir / "result.json").read_text())
        self.assertEqual(result["verdict"], "blocked")
        self.assertIn(marker, result["blocked_by"])
        self.assertFalse((self.run_dir / "driver-failures.json").exists())
        self.agent.assert_not_called()

    def test_replay_driver_without_trusted_scratch_holds_without_spawning(self):
        self.prepare_replay(0)
        with mock.patch.object(verify.scratch, "make", side_effect=sandbox.ConfinementUnavailable("unavailable")):
            code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn("journey:checkout", stderr)
        self.assertEqual(self.checked(), [])
        self.spawn.assert_not_called()
        self.agent.assert_not_called()

    def test_later_driver_failure_wins_over_the_first_driver_exit_127(self):
        replay, result = self.replay_driver(127, later_drivers={"inventory": 1})

        self.assertEqual(self.spawn.call_count, 2)
        self.assertEqual(result.failed, [2])
        self.assertIn("journey:inventory: exit 1:", result.driver_reason)
        self.assertIn("journey:inventory", mergecheck.finding(replay, result.failed)["summary"])
        self.assertEqual(json.loads((self.run_dir / "result.json").read_text())["verdict"], "fail")

    def test_later_driver_failure_is_reported_after_a_communicate_timeout(self):
        self.prepare_replay(0, later_drivers={"inventory": 1})
        elapsed = 0.0

        def time_out(*, timeout):
            nonlocal elapsed
            elapsed += timeout
            raise subprocess.TimeoutExpired("checkout", timeout)

        checkout = mock.Mock(communicate=mock.Mock(side_effect=time_out))
        inventory = mock.Mock(returncode=1, communicate=mock.Mock(return_value=("inventory missing\n", "")))
        self.spawn.side_effect = [checkout, inventory]
        with mock.patch.object(verify, "time", SimpleNamespace(monotonic=lambda: elapsed)):
            code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, mergecheck.INCOMPLETE_EXIT)
        finding = json.loads(stdout)
        self.assertIn("journey:inventory", finding["summary"])
        self.assertNotIn("journey:checkout", finding["summary"])
        self.assertIn("journey:checkout", stderr)
        self.assertNotIn("inventory missing", stdout + stderr)
        self.assertEqual(self.checked(), [])
        for proc in (checkout, inventory):
            proc.communicate.assert_called_once_with(timeout=self.layer.verify.probe_seconds)
        self.assertEqual(util.stop_group.call_args_list, [mock.call(checkout), mock.call(inventory)])

    def test_private_driver_output_stays_in_local_hold_diagnostics(self):
        marker = "synthetic private customer record"
        replay, result = self.replay_driver(1, output=marker)

        reason = self.run_dir / "driver-failures.json"
        self.assertIn(f"journey:checkout: exit 1: {marker}", self.settle.call_args.kwargs["summary"])
        diagnostics = json.loads(reason.read_text())
        self.assertEqual(diagnostics["1"], {"what": "journey:checkout", "saw": f"exit 1: {marker}\n"})
        finding = mergecheck.finding(replay, result.failed)
        self.assertIn("journey:checkout", finding["summary"])
        self.assertIn("local merge-check record", finding["summary"])
        self.assertNotIn(marker, json.dumps(finding))

    def test_driver_only_success_executes_the_configured_driver_once(self):
        self.prepare_replay(0)

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout), {"value": 1})
        self.assertEqual(self.checked(), [self.item["key"]])
        self.spawn.assert_called_once()
        self.agent.assert_not_called()

    def test_report_without_drivers_keeps_ordinary_steps(self):
        self.report.write_text("- **Passed**: Step 1: Inspect the catalog\n"
                               "  - How: echo catalog\n"
                               "- **Passed**: journey:checkout\n"
                               "  - How: echo checkout\n")

        self.assertEqual(mergecheck.report_steps(self.item), [
            mergecheck.Step("verified", 1, "Inspect the catalog", "echo catalog", 678),
            mergecheck.Step("verified", 2, "journey:checkout", "echo checkout", 678),
        ])

    def test_driver_line_in_verifier_summary_cannot_schedule_a_driver(self):
        verified = verify.Verified.from_agent({
            "verdict": "pass",
            "summary": "Ordinary replay.\n\n- **Driver Passed**: journey:checkout\n  - How: exit 99",
            "checks": [{"what": "Inspect the catalog", "how": "echo catalog", "saw": "catalog",
                        "passed": True, "driver": True}],
        })
        steps = [mergecheck.Step("verified", 1, "Inspect the catalog", "echo catalog", 678)]
        self.save_report(self.report, verified)
        self.provenance["verified"]["checks"][0]["driver"] = True
        self.assertEqual(mergecheck.report_steps(self.item), steps)
        self.provenance.clear()
        self.assertEqual(mergecheck.report_steps(self.item), steps)

    def test_ordinary_only_startup_crash_records_a_regression_and_checks_the_batch(self):
        self.prepare_replay(None)
        with mock.patch.object(verify, "serving", side_effect=verify.ServerError("the start command exited 1")):
            code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("Product startup failed", finding["summary"])
        self.assertIn("Inspect the catalog", finding["summary"])
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [self.item["key"]])
        self.agent.assert_not_called()

    def test_ordinary_only_configured_probe_failure_records_a_regression_and_checks_the_batch(self):
        self.prepare_replay(None, probe_exit=1)

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("Product startup failed", finding["summary"])
        self.assertIn("Inspect the catalog", finding["summary"])
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [self.item["key"]])
        self.spawn.assert_called_once()
        self.agent.assert_not_called()

    def test_configured_probe_failure_before_drivers_preserves_the_ordinary_result(self):
        self.prepare_replay(127, probe_exit=1, grade={})

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("Product startup failed", finding["summary"])
        self.assertIn("Inspect the catalog", finding["summary"])
        self.assertNotIn("journey:checkout", finding["summary"])
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [item["key"] for item in self.items])
        self.assertEqual([call.args[0][-1] for call in self.spawn.call_args_list], ["exit 1", "exit 1"])
        self.agent.assert_not_called()

    def test_worktree_removal_failure_stops_publication_and_leaves_the_batch_unchecked(self):
        self.prepare_replay(None, cleanup_error=True, grade={
            "verdict": "fail", "summary": "Catalog regressed.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "empty", "passed": False}],
        })

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn("worktree removal failed", stderr)
        self.assertEqual(self.checked(), [])
        self.agent.assert_called_once()

    def test_malformed_ordinary_manifest_holds_without_a_finding_and_can_retry(self):
        check = {"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "empty", "passed": False}
        grade = {"verdict": "fail", "summary": "Catalog regressed.", "checks": []}
        self.prepare_replay(None, grade=grade)

        grade["checks"] = [check, {**check, "what": "Malformed"}]
        code, stdout, stderr = self.consume(self.items)
        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn("unknown or invalid step", stderr)
        self.assertEqual(self.checked(), [])

        grade.update(verdict="pass", checks=[{**check, "passed": True}])
        code, stdout, _ = self.consume([])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout), {"value": 1})
        self.assertEqual(self.checked(), [self.item["key"]])

    def test_driver_failure_and_independent_ordinary_failure_are_both_reported(self):
        marker = "synthetic private order details"
        self.prepare_replay(1, output=marker, grade={
            "verdict": "fail", "summary": "Catalog regressed.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "empty",
                        "passed": False, "cause": "change"}],
        })

        code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        self.assertEqual(self.checked(), [item["key"] for item in self.items])
        self.agent.assert_called_once()
        prompt = self.agent.call_args.args[2]
        self.assertIn("1. [ordinary step 1] Inspect the catalog: echo catalog", prompt)
        self.assertNotIn(marker, prompt + stdout)
        finding, metric = [json.loads(line) for line in stdout.splitlines()]
        self.assertIn("journey:checkout", finding["summary"])
        self.assertIn("Inspect the catalog", finding["summary"])
        self.assertEqual(metric, {"value": 0})

    def test_driver_block_still_reports_the_ordinary_failure_and_leaves_the_batch_unchecked(self):
        self.prepare_replay(127, grade={
            "verdict": "fail", "summary": "Catalog regressed.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "empty", "passed": False}],
        })
        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, mergecheck.INCOMPLETE_EXIT)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("Inspect the catalog", finding["summary"])
        self.assertNotIn("journey:checkout", finding["summary"])
        self.assertIn("journey:checkout", stderr)
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [])
        self.spawn.assert_called_once()
        self.agent.assert_called_once()

    def test_driver_and_ordinary_grader_each_see_their_own_seeded_state(self):
        self.prepare_replay(0, grade={
            "verdict": "pass", "summary": "Catalog checked.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "update catalog", "saw": "updated",
                        "passed": True}],
        })
        self.layer.setup.append("seed catalog")
        self.layer.verify.start = "serve catalog {scratch}"
        self.layer.verify.url = "http://localhost:{port}"
        phases, services = [], []
        grade, spawn = self.agent.side_effect, self.spawn.side_effect

        def setup(command, *_args, cwd, **_kwargs):
            self.assertEqual(command, "seed catalog")
            (cwd / "product.txt").write_text("seeded product")
            return SimpleNamespace(returncode=0)

        @contextmanager
        def serving(configured, cwd, *_args, attempt, **_kwargs):
            scratch_root = Path(attempt.root)
            self.assertEqual(configured.start, f"serve catalog {scratch_root}")
            (scratch_root / "catalog.txt").write_text("seeded scratch")
            services.append((cwd, scratch_root, configured.url))
            phases.append("start")
            yield configured.url
            phases.append("stop")

        def mutate_catalog(cwd, scratch_root, phase):
            phases.append(phase)
            state = [(cwd / "product.txt", "seeded product"), (scratch_root / "catalog.txt", "seeded scratch")]
            intact = all(path.read_text() == seed for path, seed in state)
            for path, _ in state:
                path.write_text(f"mutated by {phase}")
            return intact

        def mutate_as_grader(run, step, prompt, cwd, *, scratch, **kwargs):
            graded = grade(run, step, prompt, cwd, scratch=scratch, **kwargs)
            graded.structured["checks"][0]["passed"] = mutate_catalog(cwd, Path(scratch.root), "grade")
            return graded

        def mutate_as_driver(command, **kwargs):
            proc = spawn(command, **kwargs)
            scratch_root = Path(kwargs["env"][verify.scratch.ENV_NAME])
            proc.returncode = 0 if mutate_catalog(kwargs["cwd"], scratch_root, "driver") else 1
            return proc

        def scratch_attempt(_run, step, cwd, _folder):
            root = cwd / f"scratch-{step}"
            root.mkdir()
            return SimpleNamespace(root=str(root))

        self.agent.side_effect = mutate_as_grader
        self.spawn.side_effect = mutate_as_driver
        with (mock.patch.object(pipeline.environment, "sh", side_effect=setup),
              mock.patch.object(verify.scratch, "make", side_effect=scratch_attempt),
              mock.patch.object(verify.browser, "free_port", side_effect=[12000, 12001]),
              mock.patch.object(verify, "serving", side_effect=serving)):
            code, stdout, _ = self.consume(self.items)

        self.assertEqual(code, 0)
        self.assertEqual([json.loads(line) for line in stdout.splitlines()], [{"value": 1}])
        self.assertEqual(self.checked(), [item["key"] for item in self.items])
        self.assertEqual(phases, ["start", "driver", "stop", "start", "grade", "stop"])
        for driver_value, grader_value in zip(*services, strict=True):
            self.assertNotEqual(driver_value, grader_value)

    def test_driver_failure_and_hold_with_ordinary_pass_emit_a_failing_metric(self):
        marker = "private driver diagnostic"
        self.prepare_replay(1, later_drivers={"inventory": 127}, output=marker, grade={
            "verdict": "pass", "summary": "Catalog checked.",
            "checks": [{"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "catalog",
                        "passed": True}],
        })

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, mergecheck.INCOMPLETE_EXIT)
        finding, metric = map(json.loads, stdout.splitlines())
        self.assertIn("journey:checkout", finding["summary"])
        self.assertNotIn("Inspect the catalog", finding["summary"])
        self.assertIn("journey:inventory", stderr)
        self.assertNotIn(marker, stdout + stderr)
        self.assertEqual(metric, {"value": 0})
        self.assertEqual(self.checked(), [])

    def test_driver_failure_is_reported_while_ordinary_grader_holds_for_environment(self):
        marker = "synthetic private checkout failure"
        hold = "The catalog service is unavailable."
        self.prepare_replay(1, output=marker, grade={
            "verdict": "blocked", "summary": "Catalog could not be checked.", "blocked_by": hold, "checks": [],
        })

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, mergecheck.INCOMPLETE_EXIT)
        finding = json.loads(stdout)
        self.assertIn("journey:checkout", finding["summary"])
        self.assertIn("local merge-check record for replay-fixture", finding["summary"])
        self.assertIn(hold, stderr)
        self.assertNotIn(marker, stdout + stderr)
        self.assertEqual(self.checked(), [])
        self.assertEqual(json.loads((self.run_dir / "driver-failures.json").read_text()), {
            "2": {"what": "journey:checkout", "saw": f"exit 1: {marker}\n"},
        })
        local_summary = self.settle.call_args.kwargs["summary"]
        self.assertIn(hold, local_summary)
        self.assertIn(marker, local_summary)

    def test_ordinary_and_driver_holds_are_both_recorded_locally_without_a_metric(self):
        marker = "private driver startup details"
        hold = "The catalog service is unavailable."
        self.prepare_replay(127, output=marker, grade={
            "verdict": "blocked", "summary": "Catalog could not be checked.", "blocked_by": hold, "checks": [],
        })

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn(hold, stderr)
        self.assertNotIn(marker, stderr)
        self.assertEqual(self.checked(), [])
        local_summary = self.settle.call_args.kwargs["summary"]
        self.assertIn(hold, local_summary)
        self.assertIn(f"journey:checkout: exit 127: {marker}", local_summary)

    def test_malformed_manifest_row_prevents_publication_even_when_both_kinds_of_check_fail(self):
        check = {"what": "Step 1: Inspect the catalog", "how": "echo catalog", "saw": "empty", "passed": False}
        self.prepare_replay(1, grade={"verdict": "fail", "summary": "Catalog regressed.",
                                      "checks": [check, {**check, "what": "Malformed"}]})

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(stdout, "")
        self.assertIn("unknown or invalid step", stderr)
        self.assertEqual(self.checked(), [])
        self.spawn.assert_called_once()

    def test_driver_failure_with_an_unaccounted_ordinary_step_holds_without_a_finding(self):
        check = {"what": "Inspect the catalog", "how": "echo catalog", "saw": "catalog", "passed": True}
        self.prepare_replay(1, grade={"verdict": "fail", "summary": "Catalog failed.",
                                      "checks": [{**check, "what": "Step 1: Inspect the catalog", "passed": False}]})
        self.save_report(self.runs / "ordinary" / "verify.md", verify.Verified("pass", checks=[
            check, {**check, "what": "Inspect inventory", "how": "echo inventory", "saw": "inventory"},
        ]))

        code, stdout, stderr = self.consume(self.items)

        self.assertEqual(code, 1)
        self.assertEqual(self.checked(), [])
        self.assertIn("did not account for every manifest step", stderr)
        self.assertEqual(stdout, "")
        self.assertIn("2. [ordinary step 2] Inspect inventory", self.agent.call_args.args[2])


class NamedClassCheckTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.worktree = self.root / "work tree"
        self.worktree.mkdir()
        self.run_dir = self.root / "run"
        self.script = self.run_dir / "checks"
        self.config_file = self.root / "config.toml"
        self.started = self.root / "started"
        stand_in = self.root / "stand in.py"
        stand_in.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(sys.argv[1]).touch()\n"
            "print(json.dumps([os.getcwd(), *sys.argv[2:]]))\n"
        )
        self.command = shlex.join([sys.executable, str(stand_in), str(self.started)])

    def load_layer(self, command=None, *, other_check=False):
        source = '[checks]\nlint = "printf lint | cat"\n' if other_check else ""
        if command is not None:
            source += f"[targeted_commands]\nclasses = {json.dumps(command)}\n"
        self.config_file.write_text(source)
        return config.load_layer(self.root, source_file=self.config_file)

    def run_check(self, *args):
        return subprocess.run([self.script, *args], cwd=self.root, capture_output=True, text=True,
                              timeout=CHILD_HANG_TIMEOUT)

    def test_classes_passes_literal_arguments_in_the_worktree(self):
        fixture = self.worktree / "keep.txt"
        fixture.write_text("keep me")
        layer = self.load_layer(self.command, other_check=True)
        pipeline.check_script(self.run_dir, layer, self.worktree)

        result = self.run_check("classes", "test_a.B", "x; rm -rf .")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [str(self.worktree), "test_a.B", "x; rm -rf ."])
        self.assertEqual(list(self.worktree.iterdir()), [fixture])
        self.assertEqual(fixture.read_text(), "keep me")
        self.assertEqual(self.run_check("lint").stdout, "lint")

    def test_classes_rejects_invalid_arguments_before_execution(self):
        pipeline.check_script(self.run_dir, self.load_layer(self.command), self.worktree)
        for args in ((), ("--all",), ("",), ("test_a.B", "--all")):
            with self.subTest(args=args):
                result = self.run_check("classes", *args)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(f"usage: {self.script} classes", result.stderr)
                self.assertFalse(self.started.exists())

    def test_layer_refuses_a_shell_command_for_classes(self):
        for command in ("uv run python -m tests.parallel; echo x", "echo '$HOME'", "echo '# comment'", "echo x\necho y",
                        "echo 'unclosed", "", 123):
            with self.subTest(command=command), self.assertRaisesRegex(ValueError, r"targeted_commands\.classes"):
                self.load_layer(command)

    def job(self, layer):
        cfg = config.Config()
        repo = config.Repo("fixture", self.worktree)
        run = pipeline.Run("run", repo, self.run_dir, tracker=tracker.GitHubTracker(repo), tid="825", cfg=cfg,
                           layer=layer, overrides={"runner": "claude", "model": "claude-sonnet-4-6"},
                           writes_lines=False)
        checkout = workspace.Checkout("", "fixture/repo", self.worktree, self.worktree, "main")
        job = flows.Job(cfg, run, self.worktree, layer=layer, checkouts=[checkout])
        job.check_commands, job.check_rules = pipeline.check_script(self.run_dir, layer, self.worktree)
        return job

    def test_worker_prompts_only_advertise_the_classes_arm_when_configured(self):
        example = f"`{self.script} classes test_x.SomeTests`"
        original = "`uv run python -m tests.parallel test_x.SomeTests`"
        for command in (None, self.command):
            with self.subTest(configured=bool(command)):
                job = self.job(self.load_layer(command))
                build = job.brief.prompt("build", plan="", checks=job.checks, estimate=0, verify="")
                repair = job.brief.prompt("repair", plan="", source="", findings="", checks=job.checks)
                delegate = job.brief.prompt("delegate", goal="", context="", denied="")
                for rendered in (build, repair):
                    self.assertIn(example if command else original, rendered)
                    self.assertNotIn(original if command else example, rendered)
                self.assertEqual(example in delegate, bool(command))

    def test_claude_build_grants_the_check_script_rule_and_review_does_not(self):
        job = self.job(self.load_layer(self.command))
        model = "claude-sonnet-4-6"
        auth = accounts.Auth(mode="subscription", family="claude")
        route = routing.Candidate(order=0, model=model, runner="claude", provider="anthropic", credential="login",
                                  billing="subscription", tier="", position=0, requested=True, effort="",
                                  instructions=(), price=None, state="ready", detail="")
        picked = runner.Picked(route, auth, None, model, "", {auth}, None)
        reply = json.dumps({"type": "result", "structured_output": {"verdict": "approve", "problems": []}})
        completed = subprocess.CompletedProcess([], 0, reply, "")
        self.enterContext(mock.patch.object(paths, "RUNS_DIR", self.root))
        self.enterContext(mock.patch.object(config, "load", return_value=job.run.config))
        self.enterContext(mock.patch.object(pipeline, "check_lanes", return_value=[]))
        self.enterContext(mock.patch.object(pipeline.vault, "values", return_value=set()))
        self.enterContext(mock.patch.object(runner.run_store, "step_tries", return_value=0))
        self.enterContext(mock.patch.object(runner.devices_store, "clear_holds"))
        self.enterContext(mock.patch.object(record, "steps"))
        self.enterContext(mock.patch.object(runner.environment, "stored", return_value={}))
        self.enterContext(mock.patch.object(runner.jev, "ready", return_value=False))
        self.enterContext(mock.patch.object(runner, "pick", return_value=(picked, [])))
        stream = self.enterContext(mock.patch.object(claude.child, "stream", return_value=completed))
        self.enterContext(mock.patch.object(pipeline, "stage", return_value=pipeline.Staged(counts={"keep.txt": 1})))

        self.assertTrue(flows.build(job).passed)
        review = pipeline._review(replace(job.b, checkouts=[]), "", job.verified)

        self.assertEqual(review.verdict, "approve")
        build_call, review_call = stream.call_args_list
        build_args, review_args = build_call.args[0], review_call.args[0]
        build_allowed = build_args[build_args.index("--allowedTools") + 1:build_args.index("--disallowedTools")]
        review_allowed = review_args[review_args.index("--allowedTools") + 1:review_args.index("--disallowedTools")]
        self.assertIn(f"Bash({self.script} classes *)", build_allowed)
        self.assertFalse(any(str(self.script) in rule for rule in review_allowed))


class PromptSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.prompts = self.root / "arete" / "prompts"
        self.prompts.mkdir(parents=True)
        self.file = self.prompts / "x.md"
        self.file.write_text("a $one")
        self.enterContext(mock.patch.object(prompt_loader, "TEMPLATES", {}))

    def test_prompt_keeps_startup_template_after_edit(self):
        prompt_loader.load_templates(self.prompts)
        self.file.write_text("a $one $two")

        self.assertEqual(prompt_loader.prompt("x", self.prompts, one="1"), "a 1")

    def test_other_folder_reads_current_template_from_disk(self):
        other = self.root / "other"
        other.mkdir()
        file = other / "x.md"
        file.write_text("original $one")
        prompt_loader.load_templates(self.prompts)
        file.write_text("current $one")

        self.assertEqual(prompt_loader.template("x", other).template, "current $one")

    def test_undecodable_template_falls_back_to_disk(self):
        bad = self.prompts / "bad.md"
        bad.write_bytes(b"\xff")
        prompt_loader.load_templates(self.prompts)
        self.file.write_text("a $one $two")

        self.assertEqual(prompt_loader.prompt("x", self.prompts, one="1"), "a 1")
        with self.assertRaises(UnicodeDecodeError):
            prompt_loader.template("bad", self.prompts)
        bad.write_text("repaired")
        self.assertEqual(prompt_loader.template("bad", self.prompts).template, "repaired")

    def test_run_child_command_snapshots_templates(self):
        command = pipeline.adw_command("sample", "1")

        self.assertIn("codebase.load(templates=True)", command[3])

    def test_default_codebase_load_reads_templates_from_disk(self):
        with (mock.patch.multiple(codebase, CHECKOUT=self.root, STAMP="", RELEASE=""),
              mock.patch.object(codebase, "import_everything"),
              mock.patch.object(codebase, "head_and_dirt", return_value=("", False)),
              mock.patch.object(codebase.arete, "IMPORTED_NS", self.file.stat().st_mtime_ns),
              mock.patch.object(paths, "PROMPTS_DIR", self.prompts)):
            codebase.load()

        self.file.write_text("a $one $two")
        self.assertEqual(prompt_loader.template("x", self.prompts).template, "a $one $two")

    def test_inventory_digest_changes_when_prompt_changes(self):
        with mock.patch.object(codebase, "CHECKOUT", self.root):
            before, _ = codebase.inventory()
            self.file.write_text("a $one $two")
            after, _ = codebase.inventory()

        self.assertNotEqual(before, after)

    def test_template_change_during_codebase_load_triggers_reload(self):
        def import_during_deploy():
            self.file.write_text("deployed $one")

        with (mock.patch.multiple(codebase, CHECKOUT=self.root, STAMP="", RELEASE=""),
              mock.patch.object(codebase, "import_everything", side_effect=import_during_deploy),
              mock.patch.object(codebase, "head_and_dirt", return_value=("", False)),
              mock.patch.object(codebase.arete, "IMPORTED_NS", self.file.stat().st_mtime_ns),
              mock.patch.object(paths, "PROMPTS_DIR", self.prompts),
              mock.patch.dict(os.environ, {codebase.RELOADS: "0"}),
              mock.patch.object(codebase, "reload") as reload):
            codebase.load(templates=True)

        reload.assert_called_once_with(1)
        self.file.write_text("later $one $two")
        self.assertEqual(prompt_loader.prompt("x", self.prompts, one="1"), "deployed 1")


class MissingPromptInputsTests(unittest.TestCase):
    message = "prompt x: missing inputs: two"

    def test_prompt_reports_missing_inputs_as_value_error(self):
        with TemporaryDirectory(ignore_cleanup_errors=True) as directory:
            folder = Path(directory)
            (folder / "x.md").write_text("a $one $two")

            with self.assertRaises(prompt_loader.MissingInputs) as raised:
                prompt_loader.prompt("x", folder, one="1")

        self.assertEqual(str(raised.exception), self.message)
        self.assertIsInstance(raised.exception, ValueError)

    def scratch_state(self):
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True))).resolve()
        self.enterContext(mock.patch.multiple(paths, STATE_DIR=root, DB_FILE=root / "arete.db",
                                             RUNS_DIR=root / "runs", LOCKS_DIR=root / "locks",
                                             WORKTREES_DIR=root / "worktrees", LOG_DIR=root / "logs"))
        with redirect_stdout(StringIO()):
            db.migrate()
        return root

    def worker_start(self, error, run=None):
        if run is None:
            self.scratch_state()
            run = SimpleNamespace(id=self.id())
        controller = object.__new__(orchestration.Controller)
        controller.run = run
        controller.lease = ledger.acquire(controller.run.id, "", {})
        controller.perform = mock.Mock(side_effect=error)
        controller.persist = mock.Mock()
        version = ledger.snapshot(controller.lease)["version"]
        turn = ledger.begin(controller.lease, {}, 1)
        action, = ledger.accept(controller.lease, turn, version, {"calls": [{"op": "worker.start", "args": {}}]}, 1)
        return controller, action

    def assert_failed_action(self, controller, action, error):
        saved, = ledger.actions(controller.lease)
        self.assertEqual((saved["id"], saved["state"], saved["result"]["error"]), (action["id"], "failed", str(error)))
        line, = orchestration.run_lines.read(controller.run.id)
        self.assertEqual((line["event"], line["action"], line["op"], line["state"]),
                         ("action", action["id"], "worker.start", "failed"))

    def test_dispatch_records_and_reraises_missing_inputs(self):
        error = prompt_loader.MissingInputs(self.message)
        controller, action = self.worker_start(error)

        with self.assertRaises(prompt_loader.MissingInputs) as raised:
            controller.dispatch(action)

        self.assertIs(raised.exception, error)
        self.assert_failed_action(controller, action, error)

    def test_dispatch_records_and_returns_plain_value_error(self):
        error = ValueError("a dependency has not succeeded")
        controller, action = self.worker_start(error)

        self.assertIs(controller.dispatch(action), error)
        self.assert_failed_action(controller, action, error)

    def test_missing_inputs_is_an_engine_crash(self):
        self.assertEqual(pipeline.crash_failure(prompt_loader.MissingInputs(self.message)),
                         {"class": "environment", "reason": "engine-crash"})

    def test_scheduled_zte_worker_start_persists_engine_crash(self):
        from arete import zte
        from arete.store import zte as zte_store

        root = self.scratch_state()
        repo = config.Repo("fixture", root, parts=[config.Part("", "owner/fixture")])
        cfg = config.Config(repos=[repo])
        deadline = util.iso(util.now() + timedelta(minutes=10))
        reserved = zte_store.reserve("fixture-policy", repo.name, "a" * 40, deadline,
                                     "Fixture ZTE task", "fix", "Fixture ZTE specification", {"task_version": 1})
        grant = zte_store.transition(reserved, "dispatching")
        from arete.store import tasks as task_store

        slot_lock = pipeline.run_store.run_lock("slot", task=task_store.parse_task_num(grant.task))

        def drive(flow):
            self.assertTrue(util.lock_is_held(slot_lock))
            controller, action = self.worker_start(prompt_loader.MissingInputs(self.message), flow.ctx.run)
            return controller.dispatch(action)

        script = pipeline.Script("orchestrate", drive)
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        with (mock.patch.object(config, "load", return_value=cfg),
              mock.patch.multiple(zte, INTERLOCK="fixture-zte", PAUSE_FILE=root / "pause"),
              mock.patch.object(zte, "admit_run", return_value=grant),
              mock.patch.object(zte, "require_launch_base"),
              mock.patch.object(zte, "active"),
              mock.patch.object(zte, "task_version", return_value=grant.data["task_version"]),
              mock.patch.multiple(pipeline.scratch, process_ids=dict, service_labels=dict, RUN_BASELINES={}, RUN_LABELS={}),
              principals.acting("rule:poll"), redirect_stdout(StringIO())):
            result = pipeline.run_issue(repo.name, grant.task, script=script)

        self.assertNotEqual(result, 0)
        saved, = pipeline.run_store.ticket_runs(repo.name, grant.task)
        self.assertEqual(zte_store.find(grant.task).data["run"], saved["id"])
        self.assertEqual(saved["status"], "failed")
        self.assertEqual(json.loads(saved["failure"] or "{}"), {"class": "environment", "reason": "engine-crash"})
        self.assertFalse(util.lock_is_held(slot_lock))


class ReviewRepairPromptTests(unittest.TestCase):
    brief = prompt_loader.Brief("fixture", "test checkout", "#817", "Review and repair", "Cover analogous paths.")

    def test_review_checks_and_reports_analogous_paths_before_holding(self):
        rendered = self.brief.prompt("review", plan="", checks="", evidence="", compare="", diff="", earlier="")
        blockers = rendered.split("## Blockers\n", 1)[1].split("\n## Notes", 1)[0]
        blockers = " ".join(blockers.split())
        self.assertIn(
            "Before holding on a blocker, check every other path in this diff where the same kind of problem can occur.",
            blockers,
        )
        self.assertIn("List each failing path as its own blocker in the same review.", blockers)

    def test_repair_fixes_and_names_analogous_paths_within_scope(self):
        rendered = self.brief.prompt("repair", plan="", source="fixture", findings="Fix the named path.", checks="")
        rules = rendered.split("## Rules\n", 1)[1].split("\n## What to return", 1)[0]
        rules = " ".join(rules.split())
        self.assertIn(
            "fix the named path and every other path in the change where the same problem occurs.",
            rules,
        )
        self.assertIn("These fixes are part of what the finding asks.", rules)
        self.assertIn("Name each extra path you fixed in the summary.", rules)
        self.assertIn("Keep all other changes within what the findings ask. No scope growth", rules)


class ReviewScopePromptTests(unittest.TestCase):
    def setUp(self):
        brief = prompt_loader.Brief("fixture", "test checkout", "#824", "Review scope", "Review the stated scope.")
        self.rendered = brief.prompt("review", plan="", checks="", evidence="", compare="abc1234", diff="", earlier="")

    def test_regression_uses_the_starting_commit(self):
        blockers = self.rendered.split("## Blockers\n", 1)[1].split("\n## Notes", 1)[0]
        blockers = " ".join(blockers.split())
        self.assertIn("`regression`: something that worked on abc1234, the commit this change starts from", blockers)
        self.assertIn(
            "A case that worked in an earlier revision of this PR is a regression only if it also worked on abc1234.",
            blockers,
        )

    def test_unnamed_cases_and_existing_command_gaps_are_major_notes(self):
        notes = self.rendered.split("## Notes\n", 1)[1].split("\n## Evidence", 1)[0]
        major = " ".join(notes.split("- `major`: ", 1)[1].split("\n- `minor`:", 1)[0].split())
        self.assertIn(
            "A defect involving a form of a configured value, an input shape, or a runner the issue does not name "
            "is a note unless a Done when line names it.",
            major,
        )
        self.assertIn("A gap that the same command also encounters on abc1234 is a note.", major)


class ReviewTests(unittest.TestCase):
    BLOCKER: ClassVar[dict] = {"file": "notes.txt", "problem": "fixture blocker", "severity": "blocker", "category": "issue"}

    def test_approved_diff_blocker_requires_a_changed_base_dependency(self):
        patches = {
            "approved": "diff --git a/notes.txt b/notes.txt\n--- a/notes.txt\n+++ b/notes.txt\n@@ -1 +1 @@\n-old\n+new\n",
            "base": "diff --git a/api.txt b/api.txt\n--- a/api.txt\n+++ b/api.txt\n@@ -1,2 +1 @@\n-removed\n same\n",
        }
        attribution = {"part": "approved", "file": "notes.txt", "line": 1,
                       "dependency": "The PR uses the removed API."}
        for side, verdict in (("before", "request_changes"), ("after", "approve")):
            with self.subTest(side=side):
                cause = {**attribution, "base_change": {"file": "api.txt", "line": 1, "side": side}}
                problems = catch_up_problems([{**self.BLOCKER, "attribution": cause}], patches)
                review = Review.judged({"problems": problems}, [], [], {})
                self.assertEqual(review.verdict, verdict)

    def test_security_blocker_cannot_be_waived(self):
        blocker = {**self.BLOCKER, "category": "security"}
        result = Review.judged({"summary": "Waived.", "problems": [],
                                "earlier": [{"id": "B1", "status": "waived", "why": "out of scope"}]},
                               [blocker], [], {})
        self.assertFalse(result.approved())
        self.assertEqual(result.blocking()[0]["status"], "open")

    def test_unanswered_earlier_blocker_stays_open(self):
        result = Review.judged({"summary": "Fine.", "problems": []}, [self.BLOCKER], [], {})
        self.assertFalse(result.approved())
        self.assertEqual(result.blocking()[0]["id"], "B1")

    def test_severity_outside_the_scale_still_blocks(self):
        result = Review.judged({"summary": "Fine.", "problems": [{**self.BLOCKER, "severity": "Critical"}]}, [], [], {})
        self.assertFalse(result.approved())
        self.assertEqual(len(result.blocking()), 1)

    def test_review_answer_without_a_problems_list_does_not_approve(self):
        build = SimpleNamespace(run=mock.Mock(), brief=mock.Mock(), report="", checkouts=[],
                                staged=SimpleNamespace(patch=""), ws=None, read_bash=[],
                                repair_commands=dict, repair_feedback=str)
        build.brief.prompt.return_value = "review prompt"
        build.run.agent.return_value = SimpleNamespace(ok=True, structured={"verdict": "approve", "summary": "Fine."})
        with mock.patch.object(pipeline, "compare_with_fork", return_value=""):
            result = pipeline._review(build, "", mock.Mock())
        self.assertFalse(result.approved())
        self.assertTrue(result.failed)


class MinerGitHubTransportTests(unittest.TestCase):
    def test_miner_and_pipeline_merges_use_the_arete_gh_login(self):
        repo, head, base = "example/arete", "b" * 40, "a" * 40
        commands = [
            ["gh", "api", "user"],
            ["gh", "pr", "merge", "8", "--repo", repo, "--squash", "--match-head-commit", head],
            ["gh", "api", "-X", "PUT", f"repos/{repo}/pulls/9/merge", "--input", "-"],
        ]
        replies = [subprocess.CompletedProcess(cmd, 0, body, "") for cmd, body in
                   zip(commands, ['{"login":"operator"}', "", '{"merged":true}'], strict=True)]
        with mock.patch.object(util, "sh_with_network", side_effect=replies) as transport, \
                mock.patch.object(gh, "merge_readiness", return_value=("", "")):
            self.assertEqual(gh.me.__wrapped__(), "operator")
            gh.pr_squash(repo, 8, head)
            self.assertEqual(gh.pr_merge_auto(repo, 9, head, "main", base), "")
        self.assertEqual([call.args[0] for call in transport.call_args_list], commands)
        for call in transport.call_args_list:
            self.assertNotIn("env", call.kwargs)
            self.assertIsNone(call.kwargs["cwd"])


class EvalOverlayCopyTests(unittest.TestCase):
    def test_mixed_comparison_copies_local_agents_file_into_both_arms(self):
        root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        repo = config.Repo("arete", root / "repo")
        cfg = config.Config(repos=[repo])
        repo.layer_dir.mkdir(parents=True)
        (repo.path / evals.LAYER_CONFIG).write_text('[setup]\ncopy = ["AGENTS.md"]\n')
        local_rules = "Local agent instructions\n"
        (repo.path / "AGENTS.md").write_text(local_rules)
        base, head = "a" * 40, "b" * 40
        rules = {base: b"Base Claude instructions", head: b"Candidate Claude instructions"}
        prepared = {}
        task = evals.Task("fixture", "Fixture", "Build it")

        def suite(cfg, repo, source, tasks, tag, prompts):
            checkout = root / tag
            checkout.mkdir()
            evals.prepare(repo, source, checkout, mock.Mock())
            self.assertEqual(source.ref, prompts.commit)
            self.assertEqual((checkout / "CLAUDE.md").read_bytes(), rules[source.ref])
            prepared[source.ref] = checkout
            result = evals.TaskResult(task.name, passed=True, graded=True, base_commit=base,
                                      context_sha="fixture", prompts_used={"build.md"})
            return evals.Arm(tag, [result])

        def records(args, cwd):
            if args[:2] == ["ls-tree", "-r"]:
                return [f"100644 blob {args[2]}\tCLAUDE.md"]
            return []

        with (
            mock.patch.multiple(evals, commit_overlay=mock.DEFAULT, run_suite=suite,
                                paired_tasks=mock.Mock(return_value=[task]),
                                export_prompts=lambda repo, ref, dest: {"build.md": ref.encode()}),
            mock.patch.object(evals.Source, "read", lambda source, name: rules[source.ref]),
            mock.patch.object(util, "git_records", side_effect=records),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
        ):
            comparison = evals.compare_prompts(cfg, repo, base, head, harness=["CLAUDE.md"])

        self.assertTrue(comparison.complete, comparison.markdown)
        self.assertEqual(set(prepared), {base, head})
        for ref, checkout in prepared.items():
            with self.subTest(ref=ref):
                copied = checkout / "AGENTS.md"
                self.assertTrue(copied.is_file())
                self.assertEqual(copied.read_text(), local_rules)


class MinerLifecycleTests(unittest.TestCase):
    BASE = "a" * 40
    HEAD = "b" * 40
    UPDATED = "c" * 40
    BRANCH = "arete/miner-20261120"
    URL = "https://github.com/example/arete/pull/8"
    PROMPT = "arete/prompts/build.md"

    def setUp(self):
        self.repo = config.Repo("arete", Path("."), github="example/arete")
        self.cfg = config.Config(repos=[self.repo])
        self.url = self.URL
        self.base_name = "main"
        self.base = self.BASE
        self.head = self.HEAD
        self.status = "success"
        self.labels = {miner.MINER_LABEL}
        self.reported_ci_head = ""
        self.ci_app = gh.GITHUB_ACTIONS_APP_ID
        self.behind = False
        self.merged = False
        self.during_merge = lambda: None

        class _ResettingCalls(list):
            def clear(self):
                super().clear()
                with db.tx() as conn:
                    conn.execute("DELETE FROM outbox")

        self.calls = _ResettingCalls()
        self.comments = {}
        self.ci_reads = []
        self.prs = []
        self.stored = []
        self.root = Path(self.enterContext(TemporaryDirectory(ignore_cleanup_errors=True)))
        self.enterContext(support.workspace_state(self.root))
        db.migrate()
        from arete import outbox

        real_post_feedback = miner.post_eval_feedback
        real_eval_pr = miner.eval_pr

        def post_feedback_and_flush(*a, **kw):
            res = real_post_feedback(*a, **kw)
            outbox.send_due()
            return res

        def eval_pr_and_flush(*a, **kw):
            res = real_eval_pr(*a, **kw)
            outbox.send_due()
            return res

        self.enterContext(mock.patch.object(miner, "post_eval_feedback", side_effect=post_feedback_and_flush))
        self.enterContext(mock.patch.object(miner, "eval_pr", side_effect=eval_pr_and_flush))
        self.layer = config.RepoLayer(self.root, trust_level="automerge")
        self.load_layer = config.load_layer
        self.enterContext(mock.patch.object(config, "load_layer", return_value=self.layer))
        self.enterContext(mock.patch.multiple(
            gh, gh_json=self.github_read, gh=self.github_write, me=lambda: "operator",
        ))
        self.git_mock = self.enterContext(mock.patch.object(miner, "git", side_effect=self.git))
        self.enterContext(mock.patch.object(miner.paths, "RUNS_DIR", self.root / "runs"))
        self.enterContext(mock.patch.object(util, "repo_lock", return_value=nullcontext()))
        self.enterContext(mock.patch.object(util, "git_records", return_value=["M", self.PROMPT]))
        self.diff = self.enterContext(mock.patch.object(diffguard, "between", return_value=diffguard.Diff({self.PROMPT: 2})))
        self.compare_prompts = evals.compare_prompts
        self.eval = self.enterContext(mock.patch.object(evals, "compare_prompts",
                                                        return_value=evals.Comparison("eval table", complete=True)))
        self.proposals = self.enterContext(mock.patch.object(miner.drafts, "set_miner_status_by_pr",
                                                             side_effect=self.forget_applied))
        self.enterContext(mock.patch.object(miner.drafts, "miner_drafts", side_effect=lambda **kw: self.stored))
        self.enterContext(mock.patch.object(miner.drafts, "add_miner_draft", side_effect=self.store_applied))

    def store_applied(self, run_id, proposal, *, state="valid", pr_url="", decline_reason="", c=None):
        if state == "valid" and pr_url:
            self.stored.append({**proposal, "pr_url": pr_url})
        return len(self.stored)

    def forget_applied(self, url, state, *, reason=None):
        self.stored = [p for p in self.stored if p["pr_url"] != url]

    def github_read(self, args, **kwargs):
        if args[:2] == ["repo", "view"]:
            self.assertEqual(args[2], self.repo.github)
            return {"defaultBranchRef": {"name": self.base_name}}
        if args[:2] == ["api", f"repos/{self.repo.github}/issues?state=open&labels=arete-miner&per_page=100"]:
            self.assertEqual(args[2:], ["--paginate", "--slurp"])
            return [self.prs]
        if args[:3] == ["pr", "view", self.url]:
            return {"state": "MERGED" if self.merged else "OPEN"}
        if args == ["api", f"repos/{self.repo.github}/issues/8/comments?per_page=100", "--paginate", "--slurp"]:
            return [list(self.comments.values())]
        if args == ["api", f"repos/{self.repo.github}/pulls/8"]:
            return {"state": "open", "draft": False, "user": {"login": "operator"}, "body": "Why: fixes the cited failure.",
                    "labels": [{"name": label} for label in self.labels],
                    "base": {"sha": self.base, "ref": self.base_name},
                    "head": {"sha": self.head, "ref": self.BRANCH, "repo": {"full_name": self.repo.github}}}
        self.fail(f"Unexpected GitHub read {args}")

    def github_write(self, args, **kwargs):
        if args == ["api", "--method", "POST", f"repos/{self.repo.github}/issues/8/comments", "--input", "-"]:
            self.assertTrue(kwargs["write"])
            raw = kwargs["input"]
            self.assertIsInstance(raw, gh.Outgoing)
            body = json.loads(raw)["body"]
            comment_id = len(self.comments) + 1
            self.comments[comment_id] = {"id": comment_id, "user": {"login": "operator"}, "body": body}
            self.calls.append(("comment", self.url, body))
            return json.dumps({"id": comment_id, "html_url": f"{self.url}#issuecomment-{comment_id}"})
        if args == ["pr", "comment", self.url, "--body-file", "-"]:
            self.assertTrue(kwargs["write"])
            body = kwargs["input"]
            self.assertIsInstance(body, gh.Outgoing)
            comment_id = len(self.comments) + 1
            self.comments[comment_id] = {"id": comment_id, "user": {"login": "operator"}, "body": body}
            self.calls.append(("comment", self.url, body))
            return f"{self.url}#issuecomment-{comment_id}"
        if args[:3] == ["api", "-X", "PATCH"]:
            self.assertTrue(kwargs["write"])
            self.assertIsInstance(kwargs["input"], gh.Outgoing)
            comment_id = int(args[3].rsplit("/", 1)[1])
            self.assertEqual(args[3:], [f"repos/{self.repo.github}/issues/comments/{comment_id}", "--input", "-"])
            body = json.loads(kwargs["input"])["body"]
            self.comments[comment_id]["body"] = body
            self.calls.append(("edit-comment", comment_id, body))
            return ""
        checks = f"repos/{self.repo.github}/commits/{self.head}/check-runs?check_name=arete-checks&filter=latest&per_page=100"
        if args == ["api", checks]:
            self.assertFalse(kwargs["retry"])
            self.ci_reads.append(self.head)
            runs = [{"head_sha": self.reported_ci_head or self.head, "name": miner.MINER_CHECK, "app": {"id": self.ci_app},
                     "status": "in_progress" if self.status == "pending" else "completed", "conclusion": self.status}]
            return json.dumps({"check_runs": [] if self.status == "missing" else runs})
        if args == ["api", "-X", "PUT", f"repos/{self.repo.github}/pulls/8/update-branch", "--input", "-"]:
            self.assertTrue(kwargs["write"])
            self.calls.append(("update", json.loads(kwargs["input"])))
            self.head = self.UPDATED
            self.behind = False
            return ""
        if args == ["pr", "merge", "8", "--repo", self.repo.github, "--squash", "--match-head-commit", self.head]:
            self.assertTrue(kwargs["write"])
            self.during_merge()
            self.calls.append(("merge", self.head))
            self.merged = True
            return ""
        if args[:4] == ["pr", "edit", self.url, "--add-label"]:
            self.labels.add(args[4])
        if args[:2] in (["pr", "close"], ["label", "create"], ["pr", "edit"]):
            self.calls.append(tuple(args))
            return ""
        self.fail(f"Unexpected GitHub write {args}")

    def git(self, args, cwd, **kw):
        self.assertEqual(cwd, self.repo.path)
        if args[0] == "fetch":
            return ""
        if args == ["rev-parse", f"origin/{self.base_name}", f"origin/{self.BRANCH}"]:
            return f"{self.base}\n{self.head}\n"
        if args == ["merge-base", self.base, self.head]:
            return ("e" * 40 if self.behind else self.base) + "\n"
        if args[0] == "show":
            return "Rules for ${goal}"
        self.fail(f"Unexpected Git command {args}")

    def decide(self):
        from arete import outbox

        res = miner.decide_pr(self.cfg, "min-test", self.repo, self.url)
        outbox.send_due()
        return res

    def run_miner(self, *, proposals=(), dry_run=False, apply=True, apply_repo=None, jev_ready=False):
        from arete import outbox

        self.enterContext(mock.patch.multiple(
            miner, collect=mock.DEFAULT, collect_runs=mock.DEFAULT,
            render_events=mock.DEFAULT, proposal_status=mock.DEFAULT,
        ))
        miner.collect.return_value = [{"items": [], "cwd": "", "session": "fake"}] if proposals else []
        miner.collect_runs.return_value = [], 0
        miner.render_events.return_value = ""
        miner.proposal_status.return_value = "pending", ""
        self.enterContext(mock.patch.object(miner.auditor, "latest_findings", return_value="(none)"))
        self.enterContext(mock.patch.object(miner.jev, "ready", return_value=jev_ready))
        self.enterContext(mock.patch.object(miner.runner, "run", return_value=SimpleNamespace(
            ok=True, cost_usd=0, structured={"proposals": list(proposals)}, error="", paid_usd=0,
        )))
        self.enterContext(mock.patch.object(miner.record, "settle"))
        if apply_repo is None:
            fake_prep = miner.PreparedRepoPR(
                repo=self.repo,
                base=self.base_name,
                branch=self.BRANCH,
                head=self.head,
                lease=self.base,
                title="docs(harness)",
                body="body",
                labels=(miner.MINER_LABEL,),
                landed=list(proposals),
                existing_url=self.url,
            )
            with (
                mock.patch.object(miner, "prepare_repo_change", return_value=fake_prep),
                mock.patch.object(outbox, "deliver_now", return_value={"state": "sent", "sent_url": self.url}),
            ):
                res = miner._run(self.cfg, "min-test", dry_run=dry_run, apply=apply)
        else:
            res = miner._run(self.cfg, "min-test", dry_run=dry_run, apply=apply)
        outbox.send_due()
        return res

    def test_fresh_pr_merges_at_the_checked_head_without_moving_checkout_or_blocking_admission(self):
        class ReachedPipelineStart(Exception):
            pass

        proposal = {"repo": "arete", "layer": "repo", "file": self.PROMPT, "change": "fix prompt"}
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        self.repo.parts = [config.Part("", self.repo.github)]
        self.layer.factory_path = "classic"
        self.enterContext(support.workspace_state(self.root))
        db.migrate()

        from arete.store import tasks as task_store

        miner_tid = task_store.task_add(self.repo.name, "Miner admission fixture")

        def start_pipeline():
            with self.assertRaises(ReachedPipelineStart):
                pipeline.run_issue(self.repo.name, miner_tid)

        with (
            mock.patch.multiple(pipeline.scratch, process_ids=set, service_labels=set),
            mock.patch.object(config, "load", return_value=self.cfg),
            mock.patch.object(pipeline, "pending_feedback", return_value=[]),
            mock.patch.multiple(pipeline.run_store, newest_whole_run=mock.Mock(return_value=None),
                                ticket_runs=mock.Mock(return_value=[]), ticket_runs_marked_running=mock.Mock(return_value=[]),
                                newest_live_whole_run=mock.Mock(return_value=None)),
            mock.patch.object(pipeline.slots, "slots_free_to_start", return_value=1),
            mock.patch.object(pipeline.slots.RunSlot, "hold") as hold_slot,
            mock.patch.object(pipeline.record, "start", side_effect=ReachedPipelineStart) as start,
            mock.patch.object(util, "write_bytes_atomic") as receipt,
        ):
            self.during_merge = start_pipeline
            self.assertEqual(self.run_miner(proposals=[proposal]), 0)
            hold_slot.assert_called_once()
            self.assertEqual(start.call_args.args, ("pipeline",))
            self.assertEqual(start.call_args.kwargs["issue"], miner_tid)
            receipt.assert_not_called()
        self.eval.assert_called_once_with(self.cfg, self.repo, self.BASE, self.HEAD)
        self.assertEqual(self.ci_reads, [self.HEAD])
        self.assertEqual(self.calls[-1], ("merge", self.HEAD))
        self.assertEqual({call.args[0][0] for call in self.git_mock.call_args_list}, {"fetch", "rev-parse", "merge-base", "show"})
        self.proposals.assert_called_once_with(self.URL, "active")

    def test_previous_pr_is_decided_on_noop_run(self):
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        self.assertEqual(self.run_miner(), 0)
        miner.runner.run.assert_not_called()
        self.assertEqual(self.calls[-1], ("merge", self.HEAD))

    def test_deferred_pr_is_retried_on_a_later_run(self):
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        self.status = "pending"
        self.eval.return_value = evals.Comparison("| pending eval table |", complete=True)
        self.assertEqual(self.run_miner(), 0)
        self.assertFalse(self.merged)
        self.status = "success"
        self.eval.return_value = evals.Comparison("| latest eval table |", complete=True)
        self.assertEqual(self.run_miner(), 0)
        self.assertTrue(self.merged)
        self.assertEqual(self.ci_reads, [self.HEAD, self.HEAD])
        self.assertEqual([call[0] for call in self.calls], ["comment", "edit-comment", "merge"])
        self.assertEqual(list(self.comments), [1])
        self.assertIn("| latest eval table |", self.comments[1]["body"])
        self.assertNotIn("pending eval table", self.comments[1]["body"])

    def test_dry_run_leaves_stale_pr_untouched(self):
        self.prs = [{"createdAt": util.iso(util.now() - timedelta(days=3)), "url": self.URL}]
        self.assertEqual(self.run_miner(dry_run=True), 0)
        self.assertFalse(self.calls)
        self.eval.assert_not_called()

    def test_behind_pr_updates_and_only_reads_the_new_head_ci_next_run(self):
        self.behind = True
        self.assertEqual(self.decide(), "branch update requested")
        self.assertEqual(self.calls, [("update", {"expected_head_sha": self.HEAD})])
        self.eval.assert_not_called()
        self.assertEqual(self.ci_reads, [])
        self.reported_ci_head = self.HEAD
        self.assertIn("does not have a passing", self.decide())
        self.assertEqual(self.ci_reads, [self.UPDATED])
        self.assertFalse(self.merged)
        self.reported_ci_head = ""
        self.assertEqual(self.decide(), "merged")
        checked = mock.call(self.cfg, self.repo, self.BASE, self.UPDATED)
        self.assertEqual(self.eval.call_args_list, [checked, checked])
        self.assertEqual(self.calls[-1], ("merge", self.UPDATED))

    def test_lowered_trust_while_inspecting_a_behind_pr_prevents_branch_update(self):
        self.behind = True

        def inspect_diff(*args, **kwargs):
            self.layer.trust_level = "pr"
            return self.diff.return_value

        self.diff.side_effect = inspect_diff
        self.assertIn("trust", self.decide())
        self.assertEqual(self.calls, [])
        self.assertEqual(self.ci_reads, [])
        self.eval.assert_not_called()

    def test_pending_missing_or_failing_ci_posts_eval_feedback_without_a_decision(self):
        self.eval.return_value = evals.Comparison("eval table", regressions=["`regressed-task`"], complete=True)
        with mock.patch.object(miner, "judge_prompts") as judge:
            for status in ("pending", "failure", "missing"):
                with self.subTest(status=status):
                    self.status = status
                    self.calls.clear()
                    self.comments.clear()
                    self.ci_reads.clear()
                    self.assertIn("does not have a passing", self.decide())
                    self.assertEqual(self.ci_reads, [self.HEAD])
                    self.assertEqual([call[0] for call in self.calls], ["comment"])
                    self.assertIn("eval table", self.calls[0][2])
                    self.assertNotIn("Closing", self.calls[0][2])
                    self.assertIn("does not have a passing", self.decide())
                    self.assertEqual(self.ci_reads, [self.HEAD, self.HEAD])
                    self.assertEqual([call[0] for call in self.calls], ["comment"])
            judge.assert_not_called()
        self.proposals.assert_not_called()

    def test_a_check_with_the_same_name_from_a_different_app_does_not_count(self):
        self.ci_app += 1
        self.assertIn("does not have a passing", self.decide())
        self.assertEqual(self.ci_reads, [self.HEAD])
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.proposals.assert_not_called()

    def test_oversized_pr_stays_open(self):
        self.diff.return_value = diffguard.Diff({self.PROMPT: miner.MAX_MINER_DIFF + 1})
        self.assertIn("over the", self.decide())
        self.eval.assert_not_called()
        self.assertEqual(self.calls, [])

    def use_global_repo(self):
        self.repo = config.Repo("shared", Path("."), github="example/skills")
        self.cfg = config.Config(repos=[self.repo], global_repo=self.repo.name)
        self.url = "https://github.com/example/skills/pull/8"

    def test_global_rule_in_skill_diff_requires_approval_at_apply(self):
        self.use_global_repo()
        skill = "skills/example/SKILL.md"
        proposal = {"repo": self.repo.name, "layer": "global", "file": skill}
        mixed = self.diff.return_value = diffguard.Diff({skill: 2, miner.GLOBAL_RULES: 1})
        for resume in (False, True):
            with self.subTest(resume=resume), mock.patch.object(
                gh, "open_pr_url", return_value=self.url if resume else ""
            ), mock.patch.multiple(
                miner.workspace, make_worktree=mock.Mock(return_value=self.root), remove_worktree=mock.DEFAULT,
            ), mock.patch.object(miner, "apply_in", return_value=Result(ok=True)), mock.patch.object(
                diffguard, "stage", return_value=diffguard.Diff({skill: 2}) if resume else mixed,
            ), mock.patch.object(util, "git_as_owner") as commit, mock.patch.object(
                miner, "git", return_value=f"{self.BASE}\n",
            ) as git:
                self.diff.reset_mock()
                self.assertEqual(miner.apply_repo(self.cfg, "min-test", self.repo, [proposal], self.BRANCH), ("", [], ""))
                commit.assert_not_called()
                if resume:
                    git.assert_called_once_with(["merge-base", "origin/main", "HEAD"], self.root)
                    self.diff.assert_called_once_with(self.root, "--cached", self.BASE,
                                                      deny=diffguard.ALWAYS_DENY, moves=True)
                else:
                    git.assert_not_called()
        self.assertFalse(self.calls)

    def test_global_rules_prs_stay_open_for_owner_review(self):
        self.use_global_repo()
        self.prs = [{"html_url": self.url, "pull_request": {}}]
        self.behind = True
        with mock.patch.object(evals, "compare_harness") as harness:
            for trust, files in (("pr", {}), ("automerge", {"skills/example/SKILL.md": 2})):
                with self.subTest(trust=trust):
                    self.layer.trust_level = trust
                    self.labels = {miner.MINER_LABEL}
                    self.calls.clear()
                    self.diff.return_value = diffguard.Diff({miner.GLOBAL_RULES: 1, **files})
                    self.assertEqual(self.run_miner(), 0)
                    self.assertEqual(self.labels, {miner.MINER_LABEL, miner.REVIEW_LABEL})
                    self.assertEqual([call[:2] for call in self.calls], [("label", "create"), ("pr", "edit")])
                    self.assertIn("awaiting human review", self.decide())
            harness.assert_not_called()
        self.assertFalse(self.merged)
        self.assertEqual(self.ci_reads, [])
        self.proposals.assert_not_called()

    def test_global_skill_uses_its_own_paired_evals_and_ci_before_jev(self):
        self.use_global_repo()
        self.repo.layer = self.root / "shared-layer"
        (self.repo.layer / "evals").mkdir(parents=True)
        (self.repo.layer / "evals" / "global-task.toml").write_text('prompt = "Build it"\ncheck = "check behavior"\n')
        self.cfg.repos.append(config.Repo("arete", self.root, github="example/arete", mine=False))
        self.layer.required_check = {"context": "skills-ci", "app_id": 123}
        skill = "skills/example/SKILL.md"
        helper = "skills/example/helper.md"
        self.repo.path = self.root / "shared"
        stale = self.repo.path / helper
        stale.parent.mkdir(parents=True)
        stale.write_text("old helper")
        self.layer.copy = [f"./{helper}"]
        trees = {self.BASE: {skill: "base skill", helper: "current helper"},
                 self.HEAD: {skill: "candidate skill", helper: "current helper"}}
        self.diff.return_value = diffguard.Diff({skill: 2})
        self.prs = [{"html_url": self.url, "pull_request": {}}]
        graded = []

        def read(args, **kwargs):
            commit = f"repos/{self.repo.github}/commits/{self.HEAD}"
            if args == ["api", f"{commit}/check-runs?filter=latest&per_page=100", "--paginate", "--slurp"]:
                self.ci_reads.append(self.HEAD)
                return [{"check_runs": [{"head_sha": self.HEAD, "name": "skills-ci", "app": {"id": 123},
                                         "status": "completed" if self.status == "success" else "in_progress",
                                         "conclusion": self.status}]}]
            if args == ["api", f"{commit}/statuses?per_page=100", "--paginate", "--slurp"]:
                return [[]]
            return self.github_read(args, **kwargs)

        def records(args, cwd):
            if args[:2] == ["ls-tree", "-r"]:
                self.assertEqual(cwd, self.repo.path)
                return [f"100644 blob {args[2]}\t{name}" for name in trees[args[2]]]
            self.assertEqual(args, ["ls-files"])
            return []

        def git(args, cwd, **kwargs):
            if args[0] == "diff":
                self.assertEqual(args[3:6], [self.BASE, self.HEAD, "--"])
                self.assertEqual(args[-1], f":(literal){skill}")
                return "-base skill\n+candidate skill\n"
            return self.git(args, cwd, **kwargs)

        def suite(cfg, repo, source, tasks, tag, prompts):
            self.assertIs(repo, self.repo)
            task, = tasks
            self.assertEqual((task.name, task.base), ("global-task", self.BASE))
            trial = f"{tag}-{len(graded)}"
            run = evals.EvalRun(id=trial, repo=repo, dir=self.root / trial, task=task.name, trial=trial,
                                writes_lines=False)
            run.call_kw = mock.Mock(return_value={})
            run.gate = mock.Mock(return_value=(True, "checks passed"))
            run.agent = mock.Mock(return_value=Result(ok=True, structured={}))
            result = evals.run_task(cfg, source, task, prompts, run)
            self.assertTrue(result.graded and result.passed, result.why)
            self.assertEqual([call.args[0] for call in run.agent.call_args_list], ["plan", "build"])
            return evals.Arm(tag, [result])

        def checkout(path, base, wt):
            wt.mkdir(parents=True)
            return base

        def check(cmd, cfg, repo, *, cwd, timeout):
            self.assertIs(repo, self.repo)
            self.assertEqual(cmd, "check behavior")
            graded.append(((cwd / skill).read_text(), (cwd / helper).read_text()))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        compare_harness = evals.compare_harness

        def compare(*args):
            report = compare_harness(*args)
            self.assertTrue(report.complete)
            self.assertEqual(report.unmeasured, [skill])
            return report

        with (
            mock.patch.object(gh, "gh_json", side_effect=read),
            mock.patch.object(config, "load", return_value=self.cfg),
            mock.patch.multiple(evals, compare_harness=compare, run_suite=suite, git=mock.Mock(return_value=self.BASE),
                                suites=mock.DEFAULT, fetch_origin=mock.DEFAULT, checkout_without_origin_refs=checkout,
                                commit_overlay=mock.DEFAULT),
            mock.patch.object(paths, "WORKTREES_DIR", self.root / "eval-worktrees"),
            mock.patch.object(evals.Source, "read", lambda source, name: trees[source.ref][name].encode()),
            mock.patch.object(util, "git_records", side_effect=records),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(miner, "git", side_effect=git),
            mock.patch.object(miner.vault, "hidden", side_effect=str),
            mock.patch.object(evals.environment, "sh", side_effect=check),
            mock.patch.object(jev, "ask_many", return_value=[jev.Reply()]),
            mock.patch.object(jev, "ask") as ask,
        ):
            self.status = "pending"
            proposal = {"repo": self.repo.name, "layer": "global", "file": skill, "change": "fix skill"}
            self.assertEqual(self.run_miner(proposals=[proposal], jev_ready=True), 0)
            self.assertFalse(self.merged)
            ask.assert_not_called()

            self.status = "success"
            for verdict in (False, True):
                with self.subTest(verdict=verdict):
                    ask.return_value = jev.Reply({"fix": jev.Answer(verdict, 1.0, {"yes": float(verdict)})})
                    self.assertEqual(self.run_miner(jev_ready=True), 0)
                    evidence = json.loads(ask.call_args.args[0])
                    self.assertEqual(evidence[skill], "-base skill\n+candidate skill\n")
                    self.assertIn(f"JEV answered {'yes' if verdict else 'no'}", self.comments[1]["body"])
                    self.assertEqual(self.merged, verdict)
                    self.assertEqual(miner.REVIEW_LABEL in self.labels, not verdict)
                    if not verdict:
                        self.assertIn("awaiting human review", self.decide())
                        self.labels.remove(miner.REVIEW_LABEL)
            self.assertEqual(ask.call_count, 2)
            evals.suites.assert_not_called()
        self.eval.assert_not_called()
        self.assertEqual(self.ci_reads, [self.HEAD] * 3)
        self.assertEqual(graded, [("base skill", "current helper"), ("candidate skill", "current helper")] * 3)
        self.assertEqual(stale.read_text(), "old helper")
        self.assertEqual(self.calls[-1], ("merge", self.HEAD))
        self.proposals.assert_called_once_with(self.url, "active")

    def test_head_or_base_change_during_evals_holds(self):
        for field in ("head", "base"):
            with self.subTest(field=field):
                self.head, self.base = self.HEAD, self.BASE

                def change(*args):
                    setattr(self, field, self.UPDATED)
                    return evals.Comparison("eval table", complete=True)

                self.eval.side_effect = change
                self.assertIn("changed during evals", self.decide())
        self.assertEqual(self.calls, [])

    def test_lowered_trust_during_evals_or_jev_prevents_pr_writes(self):
        self.repo.layer = self.root
        trust_file = self.root / "config.toml"

        def lower_trust(result):
            def finish(*args):
                trust_file.write_text('[trust]\nlevel = "pr"\n')
                return result

            return finish

        reports = (
            evals.Comparison("eval table", complete=True),
            evals.Comparison("eval table", regressions=["`regressed-task`"]),
            evals.Comparison("eval table", incomplete=["`unfinished-task`"]),
        )
        with mock.patch.object(config, "load_layer", wraps=self.load_layer):
            for report in reports:
                with self.subTest(report=report):
                    trust_file.write_text('[trust]\nlevel = "automerge"\n')
                    self.eval.side_effect = lower_trust(report)
                    self.assertIn("trust", self.decide())
                    self.assertEqual(self.calls, [])
            self.eval.side_effect = None
            self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
            for approved in (True, False):
                with self.subTest(approved=approved), mock.patch.object(
                    miner, "judge_prompts", side_effect=lower_trust((approved, "JEV verdict")),
                ) as judge:
                    trust_file.write_text('[trust]\nlevel = "automerge"\n')
                    self.assertIn("trust", self.decide())
                    judge.assert_called_once()
                    self.assertEqual(self.calls, [])
        self.proposals.assert_not_called()

    def test_lowered_trust_after_comment_prevents_the_next_pr_write(self):
        self.repo.layer = self.root
        trust_file = self.root / "config.toml"
        post = gh.api_create_comment

        def comment(*args):
            res = post(*args)
            trust_file.write_text('[trust]\nlevel = "pr"\n')
            return res

        for report, verdict in (
            (evals.Comparison("eval table", complete=True), None),
            (evals.Comparison("eval table", regressions=["`regressed-task`"]), None),
            (evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True), False),
        ):
            with self.subTest(report=report), mock.patch.object(gh, "api_create_comment", side_effect=comment) as posted, \
                    mock.patch.object(miner, "judge_prompts", return_value=(verdict, "JEV verdict")), \
                    mock.patch.object(config, "load_layer", wraps=self.load_layer):
                self.comments.clear()
                self.calls.clear()
                trust_file.write_text('[trust]\nlevel = "automerge"\n')
                self.eval.return_value = report
                self.assertIn("trust", self.decide())
                posted.assert_called_once()
                self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.proposals.assert_not_called()

    def test_lowered_trust_during_label_creation_prevents_labeling_the_pr(self):
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)

        def ensure_label(*args, **kwargs):
            self.layer.trust_level = "pr"
            return ""

        with mock.patch.object(gh, "ensure_label", side_effect=ensure_label) as ensured, \
                mock.patch.object(miner, "judge_prompts", return_value=(False, "JEV answered no.")):
            self.assertIn("trust", self.decide())
        ensured.assert_called_once()
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.assertEqual(self.labels, {miner.MINER_LABEL})
        self.proposals.assert_not_called()

    def test_head_change_during_ci_check_prevents_a_close_comment(self):
        self.eval.return_value = evals.Comparison("Eval table", regressions=["`regressed-task`"], complete=True)

        def passes(*args):
            self.head = self.UPDATED
            return True

        with mock.patch.object(gh, "actions_check_passed", side_effect=passes) as ci:
            self.assertIn("changed during the CI check", self.decide())
        ci.assert_called_once_with(self.repo.github, self.HEAD, miner.MINER_CHECK)
        self.assertEqual(self.calls, [])

    def test_confirmed_regression_closes_with_table_even_when_another_eval_is_incomplete(self):
        def suite(cfg, repo, source, tasks, tag, prompts):
            on_base = prompts.commit == self.BASE
            self.assertEqual(source.ref, "")
            return evals.Arm(tag, [evals.TaskResult(task, passed, base_commit=self.BASE, context_sha="harness",
                                                  graded=True, prompts_used={"build.md"},
                                                  required_behavior_failed=not passed)
                                   for task, passed in (("regressed-task", on_base), ("improved-task", not on_base))]
                             + [evals.TaskResult("unavailable-task", passed=on_base, graded=on_base,
                                                 base_commit=self.BASE, context_sha="harness")])

        self.eval.side_effect = self.compare_prompts
        export = mock.Mock(side_effect=lambda repo, ref, dest: {"build.md": ref.encode()})
        with mock.patch.multiple(evals, export_prompts=export, suites=lambda cfg: [self.repo],
                                 paired_tasks=lambda *args: [evals.Task("fixture", "Fixture", "fixture")],
                                 run_suite=suite), mock.patch.object(util, "lock", return_value=nullcontext(True)):
            self.assertIn("closed", self.decide())
        self.assertEqual([call.args[1] for call in export.call_args_list], [self.BASE, self.HEAD])
        reason, table = self.calls[0][2].split("\n\n", 1)
        self.assertIn("regressed-task", reason)
        self.assertNotIn("improved-task", reason)
        self.assertIn("| all | 2/3 | 1/3 |", table)
        self.assertIn("Incomplete eval tasks: `unavailable-task`", table)
        self.assertEqual(self.calls[1], ("pr", "close", self.URL))
        self.assertFalse(self.merged)
        self.proposals.assert_called_once_with(self.URL, "declined", reason="closed for an eval regression")

    def test_mixed_pr_closes_for_external_regression_with_both_edits_in_place(self):
        self.repo.path = self.root / "arete"
        config.load_layer.side_effect = self.load_layer
        external = config.Repo("external", self.root / "external", public=True)
        self.cfg.repos.append(external)
        external_base = "d" * 40
        harness = "CLAUDE.md"
        instructions = {self.BASE: "Base rules allow the default setting.",
                        self.HEAD: "Candidate rules allow the default setting."}
        external_rules = "Keep the custom setting."
        build_prompts = {self.BASE: "Preserve the custom setting.", self.HEAD: "Use the default setting."}
        self.diff.return_value = diffguard.Diff({self.PROMPT: 2, harness: 2})
        self.eval.side_effect = self.compare_prompts
        for repo in self.cfg.repos:
            eval_dir = repo.layer_dir / "evals"
            eval_dir.mkdir(parents=True)
            verify_step = 'verify = "Exercise the behavior"\n' if repo == self.repo else ""
            (eval_dir / f"{repo.name}-task.toml").write_text('prompt = "Build it"\ncheck = "assert behavior"\n'
                                                           + verify_step)
        (self.repo.path / evals.LAYER_CONFIG).write_text(
            '[trust]\nlevel = "automerge"\n[verify]\nnotes = "Operator grading instructions"\n')
        (external.path / harness).write_text(external_rules)

        def records(args, cwd):
            if args[:2] == ["ls-tree", "-r"]:
                self.assertEqual(cwd, self.repo.path)
                return [f"100644 blob {self.BASE}\t{harness}"]
            if args == ["ls-files"]:
                return []
            if args[:1] == ["ls-files"]:
                return [f".agents/evals/{cwd.name}-task.toml"] if args[-1] == evals.EVALS else [harness]
            return ["M", self.PROMPT, "M", harness]

        def export(repo, ref, dest):
            dest.mkdir(parents=True)
            (dest / "plan.md").write_text("Plan it")
            build = build_prompts[ref].encode()
            (dest / "build.md").write_bytes(build)
            return {"build.md": build}

        read_file = evals.Source.read

        def read(source, name):
            if source.ref:
                self.assertEqual(name, harness)
                return instructions[source.ref].encode()
            return read_file(source, name)

        def checkout(path, base, wt):
            self.assertEqual(base, external_base if path == external.path else self.BASE)
            wt.mkdir(parents=True)
            return base

        def git(args, cwd, **kwargs):
            if args[:2] == ["rev-parse", "--verify"]:
                self.assertEqual(args[2], "origin/main^{commit}" if cwd == external.path else f"{self.BASE}^{{commit}}")
                return external_base if cwd == external.path else self.BASE
            return ""

        ran = []
        graded = []

        def grade(cfg, run, layer, wt, title, ask, steps, timeout):
            self.assertEqual(layer.verify.notes, "Operator grading instructions")
            self.assertEqual(steps, "Exercise the behavior")
            graded.append((wt / harness).read_text())
            return verify.Verified("pass")

        def suite(cfg, repo, source, tasks, tag, prompts):
            task, = tasks
            run = evals.EvalRun(id=tag, repo=repo, dir=self.root / tag, task=task.name, trial=tag)
            run.call_kw = mock.Mock(return_value={})
            run.gate = mock.Mock(return_value=(True, "checks passed"))

            def agent(step, text, wt, **kwargs):
                if step == "build":
                    self.assertIn(build_prompts[prompts.commit], text)
                    setting = "default" if build_prompts[self.HEAD] in text else "custom"
                    (wt / "setting.txt").write_text(setting)
                return Result(ok=True, structured={})

            def check(cmd, cfg, repo, *, cwd, timeout):
                self.assertEqual(cmd, "assert behavior")
                rules = (cwd / harness).read_text()
                setting = (cwd / "setting.txt").read_text()
                failed = rules == external_rules and setting != "custom"
                ran.append((repo.name, rules, setting, not failed))
                return SimpleNamespace(returncode=int(failed), stdout="", stderr="")

            run.agent = agent
            with mock.patch.object(evals.environment, "sh", side_effect=check):
                result = evals.run_task(cfg, source, task, prompts, run)
            self.assertTrue(result.graded, result.why)
            return evals.Arm(tag, [result])

        with (
            mock.patch.multiple(evals, export_prompts=export, run_suite=suite, fetch_origin=mock.DEFAULT,
                                git=git, checkout_without_origin_refs=checkout, commit_overlay=mock.DEFAULT,
                                grade=grade),
            mock.patch.object(evals.Source, "read", read),
            mock.patch.object(util, "git_records", side_effect=records),
            mock.patch.object(evals.paths, "WORKTREES_DIR", self.root / "eval-worktrees"),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
        ):
            self.assertEqual(self.decide(), "closed for an eval regression")
        self.assertEqual(graded, [instructions[self.BASE], instructions[self.HEAD]])
        self.assertEqual(ran, [
            ("arete", instructions[self.BASE], "custom", True),
            ("arete", instructions[self.HEAD], "default", True),
            ("external", external_rules, "custom", True),
            ("external", external_rules, "default", False),
        ])
        self.assertIn("`external-task` in external", self.calls[0][2].split("\n\n", 1)[0])
        self.assertEqual(self.calls[1], ("pr", "close", self.URL))

    def test_out_of_scope_prs_receive_no_actions(self):
        self.behind = True
        for extra in ("arete/pipeline.py", "arete/prompts/fix.md", evals.LAYER_CONFIG, ".agents/evals/task.toml"):
            with self.subTest(extra=extra):
                self.diff.return_value = diffguard.Diff({self.PROMPT: 2, extra: 1})
                self.assertIn("outside", self.decide())
        self.diff.return_value = diffguard.Diff({self.PROMPT: 2})
        self.cfg.global_repo = self.cfg.arete_repo
        self.assertIn("outside", self.decide())
        self.cfg.global_repo = "shared"
        self.layer.trust_level = "pr"
        self.assertIn("outside", self.decide())
        self.assertEqual(self.calls, [])
        self.assertEqual(self.ci_reads, [])
        self.eval.assert_not_called()

    def test_published_out_of_scope_heads_get_feedback_and_swept_prs_do_not(self):
        self.repo.layer = self.root / "layer"
        (self.repo.layer / "evals").mkdir(parents=True)
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        for name, trust, mixed, expected in (
            ("arete", "automerge", True, ["eval table", "suite results"]),
            ("arete", "pr", False, ["eval table", "suite results"]),
            ("other", "pr", False, ["suite results"]),
            ("shared", "pr", False, []),
        ):
            with self.subTest(name=name, trust=trust, mixed=mixed), \
                    mock.patch.object(evals, "compare", return_value="suite results") as suite, \
                    mock.patch.object(miner, "judge_prompts") as judge:
                self.calls.clear()
                self.eval.reset_mock()
                self.head = self.HEAD
                self.cfg.global_repo = "shared"
                self.repo.name = name
                self.layer.trust_level = trust
                files = {self.PROMPT: 2, ".agents/evals/task.toml": 1} if mixed else {self.PROMPT: 2}
                self.diff.return_value = diffguard.Diff(files)
                proposal = {"repo": name, "layer": "repo", "file": self.PROMPT, "change": "fix prompt"}
                self.assertEqual(self.run_miner(proposals=[proposal]), 0)
                self.head = self.UPDATED
                self.assertEqual(self.run_miner(proposals=[proposal]), 0)
                self.assertEqual(self.run_miner(), 0)
                self.assertEqual([call[0] for call in self.calls], ["comment"] * (2 * len(expected)))
                self.assertEqual([call[2].split("\n\n")[0] for call in self.calls], expected * 2)
                if name == "arete":
                    self.assertEqual(self.eval.call_args_list, [
                        mock.call(self.cfg, self.repo, self.BASE, head, fork=self.BASE)
                        for head in (self.HEAD, self.UPDATED)
                    ])
                else:
                    self.eval.assert_not_called()
                if expected:
                    self.assertEqual(suite.call_args_list, [mock.call(name, head) for head in (self.HEAD, self.UPDATED)])
                else:
                    suite.assert_not_called()
                judge.assert_not_called()
        self.assertEqual(self.ci_reads, [])
        self.proposals.assert_not_called()

    def test_apply_publishes_an_in_repo_eval_task_edit_for_human_review(self):
        self.repo.path = self.root
        task_file = self.repo.layer_dir / "evals" / "example.toml"
        task_file.parent.mkdir(parents=True)
        task_file.write_text('prompt = "Try the behavior"\n')
        relative = task_file.relative_to(self.repo.path).as_posix()
        staged = diffguard.Diff({relative: 2})
        proposal = {"repo": self.repo.name, "layer": "repo", "file": relative, "change": "fix eval task",
                    "why": "Exercise the required behavior.", "confidence": 0.9}
        wt = self.root / "miner-wt"
        self.diff.return_value = staged
        self.eval.return_value = evals.Comparison("")

        from arete import send_push

        def apply_git(args, cwd, **kwargs):
            if cwd == wt and args == ["rev-parse", "HEAD"]:
                return self.UPDATED
            return self.git(args, cwd, **kwargs)

        def push_branch(cfg, *, repo_name, branch, head, lease="", use_lease=True, **kw):
            self.assertEqual((branch, head, use_lease), (self.BRANCH, self.UPDATED, True))
            self.head = head
            return head

        with (
            mock.patch.multiple(gh, open_pr_url=mock.Mock(return_value=""), prs=mock.Mock(return_value=[]),
                                ensure_label=mock.DEFAULT, pr_create=mock.Mock(return_value=self.URL)),
            mock.patch.multiple(miner.workspace, make_worktree=mock.Mock(return_value=wt),
                                remove_worktree=mock.DEFAULT, remote_head=mock.Mock(return_value=self.HEAD)),
            mock.patch.object(miner, "miner_branch", return_value=self.BRANCH),
            mock.patch.object(miner, "apply_in", return_value=Result(ok=True)),
            mock.patch.object(miner, "git", side_effect=apply_git),
            mock.patch.object(send_push, "push_pr_branch", side_effect=push_branch) as pushed_branch,
            mock.patch.object(diffguard, "stage", return_value=staged),
            mock.patch.object(util, "git_records", return_value=["M", relative]),
            mock.patch.object(util, "git_as_owner") as commit,
            mock.patch.object(evals, "compare", return_value="suite results") as suite,
            mock.patch.object(miner, "public_wording_refusal", return_value=""),
        ):
            self.assertEqual(miner.proposal_status(self.cfg, proposal, []), ("pending", ""))
            self.assertEqual(self.run_miner(proposals=[proposal], apply_repo=miner.apply_repo), 0)
            commit.assert_called_once()
            self.assertEqual(commit.call_args.args[1], wt)
            pushed_branch.assert_called_once()
            owner = miner.workspace.make_worktree.call_args.kwargs["owner"]
            miner.workspace.remove_worktree.assert_called_once_with(self.repo, wt, owner=owner)
            gh.pr_create.assert_called_once()
            self.assertEqual(gh.pr_create.call_args.args[:3], (self.repo.github, self.BRANCH, "main"))
            self.assertEqual(gh.pr_create.call_args.kwargs["labels"], [miner.MINER_LABEL])
            suite.assert_called_once_with(self.repo.name, self.UPDATED)
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.assertIn("suite results", self.calls[0][2])
        self.assertEqual(self.ci_reads, [])
        self.proposals.assert_not_called()

    def test_prompt_comparison_uses_working_copy_harness_for_both_arms(self):
        self.repo.path = self.root
        config.load_layer.side_effect = self.load_layer
        task_file = ".agents/evals/local-task.toml"
        path = self.root / task_file
        path.parent.mkdir(parents=True)
        path.write_text('prompt = "Run the locally configured task"\nverify = "Try the behavior"\n')
        local_settings = b'[trust]\nlevel = "automerge"\n[verify]\nnotes = "operator verify settings"\n'
        (self.root / evals.LAYER_CONFIG).write_bytes(local_settings)
        local_harness = {
            ".agents/expertise.md": "Operator expertise",
            "CLAUDE.md": "Operator project instructions",
            ".claude/commands/check.md": "Operator Claude command",
            ".claude/skills/local/SKILL.md": "Operator Claude skill",
            "skills/local/SKILL.md": "Operator shared skill",
        }
        deleted_skill = "skills/deleted/SKILL.md"
        base_harness = {
            ".agents/expertise.md": "Committed expertise",
            "CLAUDE.md": "Committed project instructions",
            deleted_skill: "Committed skill the operator deleted",
            evals.LAYER_CONFIG: '[verify]\nnotes = "config from the checkout"\n',
            ".agents/evals/base-only.toml": 'prompt = "Committed eval task"\n',
        }
        for rel, content in local_harness.items():
            f = self.root / rel
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(content)
        skill_link = ".claude/skills/alias/SKILL.md"
        (self.root / skill_link).parent.mkdir(parents=True)
        (self.root / skill_link).symlink_to("../../../skills/local/SKILL.md")
        self.eval.side_effect = self.compare_prompts
        arms = []

        def export(repo, ref, dest):
            dest.mkdir(parents=True)
            (dest / "plan.md").write_text("Plan with $expertise")
            build = f"Build from {ref} with $expertise"
            (dest / "build.md").write_text(build)
            return {"build.md": build.encode()}

        def records(args, cwd):
            if args == ["ls-files"]:
                return list(base_harness)
            if args[-2:] == ["--", evals.EVALS]:
                self.assertEqual(cwd, self.repo.path)
                return [task_file, ".agents/evals/base-only.toml"]
            if args[:1] == ["ls-files"]:
                self.assertEqual(cwd, self.repo.path)
                self.assertEqual(args[-2:], ["--", "."])
                return list(dict.fromkeys((*base_harness, *local_harness, skill_link, task_file)))
            self.assertEqual(args, ["diff", "--name-status", "--no-renames", self.BASE, self.HEAD])
            return ["M", self.PROMPT]

        def suite(cfg, repo, source, tasks, tag, prompts):
            self.assertEqual(source.ref, "")
            self.assertEqual([(task.name, task.base) for task in tasks], [("local-task", self.BASE)])
            task, = tasks
            run_dir = self.root / tag
            run = evals.EvalRun(id=tag, repo=repo, dir=run_dir, task=task.name, trial=tag)
            run.call_kw = mock.Mock(return_value={})
            run.agent = mock.Mock(side_effect=[Result(ok=True, structured={}), Result(ok=True)])
            run.gate = mock.Mock(return_value=(True, "checks passed"))
            result = evals.run_task(cfg, source, task, prompts, run)
            self.assertTrue(result.graded, result.why)
            self.assertIn(f"Build from {prompts.commit} with Operator expertise", run.agent.call_args.args[1])
            arms.append(result)
            return evals.Arm(tag, [result])

        def checkout(repo_path, base, wt):
            self.assertEqual(base, self.BASE)
            for rel, content in base_harness.items():
                dest = wt / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(content)
            (wt / deleted_skill).with_name(".gitkeep").touch()
            return self.BASE

        def grade(work, step, kind, *, role, goal):
            self.assertEqual(work.layer.verify.notes, "operator verify settings")
            self.assertEqual(work.layer.config_file.read_bytes(), local_settings)
            for rel, content in local_harness.items():
                self.assertEqual((work.ws / rel).read_text(), content)
            self.assertTrue((work.ws / skill_link).is_symlink())
            self.assertEqual((work.ws / skill_link).read_text(), local_harness["skills/local/SKILL.md"])
            self.assertFalse((work.ws / deleted_skill).exists())
            self.assertFalse((work.ws / ".agents/evals/base-only.toml").exists())
            self.assertEqual(goal, "Try the behavior")
            return verify.Verified("pass")

        with (
            mock.patch.multiple(
                evals, export_prompts=export, git=mock.Mock(return_value=self.BASE), run_suite=suite,
                fetch_origin=mock.DEFAULT, checkout_without_origin_refs=checkout, commit_overlay=mock.DEFAULT,
                use_product=mock.Mock(side_effect=grade),
            ),
            mock.patch.object(util, "git_records", side_effect=records),
            mock.patch.object(evals.vault, "hidden", side_effect=str),
            mock.patch.object(evals.paths, "WORKTREES_DIR", self.root / "eval-worktrees"),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(miner, "judge_prompts") as judge,
        ):
            self.assertEqual(self.decide(), "merged")
            self.assertEqual(evals.use_product.call_count, 2)
            judge.assert_not_called()
        self.assertEqual(self.calls[-1], ("merge", self.HEAD))
        self.assertTrue(arms[0].context_sha)
        self.assertEqual(arms[0].context_sha, arms[1].context_sha)
        self.assertEqual((self.root / evals.LAYER_CONFIG).read_bytes(), local_settings)

    def test_changed_incomplete_tasks_update_one_comment_and_keep_private_tasks_hidden(self):
        private = config.Repo("private-project", self.root)
        tasks = {self.repo.name: [evals.Task("busy-task", "Public task", "fixture")],
                 private.name: [evals.Task("secret-task", "Private task", "fixture")]}
        self.eval.side_effect = self.compare_prompts
        export = mock.Mock(side_effect=lambda repo, ref, dest: {"build.md": ref.encode()})
        with (
            mock.patch.multiple(evals, export_prompts=export, suites=lambda cfg: [self.repo, private],
                                paired_tasks=lambda repo, base: tasks[repo.name], run_suite=mock.DEFAULT),
            mock.patch.object(util, "lock", return_value=nullcontext(False)),
            mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")) as judge,
        ):
            self.assertIn("incomplete", self.decide())
            original = self.comments[1]["body"]
            self.comments = {99: {"id": 99, "user": {"login": "reviewer"}, "body": original}, **self.comments}
            tasks[self.repo.name] = [evals.Task("next-task", "Another public task", "fixture")]
            tasks[private.name] = [evals.Task("other-secret", "Another private task", "fixture")]
            self.assertIn("incomplete", self.decide())
            self.assertIn("incomplete", self.decide())
            self.base = self.UPDATED
            self.assertIn("incomplete", self.decide())
            evals.run_suite.assert_not_called()
            self.assertEqual(judge.call_count, 4)
        self.assertEqual(self.ci_reads, [self.HEAD] * 4)
        self.assertEqual([call[0] for call in self.calls], ["comment", "edit-comment", "edit-comment"])
        self.assertEqual([call[1] for call in self.calls[1:]], [1, 1])
        self.assertIn("`next-task`", self.calls[1][2])
        self.assertIn(f"Base `{self.UPDATED}`", self.comments[1]["body"])
        self.assertEqual(self.comments[99]["body"], original)
        for name, body in (("busy-task", original), ("next-task", self.comments[1]["body"])):
            self.assertIn(f"Incomplete eval tasks were `{name}` in arete, private repo 1 (1 task).", body)
            self.assertIn("its evals were already running", body)
            for hidden in ("secret-task", "other-secret", "private-project"):
                self.assertNotIn(hidden, body)
        self.assertNotIn("busy-task", self.comments[1]["body"])
        self.proposals.assert_not_called()

    def test_completed_comparison_replaces_incomplete_feedback_on_the_same_head(self):
        for status, base in (("failure", self.BASE), ("failure", self.UPDATED), ("success", self.BASE)):
            with self.subTest(status=status, base=base):
                self.calls.clear()
                self.comments.clear()
                self.ci_reads.clear()
                self.status = status
                self.base = self.BASE
                self.eval.return_value = evals.Comparison("partial table", incomplete=["`first-task`"])
                self.decide()
                self.assertIn("Incomplete eval tasks were `first-task`", self.comments[1]["body"])

                self.base = base
                self.eval.return_value = evals.Comparison("complete table", complete=True)
                decision = self.decide()
                self.assertEqual(self.ci_reads, [self.HEAD, self.HEAD])
                self.assertEqual(list(self.comments), [1])
                body = self.comments[1]["body"]
                self.assertIn("complete table", body)
                self.assertIn(f"Base `{base}`, head `{self.HEAD}`.", body)
                self.assertNotIn("first-task", body)
                self.assertIn("Incomplete eval tasks: none.", body)
                self.assertEqual(self.calls[1], ("edit-comment", 1, body))
                if status == "success":
                    self.assertEqual(decision, "merged")
                    self.assertEqual(self.calls[2:], [("merge", self.HEAD)])
                else:
                    self.assertIn("does not have a passing", decision)
                    self.assertIn("does not have a passing", self.decide())
                    self.assertEqual([call[0] for call in self.calls], ["comment", "edit-comment"])
                    self.proposals.assert_not_called()

    def test_completed_comparison_refreshes_the_original_comment_after_a_branch_update(self):
        self.eval.return_value = evals.Comparison("partial table", incomplete=["`first-task`"])
        self.assertEqual(self.decide(), "the eval comparison is incomplete")
        original = self.comments[1]["body"]
        self.assertIn("Incomplete eval tasks were `first-task`", original)

        self.base = "d" * 40
        self.behind = True
        self.assertEqual(self.decide(), "branch update requested")
        self.assertEqual(self.calls[1:], [("update", {"expected_head_sha": self.HEAD})])
        self.assertEqual(self.comments[1]["body"], original)
        self.assertEqual(self.ci_reads, [self.HEAD])

        self.eval.return_value = evals.Comparison("complete table", complete=True)
        self.assertEqual(self.decide(), "merged")
        self.assertEqual(self.eval.call_args_list, [mock.call(self.cfg, self.repo, self.BASE, self.HEAD),
                                                    mock.call(self.cfg, self.repo, self.base, self.UPDATED)])
        self.assertEqual(self.ci_reads, [self.HEAD, self.UPDATED])
        self.assertEqual(list(self.comments), [1])
        body = self.comments[1]["body"]
        self.assertIn(f"Base `{self.base}`, head `{self.UPDATED}`.", body)
        self.assertIn("complete table", body)
        self.assertNotIn("first-task", body)
        self.assertIn("Incomplete eval tasks: none.", body)
        self.assertEqual(self.calls[2:], [("edit-comment", 1, body), ("merge", self.UPDATED)])

    def test_lowered_trust_during_comment_lookup_prevents_editing_eval_feedback(self):
        self.eval.return_value = evals.Comparison("eval table", incomplete=["`first-task`"])
        self.assertIn("incomplete", self.decide())
        original = self.comments[1]["body"]
        self.eval.return_value = evals.Comparison("eval table", incomplete=["`second-task`"])
        find_comment = gh.find_own_pr_comment

        def find_and_lower_trust(*args):
            self.layer.trust_level = "pr"
            return find_comment(*args)

        with mock.patch.object(gh, "find_own_pr_comment", side_effect=find_and_lower_trust):
            self.assertIn("trust", self.decide())
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.assertEqual(self.comments[1]["body"], original)

    def test_multipart_suite_defers_only_when_it_has_eval_tasks(self):
        self.repo.layer = self.root / "arete-layer"
        multipart = config.Repo("multipart", self.root, layer=self.root / "multipart-layer", public=True,
                                parts=[config.Part("frontend", "example/frontend")])
        self.cfg.repos.append(multipart)
        for repo in self.cfg.repos:
            (repo.layer_dir / "evals").mkdir(parents=True)
        (self.repo.layer_dir / "evals" / "measured.toml").write_text('prompt = "Try the behavior"\n')

        def suite(cfg, repo, source, tasks, tag, prompts):
            self.assertEqual(repo, self.repo)
            return evals.Arm(tag, [evals.TaskResult(task.name, passed=True, graded=True, base_commit=task.base,
                                                  context_sha="harness", prompts_used={"build.md"}) for task in tasks])

        self.eval.side_effect = self.compare_prompts
        with (
            mock.patch.multiple(evals, export_prompts=lambda repo, ref, dest: {"build.md": ref.encode()},
                                run_suite=suite, git=mock.Mock(return_value=self.BASE), fetch_origin=mock.DEFAULT),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(miner, "judge_prompts") as judge,
        ):
            with self.subTest("empty multipart suite"):
                self.assertEqual(self.decide(), "merged")
                self.assertEqual(self.calls[-1], ("merge", self.HEAD))
            self.calls.clear()
            self.comments.clear()
            self.proposals.reset_mock()
            (multipart.layer_dir / "evals" / "unavailable.toml").write_text('prompt = "Try the behavior"\n')
            with self.subTest("multipart suite with a task"):
                self.assertEqual(self.decide(), "the eval comparison is incomplete")
                self.assertEqual([call[0] for call in self.calls], ["comment"])
                self.assertIn("Incomplete eval tasks were `unavailable` in multipart", self.calls[0][2])
                self.proposals.assert_not_called()
            evals.fetch_origin.assert_not_called()
            judge.assert_not_called()

    def test_pr_requires_jev_yes_for_prompts_no_candidate_graded(self):
        task = evals.Task("fixture", "Fixture", "fixture")
        blocked_task = evals.Task("blocked", "Fixture", "fixture", verify="Exercise the repaired behavior")
        ran = []

        def suite(cfg, repo, source, tasks, tag, prompts):
            on_base = prompts.commit == self.BASE
            self.assertEqual(source.ref, prompts.commit if mixed else "")
            ran.append(prompts.commit)
            result = evals.TaskResult(task.name, passed=True, graded=True, base_commit=self.BASE,
                                      context_sha=prompts.commit, shared_context_sha="unchanged harness",
                                      repairs=int(on_base), prompts_used={"build.md", "fix.md"} if on_base else
                                      {"build.md"})
            results = [result]
            if blocked_task in tasks:
                blocked = replace(result, task=blocked_task.name, passed=False, graded=False,
                                  prompts_used={"build.md", "fix.md"})
                run = evals.EvalRun(id=tag, repo=repo, dir=self.root, task=blocked_task.name)
                grade = (verify.Verified("pass") if on_base else
                         verify.Verified("blocked", blocked_by="Verifier unavailable", finished=False))
                with (mock.patch.object(evals, "grade", return_value=grade),
                      mock.patch.object(evals, "git", return_value="")):
                    results.append(evals.acceptance(cfg, run, self.layer, self.root, blocked_task, None, blocked,
                                                    "", "", True, 60))
                self.assertEqual(blocked.graded, on_base)
            return evals.Arm(tag, results)

        def compare(*args, **kwargs):
            report = self.compare_prompts(*args, **kwargs)
            self.assertEqual(report.unmeasured, [prompt])
            if suite_state == "grading blocked":
                self.assertFalse(report.complete)
                self.assertEqual(report.incomplete, ["`blocked` in arete"])
            return report

        self.eval.side_effect = compare
        with (
            mock.patch.multiple(evals, suites=lambda cfg: [self.repo], run_suite=suite),
            mock.patch.object(jev, "ready", return_value=True),
            mock.patch.object(miner.vault, "hidden", side_effect=str),
        ):
            cases = [("fix.md", "ready", False), ("fix.md", "ready", True), ("fix.md", "grading blocked", True),
                     ("review.md", "ready", True), ("review.md", "busy", True), ("review.md", "empty", True)]
            for prompt, suite_state, mixed in cases:
                files = {f"arete/prompts/{prompt}": 2}
                if mixed:
                    files["CLAUDE.md"] = 2
                self.diff.return_value = diffguard.Diff(files)
                tasks = [task, blocked_task] if suite_state == "grading blocked" else [task]
                if suite_state == "empty":
                    tasks = []
                for verdict in (None, False, True):
                    with self.subTest(prompt=prompt, suite_state=suite_state, mixed=mixed, verdict=verdict):
                        with db.tx() as conn:
                            conn.execute("DELETE FROM outbox")
                        self.calls.clear()
                        self.comments.clear()
                        self.labels.discard(miner.REVIEW_LABEL)
                        self.merged = False
                        ran.clear()
                        reply = (jev.Reply(error="Unavailable") if verdict is None else
                                 jev.Reply({"fix": jev.Answer(verdict, 1.0, {"yes": float(verdict)})}))
                        with (
                            mock.patch.object(evals, "export_prompts", side_effect=lambda r, ref, d: {prompt: ref.encode()}),
                            mock.patch.object(evals, "paired_tasks", return_value=tasks),
                            mock.patch.object(util, "lock", return_value=nullcontext(suite_state != "busy")),
                            mock.patch.object(jev, "ask", return_value=reply) as ask,
                        ):
                            decision = self.decide()
                        self.assertIn(prompt, ask.call_args.args[0])
                        self.assertEqual(ran, [self.BASE, self.HEAD] if suite_state in ("ready", "grading blocked") else [])
                        self.assertEqual(self.merged, verdict is True and suite_state == "ready")
                        self.assertEqual(miner.REVIEW_LABEL in self.labels, verdict is False)
                        if verdict is None and suite_state == "ready":
                            self.assertEqual(self.calls, [])
                        else:
                            self.assertIn("Not measured", self.calls[0][2])
                            if verdict is None:
                                self.assertEqual(decision, "the eval comparison is incomplete")
                            if verdict is True and suite_state != "ready":
                                self.assertIn("JEV answered yes", self.calls[0][2])
                                self.assertEqual(decision, "the eval comparison is incomplete")

    def test_hidden_fixtures_cannot_write_outside_the_eval_checkout(self):
        wt = self.root / "eval"
        wt.mkdir()
        outside = self.root / "live"
        outside.mkdir()
        protected = outside / "fixture.txt"
        protected.write_text("live data")
        (wt / "file-link").symlink_to(protected)
        (wt / "parent-link").symlink_to(outside, target_is_directory=True)
        task = evals.Task("fixture", "Fixture", "Use the skill", check="check fixture")

        with mock.patch.object(evals.environment, "sh", return_value=subprocess.CompletedProcess([], 0, "", "")) as sh:
            for rel in ("file-link", "parent-link/fixture.txt", "../live/fixture.txt", str(protected)):
                with self.subTest(rel=rel):
                    task.hidden_files = {rel: b"must stay in the eval"}
                    with self.assertRaisesRegex(workspace.RunFailed, "outside the eval checkout"):
                        evals.hidden_check(self.cfg, self.repo, task, wt, 5)
                    sh.assert_not_called()
                    self.assertEqual(protected.read_text(), "live data")
            task.hidden_files = {"fixtures/input.txt": b"held out input"}
            self.assertEqual(evals.hidden_check(self.cfg, self.repo, task, wt, 5).returncode, 0)
            self.assertEqual((wt / "fixtures/input.txt").read_bytes(), b"held out input")
            sh.assert_called_once()

    def test_outage_defers_the_pr_and_preserves_eval_history(self):
        task = evals.Task("fixture", "Fixture", "fixture", verify="Try the behavior", base=self.BASE)
        layer = config.RepoLayer(self.root, verify=config.Verify())

        def execute(cfg, source, task, prompts, run):
            on_base = prompts.commit == self.BASE
            run.call_kw = mock.Mock(return_value={})
            run.agent = mock.Mock(side_effect=[Result(ok=True, structured={}),
                                               Result(ok=on_base, error="" if on_base else "runner timed out")])
            run.gate = mock.Mock(return_value=(True, "checks passed"))
            return run_task(cfg, source, task, evals.Prompts(), run)

        run_task = evals.run_task
        self.eval.side_effect = self.compare_prompts
        export = mock.Mock(side_effect=lambda repo, ref, dest: {"build.md": ref.encode()})
        with mock.patch.multiple(
            evals, export_prompts=export, suites=lambda cfg: [self.repo], paired_tasks=lambda *args: [task],
            run_task=execute, fetch_origin=mock.DEFAULT, checkout_without_origin_refs=mock.Mock(return_value=self.BASE),
            prepare=mock.Mock(return_value=layer), context_digest=mock.Mock(return_value="harness"),
            eval_settings=mock.Mock(return_value=""), git=mock.DEFAULT,
            grade=mock.Mock(return_value=verify.Verified("pass")),
        ), mock.patch.multiple(
            evals.record, start=mock.Mock(side_effect=["eval-base", "eval-head"]),
            failed_on_crash=mock.Mock(return_value=nullcontext()), metered_spent=mock.Mock(return_value=0),
            settle=mock.DEFAULT,
        ), mock.patch.multiple(
            evals.insights_store, task_history=mock.Mock(return_value=[]), add_eval=mock.DEFAULT,
        ), mock.patch.object(evals.codebase, "load", return_value="fixture"), \
                mock.patch.object(evals.vault, "hidden", side_effect=str), \
                mock.patch.object(evals, "prompts_digest", return_value="fixture"), \
                mock.patch.object(evals.run_store, "last_step_id", return_value=0), \
                mock.patch.object(evals.paths, "WORKTREES_DIR", self.root / "worktrees"), \
                mock.patch.object(util, "lock", return_value=nullcontext(True)), \
                mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")) as judge:
            self.assertIn("incomplete", self.decide())
            history = [call.args[:4] for call in evals.insights_store.add_eval.call_args_list]
            self.assertEqual(history, [("eval-base", "arete", task.name, True), ("eval-head", "arete", task.name, False)])
        self.assertIn("Incomplete eval tasks were `fixture`", self.calls[0][2])
        self.assertIn("| all | 1/1 | 0/1 |", self.calls[0][2])
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.assertFalse(self.merged)
        self.proposals.assert_not_called()
        self.assertEqual(judge.call_args.args[-1], ["build.md"])

    def test_blocked_verification_keeps_its_score_and_marks_the_task_incomplete(self):
        task = evals.Task("fixture", "Fixture", "fixture", verify="Try the behavior")
        run = evals.EvalRun(id="eval-fixture", repo=self.repo, dir=self.root, task=task.name)
        layer = config.RepoLayer(self.root, verify=config.Verify())
        with (
            mock.patch.object(evals, "git", return_value=""),
            mock.patch.object(evals.vault, "hidden", side_effect=str),
            mock.patch.object(verify, "with_free_ports", side_effect=lambda verify_config: verify_config),
            mock.patch.object(verify, "port_refusal", return_value="Fixture port is unavailable."),
        ):
            result = evals.acceptance(self.cfg, run, layer, self.root, task, None, evals.TaskResult(task.name),
                                      "", "", True, 60)
        self.assertEqual(result.verify, "blocked")
        self.assertFalse(result.passed)
        self.assertFalse(result.graded)

    def test_preflight_timeout_keeps_a_green_pr_open_as_incomplete(self):
        task = evals.Task("fixture", "Fixture", "fixture", verify="Try the behavior")
        command = "prepare-fixture"
        run = evals.EvalRun(id="eval-fixture", repo=self.repo, dir=self.root, task=task.name)
        layer = config.RepoLayer(self.root, verify=config.Verify(url="", preflight={"fixture setup": command}))
        baseline = evals.TaskResult(task.name, passed=True, graded=True, base_commit=self.BASE, context_sha="harness")
        candidate = replace(baseline, passed=False, graded=False, prompts_used={"build.md"})
        with (
            mock.patch.object(evals, "git", return_value=""),
            mock.patch.object(evals.vault, "hidden", side_effect=lambda text, *args: text),
            mock.patch.object(util, "run_whole_tree", side_effect=subprocess.TimeoutExpired(command, 60)),
            mock.patch.object(run, "agent") as agent,
        ):
            evals.acceptance(self.cfg, run, layer, self.root, task, None, candidate, "", "", True, 60)
            agent.assert_not_called()
        self.assertEqual(candidate.verify, "blocked")
        self.assertFalse(candidate.passed)
        self.assertFalse(candidate.graded)
        self.assertFalse(candidate.required_behavior_failed)
        self.assertIn("fixture setup: exit 124", candidate.why)
        arms = {"main": evals.Arm("main", [baseline]), "pr": evals.Arm("pr", [candidate])}
        self.eval.return_value = evals.comparison(self.repo, self.BASE, "evals", [(self.repo, arms)], ["build.md"], [])
        with mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")) as judge:
            self.assertEqual(self.decide(), "the eval comparison is incomplete")
        self.assertEqual(judge.call_args.args[-1], ["build.md"])
        self.assertEqual([call[0] for call in self.calls], ["comment"])
        self.assertIn("Incomplete eval tasks were `fixture`", self.calls[0][2])
        self.assertIn("| all | 1/1 | 0/1 |", self.calls[0][2])
        self.proposals.assert_not_called()

    def test_verifier_startup_failure_needs_an_independent_behavior_failure_to_close_a_pr(self):
        task = evals.Task("fixture", "Fixture", "fixture", check="held-out", verify="Try the behavior")
        run = evals.EvalRun(id="eval-fixture", repo=self.repo, dir=self.root, task=task.name)
        layer = config.RepoLayer(self.root, verify=config.Verify(start="start-fixture", url="http://localhost:54321",
                                                                 ready_seconds=1))
        baseline = evals.TaskResult(task.name, passed=True, graded=True, base_commit=self.BASE, context_sha="harness")
        with (
            mock.patch.object(evals, "git", return_value=""),
            mock.patch.object(evals.vault, "hidden", side_effect=lambda text, *args: text),
            mock.patch.object(pipeline, "untracked_by_dir", return_value={}),
            mock.patch.object(pipeline, "restore_worktrees"),
            mock.patch.object(verify, "port_refusal", return_value=""),
            mock.patch.object(verify.scratch, "make", return_value=None),
            mock.patch.object(verify.scratch, "spawn") as spawn,
            mock.patch.object(verify.environment, "started", return_value=({}, {})),
            mock.patch.object(verify.urllib.request, "urlopen", side_effect=OSError("service not ready")),
            mock.patch.object(verify, "time") as clock,
            mock.patch.object(verify.os, "killpg", side_effect=ProcessLookupError),
            mock.patch.object(util, "stop_group"),
            mock.patch.object(util, "run_whole_tree") as held_out,
            mock.patch.object(run, "agent") as agent,
            mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")),
        ):
            for start_exit, held_out_exit, diagnostic in ((None, 0, "did not answer within 1 seconds"),
                                                          (127, 0, "start command exited 127"),
                                                          (127, 1, "start command exited 127")):
                with self.subTest(start_exit=start_exit, held_out_exit=held_out_exit):
                    self.comments.clear()
                    self.calls.clear()
                    self.proposals.reset_mock()
                    clock.monotonic.side_effect = [0, 0, 2]
                    spawn.return_value = mock.Mock(returncode=start_exit, stdout=(),
                                                   poll=mock.Mock(return_value=start_exit))
                    held_out.return_value = subprocess.CompletedProcess(task.check, held_out_exit, "", "")
                    candidate = replace(baseline, passed=False, graded=False, prompts_used={"build.md"})
                    evals.acceptance(self.cfg, run, layer, self.root, task, None, candidate, "", "", True, 60)
                    arms = {"main": evals.Arm("main", [baseline]), "pr": evals.Arm("pr", [candidate])}
                    self.eval.return_value = evals.comparison(self.repo, self.BASE, "evals", [(self.repo, arms)],
                                                              ["build.md"], [])
                    self.assertEqual(candidate.verify, "fail")
                    self.assertFalse(candidate.passed)
                    self.assertIn(diagnostic, candidate.why)
                    if held_out_exit:
                        self.assertEqual(self.decide(), "closed for an eval regression")
                        self.assertIn("Closing because `fixture`", self.comments[1]["body"])
                        self.assertEqual(self.calls[1:], [("pr", "close", self.URL)])
                    else:
                        self.assertEqual(self.decide(), "the eval comparison is incomplete")
                        self.assertIn("Incomplete eval tasks were `fixture`", self.comments[1]["body"])
                        self.assertEqual([call[0] for call in self.calls], ["comment"])
                        self.proposals.assert_not_called()
                    self.assertIn("| all | 1/1 | 0/1 |", self.comments[1]["body"])
            agent.assert_not_called()

    def test_unavailable_held_out_commands_keep_their_failing_eval_score(self):
        task = evals.Task("fixture", "Fixture", "fixture", check="expected-command")
        run = evals.EvalRun(id="eval-fixture", repo=self.repo, dir=self.root, task=task.name)
        layer = config.RepoLayer(self.root)
        for process, exit_code, complete in (
            (subprocess.CompletedProcess(task.check, 127, "", "sh: expected-command: command not found"), 127, False),
            (subprocess.CompletedProcess(task.check, 126, "", "sh: expected-command: permission denied"), 126, False),
            (subprocess.CompletedProcess(task.check, 1, "", "assertion failed"), 1, True),
            (FileNotFoundError("shell launcher unavailable"), 127, False),
            (subprocess.TimeoutExpired(task.check, 60), 124, False),
            (subprocess.CompletedProcess(task.check, 1, "", "sandbox-exec: sandbox_apply: Operation not permitted"),
             1, False),
        ):
            with self.subTest(process=process), mock.patch.object(evals, "git", return_value=""), mock.patch.object(
                util, "run_whole_tree", side_effect=[process],
            ), mock.patch.object(evals.vault, "hidden", side_effect=lambda text, *args: text):
                result = evals.acceptance(self.cfg, run, layer, self.root, task, None, evals.TaskResult(task.name),
                                          "", "", True, 60)
                self.assertFalse(result.passed)
                self.assertEqual(result.graded, complete)
                self.assertEqual(result.failures, [f"check exit {exit_code}"])

    def test_required_check_outcome_requires_a_product_failure_and_a_command_exit(self):
        for verdict, cause, code, expected in (
            ("fail", None, 1, "fail"),
            ("fail", "product", 0, "fail"),
            ("fail", None, 124, ""),
            ("fail", None, 126, ""),
            ("fail", None, 127, ""),
            ("fail", None, -15, ""),
            ("fail", None, 143, ""),
            ("fail", None, None, ""),
            ("fail", "environment", 1, ""),
            ("fail", "prerequisite", 1, ""),
            ("blocked", None, 1, ""),
            ("pass", None, 0, "pass"),
        ):
            with self.subTest(verdict=verdict, cause=cause, code=code):
                self.assertEqual(evals.required_check_outcome(verdict, cause, code), expected)

    def test_optional_repo_check_and_failed_repair_do_not_hide_a_regression(self):
        task = evals.Task("required-behavior", "Fixture", "fixture", base=self.BASE, check="held-out")
        layer = config.RepoLayer(self.root, max_attempts=2, checks={"optional": "optional-check"})
        results = {}

        def suite(cfg, repo, source, tasks, tag, prompts):
            on_base = prompts.commit == self.BASE
            run = evals.EvalRun(id=tag, repo=repo, dir=self.root / tag, task=task.name)
            run.call_kw = mock.Mock(return_value={})
            run.agent = mock.Mock(side_effect=[Result(ok=True, structured={}), Result(ok=True),
                                               Result(ok=False, turns=0 if on_base else 1)])
            run.gate = mock.Mock(return_value=(False, "optional check failed"))
            check = subprocess.CompletedProcess(task.check, 0 if on_base else 1, "", "")
            with mock.patch.object(evals, "hidden_check", return_value=check):
                result = evals.run_task(cfg, source, task, evals.Prompts(commit=prompts.commit), run)
            self.assertEqual(run.agent.call_args.args[0], "fix2")
            self.assertEqual(result.checks, "fail")
            results[prompts.commit] = result
            return evals.Arm(tag, [result])

        self.eval.side_effect = self.compare_prompts
        with (
            mock.patch.multiple(evals, export_prompts=lambda repo, ref, dest: {"build.md": ref.encode()},
                                paired_tasks=lambda *args: [task], suites=lambda cfg: [self.repo], run_suite=suite,
                                git=mock.Mock(return_value=""), fetch_origin=mock.DEFAULT,
                                checkout_without_origin_refs=mock.Mock(return_value=self.BASE),
                                prepare=mock.Mock(return_value=layer), check_script=mock.Mock(return_value=([], []))),
            mock.patch.object(evals.paths, "WORKTREES_DIR", self.root / "eval-worktrees"),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(evals.vault, "hidden", side_effect=str),
        ):
            self.assertEqual(self.decide(), "closed for an eval regression")
        self.assertTrue(results[self.BASE].passed)
        self.assertTrue(results[self.BASE].graded)
        self.assertNotIn("fix.md", results[self.BASE].prompts_used)
        self.assertIn("fix.md", results[self.HEAD].prompts_used)
        self.assertIn("Closing because `required-behavior`", self.comments[1]["body"])
        self.assertEqual(self.calls[-1], ("pr", "close", self.URL))

    def test_confirmed_verifier_failure_closes_even_when_other_commands_are_incomplete(self):
        task = evals.Task("required-behavior", "Fixture", "fixture", check="held-out", verify="Try the behavior")
        layer = config.RepoLayer(self.root, verify=config.Verify())
        results = []

        def suite(cfg, repo, source, tasks, tag, prompts):
            on_base = prompts.commit == self.BASE
            run = evals.EvalRun(id=tag, repo=repo, dir=self.root, task=task.name)
            result = evals.TaskResult(task.name, base_commit=self.BASE, context_sha="harness", prompts_used={"build.md"})
            grading = baseline_grade if on_base else candidate_grade
            command = subprocess.CompletedProcess(task.check, 0, "", "") if on_base else candidate_command
            with mock.patch.object(evals, "grade", return_value=grading), mock.patch.object(
                util, "run_whole_tree", side_effect=[command],
            ):
                results.append(evals.acceptance(cfg, run, layer, self.root, task, None, result, "", "", True, 60))
            return evals.Arm(tag, [result])

        self.eval.side_effect = self.compare_prompts
        export = mock.Mock(side_effect=lambda repo, ref, dest: {"build.md": ref.encode()})
        observed_failure = {"what": "Required behavior", "how": "Run the feature", "saw": "exit 1: Assertion failed",
                            "passed": False}
        failed = verify.Verified("fail", checks=[observed_failure])
        blocked_check = {"what": "Another step", "how": "Run the command", "saw": "Service unavailable",
                         "passed": False, "cause": "environment"}
        blocked_with_failure = verify.Verified("blocked", finished=False, blocked_by="Another command could not run",
                                               checks=[{**observed_failure, "cause": "change"}, blocked_check])
        blocked_with_untagged_failure = replace(blocked_with_failure, checks=[observed_failure, blocked_check])
        with (
            mock.patch.multiple(evals, export_prompts=export, paired_tasks=lambda *args: [task],
                                suites=lambda cfg: [self.repo], run_suite=suite, git=mock.Mock(return_value="")),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(evals.vault, "hidden", side_effect=lambda text, *args: text),
            mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")) as judge,
        ):
            passed = verify.Verified("pass")
            timeout_grade = verify.Verified("fail", checks=[{**observed_failure, "saw": "exit 124: timeout"}])
            unobserved_grade = verify.Verified("fail", checks=[{**observed_failure, "saw": "Service unavailable"}])
            unavailable_grade = verify.Verified("fail", checks=[{**observed_failure, "saw": "exit 126: unavailable"}])
            timeout_command = subprocess.TimeoutExpired(task.check, 60)
            for baseline_grade, candidate_grade, command, exit_code, closes in (
                (passed, failed, timeout_command, 124, True),
                (passed, failed, subprocess.CompletedProcess(task.check, 127, "", "command not found"), 127, True),
                (passed, blocked_with_failure, timeout_command, 124, True),
                (passed, blocked_with_untagged_failure, timeout_command, 124, True),
                (passed, timeout_grade, timeout_command, 124, False),
                (passed, unobserved_grade, timeout_command, 124, False),
                (passed, unavailable_grade, timeout_command, 124, False),
                (timeout_grade, failed, timeout_command, 124, False),
            ):
                candidate_command = command
                with self.subTest(main=baseline_grade, candidate=candidate_grade, exit_code=exit_code):
                    self.calls.clear()
                    self.comments.clear()
                    results.clear()
                    judge.reset_mock()
                    expected = "closed for an eval regression" if closes else "the eval comparison is incomplete"
                    self.assertEqual(self.decide(), expected)
                    baseline, candidate = results
                    self.assertEqual(baseline.graded, baseline_grade == passed)
                    self.assertFalse(baseline.required_behavior_failed)
                    self.assertFalse(candidate.passed)
                    self.assertFalse(candidate.graded)
                    self.assertEqual(candidate.failures[-1], f"check exit {exit_code}")
                    baseline_score = "1/1" if baseline_grade == passed else "0/1"
                    self.assertIn(f"| all | {baseline_score} | 0/1 |", self.calls[0][2])
                    if closes:
                        judge.assert_not_called()
                        self.assertIn("Closing because `required-behavior`", self.calls[0][2])
                        self.assertEqual(self.calls[1:], [("pr", "close", self.URL)])
                    else:
                        self.assertEqual(judge.call_args.args[-1], ["build.md"])
                        self.assertIn("Incomplete eval tasks were `required-behavior`", self.calls[0][2])
                        self.assertEqual([call[0] for call in self.calls], ["comment"])

    def test_confirmed_held_out_failure_closes_even_when_the_verifier_is_blocked(self):
        task = evals.Task("held-out-behavior", "Fixture", "fixture", check="expected-command", verify="Try it")
        layer = config.RepoLayer(self.root, verify=config.Verify())
        results = {}

        def suite(cfg, repo, source, tasks, tag, prompts):
            on_base = prompts.commit == self.BASE
            run = evals.EvalRun(id=tag, repo=repo, dir=self.root, task=task.name)
            result = evals.TaskResult(task.name, base_commit=self.BASE, context_sha="harness", prompts_used={"build.md"})
            grading = (verify.Verified("pass") if on_base
                       else verify.Verified("blocked", blocked_by="Verifier unavailable", finished=False,
                                            checks=[{"what": "Feature", "how": "Run it", "saw": "Service unavailable",
                                                     "passed": False, "cause": "environment"}]))
            command = subprocess.CompletedProcess(task.check, 0, "", "") if on_base else candidate_command
            with mock.patch.object(evals, "grade", return_value=grading), mock.patch.object(
                util, "run_whole_tree", side_effect=[command],
            ):
                results[prompts.commit] = evals.acceptance(cfg, run, layer, self.root, task, None, result,
                                                          "", "", True, 60)
            return evals.Arm(tag, [result])

        self.eval.side_effect = self.compare_prompts
        with (
            mock.patch.multiple(evals, export_prompts=lambda repo, ref, dest: {"build.md": ref.encode()},
                                paired_tasks=lambda *args: [task], suites=lambda cfg: [self.repo],
                                run_suite=suite, git=mock.Mock(return_value="")),
            mock.patch.object(util, "lock", return_value=nullcontext(True)),
            mock.patch.object(evals.vault, "hidden", side_effect=lambda text, *args: text),
            mock.patch.object(miner, "judge_prompts", return_value=(True, "JEV answered yes.")) as judge,
        ):
            for candidate_command, exit_code, closes in (
                (FileNotFoundError("shell launcher unavailable"), 127, False),
                (subprocess.CompletedProcess(task.check, 127, "", "expected-command: command not found"),
                 127, False),
                (subprocess.CompletedProcess(task.check, 126, "", "expected-command: permission denied"), 126, False),
                (subprocess.CompletedProcess(f"timeout 10 {task.check}", 124, "", ""), 124, False),
                (subprocess.CompletedProcess(task.check, 1, "", "assertion failed"), 1, True),
            ):
                with self.subTest(command=candidate_command):
                    self.calls.clear()
                    self.comments.clear()
                    self.proposals.reset_mock()
                    judge.reset_mock()
                    decision = self.decide()
                    if closes:
                        judge.assert_not_called()
                        self.assertEqual(decision, "closed for an eval regression")
                        self.assertEqual(self.calls[1:], [("pr", "close", self.URL)])
                        self.assertIn("Closing because `held-out-behavior`", self.calls[0][2])
                        self.proposals.assert_called_once_with(self.URL, "declined", reason="closed for an eval regression")
                    else:
                        self.assertEqual(judge.call_args.args[-1], ["build.md"])
                        self.assertEqual(decision, "the eval comparison is incomplete")
                        self.assertEqual([call[0] for call in self.calls], ["comment"])
                        self.proposals.assert_not_called()
                    self.assertEqual("Incomplete eval tasks: `held-out-behavior`" in self.calls[0][2], not closes)
                    self.assertIn("| all | 1/1 | 0/1 |", self.calls[0][2])
                    baseline, candidate = results[self.BASE], results[self.HEAD]
                    self.assertTrue(baseline.passed and baseline.graded)
                    self.assertFalse(candidate.passed)
                    self.assertFalse(candidate.graded)
                    self.assertEqual(candidate.failures,
                                     ["grading blocked: Verifier unavailable", f"check exit {exit_code}"])

    def test_unmeasured_requires_jev_yes_and_records_both_answers(self):
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
        with mock.patch.object(jev, "ready", return_value=True), mock.patch.object(miner.vault, "hidden", side_effect=str):
            for value in (False, True):
                with self.subTest(value=value):
                    self.calls.clear()
                    self.labels.discard(miner.REVIEW_LABEL)
                    answer = jev.Answer(value, 1.0, {"yes": float(value)})
                    with mock.patch.object(jev, "ask", return_value=jev.Reply({"fix": answer})) as ask:
                        self.decide()
                    self.assertIn("reported failure and rationale", ask.call_args.args[0])
                    self.assertIn(f"JEV answered {'yes' if value else 'no'}", self.calls[0][2])
                    self.assertEqual(self.merged, value)
                    if not value:
                        self.assertIn(("pr", "edit", self.URL, "--add-label", "agent:needs-review"), self.calls)

    def test_jev_service_error_leaves_the_pr_retryable_on_the_next_miner_run(self):
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
        replies = [jev.Reply(error="HTTP 503: Service unavailable"), jev.Reply({"fix": jev.Answer(True, 1.0, {"yes": 1})})]
        with mock.patch.object(jev, "ask", side_effect=replies) as ask, \
                mock.patch.object(miner.vault, "hidden", side_effect=str):
            self.assertEqual(self.run_miner(jev_ready=True), 0)
            ask.assert_called_once()
            self.assertEqual(self.labels, {miner.MINER_LABEL})
            self.assertFalse(self.merged)
            self.proposals.assert_not_called()
            self.assertEqual(self.calls, [])
            self.assertEqual(self.run_miner(jev_ready=True), 0)
            self.assertEqual(ask.call_count, 2)
        self.assertEqual(self.ci_reads, [self.HEAD, self.HEAD])
        self.assertEqual(self.eval.call_count, 2)
        self.assertEqual([call[0] for call in self.calls], ["comment", "merge"])
        self.assertIn("JEV answered yes", self.calls[0][2])
        self.assertEqual(self.calls[1], ("merge", self.HEAD))
        self.proposals.assert_called_once_with(self.URL, "active")

    def test_jev_errors_preserve_existing_incomplete_feedback_until_a_verdict(self):
        self.eval.return_value = evals.Comparison("partial table", incomplete=["`first-task`"])
        self.assertIn("incomplete", self.decide())
        original = self.comments[1]["body"]
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
        replies = [jev.Reply(error="HTTP 503"), jev.Reply(error="JEV request timed out"), jev.Reply(),
                   jev.Reply({"fix": jev.Answer(True, 1.0, {"yes": 1})})]
        with mock.patch.object(jev, "ready", return_value=True), \
                mock.patch.object(jev, "ask", side_effect=replies) as ask, \
                mock.patch.object(miner.vault, "hidden", side_effect=str):
            for _ in range(3):
                self.assertEqual(self.decide(), "JEV returned no decision.")
                self.assertEqual([call[0] for call in self.calls], ["comment"])
                self.assertEqual(self.comments[1]["body"], original)
                self.assertEqual(self.labels, {miner.MINER_LABEL})
                self.proposals.assert_not_called()
            self.assertEqual(self.decide(), "merged")
        self.assertEqual(ask.call_count, 4)
        self.assertEqual([call[0] for call in self.calls], ["comment", "edit-comment", "merge"])
        self.assertEqual(list(self.comments), [1])
        self.assertIn("Not measured.", self.comments[1]["body"])
        self.assertIn("Incomplete eval tasks: none.", self.comments[1]["body"])
        self.assertNotIn("first-task", self.comments[1]["body"])
        self.assertIn("JEV answered yes", self.comments[1]["body"])
        self.assertEqual(self.labels, {miner.MINER_LABEL})
        self.proposals.assert_called_once_with(self.URL, "active")

    def test_unavailable_invalid_or_uncertain_jev_verdicts_do_not_request_human_review(self):
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
        for ready, reply in (
            (False, jev.Reply()),
            (True, jev.Reply()),
            (True, jev.Reply({"fix": jev.Answer("no", 1.0, {"yes": 0})})),
            (True, jev.Reply({"fix": jev.Answer(True, 3.0, {"yes": 2.0})})),
            (True, jev.Reply({"fix": jev.Answer(False, 0.02, {"yes": 0.49})})),
        ):
            with self.subTest(ready=ready, reply=reply), mock.patch.object(jev, "ready", return_value=ready), \
                    mock.patch.object(jev, "ask", return_value=reply), mock.patch.object(miner.vault, "hidden", str):
                self.calls.clear()
                self.labels = {miner.MINER_LABEL}
                self.merged = False
                self.decide()
                self.assertEqual(self.calls, [])
                self.assertEqual(self.labels, {miner.MINER_LABEL})
                self.assertFalse(self.merged)

    def test_jev_rejection_hands_the_pr_to_a_person_on_later_miner_runs(self):
        self.prs = [{"html_url": self.URL, "pull_request": {}}]
        self.eval.return_value = evals.Comparison("Not measured.", unmeasured=["build.md"], complete=True)
        with mock.patch.object(miner, "judge_prompts", side_effect=[(False, "JEV answered no."),
                                                                   (True, "JEV answered yes.")]) as judge:
            self.assertEqual(self.run_miner(), 0)
            self.assertIn(miner.REVIEW_LABEL, self.labels)
            initial_writes = self.calls.copy()
            comments = [call[2] for call in initial_writes if call[0] == "comment"]
            self.assertEqual(len(comments), 1)
            self.assertIn("JEV answered no.", comments[0])
            self.assertEqual(self.run_miner(), 0)
            judge.assert_called_once()
        self.assertEqual(self.calls, initial_writes)
        self.assertEqual(self.ci_reads, [self.HEAD])
        self.eval.assert_called_once()
        self.proposals.assert_not_called()


class MinerOffsetTests(unittest.TestCase):
    """End-to-end acceptance tests for #309 and #896 (per-host cursors & miner offset cutover)."""

    class_timeout = 30

    def _run_child(self, body: str) -> dict:
        prelude = r"""
import http.client
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    accounts,
    api_check,
    auditor,
    cli,
    config,
    configrepo,
    contract,
    dashboard,
    drafts,
    gh,
    intake_files,
    miner,
    outbox,
    paths,
    principals,
    record,
    replay,
    tailnet,
    util,
)
from arete.store import db
from arete.store import inbox as inbox_store
from arete.store import insights as insights_store
from arete.store import intake as intake_store
from arete.store import runs as run_store
from arete.store import sources as source_store
from arete.store import tasks as task_store
from arete.store import tokens as token_store

ROOT = Path(os.environ["ARETE_TEST_ROOT"])
MARKER = "BEHAVIOR_RESULT="
T0 = datetime(2026, 11, 10, 0, 0, 0, tzinfo=timezone.utc)

def emit(data):
    print(MARKER + json.dumps(data, sort_keys=True))

def ts(hours=0.0):
    return util.iso(T0 + timedelta(hours=hours))

def write_transcript(projects_dir: Path, rel: str, lines: list[dict], *, append: bool = False) -> Path:
    target = projects_dir / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    mode = "a" if append else "w"
    with target.open(mode, encoding="utf-8") as fh:
        for obj in lines:
            fh.write(json.dumps(obj) + "\n")
    return target

def user_msg(text: str, when: str, cwd: str, *, entrypoint: str = "cli") -> dict:
    return {
        "type": "user",
        "timestamp": when,
        "cwd": cwd,
        "entrypoint": entrypoint,
        "message": {"role": "user", "content": text},
    }

def assistant_msg(text: str, when: str, cwd: str, *, tools: list[str] = ()) -> dict:
    blocks = []
    if text:
        blocks.append({"type": "text", "text": text})
    for idx, name in enumerate(tools):
        blocks.append({"type": "tool_use", "id": f"tu-{idx}", "name": name, "input": {"file_path": "app.py"}})
    return {
        "type": "assistant",
        "timestamp": when,
        "cwd": cwd,
        "message": {"role": "assistant", "content": blocks},
    }

def setup_mine_home(*, migrate: bool = True):
    paths.ensure_dirs()
    sample_dir = ROOT / "sample"
    replay.sample(sample_dir, adw=True)
    repo_dir = sample_dir / "repo"
    replay_dir = sample_dir / "replay"
    replay_dir.mkdir(parents=True, exist_ok=True)
    cfg_text = (
        "[replay]\nall = true\n"
        f"dir = {json.dumps(str(replay_dir))}\n\n"
        "[jev]\nenabled = false\n\n"
        '[[repo]]\nname = "sample"\n'
        f"path = {json.dumps(str(repo_dir))}\n"
        'github = "owner/sample"\ntracker = "local"\nmine = true\n'
    )
    paths.CONFIG_FILE.write_text(cfg_text, encoding="utf-8")
    if migrate:
        db.migrate()
        owner = principals.seed_owner("owner@example.test")
        configrepo.init()
        token_store.init_owner()
        return repo_dir, replay_dir, owner
    return repo_dir, replay_dir, None

@contextmanager
def live_api_with_urlopen_fake():
    logins = tailnet.Logins(mock.Mock())
    logins.of = lambda _: "owner@example.test"
    with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), dashboard.Handler)
    srv.node = SimpleNamespace(names={"127.0.0.1"})
    srv.logins = logins
    srv.tls = object()
    srv.pending_secrets = {}
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    t.start()
    port = srv.server_port

    class _FakeResp:
        def __init__(self, status: int, body: bytes):
            self.status = status
            self._body = body
        def read(self) -> bytes:
            return self._body
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False

    def fake_urlopen(req, timeout=15, **kw):
        from urllib.parse import urlsplit
        parsed = urlsplit(req.full_url)
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            headers = dict(req.header_items())
            conn.request(req.get_method(), parsed.path + (f"?{parsed.query}" if parsed.query else ""), req.data, headers)
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status >= 400:
                raise urllib.error.HTTPError(req.full_url, resp.status, resp.reason, resp.headers, io.BytesIO(raw))
            return _FakeResp(resp.status, raw)
        finally:
            conn.close()

    try:
        with mock.patch.object(util, "urlopen_http", side_effect=fake_urlopen):
            yield f"http://serve.test:{port}", fake_urlopen
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)

def latest_miner_prompt() -> tuple[str, str]:
    runs = run_store.runs(kind="miner", limit=1)
    assert runs, "no miner run recorded"
    rid = runs[0]["id"]
    return rid, (paths.RUNS_DIR / rid / "prompt.md").read_text(encoding="utf-8")
"""
        with tempfile.TemporaryDirectory(prefix="arete-miner-off-") as tmp:
            root = Path(tmp).resolve()
            env = api_check.isolated_env(root)
            env["ARETE_TEST_ROOT"] = str(root)
            cmd = api_check.child_command(Path(__file__).resolve().parents[1], prelude + "\n" + body)
            done = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, timeout=CHILD_HANG_TIMEOUT, check=False)
            if done.returncode != 0:
                self.fail(f"MinerOffsetTests child failed ({done.returncode}):\nSTDOUT:\n{done.stdout}\nSTDERR:\n{done.stderr}")
            for line in reversed(done.stdout.splitlines()):
                if line.startswith("BEHAVIOR_RESULT="):
                    return json.loads(line.removeprefix("BEHAVIOR_RESULT="))
            self.fail(f"missing BEHAVIOR_RESULT line:\nSTDOUT:\n{done.stdout}\nSTDERR:\n{done.stderr}")

    def test_multi_host_shipping_version_conflict_and_inode_rotation(self):
        res = self._run_child(r"""
repo_dir, replay_dir, owner = setup_mine_home()
with db.tx() as c:
    c.execute("UPDATE schema_meta SET value = ? WHERE key = 'miner_cutover'", (ts(0),))

token_row, b_token = token_store.issue(owner, "host-b-device", ["hooks:ingest"])
expected_actor = f"client:{token_row['id']}"

home_a_proj = paths.HOME / ".claude" / "projects"
home_b = ROOT / "host_b_home"
state_b = ROOT / "host_b_state"
home_b_proj = home_b / ".claude" / "projects"
state_b.mkdir(parents=True)

write_transcript(home_a_proj, "proj-a/sess-a.jsonl", [
    user_msg("Build the feature", ts(0.5), str(repo_dir)),
    assistant_msg("I edited foo.py", ts(0.8), str(repo_dir), tools=["Edit"]),
    user_msg("No, never use bare except on host A", ts(1.0), str(repo_dir)),
])
b_file = write_transcript(home_b_proj, "proj-b/sess-b.jsonl", [
    user_msg("Refactor module", ts(0.5), str(repo_dir)),
    assistant_msg("I edited bar.py", ts(0.8), str(repo_dir), tools=["Edit"]),
    user_msg("Stop, always pin timeouts on host B", ts(1.0), str(repo_dir)),
])

mine_reply = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": []}, error="")
with (
    mock.patch.object(auditor, "latest_findings", return_value="(none)"),
    mock.patch.object(miner, "sync_feedback"),
    mock.patch.object(miner, "settle_open_prs"),
    mock.patch.object(miner.runner, "run", return_value=mine_reply),
):
    # B's transport fails before +30h
    with mock.patch.object(util, "urlopen_http", side_effect=OSError("network down")):
        try:
            intake_files.ship(projects_dir=home_b_proj, state_dir=state_b, server_url="http://serve.test:9", token=b_token)
            raise AssertionError("expected network error")
        except OSError:
            pass

    # Mine at +24h: prompt holds A's correction only
    with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=24)):
        assert miner.run(apply=False) == 0
    _, prompt_24 = latest_miner_prompt()
    assert "never use bare except on host A" in prompt_24, prompt_24
    assert "always pin timeouts on host B" not in prompt_24, prompt_24

    # At +30h, B ships via urlopen fake -> API handler with host token
    with live_api_with_urlopen_fake() as (base_url, _):
        with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=30)):
            ship_res = intake_files.ship(
                projects_dir=home_b_proj, state_dir=state_b, server_url=base_url, token=b_token
            )
            assert ship_res["files"] == 1 and ship_res["inserted"] >= 1, ship_res

        host_b_id = intake_files.host_id(state_b)
        cursor_key = f"claude_transcripts/{host_b_id}/proj-b/sess-b.jsonl"
        with db.reader() as c:
            cur_row = c.execute("SELECT * FROM cursors WHERE source = ?", (cursor_key,)).fetchone()
            assert cur_row is not None, "relative cursor key missing"
            assert not cursor_key.startswith("/") and str(home_b_proj) not in cursor_key
            poll_row = c.execute("SELECT * FROM source_polls WHERE source = 'claude_transcripts' ORDER BY id DESC LIMIT 1").fetchone()
            assert poll_row is not None and poll_row["actor"] == expected_actor, dict(poll_row)
            count_before = c.execute("SELECT count(*) FROM intake_items WHERE source = 'claude_transcripts'").fetchone()[0]

        # Mine at +48h: prompt holds B's correction once and A's NOT again
        with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=48)):
            assert miner.run(apply=False) == 0
        _, prompt_48 = latest_miner_prompt()
        assert prompt_48.count("always pin timeouts on host B") == 1, prompt_48
        assert "never use bare except on host A" not in prompt_48, prompt_48

        # Stale base_version -> 409 version_conflict and inserts nothing
        st_payload = {
            "host": host_b_id,
            "file": "proj-b/sess-b.jsonl",
            "cursor": json.loads(cur_row["value"]),
            "base_version": 0,
            "items": [{"line": "99", "occurred": ts(31), "rev": "abc", "raw": {"session": "sess-b", "cwd": str(repo_dir), "line": "99", "text": "HUMAN: stale", "strike": False, "reply": True}}],
        }
        try:
            intake_files._http_post_transcript(base_url, b_token, st_payload, "stale-key-1")
            raise AssertionError("expected 409 version_conflict")
        except contract.Problem as err:
            assert err.code == "version_conflict", err
            cur_info = err.details.get("current") or {}
            assert "cursor" in cur_info, err.details
            assert cur_info["version"] == int(cur_row["version"])
            assert cur_info["miner_cutover"] == ts(0)
        with db.reader() as c:
            assert c.execute("SELECT count(*) FROM intake_items WHERE source = 'claude_transcripts'").fetchone()[0] == count_before

        # Same lines with current version inserts nothing
        cur_val = json.loads(cur_row["value"])
        same_batches = intake_files.read_transcripts(host_b_id, {}, ts(0), projects_dir=home_b_proj, state_dir=state_b)
        same_items = same_batches[0].items
        rep_res = intake_files._http_post_transcript(base_url, b_token, {
            "host": host_b_id, "file": "proj-b/sess-b.jsonl", "cursor": cur_val,
            "base_version": int(cur_row["version"]), "items": same_items,
        }, "repeat-key-1")
        assert rep_res["inserted"] == 0, rep_res
        with db.reader() as c:
            assert c.execute("SELECT count(*) FROM intake_items WHERE source = 'claude_transcripts'").fetchone()[0] == count_before

        # Truncate and rewrite under a new inode -> posts only unseen lines
        old_lines = [json.loads(ln) for ln in b_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        b_file.unlink()
        new_lines = old_lines + [
            assistant_msg("I tried again", ts(32.0), str(repo_dir), tools=["Edit"]),
            user_msg("Keep retries bounded under new inode", ts(33.0), str(repo_dir)),
        ]
        write_transcript(home_b_proj, "proj-b/sess-b.jsonl", new_lines)
        rot_res = intake_files.ship(projects_dir=home_b_proj, state_dir=state_b, server_url=base_url, token=b_token)
        assert rot_res["inserted"] == 1, rot_res

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

    def test_session_digest_rules_and_hook_events(self):
        res = self._run_child(r"""
repo_dir, replay_dir, owner = setup_mine_home()
with db.tx() as c:
    c.execute("UPDATE schema_meta SET value = ? WHERE key = 'miner_cutover'", (ts(0),))

proj = paths.HOME / ".claude" / "projects"
sess_file = write_transcript(proj, "p/live.jsonl", [
    user_msg("Implement parser", ts(1.0), str(repo_dir)),
    assistant_msg("Wrote first pass", ts(1.5), str(repo_dir), tools=["Edit"]),
    user_msg("No, validate UTF-8 first", ts(2.0), str(repo_dir)),
])
# Headless session and worktree session must post nothing
write_transcript(proj, "p/headless.jsonl", [
    user_msg("Headless task", ts(1.0), str(repo_dir), entrypoint=intake_files.HEADLESS_ENTRYPOINT),
    user_msg("Headless correction should be ignored", ts(2.0), str(repo_dir), entrypoint=intake_files.HEADLESS_ENTRYPOINT),
])
wt_cwd = str(paths.WORKTREES_DIR / "sample-1")
write_transcript(proj, "p/worktree.jsonl", [
    user_msg("Worktree task", ts(1.0), wt_cwd),
    user_msg("Worktree correction should be ignored", ts(2.0), wt_cwd),
])

mine_reply = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": []}, error="")
with (
    mock.patch.object(auditor, "latest_findings", return_value="(none)"),
    mock.patch.object(miner, "sync_feedback"),
    mock.patch.object(miner, "settle_open_prs"),
    mock.patch.object(miner.runner, "run", return_value=mine_reply),
):
    with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=10)):
        assert miner.run(apply=False) == 0
    _, prompt1 = latest_miner_prompt()
    assert "validate UTF-8 first" in prompt1
    assert "Headless correction" not in prompt1
    assert "Worktree correction" not in prompt1

    # Append a 2nd correction past the cursor + hook events (skill, subagent, and agent=True)
    write_transcript(proj, "p/live.jsonl", [
        assistant_msg("Checked parser output carefully", ts(11.0), str(repo_dir), tools=["Read", "Bash"]),
        user_msg("Also reject empty input streams", ts(12.0), str(repo_dir)),
    ], append=True)
    paths.EVENTS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with paths.EVENTS_FILE.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": ts(11.5), "kind": "skill", "cls": "invoked", "tool": "Skill", "detail": "diagnosing-bugs", "cwd": str(repo_dir)}) + "\n")
        fh.write(json.dumps({"ts": ts(11.6), "kind": "agent", "cls": "spawned", "tool": "Agent", "detail": "explore-subagent: search", "cwd": str(repo_dir)}) + "\n")
        fh.write(json.dumps({"ts": ts(11.7), "kind": "skill", "cls": "invoked", "tool": "Skill", "detail": "agent-only-skill", "agent": True, "cwd": str(repo_dir)}) + "\n")

    with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=20)):
        assert miner.run(apply=False) == 0
    _, prompt2 = latest_miner_prompt()
    assert "HUMAN: Also reject empty input streams" in prompt2, prompt2
    assert "HUMAN (task): Also reject empty input streams" not in prompt2, prompt2
    assert "agent before: Checked parser output carefully" in prompt2, prompt2
    assert "agent tools: Read(app.py), Bash(app.py)" in prompt2, prompt2
    assert "Skills used" in prompt2 and "diagnosing-bugs" in prompt2, prompt2
    assert "Subagents used" in prompt2 and "explore-subagent" in prompt2, prompt2
    assert "agent-only-skill" not in prompt2, prompt2

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

    def test_failure_recovery_closed_at_stability_atomic_commit_and_dedupe(self):
        res = self._run_child(r"""
repo_dir, replay_dir, owner = setup_mine_home()
with db.tx() as c:
    c.execute("UPDATE schema_meta SET value = ? WHERE key = 'miner_cutover'", (ts(0),))

proj = paths.HOME / ".claude" / "projects"
write_transcript(proj, "p/s1.jsonl", [
    user_msg("Initial task", ts(1.0), str(repo_dir)),
    assistant_msg("Step 1", ts(2.0), str(repo_dir), tools=["Edit"]),
    user_msg("Corr +3h alpha", ts(3.0), str(repo_dir)),
    assistant_msg("Step 2", ts(9.0), str(repo_dir), tools=["Edit"]),
    user_msg("Corr +10h beta", ts(10.0), str(repo_dir)),
    assistant_msg("Step 3", ts(19.0), str(repo_dir), tools=["Edit"]),
    user_msg("Corr +20h gamma", ts(20.0), str(repo_dir)),
])

# Seed a recorded pipeline run that ended at +22h (failed so it has signal)
t_id = task_store.task_add("sample", "Recorded failure fixture", title="Recorded failure")
t_num = int(t_id.removeprefix("T-"))
with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=21)):
    rid_rec = record.start("pipeline", repo="sample", issue=t_id, issue_key=t_id, task_id=t_num)
with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=22)):
    record.settle(rid_rec, "failed", summary="step build failed at +22h")

fail_reply = SimpleNamespace(ok=False, cost_usd=0.0, paid_usd=0.0, structured=None, error="model timeout")
good_empty = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": []}, error="")

with (
    mock.patch.object(auditor, "latest_findings", return_value="(none)"),
    mock.patch.object(miner, "sync_feedback"),
    mock.patch.object(miner, "settle_open_prs"),
):
    # Mine at +24h fails -> through_item stays unset (None)
    with mock.patch.object(miner.runner, "run", return_value=fail_reply), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=24)):
        assert miner.run(apply=False) == 1
    assert intake_store.consumer_offset() is None

    # Corrections at +26h and +30h, then good mine at +48h
    write_transcript(proj, "p/s1.jsonl", [
        assistant_msg("Step 4", ts(25.0), str(repo_dir), tools=["Edit"]),
        user_msg("Corr +26h delta", ts(26.0), str(repo_dir)),
        assistant_msg("Step 5", ts(29.0), str(repo_dir), tools=["Edit"]),
        user_msg("Corr +30h epsilon", ts(30.0), str(repo_dir)),
    ], append=True)
    with mock.patch.object(miner.runner, "run", return_value=good_empty), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=48)):
        assert miner.run(apply=False) == 0
    _, prompt_48 = latest_miner_prompt()
    for marker in ("Corr +3h alpha", "Corr +10h beta", "Corr +20h gamma", "Corr +26h delta", "Corr +30h epsilon"):
        assert prompt_48.count(marker) == 1, (marker, prompt_48)
    assert rid_rec in prompt_48, prompt_48

    # Rewrite rid_rec finished to +50h (simulating sync_outcomes closedAt) -> +72h prompt must NOT hold it!
    with db.tx() as c:
        c.execute("UPDATE runs SET finished = ? WHERE id = ?", (ts(50.0), rid_rec))
    write_transcript(proj, "p/s1.jsonl", [
        assistant_msg("Step 6", ts(60.0), str(repo_dir), tools=["Edit"]),
        user_msg("Corr +61h zeta", ts(61.0), str(repo_dir)),
    ], append=True)
    with mock.patch.object(miner.runner, "run", return_value=good_empty), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=72)):
        assert miner.run(apply=False) == 0
    _, prompt_72 = latest_miner_prompt()
    assert "Corr +61h zeta" in prompt_72
    assert rid_rec not in prompt_72, prompt_72

    # Atomic commit rollback when record.settle raises inside commit tx
    prop = {
        "layer": "repo", "repo": "sample", "file": "CLAUDE.md",
        "change": "Always validate inputs before writing files.",
        "why": "Repeated human correction.", "evidence": [], "confidence": 0.95,
    }
    good_prop = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": [prop]}, error="")
    write_transcript(proj, "p/s1.jsonl", [
        assistant_msg("Step 7", ts(75.0), str(repo_dir), tools=["Edit"]),
        user_msg("Corr +76h eta", ts(76.0), str(repo_dir)),
    ], append=True)
    off_before = intake_store.consumer_offset()
    fake_prep = miner.PreparedRepoPR(
        repo=config.load().repo("sample"),
        base="main", branch="arete/miner-test", head="a" * 40, lease="b" * 40,
        title="docs(harness): 1 fix", body="Body", labels=(miner.MINER_LABEL,),
        landed=[prop], existing_url="",
    )

    real_settle = record.settle
    def boom_on_pr_settle(run_id, status, **kw):
        if status in ("pr", "noop"):
            raise RuntimeError("simulated settle crash")
        return real_settle(run_id, status, **kw)

    with (
        mock.patch.object(miner.runner, "run", return_value=good_prop),
        mock.patch.object(miner, "prepare_repo_change", return_value=fake_prep),
        mock.patch.object(miner.record, "settle", side_effect=boom_on_pr_settle),
        mock.patch.object(util, "now", return_value=T0 + timedelta(hours=80)),
    ):
        assert miner.run(apply=True) == 1

    with db.reader() as c:
        assert c.execute("SELECT count(*) FROM config_drafts WHERE kind = 'miner'").fetchone()[0] == 0
        assert c.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0
    assert intake_store.consumer_offset() == off_before
    failed_run = run_store.runs(kind="miner", limit=1)[0]
    assert failed_run["status"] == "failed", failed_run

    # Rerun with same replay answer writes each draft once, 1 outbox pr item per repo, moves both offsets
    with (
        mock.patch.object(miner.runner, "run", return_value=good_prop),
        mock.patch.object(miner, "prepare_repo_change", return_value=fake_prep),
        mock.patch.object(outbox, "deliver_now", return_value={"state": "approved"}),
        mock.patch.object(util, "now", return_value=T0 + timedelta(hours=81)),
    ):
        assert miner.run(apply=True) == 0

    with db.reader() as c:
        mdrafts = [dict(r) for r in c.execute("SELECT * FROM config_drafts WHERE kind = 'miner'")]
        pr_outbox = [dict(r) for r in c.execute("SELECT * FROM outbox WHERE kind = 'pr'")]
    assert len(mdrafts) == 1, mdrafts
    assert len(pr_outbox) == 1, pr_outbox
    off_after = intake_store.consumer_offset()
    assert off_after["through_item"] > off_before["through_item"]
    assert off_after["through_event"] > off_before["through_event"]

    # Owner declines the draft; 3rd mine repeating exact proposal writes NO new draft & summary counts 1 repeat
    assert drafts.move(mdrafts[0]["id"], "valid", "declined", reason="owner declined")
    write_transcript(proj, "p/s1.jsonl", [
        assistant_msg("Step 8", ts(85.0), str(repo_dir), tools=["Edit"]),
        user_msg("Corr +86h theta", ts(86.0), str(repo_dir)),
    ], append=True)
    with (
        mock.patch.object(miner.runner, "run", return_value=good_prop),
        mock.patch.object(miner, "prepare_repo_change", side_effect=AssertionError("repeat should not apply")),
        mock.patch.object(util, "now", return_value=T0 + timedelta(hours=90)),
    ):
        assert miner.run(apply=True) == 0
    with db.reader() as c:
        assert c.execute("SELECT count(*) FROM config_drafts WHERE kind = 'miner'").fetchone()[0] == 1
    third_run = run_store.runs(kind="miner", limit=1)[0]
    assert "1 repeat" in (third_run["summary"] or ""), third_run

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

    def test_open_tx_concurrency_hours_window_7d_cap_and_cutover_migration(self):
        res = self._run_child(r"""
repo_dir, replay_dir, owner = setup_mine_home()
with db.tx() as c:
    c.execute("UPDATE schema_meta SET value = ? WHERE key = 'miner_cutover'", (ts(0),))

proj = paths.HOME / ".claude" / "projects"
write_transcript(proj, "p/w.jsonl", [
    user_msg("Task start", ts(1.0), str(repo_dir)),
    assistant_msg("Work 1", ts(2.0), str(repo_dir), tools=["Edit"]),
    user_msg("Window +3h item", ts(3.0), str(repo_dir)),
    assistant_msg("Work 2", ts(9.0), str(repo_dir), tools=["Edit"]),
    user_msg("Window +10h item", ts(10.0), str(repo_dir)),
    assistant_msg("Work 3", ts(19.0), str(repo_dir), tools=["Edit"]),
    user_msg("Window +20h item", ts(20.0), str(repo_dir)),
])

prop_h = {
    "layer": "repo", "repo": "sample", "file": "CLAUDE.md",
    "change": "Document --hours draft rule.", "why": "Correction at +20h.",
    "evidence": [], "confidence": 0.95,
}
good_empty = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": []}, error="")
good_h = SimpleNamespace(ok=True, cost_usd=0.0, paid_usd=0.0, structured={"proposals": [prop_h]}, error="")

with (
    mock.patch.object(auditor, "latest_findings", return_value="(none)"),
    mock.patch.object(miner, "sync_feedback"),
    mock.patch.object(miner, "settle_open_prs"),
):
    # 1. --hours 2 at +21h: only +20h by occurred, writes draft, leaves offsets unchanged
    with mock.patch.object(miner.runner, "run", return_value=good_h), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=21)):
        assert miner.run(hours=2, apply=False) == 0
    _, prompt_h2 = latest_miner_prompt()
    assert "Window +20h item" in prompt_h2
    assert "Window +10h item" not in prompt_h2
    assert "Window +3h item" not in prompt_h2
    assert intake_store.consumer_offset() is None
    with db.reader() as c:
        assert c.execute("SELECT count(*) FROM config_drafts WHERE kind = 'miner'").fetchone()[0] == 1

    # Nightly mine at +24h still holds +3h, +10h, +20h and establishes offsets
    with mock.patch.object(miner.runner, "run", return_value=good_empty), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=24)):
        assert miner.run(apply=False) == 0
    _, prompt_24 = latest_miner_prompt()
    for m in ("Window +3h item", "Window +10h item", "Window +20h item"):
        assert m in prompt_24, (m, prompt_24)
    assert intake_store.consumer_offset() is not None

    # 2. Open tx concurrency: thread holds pr_comment insert open while mine reads range, then commits
    inserted_ready = threading.Event()
    allow_commit = threading.Event()
    held_item_id = []

    def writer_thread():
        row = {
            "pr_url": "https://github.com/owner/sample/pull/77",
            "kind": "comment", "gh_id": 7701, "repo": "sample", "issue": "77",
            "body": "Concurrent PR comment from open tx", "created": ts(25.0),
            "pr_state": "OPEN", "status": "new",
        }
        raw_bytes = json.dumps(row, sort_keys=True).encode("utf-8")
        raw_text, raw_blob, raw_sha = intake_store.prepare_raw(raw_bytes)
        with db.tx() as c:
            item_num, _ = intake_store.insert_item(
                c,
                source="pr-comments-sample",
                external_key="comment:7701",
                external_rev=raw_sha,
                kind="pr_comment",
                title=row["body"],
                author="owner",
                origin_url=row["pr_url"],
                trust="owner",
                quarantined=0,
                raw=raw_text,
                raw_blob=raw_blob,
                raw_sha256=raw_sha,
                status="new",
                shape="pr_comment",
                received=ts(30.0),
                occurred=ts(25.0),
            )
            insights_store.add_feedback([row])
            held_item_id.append(item_num)
            inserted_ready.set()
            allow_commit.wait(timeout=10)

    wt = threading.Thread(target=writer_thread)
    wt.start()
    assert inserted_ready.wait(timeout=5)

    # Call _run directly while writer_thread holds BEGIN IMMEDIATE lock: reader snapshot does NOT block!
    rid_conc = "min-conc-1"
    # Release writer_thread right when runner.run (or settle) is reached; here no new inputs so release before commit
    orig_advance = intake_store.advance_consumer_offset
    def release_then_advance(*a, **kw):
        return orig_advance(*a, **kw)

    # Start a helper that releases writer_thread after 0.15s so commit tx can proceed cleanly
    threading.Timer(0.15, allow_commit.set).start()
    with (
        mock.patch.object(miner.runner, "run", return_value=good_empty),
        mock.patch.object(miner.record, "settle"),
        mock.patch.object(util, "now", return_value=T0 + timedelta(hours=30)),
    ):
        assert miner._run(config.load(), rid_conc, dry_run=False, apply=False) == 0
    wt.join(timeout=5)
    prompt_conc = (paths.RUNS_DIR / rid_conc / "prompt.md").read_text(encoding="utf-8")
    assert "Concurrent PR comment from open tx" not in prompt_conc

    # Next mine sees the committed PR comment and advances through_item to its id!
    with mock.patch.object(miner.runner, "run", return_value=good_empty), mock.patch.object(util, "now", return_value=T0 + timedelta(hours=31)):
        assert miner.run(apply=False) == 0
    _, prompt_next = latest_miner_prompt()
    assert "Concurrent PR comment from open tx" in prompt_next, prompt_next
    assert intake_store.consumer_offset()["through_item"] == held_item_id[0]

    # 3. Mine 10 days later skips items received > 7 days prior, names range in summary and one inbox item
    stale_ids = []
    with db.tx() as c:
        for idx, body_txt in enumerate(("Stale item one", "Stale item two"), start=1):
            raw_obj = {"session": "stale", "cwd": str(repo_dir), "line": str(idx), "text": f"HUMAN: {body_txt}", "strike": False, "reply": True}
            raw_bytes = json.dumps(raw_obj).encode("utf-8")
            rt, rb, rs = intake_store.prepare_raw(raw_bytes)
            num, _ = intake_store.insert_item(
                c, source="claude_transcripts", external_key=f"stale:s:{idx}", external_rev=rs,
                kind="transcript", title=body_txt, author="", origin_url="p/stale.jsonl",
                trust="untrusted", quarantined=1, raw=rt, raw_blob=rb, raw_sha256=rs,
                status="new", shape="transcript", received=ts(40.0), occurred=ts(40.0),
            )
            stale_ids.append(num)
    with mock.patch.object(miner.runner, "run", return_value=good_empty), mock.patch.object(util, "now", return_value=T0 + timedelta(days=10, hours=31)):
        assert miner.run(apply=False) == 0
    rid_10d, prompt_10d = latest_miner_prompt()
    assert "Stale item one" not in prompt_10d and "Stale item two" not in prompt_10d
    expected_range = f"IN-{stale_ids[0]} to IN-{stale_ids[-1]}"
    run_10d = run_store.run_get(rid_10d)
    assert expected_range in (run_10d["summary"] or ""), run_10d
    skip_inbox = inbox_store.get_open_by_subject(f"miner:skipped:{rid_10d}")
    assert skip_inbox is not None and expected_range in skip_inbox["title"], skip_inbox

# 4. Cutover migration: runs.mined_until = T -> miner_cutover = T, B drops T-30d, first mine has T+1h & T+3h not T-2h
cut_root = ROOT / "cutover_home"
cut_state = cut_root / "state"
cut_cfg = cut_root / "config"
cut_home = cut_root / "home_a"
cut_home_b = cut_root / "home_b"
cut_state_b = cut_root / "state_b"
for d in (cut_state, cut_cfg, cut_home, cut_home_b, cut_state_b):
    d.mkdir(parents=True)
(cut_cfg / "config.toml").write_text(
    '[replay]\nall = true\n[jev]\nenabled = false\n[[repo]]\nname = "sample"\n'
    f'path = {json.dumps(str(repo_dir))}\ngithub = "owner/sample"\ntracker = "local"\nmine = true\n',
    encoding="utf-8",
)
cut_T = ts(100.0)
with mock.patch.multiple(
    paths,
    HOME=cut_home,
    STATE_DIR=cut_state,
    DB_FILE=cut_state / "arete.db",
    CONFIG_DIR=cut_cfg,
    CONFIG_FILE=cut_cfg / "config.toml",
    LOCKS_DIR=cut_state / "locks",
    RUNS_DIR=cut_state / "runs",
    LOG_DIR=cut_root / "logs",
    EVENTS_FILE=cut_state / "events.jsonl",
):
    db.migrate(through=db.INTAKE_FILES_MINER_SCHEMA - 1)
    with db.tx() as c:
        c.execute(
            "INSERT INTO runs (id, kind, status, started, finished, mined_until, version) "
            "VALUES ('min-prev', 'miner', 'noop', ?, ?, ?, 1)",
            (ts(99.0), ts(99.5), cut_T),
        )
    db.migrate()
    assert intake_store.miner_cutover() == cut_T
    cut_owner = principals.seed_owner("owner@example.test")
    token_store.init_owner()
    _, cut_b_token = token_store.issue(cut_owner, "cut-host-b", ["hooks:ingest"])

    write_transcript(cut_home / ".claude" / "projects", "p/a.jsonl", [
        user_msg("Task A", ts(97.0), str(repo_dir)),
        assistant_msg("Before T", ts(97.5), str(repo_dir), tools=["Edit"]),
        user_msg("Correction T-2h must be excluded", ts(98.0), str(repo_dir)),
        assistant_msg("After T", ts(100.5), str(repo_dir), tools=["Edit"]),
        user_msg("Correction T+1h on A must be included", ts(101.0), str(repo_dir)),
    ])
    write_transcript(cut_home_b / ".claude" / "projects", "p/b.jsonl", [
        user_msg("Old task B", ts(100.0 - 24 * 30), str(repo_dir)),
        assistant_msg("Old work", ts(100.0 - 24 * 30 + 0.5), str(repo_dir), tools=["Edit"]),
        user_msg("Correction T-30d must be excluded", ts(100.0 - 24 * 30 + 1.0), str(repo_dir)),
        assistant_msg("New work B", ts(102.5), str(repo_dir), tools=["Edit"]),
        user_msg("Correction T+3h on B must be included", ts(103.0), str(repo_dir)),
    ])

    with (
        live_api_with_urlopen_fake() as (cut_url, _),
        mock.patch.object(auditor, "latest_findings", return_value="(none)"),
        mock.patch.object(miner, "sync_feedback"),
        mock.patch.object(miner, "settle_open_prs"),
        mock.patch.object(miner.runner, "run", return_value=good_empty),
    ):
        with mock.patch.object(util, "now", return_value=T0 + timedelta(hours=105)):
            ship_b = intake_files.ship(
                projects_dir=cut_home_b / ".claude" / "projects",
                state_dir=cut_state_b,
                server_url=cut_url,
                token=cut_b_token,
            )
            assert ship_b["inserted"] == 1, ship_b
            assert miner.run(apply=False) == 0

    _, cut_prompt = latest_miner_prompt()
    assert "Correction T+1h on A must be included" in cut_prompt, cut_prompt
    assert "Correction T+3h on B must be included" in cut_prompt, cut_prompt
    assert "Correction T-2h must be excluded" not in cut_prompt, cut_prompt
    assert "Correction T-30d must be excluded" not in cut_prompt, cut_prompt
    with db.reader() as c:
        bad_occ = c.execute("SELECT * FROM intake_items WHERE occurred IS NOT NULL AND occurred < ?", (cut_T,)).fetchall()
        assert bad_occ == [], [dict(r) for r in bad_occ]

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

