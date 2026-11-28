from __future__ import annotations

import random
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from arete import (
    adw,
    adwgraph,
    api,
    config,
    configcheck,
    connectors,
    contract,
    dashboard,
    drafts,
    intake_files,
    intake_rules,
    lines,
    paths,
    sources,
    sync,
    viewfilter,
)
from arete.lab import experiment
from arete.store import intake as intake_store


class HttpApiBoundaryFuzzTests(unittest.TestCase):
    def test_insights_and_bounded_integer_query_validation(self):
        with mock.patch("arete.insights.insights_screen", side_effect=ValueError("cannot look back")), \
             mock.patch("arete.store.db.reader") as reader_ctx:
            reader_ctx.return_value.__enter__.return_value = object()
            with self.assertRaises(contract.Problem) as ctx:
                api.read_insights_screen({"days": "999"})
            self.assertEqual(ctx.exception.code, "invalid_input")

        for bad_days in ("nan", "inf", "-inf", "-1", "1e9", "36501", True, "abc"):
            with self.assertRaises(contract.Problem) as ctx:
                api.read_insights_screen({"days": bad_days})
            self.assertEqual(ctx.exception.code, "invalid_input")

            with self.assertRaises(contract.Problem) as ctx:
                api.read_insight({"chart": "cost", "days": bad_days})
            self.assertEqual(ctx.exception.code, "invalid_input")

        huge_digits = "9" * 5000
        for bad_seq in ("-1", "١٢", "1.5", huge_digits, str(1 << 63), True):
            with self.assertRaises(contract.Problem) as ctx:
                api.read_insight({"chart": "cost", "min_seq": bad_seq})
            self.assertEqual(ctx.exception.code, "invalid_input")

        for bad_prio in ([], "4", "0", "١", True, huge_digits):
            with self.assertRaises(contract.Problem) as ctx:
                api.read("inbox.list", {"priority": bad_prio}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

        for bad_limit in ("0", "-5", "1001", "abc", huge_digits, True):
            with self.assertRaises(contract.Problem) as ctx:
                api.read("intake.list", {"limit": bad_limit}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

        for bad_num in ("0", "-1", "١", huge_digits, str(1 << 63), True):
            with self.assertRaises(contract.Problem) as ctx:
                api.read("turn.list", {"run": "run-1", "node": "build", "try": bad_num}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

            with self.assertRaises(contract.Problem) as ctx:
                api.read("turn.get", {"run": "run-1", "node": "build", "try": "1", "n": bad_num}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

        for hist_op in ("project.history", "line.history", "view.history"):
            key = hist_op.split(".")[0]
            for bad_val in ("0", "501", huge_digits, True):
                with self.assertRaises(contract.Problem) as ctx:
                    api.read(hist_op, {key: "id1", "limit": bad_val}, handler=None)
                self.assertEqual(ctx.exception.code, "invalid_input")
            with self.assertRaises(contract.Problem) as ctx:
                api.read(hist_op, {key: "id1", "after": huge_digits}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

    def test_account_status_config_check_and_dashboard_step_type_confusion(self):
        for bad_ep in ("http://169.254.169.254/latest/meta-data", "javascript:alert(1)", "https://user:pass@evil.com"):
            with self.assertRaises(contract.Problem) as ctx:
                api.read("account.status", {"endpoint": bad_ep}, handler=None)
            self.assertEqual(ctx.exception.code, "invalid_input")

        with self.assertRaises(contract.Problem) as ctx:
            api.mutation("config.check", {"kind": "prompt", "name": "../../.git/config", "body": "x"}, handler=None)
        self.assertEqual(ctx.exception.code, "validation")

        fake_handler = SimpleNamespace(body=lambda: {"set": ["not-a-dict"]})
        with self.assertRaises(dashboard.Refusal) as ctx:
            dashboard.post_run(fake_handler, "run-1/steps/build", {})
        self.assertEqual(ctx.exception.status, 400)

    def test_lines_int64_overflow_rejected_before_sqlite(self):
        with self.assertRaises(lines.ValidationError):
            lines._validate_project_image({"id": "proj", "name": "Proj", "priority": 1 << 63})
        with self.assertRaises(lines.ValidationError):
            lines._validate_project_image({"id": "proj", "name": "Proj", "priority": -(1 << 63) - 1})
        cfg = config.Config(repos=(config.Repo(name="sample", path=Path(".")),))
        with mock.patch("arete.lines.projects_store.get_project", return_value={"id": "proj"}):
            with self.assertRaises(lines.ValidationError):
                lines._validate_line_image(None, {
                    "id": "line1",
                    "project": "proj",
                    "name": "Line",
                    "kind": "pipeline",
                    "repo": "sample",
                    "wip_limit": 1 << 63,
                }, cfg=cfg)
            with self.assertRaises(lines.ValidationError):
                lines._validate_line_image(None, {
                    "id": "line1",
                    "project": "proj",
                    "name": "Line",
                    "kind": "pipeline",
                    "repo": "sample",
                    "priority": -(1 << 63) - 1,
                }, cfg=cfg)

    def test_seeded_api_read_fuzz_never_raises_unhandled_exceptions(self):
        rng = random.Random(20261128)
        weird_values: list[object] = [
            "", "0", "-1", "9" * 4500, "nan", "inf", "١٢", "true", "http://169.254.169.254",
            "../../etc/passwd", "a\x00b", None, True, False, 1 << 80, ["x"], {"k": "v"},
        ]
        for _ in range(120):
            op = rng.choice(["insight.get", "insights_screen.get", "inbox.list", "intake.list", "account.status"])
            payload = {
                "chart": rng.choice(["cost", "bad", ""]),
                "days": rng.choice(weird_values),
                "min_seq": rng.choice(weird_values),
                "priority": rng.choice(weird_values),
                "limit": rng.choice(weird_values),
                "endpoint": rng.choice(weird_values),
            }
            try:
                if op == "insight.get":
                    with mock.patch("arete.insights.query", return_value=({}, "etag")):
                        api.read(op, payload, handler=None)
                elif op == "insights_screen.get":
                    with mock.patch("arete.insights.insights_screen", return_value={"ok": True}), \
                         mock.patch("arete.store.db.reader") as reader_ctx:
                        reader_ctx.return_value.__enter__.return_value = object()
                        api.read(op, payload, handler=None)
                elif op == "inbox.list":
                    with mock.patch("arete.inbox.list", return_value=[]):
                        api.read(op, payload, handler=None)
                elif op == "intake.list":
                    with mock.patch("arete.intake_service.list_items", return_value=[]), \
                         mock.patch("arete.store.db.reader") as reader_ctx:
                        reader_ctx.return_value.__enter__.return_value = object()
                        api.read(op, payload, handler=None)
                else:
                    with mock.patch("arete.connectors.paths.DB_FILE", Path("/nonexistent/arete.db")):
                        api.read(op, payload, handler=None)
            except contract.Problem:
                pass


class IntakeConnectorsViewfilterFuzzTests(unittest.TestCase):
    def test_intake_parse_id_and_hook_event_validation(self):
        for bad_id in ("IN-0", "IN-١٢", "IN-" + ("9" * 30), "9" * 5000, str(1 << 63), -5, True, "IN-1 OR 1=1"):
            self.assertIsNone(intake_store.parse_id(bad_id))
        self.assertEqual(intake_store.parse_id("IN-42"), 42)
        self.assertEqual(intake_store.parse_id("42"), 42)

        for bad_cursor in ("bad", {"inode": True, "size": 0, "offset": 0}, {"inode": -1, "size": 0, "offset": 0},
                           {"inode": 1 << 63, "size": 0, "offset": 0}, {"inode": 1}):
            with self.assertRaises(contract.Problem) as ctx:
                intake_files.ingest_hook_events("deadbeef", bad_cursor, None, [])  # type: ignore[arg-type]
            self.assertEqual(ctx.exception.code, "invalid_input")

        with self.assertRaises(contract.Problem):
            intake_files.ingest_hook_events(
                "deadbeef",
                {"inode": 1, "size": 10, "offset": 0},
                None,
                [{"external_key": ""}],
            )

    def test_intake_rules_redos_path_traversal_and_nan_confidence(self):
        evil_patterns = [
            "(a+)+$",
            "(.*)*",
            "(a|aa)+",
            "([a-z]+){1,5}",
            "a" * 501,
            "a\x00b",
        ]
        for pat in evil_patterns:
            rule_data = {
                "domain": "triage",
                "sources": ["github"],
                "match": {"title_regex": pat},
            }
            with self.assertRaises(ValueError):
                intake_rules.validate_rule("evil", rule_data, extra_sources={"github"})

            rule = intake_rules.IntakeRule(name="evil", domain="triage", match={"title_regex": pat})
            t0 = time.monotonic()
            self.assertFalse(intake_rules._rule_matches(rule, {"title": "a" * 40 + "!"}))
            self.assertLess(time.monotonic() - t0, 0.2)

        bad_rule = intake_rules.IntakeRule(name="trav", domain="triage", prompt="../secrets", schema="intake_extract")
        with self.assertRaises(ValueError):
            intake_rules.resolve_prompt_and_schema(bad_rule)

        cands = intake_rules.apply_rule_to_candidates(
            [
                {"title": "Fix crash", "match_confidence": float("nan")},
                {"title": "Fix leak", "match_confidence": float("inf")},
                {"title": "Valid", "match_confidence": 0.75},
            ],
            "raw",
            None,
        )
        self.assertIsNone(cands[0]["match_confidence"])
        self.assertIsNone(cands[1]["match_confidence"])
        self.assertEqual(cands[2]["match_confidence"], 0.75)

    def test_connectors_ssrf_port_and_malformed_ipv6_defenses(self):
        # Local loopback mocks must continue to work for tests.
        self.assertEqual(connectors.normalize_endpoint("http://127.0.0.1:8080/", service="github"), "http://127.0.0.1:8080")
        self.assertEqual(connectors.normalize_endpoint("http://localhost:9000", service="jira"), "http://localhost:9000")
        self.assertEqual(connectors.normalize_endpoint("http://[::1]:8080", service="github"), "http://[::1]:8080")

        blocked_urls = [
            "http://169.254.169.254/latest/meta-data",
            "https://169.254.169.254/latest/meta-data",
            "https://[::ffff:169.254.169.254]",
            "https://[fe80::1]",
            "https://[fe80::1%eth0]",
            "https://[fd00:ec2::254]",
            "https://0.0.0.0",
            "https://[::]",
            "https://metadata.google.internal",
            "https://metadata.google.internal.",
            "https://api.github.com:0",
            "https://api.github.com:99999",
            "https://user:pass@api.github.com",
            "https://evil.com\\@api.github.com",
            "file:///etc/passwd",
            "gopher://127.0.0.1:6379/_INFO",
            "https://[::1",
        ]
        for url in blocked_urls:
            with self.assertRaises(ValueError, msg=f"expected {url!r} to be rejected"):
                connectors.normalize_endpoint(url, service="github")

        # Malformed IPv6 in contains_credential_literal must not raise ValueError.
        self.assertIsNone(connectors.contains_credential_literal(data={"endpoint": "https://[::1"}))

    def test_sources_error_scrubbing_and_sync_traversal_guard(self):
        src = sources.Src(
            id="gh-test",
            definition={"type": "github", "repo": "o/r"},
            origin="file",
            loops=(),
            version="v1",
            scope_sha="abc",
            dir=Path("."),
        )
        cfg = config.Config(repos={})
        with mock.patch("arete.sources.source_store.cursor", return_value=None), \
             mock.patch("arete.sources.intake_store.item_identities", return_value=set()), \
             mock.patch("arete.sources.SOURCES", {"github": SimpleNamespace(fetch=mock.Mock(side_effect=RuntimeError("boom ghp_secret123")))}), \
             mock.patch("arete.sources.scrub.text", return_value="boom [REDACTED]") as scrub_mock:
            res = sources.dry_run(src, cfg)
            self.assertFalse(res["ok"])
            self.assertIn("[REDACTED]", res["error"])
            scrub_mock.assert_called_once()

        self.assertEqual(sync.sync_config("../../etc/passwd")["fields"]["title"], "remote")

    def test_viewfilter_bounds_depth_int64_and_fuzz(self):
        for bad_filter in (
            "state = " + ("a" * 5000),
            " ".join(["state = open and"] * 200) + " state = open",
            "(" * 50 + "state = open" + ")" * 50,
            "state = \"bad\x00val\"",
            "priority = 99999999999999999999",
            f"priority = {1 << 63}",
            f"fault = {-(1 << 63) - 1}",
        ):
            with self.assertRaises(viewfilter.FilterError):
                viewfilter.compile(bad_filter)

        rng = random.Random(20261128)
        vocab = ["state", "priority", "fault", "label", "=", "!=", "in", "(", ")", ",", "and", "or", '"', "\\", "9" * 30, "\x00", "1"]
        for _ in range(300):
            expr = " ".join(rng.choice(vocab) for _ in range(rng.randint(1, 35)))
            try:
                sql = viewfilter.compile(expr)
                self.assertIsInstance(sql, str)
            except viewfilter.FilterError:
                pass


class AdwDraftsExperimentFuzzTests(unittest.TestCase):
    def test_adwgraph_large_chain_cycles_depth_and_corrupt_inputs(self):
        # 1500-node chain must not trigger RecursionError in check()/_find_non_retry_cycles.
        lib = {
            "step": [{"id": "s1", "in": [], "outcomes": ["pass"], "out": []}],
            "trigger": [{"id": "t1", "out": []}],
        }
        nodes = [{"id": f"n{i}", "step": "s1"} for i in range(1500)]
        nodes.append({"id": "fin", "finish": "done"})
        wires = [{"from": f"n{i}.pass", "to": f"n{i + 1}.in", "kind": "pass"} for i in range(1499)]
        wires.append({"from": "n1499.pass", "to": "fin.in", "kind": "pass"})
        findings = adwgraph.check({"node": nodes, "wire": wires}, library=lib)
        self.assertEqual(findings, [])

        # Unknown wire kind and retry self-loop are flagged cleanly.
        self.assertTrue(any(f["code"] == "dead_wire" for f in adwgraph.check({"node": [{"id": "a", "step": "s1"}], "wire": [{"from": "a.pass", "to": "a.in", "kind": "bogus"}]}, library=lib)))
        self.assertTrue(any(f["code"] == "cycle" for f in adwgraph.check({"node": [{"id": "a", "step": "s1"}], "wire": [{"from": "a.pass", "to": "a.in", "kind": "retry", "tries": "setting:build.tries"}]}, library=lib)))
        self.assertTrue(adwgraph.check("not-a-dict"))  # type: ignore[arg-type]

        # Deeply nested retry loops (>32) must raise GraphError, not RecursionError.
        deep_nodes = [{"id": f"h{i}", "step": "s1"} for i in range(36)]
        deep_nodes.append({"id": "fin", "finish": "done"})
        deep_wires = []
        for i in range(35):
            deep_wires.append({"from": f"h{i}.fail", "to": f"h{i + 1}.in", "kind": "retry", "tries": "setting:build.tries"})
            deep_wires.append({"from": f"h{i}.pass", "to": "fin.in", "kind": "pass"})
        deep_wires.append({"from": "h35.pass", "to": "h0.in", "kind": "pass"})
        with self.assertRaises(adwgraph.GraphError):
            adwgraph.compile({"node": deep_nodes, "wire": deep_wires}, library=lib)

    def test_adw_deep_nesting_and_bad_triggers(self):
        nested: dict[str, object] = {"finish": "done"}
        for _ in range(40):
            nested = {"when": "documents", "then": [nested]}
        errors: list[str] = []
        adw._validate_step_list([nested], "steps", 0, errors)
        self.assertTrue(any("maximum depth" in e for e in errors))

        nested_val: object = "leaf"
        for _ in range(40):
            nested_val = [nested_val]
        val_errors: list[str] = []
        adw._validate_placeholders(nested_val, "steps[0].arg", 0, val_errors)
        self.assertTrue(any("maximum depth" in e for e in val_errors))

        self.assertFalse(adw._adw_has_step([nested], "build"))
        with self.assertRaises(ValueError):
            adw._resolve_value(nested_val, [])
        with self.assertRaises(ValueError):
            adw._outline_steps([nested], [])

        problems, _ = adw.validate_triggers(
            {"trigger": [{"id": "t1", "kind": "schedule", "every": 123}]},
            adw_name="test",
            known_source_ids=set(),
            source_types={},
            where="adw/test",
        )
        self.assertTrue(any("string" in p for p in problems))

    def test_configcheck_drafts_and_experiment_traversal_and_ref_injection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for bad_rel in ("../evil.toml", "a/../../.git/config", "secrets/key.json", "prompts/a\x00b.md", "prompts\\evil.md", ".git/HEAD"):
                with self.assertRaises(ValueError):
                    configcheck.validate_config_rel(bad_rel, root)
                report = configcheck.check("prompt", "evil", bad_rel, "hello", config_dir=root)
                self.assertFalse(report["ok"])
                with self.assertRaises(ValueError):
                    configcheck._overlay_config_dir(root, bad_rel, b"x", root / "overlay")
                with self.assertRaises(contract.Problem):
                    drafts.create_and_check("prompt", "evil", "hello", path=bad_rel)

        for bad_kind, bad_name in (("prompt", "../evil"), ("step_settings", "../../evil"), ("loop", "a..b/c")):
            with self.assertRaises(contract.Problem):
                drafts.default_path(bad_kind, bad_name)

        self.assertFalse(drafts._matches_base_version("9" * 5000, 1, None))
        with self.assertRaises(contract.Problem):
            drafts._resolve_try_step({"step_id": "9" * 5000})

        with self.assertRaises(contract.Problem) as ctx:
            drafts._arm_activation_spec({"evidence": {"arm_commit": "--upload-pack=evil"}}, Path("."))
        self.assertEqual(ctx.exception.code, "validation")

        with mock.patch("arete.drafts.configitems.item"), \
             mock.patch("arete.drafts.record.start", return_value="run-1"), \
             mock.patch("arete.drafts.record.write_launch"), \
             mock.patch("arete.drafts.record.failed_on_crash"), \
             mock.patch("arete.control.command", return_value=["arete"]), \
             mock.patch("arete.control.detach") as detach_mock, \
             mock.patch("arete.drafts.run_store.run_get", return_value={"id": "run-1"}):
            drafts.start_config_ask(
                "prompt",
                "build",
                instruction="- leading dash instruction",
                base_version="0",
            )
            launched_args = detach_mock.call_args[0][0]
            self.assertIn("--instruction=- leading dash instruction", launched_args)

        repo = config.Repo(name="sample", path=Path("."))
        with self.assertRaises(experiment.Refused):
            experiment.read_extras(repo, "arm1", {"files": {"../escape.txt": "bad"}})

        exp = SimpleNamespace(
            name="exp1",
            repo=repo,
            atom="build",
            vary=("settings.build.model",),
            arms={"a": {}, "b": {}},
            extras={"a": {"files": {"../../escape.txt": "bad"}}, "b": {}},
            accept={"baseline": "a"},
            layer=config.RepoLayer(dir=Path(".")),
        )
        with self.assertRaises(ValueError):
            experiment.arm_file_changes(exp, "a", "")  # type: ignore[arg-type]

        with mock.patch("arete.lab.experiment.configrepo.ensure_repo"), \
             mock.patch("arete.lab.experiment.configrepo.live_sha", return_value="a" * 40), \
             mock.patch("arete.lab.experiment.configrepo.live_bytes", return_value=b""), \
             self.assertRaises(experiment.Refused):
            experiment.prepare_arms(exp, reuse_commits={"a": "--evil-git-ref"})  # type: ignore[arg-type]

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state"
            with mock.patch.object(paths, "STATE_DIR", state_dir), \
                 mock.patch("arete.store.exports.require_not_fenced"), \
                 mock.patch("arete.lab.experiment._manifest_bytes_for", return_value=b'repo = "sample"\natom = "build"\n[arms.a]\n[arms.b]\n'), \
                 self.assertRaises(experiment.Refused):
                experiment.launch_async("exp1", run_args={"out": str(Path(tmp) / "outside.jsonl")})


if __name__ == "__main__":
    unittest.main()
