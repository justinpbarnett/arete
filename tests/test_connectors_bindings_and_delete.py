from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from arete import api_check

REPO_ROOT = Path(__file__).resolve().parent.parent


def _run_isolated(script: str, timeout: int = 30) -> dict:
    with tempfile.TemporaryDirectory(prefix="arete-conn916-") as td:
        root = Path(td)
        env = {
            **api_check.isolated_env(root),
            "ARETE_TEST_FAST_SYNC": "1",
            "PYTHONPATH": str(REPO_ROOT),
        }
        proc = subprocess.run(
            [sys.executable, "-I", "-B", "-c", script, str(root)],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            stdin=subprocess.DEVNULL,
        )
        line = next((ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT=")), "")
        if proc.returncode != 0 or not line:
            raise AssertionError(
                f"isolated child failed (rc={proc.returncode})\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        return json.loads(line.removeprefix("RESULT="))


class ConnectorSourceBindingAndRevalidationTests(unittest.TestCase):
    class_timeout = 30

    def test_bind_sources_poll_real_drivers_counts_rotation_edits_and_origins(self):
        result = _run_isolated(r"""
import base64
import http.client
import json
import os
import sys
import threading
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from arete import (
    accounts,
    config,
    configcheck,
    configrepo,
    connectors,
    dashboard,
    drafts,
    loops,
    paths,
    principals,
    secretstore,
    sources,
    tailnet,
    util,
)
from arete.store import db
from arete.store import inbox as inbox_store
from arete.store import loops as loop_store
from arete.store import sources as source_store
from arete.store import tokens as token_store

root = Path(sys.argv[1])
store_dir = root / "pve-secrets"
store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
os.chmod(store_dir, 0o700)

db.migrate()
owner = principals.seed_owner("owner@example.com")

now_dt = util.now()
old_ts = util.iso(now_dt - timedelta(hours=3))
older2_ts = util.iso(now_dt - timedelta(hours=4))
recent_ts = util.iso(now_dt + timedelta(seconds=30))

state = {
    "gh_issues": [
        {
            "number": 7,
            "title": "GH baseline issue",
            "user": {"login": "alice"},
            "html_url": "https://gh-work.example/acme/app/issues/7",
            "updated_at": old_ts,
            "body": "baseline body",
            "labels": [{"name": "bug"}],
        }
    ],
    "jira_a_issues": [
        {
            "key": "PROJ-1",
            "fields": {
                "summary": "Site A baseline",
                "status": {"name": "Open"},
                "reporter": {"displayName": "Alice"},
                "updated": old_ts,
                "labels": ["triage"],
                "description": "site a",
            },
        }
    ],
    "jira_b_issues": [
        {
            "key": "PROJ-1",
            "fields": {
                "summary": "Site B same external key",
                "status": {"name": "Open"},
                "reporter": {"displayName": "Bob"},
                "updated": recent_ts,
                "labels": ["triage"],
                "description": "site b",
            },
        },
        {
            "key": "PROJ-9",
            "fields": {
                "summary": "Site B older held item",
                "status": {"name": "Open"},
                "reporter": {"displayName": "Bob"},
                "updated": older2_ts,
                "labels": ["triage"],
                "description": "site b old",
            },
        },
    ],
}

gh_hits = []
jira_a_hits = []
jira_b_hits = []


def start_srv(handler_cls):
    with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    srv.daemon_threads = False
    th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01})
    th.start()
    return srv, th, f"http://127.0.0.1:{srv.server_port}"


class FakeGitHubHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        gh_hits.append((self.path, self.headers.get("Authorization")))
        if self.path == "/user":
            body = json.dumps({"login": "gh-work-bot"}).encode()
        elif self.path.startswith("/repos/acme/app/issues"):
            body = json.dumps(state["gh_issues"]).encode()
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-RateLimit-Remaining", "4999")
        self.end_headers()
        self.wfile.write(body)


def make_jira_handler(hit_log, key_name):
    class FakeJiraHandler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            hit_log.append((self.path, self.headers.get("Authorization")))
            if self.path.startswith("/rest/api/3/search/jql"):
                body = json.dumps({"issues": state[key_name], "isLast": True}).encode()
            elif self.path == "/rest/api/3/myself":
                body = json.dumps({"accountId": key_name}).encode()
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-RateLimit-Remaining", "99")
            self.end_headers()
            self.wfile.write(body)

    return FakeJiraHandler


gh_srv, gh_th, gh_url = start_srv(FakeGitHubHandler)
ja_srv, ja_th, ja_url = start_srv(make_jira_handler(jira_a_hits, "jira_a_issues"))
jb_srv, jb_th, jb_url = start_srv(make_jira_handler(jira_b_hits, "jira_b_issues"))

repo_dir = root / "app-repo"
repo_dir.mkdir(parents=True, exist_ok=True)
cfg_toml = (
    'alert_repo = "acme/alerts"\n'
    "[secrets]\n"
    'store = "pve_store"\n'
    f'store_dir = {json.dumps(str(store_dir))}\n'
    "[[repo]]\n"
    'name = "app"\n'
    f'path = {json.dumps(str(repo_dir))}\n'
    'github = "acme/app"\n'
)
paths.CONFIG_FILE.write_text(cfg_toml, encoding="utf-8")
configrepo.init()

gh_tok_1 = "synthetic-gh-token-v1-abc123"
gh_tok_2 = "synthetic-gh-token-v2-xyz789"
ja_tok = "synthetic-jira-a-tok-11111"
jb_tok = "synthetic-jira-b-tok-22222"

gh_row = secretstore.put("connector:github-work", "GITHUB_TOKEN", gh_tok_1, "api_key", owner, provider="github")
ja_row = secretstore.put("connector:jira-prod", "JIRA_API_TOKEN", ja_tok, "api_key", owner, provider="jira")
jb_row = secretstore.put("global", "JIRA_B_TOKEN", jb_tok, "api_key", owner, provider="jira")

acct_gh = accounts.record_workspace(gh_row, "github", "token")
acct_ja = accounts.record_workspace(ja_row, "jira", "api_key")
acct_jb = accounts.record_workspace(jb_row, "jira", "api_key")

with db.tx() as c:
    c.execute("UPDATE accounts SET usage_scope = ? WHERE id = ?", (gh_url, acct_gh["id"]))
    c.execute("UPDATE accounts SET usage_scope = ? WHERE id = ?", (ja_url, acct_ja["id"]))
    c.execute("UPDATE accounts SET usage_scope = ? WHERE id = ?", (jb_url, acct_jb["id"]))
    token_store.ensure_key(c)
    _, owner_session = token_store.issue(
        owner, "owner-session", ["*"], kind="session", expires=token_store.session_lifetime(util.now())
    )

class QuietHandler(dashboard.Handler):
    def log_request(self, *_):
        pass

    def admit(self, method, path):
        self.server.tls = object()
        try:
            return super().admit(method, path)
        finally:
            self.server.tls = None

address = "127.0.0.1"
node = tailnet.Node((address,), frozenset({address}), address)
class _TestLogins(tailnet.Logins):
    def of(self, _peer):
        return "owner@example.com"

with mock.patch("socket.getfqdn", return_value=address):
    server = tailnet.Server(address, 0, node, _TestLogins(mock.Mock()), False, QuietHandler, dashboard.Redirect)
    server.daemon_threads = False
    srv_thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    srv_thread.start()

try:
    hdrs = {"Content-Type": "application/json", "Cookie": f"__Host-arete_session={owner_session}", "X-Arete": "1"}

    def req(method, path, body=None, *, key=None, expected=200):
        conn = http.client.HTTPConnection(address, server.server_port, timeout=10)
        try:
            h = dict(hdrs)
            if key:
                h["Idempotency-Key"] = f"idem-916-{key}"
            conn.request(method, path, body=None if body is None else json.dumps(body), headers=h)
            resp = conn.getresponse()
            raw = resp.read()
            data = json.loads(raw) if raw else {}
            assert resp.status == expected, (method, path, resp.status, data)
            return data
        finally:
            conn.close()

    def activate_cfg(kind, name, body, base_ver, tag):
        dr = req("PUT", f"/api/v1/config/{kind}/{name}/draft", {"body": body, "why": tag}, key=f"dr-{tag}", expected=201)
        assert dr["draft"]["state"] == "valid", dr
        return req("POST", f"/api/v1/config/{kind}/{name}/activate", {"draft": dr["draft"]["id"], "base_version": base_ver}, key=f"act-{tag}")

    gh_conn_toml = (
        'schema = 1\n'
        'id = "github-work"\n'
        'name = "Work GitHub"\n'
        'service = "github"\n'
        'driver = "github"\n'
        f'account = {json.dumps(acct_gh["id"])}\n'
        'enabled = true\n'
        f'endpoint = {json.dumps(gh_url)}\n'
        '[secrets]\n'
        'api_token = "secret:connector:github-work/GITHUB_TOKEN"\n'
    )
    jira_conn_a_toml = (
        'schema = 1\n'
        'id = "jira-prod"\n'
        'name = "Prod Jira"\n'
        'service = "jira"\n'
        'driver = "jira"\n'
        f'account = {json.dumps(acct_ja["id"])}\n'
        'enabled = true\n'
        f'endpoint = {json.dumps(ja_url)}\n'
        '[options]\n'
        'email = "prod-a@example.com"\n'
        '[secrets]\n'
        'api_token = "secret:connector:jira-prod/JIRA_API_TOKEN"\n'
    )
    activate_cfg("connector", "github-work", gh_conn_toml, 0, "conn-gh")
    activate_cfg("connector", "jira-prod", jira_conn_a_toml, 0, "conn-ja")

    # Strict connector-reference validation refusals on sources & inline loops:
    bad_src_cases = [
        ("bad-missing", 'type = "jira"\njql = "project = PROJ"\nconnector = "no-such-conn"\n'),
        ("bad-service", 'type = "jira"\njql = "project = PROJ"\nconnector = "github-work"\n'),
        ("bad-cmd-conn", 'type = "command"\ncommand = "true"\nconnector = "github-work"\n'),
    ]
    for sid, sbody in bad_src_cases:
        chk = req("POST", f"/api/v1/config/source/{sid}/check", {"body": sbody}, key=f"chk-{sid}")
        assert chk["report"]["ok"] is False, (sid, chk)

    bad_loop = (
        'kind = "command"\n'
        '[run]\ncommand = "true"\n'
        '[[source]]\nid = "inline-bad"\ntype = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "jira-prod"\n'
    )
    chk_bad_lp = req("POST", "/api/v1/config/loop/bad-loop/check", {"body": bad_loop}, key="chk-bad-lp")
    assert chk_bad_lp["report"]["ok"] is False, chk_bad_lp

    # Activate valid file source (jira-feed) and inline loop source (gh-inline) + file-ref loop for jira-feed.
    jira_src_v1 = (
        'type = "jira"\n'
        'jql = "project = PROJ"\n'
        'connector = "jira-prod"\n'
        'every = "5m"\n'
    )
    activate_cfg("source", "jira-feed", jira_src_v1, 0, "src-jira")

    loop_toml = (
        'kind = "command"\n'
        '[run]\ncommand = "true"\n'
        '[[source]]\nid = "jira-feed"\n'
        '[[source]]\nid = "gh-inline"\ntype = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "github-work"\nevery = "5m"\n'
    )
    activate_cfg("loop", "work-watch", loop_toml, 0, "loop-work")

    # Verify connector views expose exact authoritative source references & counts!
    gh_view = req("GET", "/api/v1/connectors/github-work")["connector"]
    ja_view = req("GET", "/api/v1/connectors/jira-prod")["connector"]
    assert gh_view["references_ok"] is True and gh_view["source_count"] == 1 and gh_view["sources"] == ["gh-inline"], gh_view
    assert ja_view["references_ok"] is True and ja_view["source_count"] == 1 and ja_view["sources"] == ["jira-feed"], ja_view

    # Unreadable reference coverage fails closed (source_count is None, NEVER 0)!
    broken = paths.CONFIG_DIR / "sources" / "corrupt-ref.toml"
    broken.write_text("type = [broken\n", encoding="utf-8")
    try:
        unreadable_view = req("GET", "/api/v1/connectors/github-work")["connector"]
        assert unreadable_view["references_ok"] is False, unreadable_view
        assert unreadable_view["source_count"] is None, unreadable_view
        assert unreadable_view["sources"] is None, unreadable_view
        assert unreadable_view["usable"] is False, unreadable_view
        assert any("corrupt-ref.toml" in p for p in unreadable_view["problems"]), unreadable_view
    finally:
        broken.unlink(missing_ok=True)

    # Poll both sources through real GitHub & Jira drivers!
    cfg = config.load()
    loaded = {s.id: s for s in sources.load_all(cfg)}
    gh_src = loaded["gh-inline"]
    jira_src = loaded["jira-feed"]
    gh_sha_0 = gh_src.scope_sha
    jira_sha_0 = jira_src.scope_sha

    # 1. Baseline polls
    sources.poll(gh_src, cfg)
    sources.poll(jira_src, cfg)
    assert gh_hits[0] == ("/user", f"Bearer {gh_tok_1}"), gh_hits
    assert gh_hits[1][0].startswith("/repos/acme/app/issues") and gh_hits[1][1] == f"Bearer {gh_tok_1}", gh_hits
    expected_ja_auth = "Basic " + base64.b64encode(f"prod-a@example.com:{ja_tok}".encode()).decode()
    assert jira_a_hits[0][1] == expected_ja_auth, jira_a_hits

    cur_ja_1 = source_store.cursor("jira-feed")
    last_ok_1 = cur_ja_1["last_ok"]

    # 2. Credential rotation WITHOUT identity change + display-name edit -> scope_sha unchanged, no rescope!
    gh_row_rot = secretstore.put("connector:github-work", "GITHUB_TOKEN", gh_tok_2, "api_key", owner, provider="github")
    accounts.record_workspace(gh_row_rot, "github", "token")
    gh_conn_renamed = gh_conn_toml.replace('name = "Work GitHub"', 'name = "Work GitHub Renamed"')
    activate_cfg("connector", "github-work", gh_conn_renamed, 1, "conn-gh-rename")

    gh_src_after_rot = {s.id: s for s in sources.load_all(cfg)}["gh-inline"]
    assert gh_src_after_rot.scope_sha == gh_sha_0, "rotation + display rename must not change scope_sha"

    # Add a new GH issue and poll: uses rotated token gh_tok_2, normal poll (NOT rescope), same origin!
    state["gh_issues"].append({
        "number": 8,
        "title": "After rotation",
        "user": {"login": "bob"},
        "html_url": "https://gh-work.example/acme/app/issues/8",
        "updated_at": recent_ts,
        "body": "new issue",
        "labels": [],
    })
    fwd_gh, q_gh = sources.poll(gh_src_after_rot, cfg)
    assert len(fwd_gh) == 1 and fwd_gh[0]["key"] == "acme/app#8", fwd_gh
    assert gh_hits[-1][1] == f"Bearer {gh_tok_2}", gh_hits[-2:]
    assert inbox_store.get_open_by_kind_and_subject("rescope", "source:gh-inline") is None

    # 3. Query expansion on SAME Jira Site A -> deduplicates PROJ-1, forwards recent PROJ-2, holds older PROJ-3!
    jira_src_v2 = jira_src_v1.replace('jql = "project = PROJ"', 'jql = "project in (PROJ, OPS)"')
    activate_cfg("source", "jira-feed", jira_src_v2, 1, "src-jira-expand")
    state["jira_a_issues"].extend([
        {
            "key": "PROJ-2",
            "fields": {"summary": "Recent expanded", "status": {"name": "Open"}, "reporter": {"displayName": "A"}, "updated": recent_ts, "labels": [], "description": "r"},
        },
        {
            "key": "PROJ-3",
            "fields": {"summary": "Older expanded", "status": {"name": "Open"}, "reporter": {"displayName": "A"}, "updated": older2_ts, "labels": [], "description": "o"},
        },
    ])
    jira_src_2 = {s.id: s for s in sources.load_all(cfg)}["jira-feed"]
    assert jira_src_2.scope_sha != jira_sha_0
    fwd_ja2, q_ja2 = sources.poll(jira_src_2, cfg)
    assert [e["key"] for e in fwd_ja2] == ["PROJ-2"], fwd_ja2
    assert len(q_ja2) == 1
    rescope_1 = inbox_store.get_open_by_kind_and_subject("rescope", "source:jira-feed")
    assert rescope_1 is not None and rescope_1["detail"]["keys"] == ["PROJ-3"], rescope_1

    # 4. Shared connector edit switching jira-prod from Site A -> Site B (where Site B ALSO has PROJ-1!):
    #    - First verify an in-flight poll holding stale scope_sha is aborted by _revalidate_source_under_fence!
    jira_conn_b_toml = (
        'schema = 1\n'
        'id = "jira-prod"\n'
        'name = "Prod Jira B"\n'
        'service = "jira"\n'
        'driver = "jira"\n'
        f'account = {json.dumps(acct_jb["id"])}\n'
        'enabled = true\n'
        f'endpoint = {json.dumps(jb_url)}\n'
        '[options]\n'
        'email = "prod-b@example.com"\n'
        '[secrets]\n'
        'api_token = "secret:global/JIRA_B_TOKEN"\n'
    )
    activate_cfg("connector", "jira-prod", jira_conn_b_toml, 1, "conn-jb")
    stale_fwd, stale_q = sources.poll(jira_src_2, cfg)
    assert stale_fwd == [] and stale_q == [], "stale in-flight scope_sha must abort before publication"

    # Now poll with fresh loaded src -> hits Site B with acct_jb, distinguishes Site B's PROJ-1 from Site A's PROJ-1,
    # preserves pending held PROJ-3 alongside new older PROJ-9, preserves older queue items & source_polls!
    jira_src_3 = {s.id: s for s in sources.load_all(cfg)}["jira-feed"]
    assert jira_src_3.scope_sha != jira_src_2.scope_sha
    fwd_jb, q_jb = sources.poll(jira_src_3, cfg)
    assert [e["key"] for e in fwd_jb] == ["PROJ-1"], fwd_jb
    expected_jb_auth = "Basic " + base64.b64encode(f"prod-b@example.com:{jb_tok}".encode()).decode()
    assert jira_b_hits[-1][1] == expected_jb_auth, jira_b_hits

    rescope_2 = inbox_store.get_open_by_kind_and_subject("rescope", "source:jira-feed")
    assert rescope_2 is not None and set(rescope_2["detail"]["keys"]) == {"PROJ-3", "PROJ-9"}, rescope_2

    # 5. Account-identity edit invalidates scope_sha too!
    with db.tx() as c:
        c.execute("UPDATE accounts SET identity = 'changed-acct-identity-v2' WHERE id = ?", (acct_jb["id"],))
    jira_src_4 = {s.id: s for s in sources.load_all(cfg)}["jira-feed"]
    assert jira_src_4.scope_sha != jira_src_3.scope_sha

    with db.reader() as c:
        poll_count = c.execute("SELECT COUNT(*) FROM source_polls WHERE source = 'jira-feed'").fetchone()[0]
        queue_count = c.execute("SELECT COUNT(*) FROM queue WHERE loop = 'work-watch'").fetchone()[0]
        proj1_rows = c.execute(
            "SELECT external_key FROM intake_items WHERE source = 'jira-feed' AND external_key LIKE '%PROJ-1%'"
        ).fetchall()
        all_events = json.dumps([dict(r) for r in c.execute("SELECT * FROM events_log")], default=str)
        all_intake = json.dumps([dict(r) for r in c.execute("SELECT * FROM intake_items")], default=str)
    assert poll_count == 3, poll_count
    assert queue_count >= 2, queue_count
    assert len(proj1_rows) == 2 and proj1_rows[0]["external_key"] != proj1_rows[1]["external_key"], proj1_rows
    for sec in (gh_tok_1, gh_tok_2, ja_tok, jb_tok):
        assert sec not in all_events and sec not in all_intake

    print("RESULT=" + json.dumps({
        "ok": True,
        "gh_hits": len(gh_hits),
        "jira_a_hits": len(jira_a_hits),
        "jira_b_hits": len(jira_b_hits),
        "proj1_origins": len(proj1_rows),
        "poll_count": poll_count,
    }))
finally:
    server.shutdown()
    srv_thread.join()
    server.server_close()
    for srv, th in ((gh_srv, gh_th), (ja_srv, ja_th), (jb_srv, jb_th)):
        srv.shutdown()
        th.join()
        srv.server_close()
""")
        self.assertTrue(result["ok"])
        self.assertEqual(result["proj1_origins"], 2)
        self.assertGreaterEqual(result["jira_b_hits"], 1)


class ConnectorBackedOutboxTargetsRulesAndSendersTests(unittest.TestCase):
    class_timeout = 30

    def test_connector_backed_targets_rules_validation_and_real_senders(self):
        result = _run_isolated(r"""
import base64
import http.client
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from arete import (
    accounts,
    configrepo,
    connectors,
    dashboard,
    outbox,
    outbox_config,
    paths,
    principals,
    secretstore,
    tailnet,
    util,
)
from arete.store import db
from arete.store import outbox as outbox_store
from arete.store import tokens as token_store

root = Path(sys.argv[1])
store_dir = root / "pve-secrets"
store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
os.chmod(store_dir, 0o700)

db.migrate()
owner = principals.seed_owner("owner@example.com")

gh_posts = []
jira_posts = []


def start_srv(handler_cls):
    with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    srv.daemon_threads = False
    th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01})
    th.start()
    return srv, th, f"http://127.0.0.1:{srv.server_port}"


class FakeGitHubSendHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        gh_posts.append((self.path, self.headers.get("Authorization"), json.loads(raw)))
        if self.path == "/repos/acme/app/issues/42/comments":
            body = json.dumps({"id": 9001, "html_url": "https://gh.example/acme/app/issues/42#issuecomment-9001"}).encode()
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()


class FakeJiraSendHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        jira_posts.append((self.path, self.headers.get("Authorization"), json.loads(raw)))
        if self.path == "/rest/api/3/issue/PROD-7/comment":
            body = json.dumps({"id": "55123"}).encode()
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()


gh_srv, gh_th, gh_url = start_srv(FakeGitHubSendHandler)
jira_srv, jira_th, jira_url = start_srv(FakeJiraSendHandler)

paths.CONFIG_FILE.write_text(
    'alert_repo = "acme/alerts"\n'
    "[secrets]\n"
    'store = "pve_store"\n'
    f'store_dir = {json.dumps(str(store_dir))}\n',
    encoding="utf-8",
)
configrepo.init()

gh_tok = "synthetic-gh-send-tok-999"
jira_tok = "synthetic-jira-send-tok-888"
gh_row = secretstore.put("connector:gh-send", "GITHUB_TOKEN", gh_tok, "api_key", owner, provider="github")
jira_row = secretstore.put("connector:jira-send", "JIRA_API_TOKEN", jira_tok, "api_key", owner, provider="jira")
acct_gh = accounts.record_workspace(gh_row, "github", "token")
acct_jira = accounts.record_workspace(jira_row, "jira", "api_key")

with db.tx() as c:
    c.execute("UPDATE accounts SET usage_scope = ? WHERE id = ?", (gh_url, acct_gh["id"]))
    c.execute("UPDATE accounts SET usage_scope = ? WHERE id = ?", (jira_url, acct_jira["id"]))
    token_store.ensure_key(c)
    _, owner_session = token_store.issue(
        owner, "owner-session", ["*"], kind="session", expires=token_store.session_lifetime(util.now())
    )

class QuietHandler(dashboard.Handler):
    def log_request(self, *_):
        pass

    def admit(self, method, path):
        self.server.tls = object()
        try:
            return super().admit(method, path)
        finally:
            self.server.tls = None

address = "127.0.0.1"
node = tailnet.Node((address,), frozenset({address}), address)
class _TestLogins(tailnet.Logins):
    def of(self, _peer):
        return "owner@example.com"

with mock.patch("socket.getfqdn", return_value=address):
    server = tailnet.Server(address, 0, node, _TestLogins(mock.Mock()), False, QuietHandler, dashboard.Redirect)
    server.daemon_threads = False
    srv_thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    srv_thread.start()

try:
    hdrs = {"Content-Type": "application/json", "Cookie": f"__Host-arete_session={owner_session}", "X-Arete": "1"}

    def req(method, path, body=None, *, key=None, expected=200):
        conn = http.client.HTTPConnection(address, server.server_port, timeout=10)
        try:
            h = dict(hdrs)
            if key:
                h["Idempotency-Key"] = f"idem-916-{key}"
            conn.request(method, path, body=None if body is None else json.dumps(body), headers=h)
            resp = conn.getresponse()
            raw = resp.read()
            data = json.loads(raw) if raw else {}
            assert resp.status == expected, (method, path, resp.status, data)
            return data
        finally:
            conn.close()

    def activate_cfg(kind, name, body, base_ver, tag):
        dr = req("PUT", f"/api/v1/config/{kind}/{name}/draft", {"body": body, "why": tag}, key=f"dr-{tag}", expected=201)
        assert dr["draft"]["state"] == "valid", dr
        return req("POST", f"/api/v1/config/{kind}/{name}/activate", {"draft": dr["draft"]["id"], "base_version": base_ver}, key=f"act-{tag}")

    gh_conn_toml = (
        'schema = 1\nid = "gh-send"\nservice = "github"\n'
        f'account = {json.dumps(acct_gh["id"])}\nenabled = true\nendpoint = {json.dumps(gh_url)}\n'
        '[secrets]\napi_token = "secret:connector:gh-send/GITHUB_TOKEN"\n'
    )
    jira_conn_toml = (
        'schema = 1\nid = "jira-send"\nservice = "jira"\n'
        f'account = {json.dumps(acct_jira["id"])}\nenabled = true\nendpoint = {json.dumps(jira_url)}\n'
        '[options]\nemail = "jira-sender@example.com"\n'
        '[secrets]\napi_token = "secret:connector:jira-send/JIRA_API_TOKEN"\n'
    )
    activate_cfg("connector", "gh-send", gh_conn_toml, 0, "c-gh")
    activate_cfg("connector", "jira-send", jira_conn_toml, 0, "c-jira")

    # Reject missing connector and wrong-service kinds on targets!
    for bad_name, bad_body in (
        ("bad-missing", 'connector = "missing-conn"\nkinds = ["comment"]\naudience = "self"\nposts_as = "bot"\nsend_window = 0\n'),
        ("bad-gh-kind", 'connector = "gh-send"\nkinds = ["transition"]\naudience = "self"\nposts_as = "bot"\nsend_window = 0\n'),
        ("bad-jira-kind", 'connector = "jira-send"\nkinds = ["pr"]\naudience = "self"\nposts_as = "bot"\nsend_window = 0\n'),
    ):
        chk = req("POST", f"/api/v1/config/target/{bad_name}/check", {"body": bad_body}, key=f"chk-{bad_name}")
        assert chk["report"]["ok"] is False, (bad_name, chk)

    # Activate connector-backed targets & rules!
    gh_tgt_toml = 'connector = "gh-send"\nkinds = ["comment", "issue"]\naudience = "self"\nposts_as = "gh-bot"\nsend_window = 0\n'
    jira_tgt_toml = 'connector = "jira-send"\nkinds = ["comment", "transition"]\naudience = "self"\nposts_as = "jira-bot"\nsend_window = 0\n'
    activate_cfg("target", "work-gh", gh_tgt_toml, 0, "t-gh")
    activate_cfg("target", "prod-jira", jira_tgt_toml, 0, "t-jira")

    gh_rule_toml = 'domain = "outbox"\ntarget = "work-gh"\naudience = "self"\ndrafter = "non-person"\naction = "approve"\n'
    jira_rule_toml = 'domain = "outbox"\ntarget = "prod-jira"\naudience = "self"\ndrafter = "non-person"\naction = "approve"\n'
    activate_cfg("rule", "work-gh-own", gh_rule_toml, 0, "r-gh")
    activate_cfg("rule", "prod-jira-own", jira_rule_toml, 0, "r-jira")

    # Protected default targets still load & connector views report exact targets!
    all_targets = outbox_config.load_targets()
    assert {"github", "jira", "work-gh", "prod-jira"} <= set(all_targets)
    assert req("GET", "/api/v1/connectors/gh-send")["connector"]["targets"] == ["work-gh"]
    assert req("GET", "/api/v1/connectors/jira-send")["connector"]["targets"] == ["prod-jira"]

    # Draft & send through real connector-backed senders!
    ob_gh = outbox.draft(
        target="work-gh", kind="comment", object="github:acme/app#42",
        body="Hello from gh-send connector", drafted_by="pipeline", slot="slot:gh-conn-1",
    )
    ob_jira = outbox.draft(
        target="prod-jira", kind="comment", object="jira:PROD-7",
        body="Hello from jira-send connector", drafted_by="pipeline", slot="slot:jira-conn-1",
    )
    sent_count = outbox.send_due()
    assert sent_count == 2, sent_count
    assert len(gh_posts) == 1 and gh_posts[0][1] == f"Bearer {gh_tok}", gh_posts
    expected_jira_auth = "Basic " + base64.b64encode(f"jira-sender@example.com:{jira_tok}".encode()).decode()
    assert len(jira_posts) == 1 and jira_posts[0][1] == expected_jira_auth, jira_posts

    with db.reader() as c:
        r_gh = outbox_store.get_row(c, ob_gh)
        r_jira = outbox_store.get_row(c, ob_jira)
    assert r_gh["state"] == "sent" and r_gh["sent_ref"] == "9001"
    assert r_jira["state"] == "sent" and r_jira["sent_ref"] == "55123"

    # Disable gh-send connector -> new outbox send fails closed (refused, never falls back to default)!
    activate_cfg("connector", "gh-send", gh_conn_toml.replace("enabled = true", "enabled = false"), 1, "c-gh-dis")
    ob_gh2 = outbox.draft(
        target="work-gh", kind="comment", object="github:acme/app#42",
        body="Should fail closed", drafted_by="pipeline", slot="slot:gh-conn-2",
    )
    outbox.send_due()
    with db.reader() as c:
        r_gh2 = outbox_store.get_row(c, ob_gh2)
    assert r_gh2["state"] == "failed" and "disabled" in (r_gh2["error"] or ""), r_gh2

    # #375 delete/rollback refusals on connector-backed #301 target & rule chain:
    # Cannot delete target while rule references it; cannot delete connector while target references it!
    tgt_ver = req("GET", "/api/v1/config/target/prod-jira")["item"]["version"]
    ref_t = req("DELETE", "/api/v1/config/target/prod-jira", {"base_version": tgt_ver}, key="del-t-ref", expected=409)
    assert ref_t["code"] == "referenced" and "rule:prod-jira-own" in ref_t["references"], ref_t

    conn_ver = req("GET", "/api/v1/config/connector/jira-send")["item"]["version"]
    ref_c = req("DELETE", "/api/v1/config/connector/jira-send", {"base_version": conn_ver}, key="del-c-ref", expected=409)
    assert ref_c["code"] == "referenced" and "target:prod-jira" in ref_c["references"], ref_c

    # Clean teardown: delete rule -> delete target -> delete connector -> rollback connector -> rollback target!
    rule_ver = req("GET", "/api/v1/config/rule/prod-jira-own")["item"]["version"]
    req("DELETE", "/api/v1/config/rule/prod-jira-own", {"base_version": rule_ver}, key="del-r-ok")
    del_t = req("DELETE", "/api/v1/config/target/prod-jira", {"base_version": tgt_ver}, key="del-t-ok")
    del_c = req("DELETE", "/api/v1/config/connector/jira-send", {"base_version": conn_ver}, key="del-c-ok")
    assert not (paths.CONFIG_DIR / "connectors" / "jira-send.toml").exists()

    # Cannot rollback target BEFORE rolling back connector (policy recheck refuses missing connector)!
    rb_t_bad = req(
        "POST", "/api/v1/config/target/prod-jira/rollback",
        {"to": del_t["previous_content_version"], "base_version": del_t["version"]},
        key="rb-t-bad", expected=422,
    )
    assert rb_t_bad["code"] == "validation", rb_t_bad

    # Rollback connector first, then rollback target -> both return as new versions!
    rb_c = req(
        "POST", "/api/v1/config/connector/jira-send/rollback",
        {"to": del_c["previous_content_version"], "base_version": del_c["version"]},
        key="rb-c-ok",
    )
    assert rb_c["version"] == del_c["version"] + 1
    rb_t = req(
        "POST", "/api/v1/config/target/prod-jira/rollback",
        {"to": del_t["previous_content_version"], "base_version": del_t["version"]},
        key="rb-t-ok",
    )
    assert rb_t["version"] == del_t["version"] + 1

    print("RESULT=" + json.dumps({"ok": True, "gh_posts": len(gh_posts), "jira_posts": len(jira_posts)}))
finally:
    server.shutdown()
    srv_thread.join()
    server.server_close()
    for srv, th in ((gh_srv, gh_th), (jira_srv, jira_th)):
        srv.shutdown()
        th.join()
        srv.server_close()
""")
        self.assertTrue(result["ok"])
        self.assertEqual(result["gh_posts"], 1)
        self.assertEqual(result["jira_posts"], 1)


class ConnectorDeleteUndoAndActivationRaceTests(unittest.TestCase):
    class_timeout = 30

    def test_delete_undo_presence_policy_and_line_activation_crash_races(self):
        result = _run_isolated(r"""
import http.client
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from arete import (
    accounts,
    config,
    configrepo,
    contract,
    dashboard,
    drafts,
    lines as lines_mod,
    paths,
    principals,
    secretstore,
    tailnet,
    util,
)
from arete.store import config as config_store
from arete.store import db
from arete.store import tokens as token_store

root = Path(sys.argv[1])
store_dir = root / "pve-secrets"
store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
os.chmod(store_dir, 0o700)

db.migrate()
owner = principals.seed_owner("owner@example.com")


class FakeGHHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        if self.path == "/user":
            body = json.dumps({"login": "gh-del-bot"}).encode()
        elif self.path.startswith("/repos/acme/app/issues"):
            body = json.dumps([]).encode()
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
    gh_srv = ThreadingHTTPServer(("127.0.0.1", 0), FakeGHHandler)
gh_srv.daemon_threads = False
gh_th = threading.Thread(target=gh_srv.serve_forever, kwargs={"poll_interval": 0.01})
gh_th.start()
gh_url = f"http://127.0.0.1:{gh_srv.server_port}"

repo_dir = root / "app-repo"
repo_dir.mkdir(parents=True, exist_ok=True)
paths.CONFIG_FILE.write_text(
    'alert_repo = "acme/alerts"\n'
    "[secrets]\n"
    'store = "pve_store"\n'
    f'store_dir = {json.dumps(str(store_dir))}\n'
    "[[repo]]\n"
    'name = "app"\n'
    f'path = {json.dumps(str(repo_dir))}\n'
    'github = "acme/app"\n'
    'pipeline = true\n',
    encoding="utf-8",
)
configrepo.init()

tok_val = "synthetic-del-undo-tok-55555"
sec_row = secretstore.put("connector:gh-del", "GITHUB_TOKEN", tok_val, "api_key", owner, provider="github")
acct_gh = accounts.record_workspace(sec_row, "github", "token")

with db.tx() as c:
    token_store.ensure_key(c)
    _, owner_session = token_store.issue(
        owner, "owner-session", ["*"], kind="session", expires=token_store.session_lifetime(util.now())
    )
    _, owner_bearer = token_store.issue(
        owner, "owner-bearer", ["read", "config:draft", "config:activate", "inbox:resolve"]
    )

class QuietHandler(dashboard.Handler):
    def log_request(self, *_):
        pass

    def admit(self, method, path):
        self.server.tls = object()
        try:
            return super().admit(method, path)
        finally:
            self.server.tls = None

address = "127.0.0.1"
node = tailnet.Node((address,), frozenset({address}), address)
class _TestLogins(tailnet.Logins):
    def of(self, _peer):
        return "owner@example.com"

with mock.patch("socket.getfqdn", return_value=address):
    server = tailnet.Server(address, 0, node, _TestLogins(mock.Mock()), False, QuietHandler, dashboard.Redirect)
    server.daemon_threads = False
    srv_thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    srv_thread.start()

try:
    sess_h = {"Content-Type": "application/json", "Cookie": f"__Host-arete_session={owner_session}", "X-Arete": "1"}
    tok_h = {"Content-Type": "application/json", "Authorization": f"Bearer {owner_bearer}"}

    def req(method, path, body=None, *, headers=None, key=None, expected=200):
        conn = http.client.HTTPConnection(address, server.server_port, timeout=10)
        try:
            h = dict(headers or sess_h)
            if key:
                h["Idempotency-Key"] = f"idem-917-{key}"
            conn.request(method, path, body=None if body is None else json.dumps(body), headers=h)
            resp = conn.getresponse()
            raw = resp.read()
            data = json.loads(raw) if raw else {}
            assert resp.status == expected, (method, path, resp.status, data)
            return data, resp
        finally:
            conn.close()

    def snap(kind="connector", name="gh-del"):
        p = paths.CONFIG_DIR / "connectors" / f"{name}.toml"
        with db.reader() as c:
            idx = [dict(r) for r in c.execute("SELECT kind, name, ver, version, live FROM config_index WHERE kind = ? AND name = ? ORDER BY ver", (kind, name))]
            drs = [dict(r) for r in c.execute("SELECT id, name, state, version FROM config_drafts WHERE kind = ? AND name = ? ORDER BY id", (kind, name))]
            seq = c.execute("SELECT COALESCE(MAX(seq), 0) FROM events_log").fetchone()[0]
        return {"exists": p.exists(), "idx": idx, "drs": drs, "seq": seq}

    conn_body = (
        'schema = 1\nid = "gh-del"\nname = "Deletable GH"\nservice = "github"\n'
        f'account = {json.dumps(acct_gh["id"])}\nenabled = true\nendpoint = {json.dumps(gh_url)}\n'
        '[secrets]\napi_token = "secret:connector:gh-del/GITHUB_TOKEN"\n'
    )
    dr_c, _ = req("PUT", "/api/v1/config/connector/gh-del/draft", {"body": conn_body, "why": "create"}, key="dr-gh-del", expected=201)
    act_c, _ = req("POST", "/api/v1/config/connector/gh-del/activate", {"draft": dr_c["draft"]["id"], "base_version": 0}, key="act-gh-del")
    pre_ver = act_c["version"]
    pre_cv = req("GET", "/api/v1/config/connector/gh-del")[0]["item"]["content_version"]

    # 1. Protected engine defaults cannot be deleted (409 engine_default).
    for def_name in ("github", "jira"):
        err_def, _ = req("DELETE", f"/api/v1/config/connector/{def_name}", {"base_version": 0}, key=f"del-def-{def_name}", expected=409)
        assert err_def["code"] == "engine_default", err_def

    # 2. In-use & unreadable reference refusals with ZERO state changes.
    src_body = 'type = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "gh-del"\n'
    dr_s, _ = req("PUT", "/api/v1/config/source/gh-ref-src/draft", {"body": src_body}, key="dr-s1", expected=201)
    req("POST", "/api/v1/config/source/gh-ref-src/activate", {"draft": dr_s["draft"]["id"], "base_version": 0}, key="act-s1")

    snap_inuse = snap()
    ref_err, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": pre_ver}, key="del-inuse", expected=409)
    assert ref_err["code"] == "referenced" and "source:gh-ref-src" in ref_err["references"], ref_err
    assert snap() == snap_inuse

    # Remove source reference, then drop an unreadable source file -> still refused with ZERO state changes!
    src_ver = req("GET", "/api/v1/config/source/gh-ref-src")[0]["item"]["version"]
    req("DELETE", "/api/v1/config/source/gh-ref-src", {"base_version": src_ver}, key="del-s1")

    bad_file = paths.CONFIG_DIR / "sources" / "broken-917.toml"
    bad_file.parent.mkdir(parents=True, exist_ok=True)
    bad_file.write_text("type = [unclosed\n", encoding="utf-8")
    snap_unr = snap()
    try:
        unr_err, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": pre_ver}, key="del-unr", expected=409)
        assert unr_err["code"] == "referenced" and any("broken-917.toml" in r for r in unr_err["references"]), unr_err
        assert snap() == snap_unr
    finally:
        bad_file.unlink(missing_ok=True)

    # 3. Stale base_version & direct PresenceRequired refusals -> ZERO state changes!
    snap_clean = snap()
    stale_err, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": 99}, key="del-stale", expected=409)
    assert stale_err["code"] == "version_conflict", stale_err
    assert snap() == snap_clean

    try:
        drafts.delete_item("connector", "gh-del", pre_ver, owner, presence_passed=False)
        raise AssertionError("expected PresenceRequired")
    except drafts.PresenceRequired:
        pass
    assert snap() == snap_clean

    # 4. Delete unused connector via bearer token Gate C presence + idempotent replay!
    #    Also prepare a valid source draft referencing gh-del BEFORE delete wins -> after delete, activation MUST refuse BEFORE Git!
    race_src_draft, _ = req(
        "PUT", "/api/v1/config/source/race-conn-src/draft",
        {"body": 'type = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "gh-del"\n'},
        key="dr-race-conn", expected=201,
    )
    assert race_src_draft["draft"]["state"] == "valid", race_src_draft

    del_key = "del-gh-del-pres-1"
    pend_del, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": pre_ver, "why": "retire"}, headers=tok_h, key=del_key, expected=202)
    assert pend_del["state"] == "awaiting_presence", pend_del
    assert (paths.CONFIG_DIR / "connectors" / "gh-del.toml").is_file()
    pres_item = req("GET", pend_del["watch"])[0]["item"]
    req("POST", f"/api/v1/inbox/{pres_item['id']}/resolve", {"verb": "approve", "base_version": pres_item["version"]}, key="appr-del-1")
    deleted, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": pre_ver, "why": "retire"}, headers=tok_h, key=del_key)
    replayed, rep_resp = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": pre_ver, "why": "retire"}, headers=tok_h, key=del_key)
    assert replayed == deleted and rep_resp.getheader("Idempotent-Replayed") == "true"
    assert deleted["tombstone"] == "connector/gh-del@deleted"
    assert deleted["previous_content_version"] == pre_cv
    assert deleted["version"] == pre_ver + 1
    assert not (paths.CONFIG_DIR / "connectors" / "gh-del.toml").exists()

    head_after_conn_del = configrepo.live_sha()
    act_race_err, _ = req(
        "POST", "/api/v1/config/source/race-conn-src/activate",
        {"draft": race_src_draft["draft"]["id"], "base_version": 0},
        key="act-race-conn-fail", expected=422,
    )
    assert act_race_err["code"] == "validation", act_race_err
    assert configrepo.live_sha() == head_after_conn_del

    # 5. Undo (rollback) policy recheck: stale version & broken secret refuse with ZERO SQLite writes!
    snap_post_del = snap()
    rb_stale, _ = req("POST", "/api/v1/config/connector/gh-del/rollback", {"to": pre_cv, "base_version": pre_ver}, key="rb-stale", expected=409)
    assert rb_stale["code"] == "version_conflict", rb_stale
    assert snap() == snap_post_del

    secretstore.remove("connector:gh-del", "GITHUB_TOKEN", owner)
    rb_policy, _ = req("POST", "/api/v1/config/connector/gh-del/rollback", {"to": pre_cv, "base_version": deleted["version"]}, key="rb-bad-sec", expected=422)
    assert rb_policy["code"] == "validation", rb_policy
    assert not (paths.CONFIG_DIR / "connectors" / "gh-del.toml").exists()
    with db.reader() as c:
        assert c.execute("SELECT COUNT(*) FROM config_drafts WHERE kind = 'connector' AND name = 'gh-del'").fetchone()[0] == len(snap_post_del["drs"])

    # Restore secret -> rollback via bearer token Gate C presence restores exact bytes as new version (3)!
    secretstore.put("connector:gh-del", "GITHUB_TOKEN", tok_val, "api_key", owner, provider="github")
    rb_key = "rb-gh-del-pres-1"
    pend_rb, _ = req("POST", "/api/v1/config/connector/gh-del/rollback", {"to": pre_cv, "base_version": deleted["version"]}, headers=tok_h, key=rb_key, expected=202)
    assert pend_rb["state"] == "awaiting_presence", pend_rb
    rb_pres = req("GET", pend_rb["watch"])[0]["item"]
    req("POST", f"/api/v1/inbox/{rb_pres['id']}/resolve", {"verb": "approve", "base_version": rb_pres["version"]}, key="appr-rb-1")
    restored, _ = req("POST", "/api/v1/config/connector/gh-del/rollback", {"to": pre_cv, "base_version": deleted["version"]}, headers=tok_h, key=rb_key)
    assert restored["version"] == deleted["version"] + 1
    assert (paths.CONFIG_DIR / "connectors" / "gh-del.toml").read_text(encoding="utf-8") == conn_body

    # 6. Activation vs. Line Archival Races (both orders) + Hand edit + Rollback + Crash/Reindex Recovery!
    cfg = config.load()
    with principals.acting(owner):
        lines_mod.ensure(cfg)
        line_win_act = lines_mod.create_line({"id": "app-race-1", "project": "app", "name": "Race 1", "kind": "loops", "repo": "app"})["data"]
        line_win_arch = lines_mod.create_line({"id": "app-race-2", "project": "app", "name": "Race 2", "kind": "loops", "repo": "app"})["data"]

    # Order A: Inline-loop activation wins -> line archival refuses its reference!
    lp_race1 = (
        'kind = "command"\n[run]\ncommand = "true"\n'
        '[[source]]\nid = "race1-src"\ntype = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\n'
        'connector = "gh-del"\nline = "app-race-1"\n'
    )
    dr_lp1, _ = req("PUT", "/api/v1/config/loop/race-one/draft", {"body": lp_race1}, key="dr-lp1", expected=201)
    req("POST", "/api/v1/config/loop/race-one/activate", {"draft": dr_lp1["draft"]["id"], "base_version": 0}, key="act-lp1")
    try:
        with principals.acting(owner):
            lines_mod.delete_line("app-race-1", line_win_act["version"])
        raise AssertionError("expected LineInUse when activation won")
    except lines_mod.LineInUse as exc:
        assert any("race-one" in b.get("path", "") for b in exc.blockers), exc.blockers

    # Order B: Prepare valid drafts for BOTH source file and inline loop referencing app-race-2,
    # then archive app-race-2 FIRST -> activation, rollback, and hand-edit publication ALL refuse BEFORE Git!
    src_race2 = 'type = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "gh-del"\nline = "app-race-2"\n'
    dr_s2, _ = req("PUT", "/api/v1/config/source/race2-src/draft", {"body": src_race2}, key="dr-s2", expected=201)
    lp_race2 = (
        'kind = "command"\n[run]\ncommand = "true"\n'
        '[[source]]\nid = "race2-inline"\ntype = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\n'
        'connector = "gh-del"\nline = "app-race-2"\n'
    )
    dr_lp2, _ = req("PUT", "/api/v1/config/loop/race-two/draft", {"body": lp_race2}, key="dr-lp2", expected=201)

    # Also create a historical version of a source referencing app-race-2, then remove its line ref so app-race-2 can be archived!
    src_hist_v1 = 'type = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "gh-del"\nline = "app-race-2"\n'
    dr_h1, _ = req("PUT", "/api/v1/config/source/hist-src/draft", {"body": src_hist_v1}, key="dr-h1", expected=201)
    act_h1, _ = req("POST", "/api/v1/config/source/hist-src/activate", {"draft": dr_h1["draft"]["id"], "base_version": 0}, key="act-h1")
    h1_cv = req("GET", "/api/v1/config/source/hist-src")[0]["item"]["content_version"]
    src_hist_v2 = 'type = "github"\nrepos = ["acme/app"]\nwatch = ["issue"]\nconnector = "gh-del"\n'
    dr_h2, _ = req("PUT", "/api/v1/config/source/hist-src/draft", {"body": src_hist_v2}, key="dr-h2", expected=201)
    act_h2, _ = req("POST", "/api/v1/config/source/hist-src/activate", {"draft": dr_h2["draft"]["id"], "base_version": act_h1["version"]}, key="act-h2")

    # Now archive app-race-2!
    with principals.acting(owner):
        lines_mod.delete_line("app-race-2", line_win_arch["version"])

    head_after_arch = configrepo.live_sha()
    # Activation of pre-validated source draft refuses BEFORE Git!
    req("POST", "/api/v1/config/source/race2-src/activate", {"draft": dr_s2["draft"]["id"], "base_version": 0}, key="act-s2-fail", expected=422)
    # Activation of pre-validated inline-loop draft refuses BEFORE Git!
    req("POST", "/api/v1/config/loop/race-two/activate", {"draft": dr_lp2["draft"]["id"], "base_version": 0}, key="act-lp2-fail", expected=422)
    # Rollback to historical source version referencing archived line refuses BEFORE Git!
    req("POST", "/api/v1/config/source/hist-src/rollback", {"to": h1_cv, "base_version": act_h2["version"]}, key="rb-h1-fail", expected=422)
    # Hand-edit publication referencing archived line refuses BEFORE Git!
    hand_file = paths.CONFIG_DIR / "sources" / "hand-race2.toml"
    hand_file.write_text(src_race2, encoding="utf-8")
    try:
        committed_hand = configrepo.commit_hand_edits()
        assert committed_hand == [], committed_hand
        assert configrepo.live_sha() == head_after_arch
    finally:
        hand_file.unlink(missing_ok=True)

    # 7. Crash after Git publication followed by pre-delete reconcile + idempotent events + rebuild_index!
    #    Simulate a live Git commit whose SQLite config_index row AND event were lost in a crash right after Git commit.
    live_sha_now = configrepo.live_sha()
    with db.tx() as c:
        c.execute("DELETE FROM config_index WHERE commit_sha = ?", (live_sha_now,))
        c.execute("DELETE FROM events_log WHERE json_extract(data, '$.commit') = ?", (live_sha_now,))
    with db.reader() as c:
        assert live_sha_now not in config_store.indexed_commits(c)

    # Attempt to delete gh-del (still referenced by hist-src & race-one):
    # delete_item reconciles the missing live commit into SQLite FIRST, emits event ONCE, and refuses delete!
    gh_ver_now = restored["version"]
    ref_after_crash, _ = req("DELETE", "/api/v1/config/connector/gh-del", {"base_version": gh_ver_now}, key="del-after-crash", expected=409)
    assert ref_after_crash["code"] == "referenced", ref_after_crash
    with db.reader() as c:
        assert live_sha_now in config_store.indexed_commits(c)
        ev_count_1 = c.execute(
            "SELECT COUNT(*) FROM events_log WHERE json_extract(data, '$.commit') = ?",
            (live_sha_now,),
        ).fetchone()[0]
    assert ev_count_1 == 1, ev_count_1

    # Reconciling again & rebuilding index retains idempotent events (no duplicates) and exact index rows!
    assert configrepo.reconcile() == 0
    before_rebuild = config_store.all_rows()
    with db.tx() as c:
        c.execute("DELETE FROM config_index")
    configrepo.rebuild_index()
    assert config_store.all_rows() == before_rebuild
    with db.reader() as c:
        ev_count_2 = c.execute(
            "SELECT COUNT(*) FROM events_log WHERE json_extract(data, '$.commit') = ?",
            (live_sha_now,),
        ).fetchone()[0]
    assert ev_count_2 == 1, ev_count_2

    print("RESULT=" + json.dumps({"ok": True, "restored_ver": restored["version"]}))
finally:
    server.shutdown()
    srv_thread.join()
    server.server_close()
    gh_srv.shutdown()
    gh_th.join()
    gh_srv.server_close()
""")
        self.assertTrue(result["ok"])
        self.assertEqual(result["restored_ver"], 3)


if __name__ == "__main__":
    unittest.main()
