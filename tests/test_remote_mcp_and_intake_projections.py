from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from arete import api_check

ROOT = Path(__file__).resolve().parent.parent

_PREAMBLE = r"""
import hashlib, http.client, json, os, subprocess, sys, threading
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
import urllib.request

from arete import (
    accounts, agent, api_check, api_http, config, configrepo, control, credential_files,
    dashboard, gh, inbox, intake_service, mcp_http, mcp_protocol, outbox, paths,
    principals, record, runner, tailnet,
)
from arete.store import (
    blobs as blob_store, db, idempotency as claims_store, inbox as inbox_store, incidents as incident_store,
    intake as intake_store, runs as run_store, tasks as task_store, tokens as token_store,
)

def _forbid(*a, **kw):
    raise RuntimeError("external transport forbidden in test")

mock.patch.object(urllib.request, "urlopen", _forbid).start()
mock.patch.object(accounts, "read", _forbid).start()
mock.patch.object(gh, "gh", _forbid).start()

WORK = Path.cwd()

def emit(val):
    print("TEST_RESULT=" + json.dumps(val), flush=True)

def init_repo(name="app"):
    repo_dir = WORK / f"{name}-repo"
    repo_dir.mkdir(exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo_dir, env=os.environ, check=True)
    (repo_dir / "README.md").write_text(f"{name}\n", encoding="utf-8")
    subprocess.run(["git", "-c", "user.name=T", "-c", "user.email=t@e", "add", "."], cwd=repo_dir, env=os.environ, check=True)
    subprocess.run(["git", "-c", "user.name=T", "-c", "user.email=t@e", "commit", "-qm", "init"], cwd=repo_dir, env=os.environ, check=True)
    return repo_dir

@contextmanager
def live_dashboard(login="owner@example.test"):
    logins = tailnet.Logins(mock.Mock())
    logins.of = lambda _: login
    with mock.patch("socket.getfqdn", return_value="127.0.0.1"):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), dashboard.Handler)
    srv.node = SimpleNamespace(names={"127.0.0.1"})
    srv.logins = logins
    srv.tls = object()
    srv.pending_secrets = {}
    t = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    t.start()
    try:
        yield srv, srv.server_address[1]
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)

def http_req(port, method, path, *, token=None, cookie=None, body=None, key=None, extra_headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    if cookie:
        headers["Cookie"] = cookie
        if method in ("POST", "PATCH", "PUT", "DELETE"):
            headers["X-Arete"] = "1"
    if key:
        headers["Idempotency-Key"] = key
    if extra_headers:
        headers.update(extra_headers)
    payload = None
    if body is not None:
        payload = json.dumps(body).encode("utf-8")
        headers.setdefault("Content-Type", "application/json")
        headers["Content-Length"] = str(len(payload))
    try:
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        resp_headers = dict(resp.getheaders())
        try:
            parsed = json.loads(raw) if raw else None
        except ValueError:
            parsed = raw.decode("utf-8", "replace")
        return resp.status, resp_headers, parsed
    finally:
        conn.close()
"""


def _run_child(script: str) -> dict:
    with tempfile.TemporaryDirectory(prefix="arete-mcp-intake-") as tmp:
        root = Path(tmp).resolve()
        env = api_check.isolated_env(root)
        env["ARETE_TEST_FAST_SYNC"] = "1"
        env["ARETE_DRIVE_FLUSH"] = "0"
        rep = root / "replay"
        rep.mkdir(parents=True, exist_ok=True)
        env["ARETE_REPLAY_DIR"] = str(rep)
        code = _PREAMBLE + "\n" + script
        proc = subprocess.run(
            [sys.executable, "-IB", "-c", f"import sys; sys.path.insert(0, {str(ROOT)!r})\n{code}"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=25,
        )
        if proc.returncode != 0:
            raise AssertionError(
                f"child exited {proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        for line in reversed(proc.stdout.splitlines()):
            if line.startswith("TEST_RESULT="):
                return json.loads(line.removeprefix("TEST_RESULT="))
        raise AssertionError(f"no TEST_RESULT in stdout:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")


class IntakeCandidateProjectionTests(unittest.TestCase):
    def test_intake_candidate_projections_quotes_matches_state_task_and_list_count(self):
        res = _run_child(r"""
paths.ensure_dirs()
repo_dir = init_repo("app")
paths.CONFIG_FILE.write_text(f'''
[replay]
all = true
[[repo]]
name = "app"
path = "{repo_dir}"
github = "owner/app"
tracker = "local"
''')
db.migrate()
configrepo.init()
owner = principals.seed_owner("owner@example.test")
token_store.init_owner()
token = credential_files.read_client(db.schema_metadata()["instance_tag"])

with principals.acting(owner):
    existing_tid = task_store.task_add("app", "Existing billing export task", title="Billing CSV export", kind="feat")

transcript = (
    "Alice: Fix the flaky OAuth refresh on mobile clients. "
    "Bob: Also link the billing CSV export notes to the open export ticket. "
    "Carol: No follow up needed on the office snacks."
)
q1 = (transcript.index("Fix the flaky"), transcript.index("clients.") + len("clients."))
q2 = (transcript.index("link the billing"), transcript.index("ticket.") + len("ticket."))

with live_dashboard() as (_, port):
    st_add, _, added = http_req(
        port, "POST", "/api/v1/intake",
        token=token, key="proj-add-1",
        body={"text": transcript, "kind": "transcript", "title": "Weekly sync", "author": "Alice"},
    )
    assert st_add == 201, (st_add, added)
    item_id = added["item"]["id"]
    item_num = item_id.removeprefix("IN-")
    assert added["item"]["candidate_count"] == 0

    st_ls0, _, ls0 = http_req(port, "GET", "/api/v1/intake", token=token)
    assert st_ls0 == 200
    listed0 = next(it for it in ls0["items"] if it["id"] == item_id)
    assert listed0["candidate_count"] == 0

    st_get0, _, get0 = http_req(port, "GET", f"/api/v1/intake/{item_id}", token=token)
    assert st_get0 == 200 and get0["candidates"] == [] and get0["item"]["candidate_count"] == 0

    replay_dir = Path(os.environ["ARETE_REPLAY_DIR"])
    (replay_dir / f"intake-{item_num}-extract.json").write_text(json.dumps({
        "ok": True,
        "cost_usd": 0,
        "tokens_in": 10,
        "tokens_out": 20,
        "turns": 1,
        "seconds": 0,
        "structured": {
            "candidates": [
                {
                    "kind": "fix",
                    "action": "create",
                    "title": "Fix OAuth refresh on mobile",
                    "quote_start": q1[0],
                    "quote_end": q1[1],
                    "fields": {"summary": "Mobile OAuth refresh fails", "priority": 2, "repo": "app"},
                    "match_task": None,
                    "match_confidence": 0.91,
                },
                {
                    "kind": "feat",
                    "action": "link",
                    "title": "Billing CSV export follow-up",
                    "quote_start": q2[0],
                    "quote_end": q2[1],
                    "fields": {"summary": "Attach notes to billing export", "tags": ["billing", "csv"]},
                    "match_task": existing_tid,
                    "match_confidence": 0.87,
                },
                {
                    "kind": "chore",
                    "action": "ignore",
                    "title": "Office snacks note",
                    "quote_start": None,
                    "quote_end": None,
                    "fields": {"note": "non-actionable"},
                    "match_task": None,
                    "match_confidence": None,
                },
            ],
        },
    }), encoding="utf-8")

    st_ex, _, extracted = http_req(
        port, "POST", f"/api/v1/intake/{item_id}/extract",
        token=token, key="proj-ext-1", body={}, extra_headers={"Prefer": "wait=5"},
    )
    assert st_ex == 200, (st_ex, extracted)

    st_get1, _, get1 = http_req(port, "GET", f"/api/v1/intake/{item_id}", token=token)
    st_ls1, _, ls1 = http_req(port, "GET", "/api/v1/intake", token=token)
    assert st_get1 == 200 and st_ls1 == 200
    listed1 = next(it for it in ls1["items"] if it["id"] == item_id)
    assert listed1["candidate_count"] == 3 == len(get1["candidates"]) == get1["item"]["candidate_count"]

    c1, c2, c3 = get1["candidates"]
    with db.reader() as c:
        stored_rows = [dict(r) for r in c.execute(
            "SELECT * FROM intake_candidates WHERE item = ? ORDER BY n", (int(item_num),)
        ).fetchall()]
    assert len(stored_rows) == 3

    assert c1["n"] == 1 and c1["kind"] == "fix" and c1["action"] == "create"
    assert c1["quote"] == transcript[q1[0]:q1[1]]
    assert c1["fields"] == json.loads(stored_rows[0]["fields"])
    assert c1["match"] is None
    assert c1["state"] == "proposed" and c1["task"] is None

    assert c2["n"] == 2 and c2["kind"] == "feat" and c2["action"] == "link"
    assert c2["quote"] == transcript[q2[0]:q2[1]]
    assert c2["fields"] == json.loads(stored_rows[1]["fields"])
    assert c2["match"] == {"task": existing_tid, "confidence": 0.87}
    assert c2["state"] == "proposed" and c2["task"] is None

    assert c3["n"] == 3 and c3["action"] == "ignore"
    assert c3["quote"] is None and c3["match"] is None
    assert c3["state"] == "proposed" and c3["task"] is None

    st_acc, _, accepted = http_req(
        port, "POST", f"/api/v1/intake/{item_id}/accept",
        token=token, key="proj-acc-1",
        body={
            "base_version": get1["item"]["version"],
            "candidates": [{"n": 1, "action": "create"}, {"n": 2, "action": "link"}],
        },
    )
    assert st_acc == 200, (st_acc, accepted)
    created_tid = accepted["tasks"][0]["id"]

    st_dis, _, dismissed = http_req(
        port, "POST", f"/api/v1/intake/{item_id}/dismiss",
        token=token, key="proj-dis-1",
        body={"base_version": accepted["item"]["version"], "candidates": [3], "reason": "not work"},
    )
    assert st_dis == 200, (st_dis, dismissed)

    st_get2, _, get2 = http_req(port, "GET", f"/api/v1/intake/{item_id}", token=token)
    assert st_get2 == 200
    a1, a2, a3 = get2["candidates"]
    assert a1["state"] == "linked" and a1["task"] == created_tid and a1["task_id"] == created_tid
    assert a1["match"] is None and a1["quote"] == transcript[q1[0]:q1[1]]
    assert a2["state"] == "linked" and a2["task"] == existing_tid and a2["match"] == {"task": existing_tid, "confidence": 0.87}
    assert a3["state"] == "dismissed" and a3["task"] is None and a3["quote"] is None and a3["match"] is None

    # Blob-backed raw (> 256 KB) slices quote cleanly too.
    big_prefix = "A" * (260 * 1024)
    big_needle = "Fix blob-backed intake quote slicing."
    big_text = big_prefix + big_needle + " tail"
    big_sha = blob_store.put(big_text.encode("utf-8"), "intake")
    st_big, _, big_added = http_req(
        port, "POST", "/api/v1/intake",
        token=token, key="proj-add-big",
        body={"blob": big_sha, "kind": "transcript", "title": "Big blob"},
    )
    assert st_big == 201 and big_added["item"]["raw"] is None and big_added["item"]["raw_blob"] == big_sha
    big_num = int(big_added["item"]["id"].removeprefix("IN-"))
    with db.tx() as c:
        c.execute(
            "INSERT INTO intake_candidates (item, n, kind, action, title, quote_start, quote_end, fields, "
            "match_task, match_confidence, state, task_id, extracted_by, version) "
            "VALUES (?, 1, 'fix', 'create', 'Blob quote', ?, ?, '{}', NULL, NULL, 'proposed', NULL, NULL, 1)",
            (big_num, len(big_prefix), len(big_prefix) + len(big_needle)),
        )
    st_gb, _, got_big = http_req(port, "GET", f"/api/v1/intake/{big_added['item']['id']}", token=token)
    assert st_gb == 200 and got_big["candidates"][0]["quote"] == big_needle
    assert got_big["item"]["candidate_count"] == 1

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

    def test_openapi_intake_candidate_types_and_nullability(self):
        doc = json.loads((ROOT / "docs/openapi.json").read_text(encoding="utf-8"))
        cand = doc["components"]["schemas"]["intake.get.result"]["properties"]["candidates"]["items"]
        props = cand["properties"]
        self.assertEqual(props["n"], {"type": "integer"})
        self.assertEqual(props["kind"], {"type": "string"})
        self.assertEqual(props["action"], {"type": "string", "enum": ["create", "link", "ignore"]})
        self.assertEqual(props["title"], {"type": "string"})
        self.assertEqual(props["quote"], {"type": ["string", "null"]})
        self.assertEqual(props["fields"]["type"], "object")
        self.assertEqual(
            props["match"],
            {
                "type": ["object", "null"],
                "properties": {
                    "task": {"type": "string"},
                    "confidence": {"type": ["number", "null"]},
                },
                "required": ["task", "confidence"],
                "additionalProperties": False,
            },
        )
        self.assertEqual(props["state"], {"type": "string", "enum": ["proposed", "accepted", "linked", "dismissed"]})
        self.assertEqual(props["task"], {"type": ["string", "null"]})

        list_item = doc["components"]["schemas"]["intake.list.result"]["properties"]["items"]["items"]
        self.assertEqual(list_item["properties"]["candidate_count"], {"type": "integer", "minimum": 0})


class RemoteMcpCoverageAndPairingTests(unittest.TestCase):
    def test_remote_mcp_18_tools_real_handlers_and_inbox_resolve_authority_boundary(self):
        res = _run_child(r"""
paths.ensure_dirs()
repo_dir = init_repo("app")
paths.CONFIG_FILE.write_text(f'''
[replay]
all = true
[[repo]]
name = "app"
path = "{repo_dir}"
github = "owner/app"
tracker = "local"
''')
db.migrate()
configrepo.init()
owner = principals.seed_owner("owner@example.test")
token_store.init_owner()
owner_token = credential_files.read_client(db.schema_metadata()["instance_tag"])

EXPECTED_REMOTE_18 = {
    "screen__get",
    "inbox__list",
    "inbox__get",
    "inbox__resolve",
    "task__list",
    "task__get",
    "task__create",
    "task__run",
    "comment__create",
    "run__list",
    "run__get",
    "run__stop",
    "run__steer",
    "turn__list",
    "event__page",
    "intake__add",
    "outbox__list",
    "outbox__get",
}

with live_dashboard() as (srv, port):
    # Pair browser session so we can issue tokens cleanly.
    st_p, _, p_start = http_req(port, "POST", "/api/v1/auth/pairings", token=owner_token, key="pair-mcp-1", body={})
    assert st_p == 201, (st_p, p_start)
    st_c, hdrs_c, _ = http_req(
        port, "POST", "/api/v1/auth/pairings/claim", key="claim-mcp-1", body={"code": p_start["code"]},
    )
    assert st_c == 201
    cookie = hdrs_c["Set-Cookie"].split(";", 1)[0]

    remote_scopes = ["read", "task:write", "run:write", "inbox:resolve", "intake:write"]
    st_tok, _, issued = http_req(
        port, "POST", "/api/v1/tokens",
        cookie=cookie, key="issue-remote-mcp",
        body={"label": "Remote MCP 18", "scopes": remote_scopes, "profile": "remote"},
    )
    assert st_tok == 201, (st_tok, issued)
    remote_token = issued["text"]
    remote_actor = f"client:{issued['token']['id']}"

    def mcp_rpc(method, ident, params=None, session=None):
        hdrs = {"Mcp-Session-Id": session} if session else {}
        return http_req(
            port, "POST", mcp_protocol.PATH,
            token=remote_token,
            extra_headers=hdrs,
            body={"jsonrpc": "2.0", "id": ident, "method": method, "params": params or {}},
        )

    st_init, hdrs_init, _ = mcp_rpc("initialize", 1, {"protocolVersion": "2024-11-05"})
    assert st_init == 200
    session = hdrs_init["Mcp-Session-Id"]

    rates = api_http.RateLimits(clock=lambda: 0, command_limit=(50, 50))
    with mock.patch.object(mcp_http, "CALL_RATES", rates):
        # 1. tools/list matches the exact 18 remote tools.
        st_list, _, listed = mcp_rpc("tools/list", 2, session=session)
        assert st_list == 200
        tools = listed["result"]["tools"]
        names = {t["name"] for t in tools}
        assert names == EXPECTED_REMOTE_18, (names - EXPECTED_REMOTE_18, EXPECTED_REMOTE_18 - names)
        assert len(tools) == 18

        def call_tool(ident, name, arguments=None):
            st, hdrs, body = mcp_rpc(
                "tools/call", ident, {"name": name, "arguments": arguments or {}}, session=session,
            )
            if st == 200:
                return st, json.loads(body["result"]["content"][0]["text"])
            return st, body

        # 2. task__create, comment__create, task__run, turn__list, event__page, intake__add, outbox__list/get.
        st_tc, tc_data = call_tool(3, "task__create", {"repo": "app", "body": "Ship MCP task run"})
        assert st_tc == 200, (st_tc, tc_data)
        tid = tc_data["task"]["id"]

        st_cc, cc_data = call_tool(4, "comment__create", {"task": tid, "body": "Checking in"})
        assert st_cc == 200 and cc_data["task"]["id"] == tid

        dummy_proc = SimpleNamespace(
            pid=0, poll=lambda: None, terminate=lambda: None, kill=lambda: None, wait=lambda timeout=None: 0,
        )
        with (
            mock.patch.object(control, "launch", return_value=dummy_proc),
            mock.patch.object(control, "detach", return_value=dummy_proc),
        ):
            st_tr, tr_data = call_tool(5, "task__run", {"task": tid})
        assert st_tr == 200, (st_tr, tr_data)
        assert tr_data["run"] is not None and tr_data["run"]["id"], tr_data
        run_id = tr_data["run"]["id"]
        assert "id" in tr_data["run"] and "<untrusted>id</untrusted>" not in tr_data["run"]

        # Record a step + turn on the run and fetch it via turn__list.
        with principals.acting(owner):
            record.step(run_id, "plan", agent.Result(ok=True, runner="replay"), 0.1)
            step_row = run_store.steps(run_id)[0]
            with record.Recorder(run_id, "plan", {"runner": "replay", "model": "replay"}, step_id=step_row["id"]) as rec:
                rec.line('{"type":"replay","answer":"turn-1"}')
                rec_path = rec.path
            offset, length, _ = next(record.AppendedLines(rec_path).read_members(final=True))
            run_store.insert_turn(
                step_row["id"], 1, run_id, at="2026-01-01T00:00:00Z", status="ok",
                tool="", excerpt="turn-1", seconds=0.0, tokens_in=1, cache_read=0, tokens_out=1,
                cost_nusd=0, file=record._relative_record_file(rec_path),
                member_offset=offset, member_len=length,
            )
        st_tl, tl_data = call_tool(6, "turn__list", {"run": run_id, "node": "plan", "try": "1"})
        assert st_tl == 200 and len(tl_data["turns"]) == 1, (st_tl, tl_data)

        # event__page via MCP and GET /api/v1/events/page directly.
        st_ep, ep_data = call_tool(7, "event__page", {"since": "0.0"})
        assert st_ep == 200 and len(ep_data["events"]) > 0 and ep_data["reset"] is None, (st_ep, ep_data)
        next_cursor = ep_data["next"].removeprefix("<untrusted>").removesuffix("</untrusted>")
        st_ep2, ep_data2 = call_tool(8, "event__page", {"since": next_cursor})
        assert st_ep2 == 200 and ep_data2["events"] == [] and ep_data2["reset"] is None
        st_epr, ep_reset = call_tool(9, "event__page", {"since": "999.0"})
        assert st_epr == 200 and ep_reset["reset"] is not None

        st_http_ep, _, http_ep = http_req(port, "GET", "/api/v1/events/page?since=0.0", token=remote_token)
        assert st_http_ep == 200 and len(http_ep["events"]) > 0 and http_ep["reset"] is None

        # intake__add via MCP.
        st_in, in_data = call_tool(10, "intake__add", {"text": "MCP paste item", "kind": "paste"})
        assert st_in == 200 and in_data["item"]["id"].startswith("IN-"), (st_in, in_data)

        # outbox__list and outbox__get via MCP.
        with principals.acting(owner), db.tx() as c:
            ob_num = outbox.draft(
                c, target="github", kind="comment", object="github:o/r#7",
                audience="public", body="External comment draft", drafted_by="hand",
                slot="mcp-ob-1", summary="External review",
            )
        st_ol, ol_data = call_tool(11, "outbox__list")
        assert st_ol == 200 and any(it["id"] == f"OB-{ob_num}" for it in ol_data["items"]), (st_ol, ol_data)
        st_og, og_data = call_tool(12, "outbox__get", {"item": f"OB-{ob_num}"})
        assert st_og == 200 and og_data["item"]["id"] == f"OB-{ob_num}"

        # 3. inbox__list + inbox__resolve authority boundary:
        #    - Allowed non-presence item (alert) -> resolves 200.
        #    - Presence-only item (presence: from deferred token.issue) -> refused 403 presence_required.
        #    - External outbox item -> approve refused 403 presence_required, reject refused 403 scope_missing.
        #    - Credential/secret item (secret:...) -> refused 403 scope_missing.
        with principals.acting(owner):
            incident_store.alert_set("mcp-allowed-alert", None)
        inbox.sync_all()
        with principals.acting(owner), db.tx() as c:
            secret_item, _, _ = inbox_store.raise_item(
                c, kind="continue", subject="secret:global/MCP_SECRET", priority=1,
                title="Missing secret", detail={"name": "MCP_SECRET", "scope": "global",
                "last_check": {"checked_at": None, "ok": None}, "waiting": [],
                "group_key": "secret:global/MCP_SECRET", "group_members": ["secret:global/MCP_SECRET"]},
                verbs=["continue"],
            )

        # Trigger a real deferred presence item via a bearer token with token:write.
        st_tw, _, tw_issued = http_req(
            port, "POST", "/api/v1/tokens",
            cookie=cookie, key="issue-tw-mcp",
            body={"label": "Token writer", "scopes": ["read", "token:write"], "profile": "remote"},
        )
        assert st_tw == 201
        st_def, _, deferred = http_req(
            port, "POST", "/api/v1/tokens",
            token=tw_issued["text"], key="defer-pres-mcp",
            body={"label": "Nested", "scopes": ["read"], "profile": "remote"},
        )
        assert st_def == 202 and deferred["state"] == "awaiting_presence", (st_def, deferred)

        st_il, il_data = call_tool(13, "inbox__list")
        assert st_il == 200
        by_subj = {
            it["subject"].removeprefix("<untrusted>").removesuffix("</untrusted>"): it
            for it in il_data["items"]
        }
        alert_item = by_subj["alert:mcp-allowed-alert"]
        outbox_item = by_subj[f"outbox:{ob_num}"]
        pres_item = inbox_store.get(inbox_store.parse_id(deferred["item"]))
        assert pres_item is not None

        # Allowed resolution via MCP succeeds!
        st_ok, ok_data = call_tool(14, "inbox__resolve", {
            "item": alert_item["id"], "base_version": alert_item["version"], "verb": "continue",
        })
        assert st_ok == 200 and ok_data["item"]["state"] == "resolved", (st_ok, ok_data)

        # Refused presence-only resolution via MCP (presence: item).
        st_p403, p403 = call_tool(15, "inbox__resolve", {
            "item": pres_item["id"], "base_version": pres_item["version"], "verb": "approve",
        })
        assert st_p403 == 403 and p403["code"] == "forbidden" and "presence_required" in p403["reason"], (st_p403, p403)
        assert inbox_store.get(inbox_store.parse_id(pres_item["id"]))["state"] == "open"
        assert claims_store.lookup(remote_actor, f"mcp:{session}:15") is None

        # Refused external outbox approval (presence_required) and rejection (scope_missing).
        st_ob_app, ob_app = call_tool(16, "inbox__resolve", {
            "item": outbox_item["id"], "base_version": outbox_item["version"], "verb": "approve",
        })
        assert st_ob_app == 403 and ob_app["code"] == "forbidden" and "presence_required" in ob_app["reason"], (st_ob_app, ob_app)
        st_ob_rej, ob_rej = call_tool(17, "inbox__resolve", {
            "item": outbox_item["id"], "base_version": outbox_item["version"], "verb": "reject",
        })
        assert st_ob_rej == 403 and ob_rej["code"] == "scope_missing", (st_ob_rej, ob_rej)
        assert inbox_store.get(inbox_store.parse_id(outbox_item["id"]))["state"] == "open"

        # Refused secret/credential inbox item (scope_missing).
        st_sec, sec_err = call_tool(18, "inbox__resolve", {
            "item": secret_item["id"], "base_version": secret_item["version"], "verb": "continue",
        })
        assert st_sec == 403 and sec_err["code"] == "scope_missing", (st_sec, sec_err)
        assert inbox_store.get(inbox_store.parse_id(secret_item["id"]))["state"] == "open"

emit({"ok": True})
""")
        self.assertTrue(res["ok"])

    def test_pairing_retains_each_live_idempotency_key_across_intervening_starts(self):
        res = _run_child(r"""
paths.ensure_dirs()
repo_dir = init_repo("app")
paths.CONFIG_FILE.write_text(f'''
[replay]
all = true
[[repo]]
name = "app"
path = "{repo_dir}"
github = "owner/app"
tracker = "local"
''')
db.migrate()
configrepo.init()
principals.seed_owner("owner@example.test")
token_store.init_owner()
owner_token = credential_files.read_client(db.schema_metadata()["instance_tag"])

with live_dashboard() as (_, port):
    # Initial pairing to establish a paired browser session.
    st_p0, _, p0 = http_req(port, "POST", "/api/v1/auth/pairings", token=owner_token, key="pair-init-0", body={})
    assert st_p0 == 201
    st_c0, hdrs_c0, _ = http_req(port, "POST", "/api/v1/auth/pairings/claim", key="claim-init-0", body={"code": p0["code"]})
    assert st_c0 == 201
    cookie = hdrs_c0["Set-Cookie"].split(";", 1)[0]

    # Start K1, start K2, retry K1.
    st1, _, r1 = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k1", body={})
    st2, _, r2 = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k2", body={})
    assert st1 == 201 and st2 == 201
    assert r1["code"] != r2["code"] and r1["link"] != r2["link"]

    st1_retry, _, r1_retry = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k1", body={})
    assert st1_retry == 201
    assert (r1_retry["code"], r1_retry["link"], r1_retry["expires"]) == (r1["code"], r1["link"], r1["expires"])

    # K1 key is still rejected if reused on a different route.
    st_reuse, _, reuse_err = http_req(
        port, "POST", "/api/v1/tasks", token=owner_token, key="pair-key-k1",
        body={"repo": "app", "body": "Should fail key reuse"},
    )
    assert st_reuse == 422 and reuse_err["code"] == "idempotency_key_reused", (st_reuse, reuse_err)

    # K2 can still claim its link cleanly!
    st_ck2, hdrs_ck2, _ = http_req(
        port, "POST", "/api/v1/auth/pairings/claim", key="claim-k2-key", body={"code": r2["code"]},
    )
    assert st_ck2 == 201
    k2_cookie = hdrs_ck2["Set-Cookie"].split(";", 1)[0]
    st_tasks, _, _ = http_req(port, "GET", "/api/v1/tasks", cookie=k2_cookie)
    assert st_tasks == 200

    # Retrying consumed K2 returns 409 pairing_claimed, while K1 is still live and claimable.
    st_k2_after, _, k2_after = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k2", body={})
    assert st_k2_after == 409 and k2_after["reason"] == "pairing_claimed", (st_k2_after, k2_after)

    st_k1_again, _, r1_again = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k1", body={})
    assert st_k1_again == 201 and r1_again["code"] == r1["code"]

    st_ck1, hdrs_ck1, _ = http_req(
        port, "POST", "/api/v1/auth/pairings/claim", key="claim-k1-key", body={"code": r1["code"]},
    )
    assert st_ck1 == 201
    k1_cookie = hdrs_ck1["Set-Cookie"].split(";", 1)[0]
    st_tasks1, _, _ = http_req(port, "GET", "/api/v1/tasks", cookie=k1_cookie)
    assert st_tasks1 == 200

    st_k1_after, _, k1_after = http_req(port, "POST", "/api/v1/auth/pairings", cookie=cookie, key="pair-key-k1", body={})
    assert st_k1_after == 409 and k1_after["reason"] == "pairing_claimed", (st_k1_after, k1_after)

emit({"ok": True})
""")
        self.assertTrue(res["ok"])
