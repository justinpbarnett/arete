from __future__ import annotations

import json
import os
import sys

from .. import paths
from ..store import db as foundation


def piped_events() -> list[dict]:
    if not os.environ.get("ARETE_LOOP") or sys.stdin is None:
        return []
    return [json.loads(line) for line in sys.stdin if line.strip()]


def cmd_jira_check(args) -> int:
    from urllib.parse import quote

    from .. import client, tracker

    listing = client.call("GET", "/api/v1/sources")
    jira_sources = [
        s for s in (listing.get("sources") or ())
        if isinstance(s, dict) and s.get("feeds") == "pipeline" and s.get("kind") == "jira"
    ]
    if not jira_sources:
        print("jira ok")
        return 0
    seen_header: set[tuple[str, str]] = set()
    failed = False
    for src in jira_sources:
        sid = str(src["id"])
        try:
            reply = client.call(
                "POST",
                f"/api/v1/sources/{quote(sid, safe='')}/poll",
                {"dry_run": True},
                extra_headers={"Prefer": "wait=10"},
            )
        except client.Failed as e:
            print(f"jira failed: {e}")
            failed = True
            continue
        if not reply.get("ok", True):
            print(f"jira failed: {reply.get('error') or 'unknown error'}")
            failed = True
            continue
        info = reply.get("check") or {}
        base, login = str(info.get("base") or ""), str(info.get("login") or "?")
        if (base, login) not in seen_header:
            seen_header.add((base, login))
            print(f"jira {base} as {login}")
        project = str(info.get("project") or sid.removeprefix("jira-").upper())
        waiting = int(info.get("waiting") or 0)
        routes = [str(r) for r in (info.get("routes") or ())]
        print(f"  {project}: {waiting} labeled `{tracker.LABEL}` and waiting; routes {', '.join(routes)}")
        for miss in info.get("missing_statuses") or ():
            print(
                f"  {project}: no status named '{miss['status']}' for {miss['key']}; it moves a ticket only where a "
                "transition has that name"
            )
        if moves := info.get("moves") or []:
            print(f"  {project}: moves " + ", ".join(f"{m['when']} to {m['status']}" for m in moves))
    if failed:
        return 1
    print("jira ok")
    return 0


def cmd_poll(args) -> int:
    if getattr(args, "local", False):
        from .. import poll

        return poll.poll(dry_run=args.dry_run)
    from .. import client

    reply = client.call(
        "POST",
        "/api/v1/sources/pipeline/poll",
        {"dry_run": bool(args.dry_run)},
        extra_headers={"Prefer": "wait=10"},
    )
    for line in reply.get("picks") or ():
        print(line)
    if reply.get("accepted") and reply.get("op"):
        print(f"started {reply['op']}")
        return 0
    if not reply.get("ok", True):
        if err := reply.get("error"):
            print(err, file=sys.stderr)
        return 1
    return 0


def cmd_mine(args) -> int:
    import os

    if args.dry_run or args.hours is not None or os.environ.get("ARETE_LOOP"):
        from .. import miner

        return miner.run(hours=args.hours, dry_run=args.dry_run, apply=not args.no_apply)
    from .. import client

    res = client.call("POST", "/api/v1/loops/mine/start", {})
    print(f"started {client.field(res, 'run')['id']}")
    return 0


def cmd_audit(args) -> int:
    import os

    if args.dry_run or os.environ.get("ARETE_LOOP"):
        from .. import auditor

        return auditor.run(dry_run=args.dry_run)
    from .. import client

    res = client.call("POST", "/api/v1/loops/audit/start", {})
    print(f"started {client.field(res, 'run')['id']}")
    return 0


def cmd_eval(args) -> int:
    import os

    words = args.target
    if not args.dry_run and not os.environ.get("ARETE_LOOP") and not words and not (args.task or args.ref or args.prompts):
        from .. import client

        res = client.call("POST", "/api/v1/loops/eval/start", {})
        print(f"started {client.field(res, 'run')['id']}")
        return 0
    from .. import eval_mine, evals

    if words[:1] == ["mine"] and len(words) <= 2:
        return eval_mine.run(words[1] if len(words) == 2 else "", limit=args.limit, dry_run=args.dry_run)
    if len(words) > 1:
        print("usage: arete eval [REPO] or arete eval mine [REPO]", file=sys.stderr)
        return 2
    if not words:
        if given := [flag for flag, value in (("--task", args.task), ("--ref", args.ref), ("--prompts", args.prompts)) if value]:
            print(f"arete eval {' '.join(given)} needs a REPO", file=sys.stderr)
            return 2
        return evals.run_all(dry_run=args.dry_run)
    prompts_dir = paths.expand(args.prompts).resolve() if args.prompts else None
    prompts = evals.Prompts(prompts_dir, paths.short_path(prompts_dir)) if prompts_dir else None
    return evals.run(words[0], task=args.task, ref=args.ref, dry_run=args.dry_run, prompts=prompts)


def cmd_triage(args) -> int:
    import os

    from .. import client, triage

    if args.dry_run or (args.refresh and os.environ.get("ARETE_LOOP")):
        code = triage.run(dry_run=args.dry_run)
        if args.dry_run:
            return code
    elif args.refresh:
        res = client.call("POST", "/api/v1/triage/refresh", {})
        code = int(res.get("code", 0))
    else:
        code = 0
    if args.ref:
        shown = triage.ticket(args.ref, connect=foundation.reader)
        if shown is None:
            print(f"no triage row for {args.ref}; `arete triage` lists them", file=sys.stderr)
            return 1
        print(shown)
    else:
        print(triage.board(connect=foundation.reader))
    return code


def cmd_research(args) -> int:
    import os
    from urllib.parse import quote

    from .. import client, research, research_search

    if args.ref and args.evidence:
        found = research_search.shown(args.ref)
        if found is None:
            print(f"no search evidence for {args.ref}", file=sys.stderr)
            return 1
        print(found)
        return 0
    if args.next or (args.dry_run and not args.ref):
        if args.dry_run or os.environ.get("ARETE_LOOP"):
            return research.next_due(dry_run=args.dry_run, asked=piped_events())
        res = client.call("POST", "/api/v1/triage/next/research", {"next": True})
        return int(res.get("code", 0))
    if args.ref and args.run:
        if args.dry_run or os.environ.get("ARETE_LOOP"):
            return research.run_now(args.ref, force=args.force, dry_run=args.dry_run)
        res = client.call("POST", f"/api/v1/triage/{quote(args.ref, safe='')}/research", {"force": args.force})
        return int(res.get("code", 0))
    if args.ref:
        shown = research.shown(args.ref)
        if shown is None:
            print(f"no research for {args.ref}; `arete research` lists them", file=sys.stderr)
            return 1
        print(shown)
        return 0
    print(research.listing())
    return 0


def register(sub) -> None:
    p = sub.add_parser("triage", help="loop 5: the triage board of your open tickets without the agent label")
    p.add_argument("ref", nargs="?", default="", metavar="REF", help="show one ticket in full")
    p.add_argument("--refresh", action="store_true", help="triage what changed, then show the board")
    p.add_argument("--dry-run", action="store_true", help="list what a refresh would triage; no model calls, no writes")
    p.set_defaults(fn=cmd_triage, local_read=lambda args: not (args.refresh or args.dry_run))

    p = sub.add_parser("research", help="the reports arete writes for research tickets on the triage board")
    p.add_argument("ref", nargs="?", default="", metavar="REF", help="print one ticket's report")
    p.add_argument("--evidence", action="store_true", help="with REF: print the sources its search workers found")
    p.add_argument("--run", action="store_true", help="with REF: research it now")
    p.add_argument("--force", action="store_true", help="with --run: skip the JEV injection screen")
    p.add_argument("--next", action="store_true", help="research the next ticket due; what the research loop runs")
    p.add_argument("--dry-run", action="store_true",
                   help="say which ticket is due next, or with REF --run whether it would run; no model calls, no writes")
    p.set_defaults(fn=cmd_research, local_read=lambda args: not (args.next or args.run or args.dry_run))

    p = sub.add_parser("poll", help="loop 3: run the pipeline on the oldest ready ticket in each pipeline repo")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--local", action="store_true", help="run the poll in this process")
    p.set_defaults(fn=cmd_poll)

    p = sub.add_parser("mine", help="loop 1: mine corrections into harness PRs and repository enforcement proposals")
    p.add_argument("--hours", type=float, default=None,
                   help="window by event time for every input; never moves the offset; without it every input not yet mined is read")
    p.add_argument("--dry-run", action="store_true", help="print proposals, change nothing")
    p.add_argument("--no-apply", action="store_true", help="record proposals but open no PRs")
    p.set_defaults(fn=cmd_mine)

    p = sub.add_parser("audit", help="loop 2: deterministic harness audit")
    p.add_argument("--dry-run", action="store_true")
    p.set_defaults(fn=cmd_audit)

    p = sub.add_parser("jira-check", help="read Jira with the configured token and count waiting tickets")
    p.set_defaults(fn=cmd_jira_check)

    p = sub.add_parser("eval", help="loop 4: run eval tasks (all repos with evals when REPO is left out); "
                                    "`eval mine [REPO]` writes tasks from merged arete PRs")
    p.add_argument("target", nargs="*", metavar="REPO | mine [REPO]")
    p.add_argument("--task", default="")
    p.add_argument("--ref", default="", help="take the harness and tasks from this git ref, not the working copy")
    p.add_argument("--prompts", default="", metavar="DIR",
                   help="run the plan, build and fix steps with the prompts in DIR; the grader keeps the installed one")
    p.add_argument("--limit", type=int, default=3, help="with mine: the most merged PRs to mine in one go")
    p.add_argument("--dry-run", action="store_true")
    p.set_defaults(fn=cmd_eval)
