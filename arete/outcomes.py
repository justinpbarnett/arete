from __future__ import annotations

import hashlib
import json
import re
import tomllib
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, timedelta
from pathlib import Path

from . import (
    config,
    events,
    gh,
    jev,
    jev_verdicts,
    jira,
    paths,
    pipeline,
    pr_recovery,
    record,
    sources,
    tracker,
    util,
    workspace,
)
from .store import asks as ask_store
from .store import db as foundation
from .store import insights as insights_store
from .store import intake as intake_store
from .store import runs as run_store
from .store import sources as source_store
from .store import specs as spec_store
from .store import tasks as task_store
from .util import git

FEEDBACK_ASKS = "Does this comment ask for a change to the pull request, or ask a question the author should answer?"
HUNK_LINES = 6
PR_COMMENT_OVERLAP = timedelta(minutes=2)
REJECTED_PR_LISTEN = timedelta(days=7)
PR_SETTLE_EXPECT = ("pr", "failed", "stopped", "interrupted", "needs-info", "rejected")


def owner_feedback(url: str, pr_state: str, repo_name: str, issue: str) -> list[dict]:
    owner = gh.me()
    talk = gh.pr_discussion(url)

    def from_owner(item: dict) -> bool:
        return bool(owner) and (item.get("user") or {}).get("login") == owner and not gh.has_arete_mark(item.get("body"))

    reviews = {r["id"]: r for r in talk.reviews}
    lines_in_review = Counter(c.get("pull_request_review_id") for c in talk.line_comments)
    base = {"pr_url": url, "repo": repo_name, "issue": issue, "pr_state": pr_state,
            "status": "new" if pr_state == "OPEN" else "recorded"}
    rows = [{**base, "kind": "review", "gh_id": r["id"], "body": r["body"], "at_once": 1, "created": r.get("submitted_at")}
            for r in talk.reviews if from_owner(r) and r.get("state") != "PENDING" and (r.get("body") or "").strip()]
    for c in talk.line_comments:
        review = reviews.get(c.get("pull_request_review_id")) or {}
        if not from_owner(c) or review.get("state") == "PENDING":
            continue
        grouped = bool((review.get("body") or "").strip()) or lines_in_review[c.get("pull_request_review_id")] > 1
        rows.append({**base, "kind": "line", "gh_id": c["id"], "body": c.get("body") or "", "path": c.get("path"),
                     "line": c.get("line") or c.get("original_line"),
                     "hunk": "\n".join((c.get("diff_hunk") or "").splitlines()[-HUNK_LINES:]),
                     "thread": c.get("in_reply_to_id") or c["id"], "at_once": int(grouped),
                     "created": c.get("created_at")})
    rows += [{**base, "kind": "comment", "gh_id": c["id"], "body": c.get("body") or "", "at_once": 0,
              "created": c.get("created_at")} for c in talk.comments if from_owner(c)]
    return rows


def feedback_text(row: dict) -> str:
    kind = (f"Kind: line comment on {row.get('path')} line {row.get('line')}\n\nCode:\n```\n{row.get('hunk') or ''}\n```"
            if row["kind"] == "line" else f"Kind: {row['kind']}")
    return f"A comment from the repo's owner on a pull request an agent opened.\n\n{kind}\n\nComment:\n{row['body']}"


def judge_feedback(cfg: config.Config, repo_name: str, url: str, rows: list[dict]) -> None:
    known = insights_store.feedback_keys(url)
    fresh = [row for row in rows if row["status"] == "new" and (row["kind"], row["gh_id"]) not in known]
    try:
        repo = cfg.repo(repo_name)
    except config.UnknownRepo:
        return
    if not fresh or not jev.ready(cfg, [repo]):
        return
    trace = ("", f"feedback {url} jev")
    replies = jev.ask_many([(feedback_text(row), {"asks": jev.yes_no(FEEDBACK_ASKS)}) for row in fresh], cfg,
                           trace=trace)
    for row, reply in zip(fresh, replies, strict=True):
        if (a := reply.answers.get("asks")) is None:
            continue
        score = jev_verdicts.scored(a.yes, cfg.jev.feedback_skip, over=False)
        skip = jev_verdicts.holds(score)
        row["asks"] = score["p"]
        if skip:
            row["status"] = "skipped"
        jev_verdicts.record(jev.traced_run(trace), "feedback", f"{url} {row['kind']} {row['gh_id']}", row["body"] or "",
                        {"asks": score}, f"asks for no change and no answer (p {a.yes:.2f})" if skip else "",
                        "skipped" if skip else "went on")
        print(f"{util.iso()} {url}: JEV reads your {row['kind']} comment {row['gh_id']} as asking for a change or an "
              f"answer at p {a.yes:.2f}" + (f", under the {cfg.jev.feedback_skip:g} skip line, so no run takes it"
                                           if skip else ""))


def _pr_ext_state(pr: dict) -> str:
    if pr.get("mergedAt") or str(pr.get("state") or "").upper() == "MERGED":
        return "merged"
    if str(pr.get("state") or "").upper() == "CLOSED":
        return "closed"
    return "open"


def _pr_ref_facts(pr: dict) -> dict[str, object]:
    facts: dict[str, object] = {}
    if state := pr.get("state"):
        facts["state"] = str(state)
    if pr.get("number") is not None:
        facts["number"] = pr["number"]
    if pr.get("mergedAt"):
        facts["merged_at"] = str(pr["mergedAt"])
    if pr.get("closedAt"):
        facts["closed_at"] = str(pr["closedAt"])
    if pr.get("updatedAt"):
        facts["updated_at"] = str(pr["updatedAt"])
    if pr.get("headRefName"):
        facts["head_ref"] = str(pr["headRefName"])
    if pr.get("headRefOid"):
        facts["head_sha"] = str(pr["headRefOid"])
    if pr.get("baseRefName"):
        facts["base_ref"] = str(pr["baseRefName"])
    merge_commit = pr.get("mergeCommit")
    if isinstance(merge_commit, dict) and merge_commit.get("oid"):
        facts["merge_commit"] = str(merge_commit["oid"])
    return facts


def _parse_ts(value: str):
    if not value:
        return None
    try:
        dt = util.parse_iso(value)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _known_pr_urls(sid: str, urls: list[str]) -> set[str]:
    if not urls:
        return set()
    known: set[str] = set()
    placeholders = ",".join("?" * len(urls))
    with foundation.reader() as c:
        if intake_store.available(c):
            for r in c.execute(
                f"SELECT DISTINCT origin_url FROM intake_items WHERE source = ? AND origin_url IN ({placeholders})",  # noqa: S608
                (sid, *urls),
            ):
                known.add(str(r["origin_url"]))
        for r in c.execute(
            f"SELECT DISTINCT pr_url FROM feedback WHERE pr_url IN ({placeholders})",  # noqa: S608
            urls,
        ):
            known.add(str(r["pr_url"]))
    return known


def _should_read_pr(url: str, updated: str, cursor_dt, known_urls: set[str]) -> bool:
    if cursor_dt is None or not updated or url not in known_urls:
        return True
    upd_dt = _parse_ts(updated)
    if upd_dt is None:
        return True
    return upd_dt >= cursor_dt - PR_COMMENT_OVERLAP


def record_feedback(
    cfg: config.Config,
    sid: str,
    src: sources.Src | None,
    entries: list[tuple[dict, str, dict, int | None]],
) -> None:
    from . import unblock

    started = util.iso()
    known = source_store.cursor(sid)
    expected_version = int(known["version"]) if known and known.get("version") is not None else None
    cursor_val = str(known["value"]) if known and known.get("value") else ""
    cursor_dt = _parse_ts(cursor_val)
    urls = [url for _, url, _, _ in entries]
    known_urls = _known_pr_urls(sid, urls)

    all_ok = True
    first_error = ""
    max_updated = ""
    max_updated_dt = None
    all_rows: list[dict] = []
    prepared_items: list[tuple[dict, str, str, str, str | None, str | None, str, int]] = []

    for r, url, pr, tnum in entries:
        updated = str(pr.get("updatedAt") or "")
        if not _should_read_pr(url, updated, cursor_dt, known_urls):
            continue
        repo_name = str(r.get("repo") or "")
        issue_ref = str(r.get("issue") or "")
        if (not repo_name or not issue_ref) and tnum is not None:
            trow = task_store.task_get_num(int(tnum), include_relations=False)
            if trow is not None:
                repo_name = repo_name or str(trow.get("repo") or "")
                issue_ref = issue_ref or str(trow.get("id") or f"T-{tnum}")
        try:
            owner_login = gh.me()
            state = pr.get("state", "")
            rows = owner_feedback(url, state, repo_name, issue_ref)
            if tnum is not None:
                for row in rows:
                    row["task_id"] = int(tnum)
            if rows and state == "OPEN":
                newest = (
                    run_store.newest_live_whole_run(int(tnum))
                    if tnum is not None
                    else run_store.newest_live_whole_run(repo_name, issue_ref)
                ) or {}
                eligible = rows
                if held := pr_recovery.blocked(newest):
                    repo = next((repo for repo in cfg.repos if repo.name == repo_name), None)
                    attached = unblock.recovery_checkouts(repo, newest)[1] if repo else {}
                    eligible = unblock.replies_after_hold(newest, held, rows, attached)
                if eligible:
                    judge_feedback(cfg, repo_name, url, eligible)
        except gh.GhError as e:
            all_ok = False
            if not first_error:
                first_error = f"{type(e).__name__}: {util.first_line(str(e), 300)}"
            print(f"{util.iso()} {url}: could not read the review comments: {util.first_line(str(e), 300)}")
            continue
        if updated:
            upd_dt = _parse_ts(updated)
            if max_updated_dt is None or (upd_dt is not None and upd_dt > max_updated_dt):
                max_updated = updated
                max_updated_dt = upd_dt
        for row in rows:
            all_rows.append(row)
            body_text = str(row.get("body") or "")
            ext_key = f"{row['kind']}:{row['gh_id']}"
            ext_rev = hashlib.sha256(body_text.encode("utf-8")).hexdigest()
            raw_bytes = json.dumps(row, sort_keys=True, default=str).encode("utf-8")
            raw_text, raw_blob, raw_sha = intake_store.prepare_raw(raw_bytes)
            prepared_items.append((row, owner_login, ext_key, ext_rev, raw_text, raw_blob, raw_sha, len(raw_bytes)))

    added = 0
    with foundation.tx() as c:
        if not source_store.has_durable_sources(c):
            return
        cur_now = c.execute("SELECT version, error_streak FROM cursors WHERE source = ?", (sid,)).fetchone()
        if expected_version is None:
            if cur_now is not None:
                return
        elif cur_now is None or int(cur_now["version"]) != expected_version:
            return

        poll_id = source_store.begin_poll_row(c, sid, started)
        created_items: list[tuple[int, str, str]] = []
        if intake_store.available(c):
            for row, owner_login, ext_key, ext_rev, raw_text, raw_blob, raw_sha, raw_len in prepared_items:
                intake_store.record_raw_blob(c, raw_blob, raw_len)
                body_text = str(row.get("body") or "")
                item_num, created = intake_store.insert_item(
                    c,
                    source=sid,
                    source_version=src.version if src is not None else None,
                    poll_id=poll_id,
                    external_key=ext_key,
                    external_rev=ext_rev,
                    kind="pr_comment",
                    title=util.first_line(body_text, 300),
                    author=owner_login,
                    origin_url=str(row.get("pr_url") or ""),
                    trust="owner",
                    quarantined=0,
                    raw=raw_text,
                    raw_blob=raw_blob,
                    raw_sha256=raw_sha,
                    status="new",
                    shape="pr_comment",
                    received=started,
                    occurred=str(row.get("created") or "") or None,
                )
                if created and item_num is not None:
                    created_items.append((item_num, ext_key, ext_rev))
        if all_rows:
            added = insights_store.add_feedback(all_rows)
        for item_num, ext_key, ext_rev in created_items:
            item_row = intake_store.get_item_conn(c, item_num)
            if item_row is not None:
                events.emit(
                    "intake.created",
                    f"intake:{item_row['id']}",
                    cls="durable",
                    ver=item_row["version"],
                    data={
                        "item": item_row["id"],
                        "source": sid,
                        "poll_id": poll_id,
                        "external_key": ext_key,
                        "external_rev": ext_rev,
                        "kind": "pr_comment",
                        "status": item_row["status"],
                    },
                    connection=c,
                )
        ended_ts = util.iso()
        if all_ok:
            next_val: object = source_store._UNSET
            if max_updated:
                if cursor_dt is None or (max_updated_dt is not None and max_updated_dt >= cursor_dt):
                    next_val = max_updated
            advanced = bool(created_items) or (next_val is not source_store._UNSET and next_val != cursor_val)
            cur_row = source_store.upsert_cursor_ok(
                c,
                src if src is not None else sid,
                started,
                value=next_val,
                advanced=advanced,
                detail=f"{len(all_rows)} read, {len(created_items)} new",
                ended=ended_ts,
            )
            source_store.finish_poll_row(
                c,
                poll_id,
                ended=ended_ts,
                ok=True,
                read=len(all_rows),
                new=len(created_items),
                refused=0,
            )
            events.emit(
                "source.polled",
                f"source:{sid}",
                cls="notice",
                ver=cur_row["version"],
                data={
                    "source": sid,
                    "read": len(all_rows),
                    "new": len(created_items),
                    "mode": "poll",
                },
                connection=c,
            )
        else:
            next_streak = (int(cur_now["error_streak"]) if cur_now and cur_now["error_streak"] is not None else 0) + 1
            defn = src.definition if src is not None else {}
            backoff_s = sources.compute_backoff(sources.every(defn) if defn else sources.DEFAULT_EVERY, next_streak)
            backoff_until = util.iso(util.parse_iso(ended_ts) + timedelta(seconds=backoff_s))
            err_text = (first_error or "pr_discussion failed")[:500]
            src_version = src.version if src is not None else None
            c.execute(
                "INSERT INTO cursors ("
                "source, value, polled, ok, detail, last_ok, "
                "source_version, scope_sha, advanced, error_streak, backoff_until, version"
                ") VALUES (?, NULL, ?, 0, ?, NULL, ?, NULL, NULL, 1, ?, 1) "
                "ON CONFLICT(source) DO UPDATE SET "
                "polled = excluded.polled, "
                "ok = 0, "
                "detail = excluded.detail, "
                "source_version = COALESCE(excluded.source_version, cursors.source_version), "
                "error_streak = COALESCE(cursors.error_streak, 0) + 1, "
                "backoff_until = excluded.backoff_until, "
                "version = COALESCE(cursors.version, 1) + 1",
                (sid, ended_ts, err_text, src_version, backoff_until),
            )
            cur_row = dict(c.execute("SELECT * FROM cursors WHERE source = ?", (sid,)).fetchone())
            source_store.finish_poll_row(
                c,
                poll_id,
                ended=ended_ts,
                ok=False,
                read=len(all_rows),
                new=len(created_items),
                refused=0,
                error=err_text,
                backoff_s=backoff_s,
            )
            events.emit(
                "source.failed",
                f"source:{sid}",
                cls="notice",
                ver=cur_row["version"],
                data={
                    "source": sid,
                    "error": err_text,
                    "error_streak": int(cur_row["error_streak"] or 0),
                    "backoff_s": backoff_s,
                    "backoff_until": cur_row["backoff_until"],
                },
                connection=c,
            )
    if added:
        print(f"{util.iso()} {sid}: {util.count(added, 'new comment')} from you")


def sync_outcomes(cfg: config.Config) -> None:
    from . import zte

    sources_by_id = {s.id: s for s in sources.load_all(cfg)}
    pr_sources = {
        sid: src
        for sid, src in sources_by_id.items()
        if src.feeds == "pr_comments" and src.enabled
    }
    by_source: dict[str, list[tuple[dict, str, dict, int | None]]] = {sid: [] for sid in pr_sources}

    grouped: dict[str, list[dict]] = {}
    for ref in task_store.pr_refs_to_sync(util.iso(util.now() - REJECTED_PR_LISTEN)):
        rid = ref.get("run_id")
        if rid:
            grouped.setdefault(str(rid), []).append(ref)

    fetched_runs: list[tuple[dict, list[tuple[dict, dict]], bool]] = []
    for run_id, ref_group in grouped.items():
        r = run_store.run_get(run_id)
        if r is None or zte.reserved(str(r.get("issue") or "")):
            continue
        fetched: list[tuple[dict, dict]] = []
        all_fetched = True
        for ref in ref_group:
            try:
                pr = gh.pr_view(ref["url"])
            except gh.GhError:
                all_fetched = False
                continue
            ext_state = _pr_ext_state(pr)
            fetched_at = util.iso()
            task_store.update_pr_ref_state(
                int(ref["num"]),
                ext_state=ext_state,
                facts=_pr_ref_facts(pr),
                fetched_at=fetched_at,
                remote_updated=str(pr.get("updatedAt") or "") or None,
            )
            fetched.append((ref, pr))
        if not fetched:
            continue
        fetched_runs.append((r, fetched, all_fetched))
        repo_name = str(r.get("repo") or "")
        for ref, pr in fetched:
            tnum = ref["task_id"] if ref.get("task_id") is not None else r.get("task_id")
            resolved_repo = repo_name
            if not resolved_repo and tnum is not None:
                trow = task_store.task_get_num(int(tnum), include_relations=False)
                if trow is not None:
                    resolved_repo = str(trow.get("repo") or "")
            sid = sources.pr_comments_source_id(resolved_repo) if resolved_repo else "pr-comments"
            src = sources_by_id.get(sid)
            if src is not None and not src.enabled:
                continue
            by_source.setdefault(sid, []).append((r, ref["url"], pr, int(tnum) if tnum is not None else None))

    for sid in sorted(by_source):
        src = sources_by_id.get(sid)
        if src is not None and not src.enabled:
            continue
        record_feedback(cfg, sid, src, by_source[sid])

    for r, fetched, all_fetched in fetched_runs:
        run_id = r["id"]
        for ref, pr in fetched:
            ext_state = _pr_ext_state(pr)
            if ext_state in ("merged", "closed"):
                insights_store.close_feedback(ref["url"], pr.get("state") or ext_state.upper())
        all_run_refs = task_store.run_pr_refs(run_id)
        closed = bool(all_run_refs) and all(ref["ext_state"] in ("merged", "closed") for ref in all_run_refs)
        merged = bool(all_run_refs) and all(ref["ext_state"] == "merged" for ref in all_run_refs)
        if r["status"] == "rejected" and not merged:
            if not closed:
                record.move(r["id"], "pr", expect=("rejected",))
            continue
        if not closed or not all_fetched:
            continue
        closed_timestamps: list[str] = []
        for _, pr in fetched:
            ts = pr.get("closedAt") or pr.get("mergedAt")
            if ts:
                closed_timestamps.append(util.iso(util.parse_iso(str(ts)).astimezone(UTC)))
        for ref in all_run_refs:
            ref_facts = ref.get("facts") or {}
            ts = ref_facts.get("closed_at") or ref_facts.get("merged_at")
            if ts:
                closed_timestamps.append(util.iso(util.parse_iso(str(ts)).astimezone(UTC)))
        closed_at = max(closed_timestamps, default=util.iso())
        target_status = "merged" if merged else "rejected"
        if record.move(r["id"], target_status, expect=PR_SETTLE_EXPECT, finished=closed_at):
            ask_store.asks_retire(r["id"], target_status)
    from . import ticket_feedback, ticket_followups

    ticket_feedback.sync(cfg)
    ticket_followups.sync(cfg)
    for repo in cfg.repos:
        if repo.pipeline and repo.github and not repo.layer:
            try:
                _maybe_propose_trust(repo)
            except (RuntimeError, OSError) as e:
                print(f"{util.iso()} {repo.name}: trust proposal failed: {util.first_line(str(e), 300)}")


CATCH_UP = ("pr", "needs-info", "failed")


def sync_moves(cfg: config.Config) -> None:
    if not any(cfg.jira.transitions.get(s) for s in CATCH_UP):
        return
    seen: set[tuple[str, str]] = set()
    for r in run_store.runs(kind="pipeline", limit=200):
        ikey = str(r.get("issue_key") or r.get("issue") or "")
        key = (r["repo"] or "", ikey)
        if key in seen:
            continue
        seen.add(key)
        status = r["status"]
        target = cfg.jira.transitions.get(status, "") if status in CATCH_UP else ""
        if not target or r.get("moved") == status:
            continue
        try:
            repo = cfg.repo(r["repo"])
        except KeyError:
            continue
        tk = tracker.for_ticket(cfg, repo, ikey)
        if not isinstance(tk, tracker.JiraTracker):
            continue
        try:
            claim = spec_store.find(*key)
            if claim.get("state") in ("evidenced", "complete"):
                continue
            from . import release_proof

            keep_open = claim or release_proof.required(*key)
            m = tk.shift(key[1], target, keep_done=True, **({"keep_open": True} if keep_open else {}))
        except jira.JiraError as e:
            print(f"{util.iso()} {tracker.run_ticket_name(r)}: could not move it to {target}, trying next poll: "
                  f"{util.first_line(str(e), 300)}")
            continue
        record.note(r["id"], moved=status)
        if m.error or m.moved:
            print(f"{util.iso()} {tracker.run_ticket_name(r)}: "
                  + (f"not moved: {util.first_line(m.error, 300)}" if m.error else f"{status}, moved to {target}"))


def landing_slot(ticket: str, kind: str, obj: str, branch: str, prs: list[str]) -> str:
    digest = hashlib.sha256(json.dumps([ticket, kind, obj, branch, sorted(set(prs))]).encode()).hexdigest()
    return f"landing:{digest}"


def carried_by_newer(rows: list[dict], i: int) -> bool:
    row = rows[i]
    prs = set((row.get("pr_url") or "").split())
    return bool(prs) and any(r["status"] == "merged" and r["repo"] == row["repo"] and r["issue"] == row["issue"]
                             and prs <= set((r.get("pr_url") or "").split()) for r in rows[:i])


def sync_landings(cfg: config.Config) -> None:
    branches = list(cfg.jira.landed)
    if not branches:
        return
    rows = run_store.runs(kind="pipeline", limit=200)
    for i, r in enumerate(rows):
        if (r["status"] != "merged" or not r.get("pr_url") or r.get("landed") == branches[-1]
                or carried_by_newer(rows, i)):
            continue
        try:
            repo = cfg.repo(r["repo"])
        except KeyError:
            continue
        if repo.tracker != "jira" or tracker.is_task_id(r["issue"]):
            continue
        try:
            prs = r["pr_url"].split()
            reached = furthest_branch(branches, prs, str(r["issue"]))
            progress = [older.get("landed") for older in rows[i:]
                        if older["status"] == "merged" and older["repo"] == r["repo"] and older["issue"] == r["issue"]
                        and set((older.get("pr_url") or "").split()) == set(prs)]
            already = max((branches.index(b) for b in progress if b in branches), default=-1)
            if reached is None or branches.index(reached) <= already:
                continue
            target = cfg.jira.landed[reached]
            tk = tracker.for_repo(cfg, repo)
            tid = str(r["issue"])
            obj = f"jira:{tid}"
            claim = spec_store.find(repo.name, tid)
            if claim and (reached == branches[-1] or claim["state"] in ("evidenced", "complete")):
                continue
            from . import release_proof

            keep_open = claim or release_proof.required(repo.name, tid)
            move_slot = landing_slot(tid, "transition", obj, reached, prs)
            err = (tk.shift(tid, target, keep_done=True, keep_open=True, slot=move_slot).error if keep_open
                   else tk.move_to(tid, target, slot=move_slot))
            if reached != branches[-1]:
                run = pipeline.Run(r["id"], repo, paths.RUNS_DIR / r["id"], tracker=tk, tid=tid, writes_lines=False)
                moved = "" if err else f" and moved to {target}"
                comment_slot = landing_slot(tid, "comment", obj, reached, prs)
                comment_body = (f"{tracker.ARETE_TAG} This reached `{reached}`{moved}. To test it there:\n\n"
                                + uat_steps(cfg, run, r, reached))
                if say_err := tk.comment(tid, comment_body, run_id=r["id"], slot=comment_slot):
                    raise pipeline.RetryNextPoll(say_err)
        except (gh.GhError, jira.JiraError, pipeline.RetryNextPoll) as e:
            print(f"{util.iso()} {tracker.run_ticket_name(r)}: landing check failed, trying next poll: {util.first_line(str(e), 300)}")
            continue
        record.note(r["id"], landed=reached)
        print(f"{util.iso()} {tracker.run_ticket_name(r)}: landed on {reached}, " + (err or f"moved to {target}"))


def uat_steps(cfg: config.Config, run: pipeline.Run, row: dict, branch: str) -> str:
    saved = run.dir / f"uat-{tracker.safe_filename(branch)}.md"
    if saved.exists():
        return saved.read_text()
    run.dir.mkdir(parents=True, exist_ok=True)
    tries_file = run.dir / f"uat-{tracker.safe_filename(branch)}.tries"
    tries = int(tries_file.read_text() or 0) + 1 if tries_file.exists() else 1
    t = run.tracker.get(run.tid)
    try:
        run.cfg, run.layer, run.kind = cfg, config.load_layer(run.repo.layer_dir), t.kind
        most = run.settings("uat").tries
    except (ValueError, TypeError) as e:
        raise pipeline.RetryNextPoll(f"{paths.short_path(run.repo.layer_dir / 'config.toml')}: {e}") from e
    urls = row["pr_url"].split()
    share = pipeline.MAX_DIFF_IN_PROMPT // len(urls)
    prs = "\n\n".join(f"### {url}\n\n{gh.pr_body(url).strip()}\n\n```diff\n{cut(gh.pr_diff(url), share)}\n```"
                       for url in urls)
    res = run.agent("uat", run.prompt("uat", "uat", ref=t.ref, title=t.title, ticket="\n\n".join(filter(None, [t.body, t.comments])),
                                      prs=prs, branch=branch),
                    run.repo.path, role="uat", json_schema=run.schema("uat", "uat"), persist=False)
    found = res.structured if res.ok and isinstance(res.structured, dict) else {}
    listed = [re.sub(r"^\s*\d+[.)]\s*", "", s).strip() for s in found.get("steps", []) if s.strip()]
    failure = util.first_line(res.error or "none came back")
    if listed:
        before = found.get("before", "").strip()
        text = (f"**Before you start:** {before}\n\n" if before else "") + "\n".join(
            f"{i}. {s}" for i, s in enumerate(listed, 1))
    elif tries < most:
        tries_file.write_text(str(tries))
        raise pipeline.RetryNextPoll(f"no test steps came back, try {tries} of {most}: {failure}")
    else:
        text = (f"I could not write the steps ({failure}); "
                f"the PR shows what changed: {' '.join(urls)}")
    saved.write_text(text)
    return text


def cut(text: str, n: int) -> str:
    return text if len(text) <= n else text[:n] + "\n... (cut)"


def furthest_branch(branches: list[str], pr_urls: list[str], key: str) -> str | None:
    merges = [(gh.pr_repo(url), (gh.pr_view(url).get("mergeCommit") or {}).get("oid", "")) for url in pr_urls]
    for branch in reversed(branches):
        if all(branch_holds_work(repo, branch, sha, key) for repo, sha in merges):
            return branch
    return None


def branch_holds_work(repo: str, branch: str, merge_sha: str, key: str) -> bool:
    return bool(merge_sha) and gh.branch_contains(repo, branch, merge_sha) or gh.merged_pr_names(repo, branch, key)


def streak(repo_name: str, since: str = "") -> int:
    n = 0
    rows = run_store.runs(kind="pipeline", repo=repo_name, limit=100)
    for i, r in enumerate(rows):
        if (r["status"] == "merged" and (not since or (r["finished"] or "") > since)
                and not carried_by_newer(rows, i)):
            n += 1
        elif r["status"] in ("rejected", "failed"):
            break
    return n


def layer_is_committed(root: Path) -> bool:
    return bool(git(["ls-files", ".agents/config.toml"], root, check=False).strip())


def with_automerge_trust(text: str) -> str | None:
    data = tomllib.loads(text)
    if data.get("trust", {}).get("level") == "automerge":
        return text
    want = data | {"trust": data.get("trust", {}) | {"level": "automerge"}}
    for new in automerge_trust_edits(text if not text or text.endswith("\n") else text + "\n"):
        try:
            if tomllib.loads(new) == want:
                return new
        except tomllib.TOMLDecodeError:
            continue
    return None


def automerge_trust_edits(text: str) -> Iterator[str]:
    for m in re.finditer(r"""\blevel[ \t]*=[ \t]*("[^"\n]*"|'[^'\n]*')""", text):
        yield text[:m.start(1)] + '"automerge"' + text[m.end(1):]
    for m in re.finditer(r"(?m)^[ \t]*\[[ \t]*trust[ \t]*\][^\n]*\n", text):
        yield text[:m.end()] + 'level = "automerge"\n' + text[m.end():]
    yield text + '\n[trust]\nlevel = "automerge"\n'


def _maybe_propose_trust(repo: config.Repo) -> None:
    layer = config.load_layer(repo.layer_dir)
    if layer.trust_level != "pr" or streak(repo.name) < layer.automerge_after or not layer_is_committed(repo.path):
        return
    branch = "arete/trust-automerge"
    if gh.open_pr_url(repo.github, branch):
        return
    if gh.closed_pr_heads(repo.github, branch):
        closed_at = gh.pr_view(branch, repo.github).get("closedAt") or ""
        if streak(repo.name, since=closed_at) < layer.automerge_after:
            return
    base = repo.target_branch or layer.base_branch or gh.default_branch(repo.github)
    labels = ["arete-trust"] if repo.tracker == "github" else []
    wt = workspace.make_worktree(repo, base, branch, "trust")
    try:
        f = wt / ".agents" / "config.toml"
        if not f.exists():
            return
        text = f.read_text()
        new = with_automerge_trust(text)
        if new is None:
            raise RuntimeError(f".agents/config.toml on {base} sets trust in a form arete cannot edit, "
                               'so set trust.level = "automerge" there by hand')
        if new == text:
            return
        f.write_text(new)
        util.git_as_owner(["commit", "-q", "-am", "chore(agents): raise trust to automerge"], wt)
        from . import outbox

        head = git(["rev-parse", "HEAD"], wt).strip()
        lease = workspace.remote_head(repo.path, branch)
        outbox.publish_push(
            repo_name=repo.name,
            base=base,
            branch=branch,
            head=head,
            lease=lease,
            use_lease=True,
            mode="branch",
            drafted_by="outcomes",
        )
        n = streak(repo.name)
        outbox.publish_pr(
            action="create",
            repo=repo.github,
            name=repo.name,
            base=base,
            branch=branch,
            head=head,
            lease=lease,
            title="chore(agents): raise trust to automerge",
            body=(f"The last {n} arete PRs in this repo merged with none rejected or failed in between.\n\n"
                  "Merging this lets arete enable automerge on PRs that pass checks and review. "
                  "Close it to keep every PR waiting for you."),
            labels=labels,
            drafted_by="outcomes",
            retry_unknown=True,
        )
    finally:
        workspace.remove_worktree(repo, wt)
