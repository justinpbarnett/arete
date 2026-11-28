from __future__ import annotations

import json
import re
import secrets
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from . import config, gh, jira, principals, ticket_media, util
from .store import runs as run_store
from .store import specs as spec_store
from .store import tasks as tasks_store

LABEL = "agent"
SPEC_LABEL = "spec"
ZTE_LABEL = "agent:zte"
ZTE_QUEUE = f"its `{ZTE_LABEL}` label reserves it for zero-touch delivery"
BATCH_LABEL = "agent:batch"
BATCH_LINE = re.compile(r"Batch issues:[ \t]*(.*)")
BATCH_REFS = re.compile(r"#[1-9][0-9]*(?:[ \t]*,[ \t]*#[1-9][0-9]*)*")
APPROVAL_LABEL_STYLE = ("0052cc", "Approved for arete to build")
STATE_COLORS = {"running": "fbca04", "pr": "0e8a16", "failed": "d93f0b", "needs-info": "c5def5"}
FIX_LABELS = {"bug", "fix"}
FIX_TYPES = {"bug", "fire", "incident", "problem"}
JIRA_FIELDS = ["summary", "description", "status", "labels", "issuetype", "created", "updated", "creator", "reporter",
               "assignee", "parent", "attachment"]
JIRA_STATE_LABELS = {f"agent-{s}" for s in config.RUN_LABELS}
JIRA_LABEL_ARETE_LEAVES = "agent-running"
SEARCH_FIELDS = ["summary", "created", "labels"]
MAX_AGENT_ISSUES = 1000
MAX_COMMENTS = 10
MAX_IMAGES = ticket_media.MAX_MEDIA_ITEMS
MAX_IMAGE_BYTES = ticket_media.MAX_IMAGE_BYTES
MAX_VIDEO_BYTES = ticket_media.MAX_VIDEO_BYTES
ARETE_TAG = "[arete]"
TASK_ID = re.compile(r"T-[0-9]+")
OLD_TASK_ID = re.compile(r"t-[0-9a-f]{4,}")
DEPENDENCY_WAIT = "dependency_wait"


class TaskError(LookupError):
    pass


ERRORS = (gh.GhError, jira.JiraError, TaskError)


@dataclass
class Image:
    id: str
    name: str
    size: int
    mime_type: str = ""
    source: str = "body"
    url: str = ""
    kind: str = "image"


@dataclass
class SavedImages:
    paths: list[Path] = field(default_factory=list)
    left_out: list[str] = field(default_factory=list)
    outcomes: list[ticket_media.MediaOutcome] = field(default_factory=list)


@dataclass
class Moved:
    error: str = ""
    before: str = ""
    after: str = ""
    moved: bool = False


@dataclass
class Ticket:
    id: str
    ref: str
    title: str
    body: str = ""
    comments: str = ""
    open: bool = True
    kind: Literal["feat", "fix"] = "feat"
    url: str = ""
    created: str = ""
    updated: str = ""
    labels: list[str] = field(default_factory=list)
    blocker: str = ""
    blocker_kind: str = ""
    images: list[Image] = field(default_factory=list)
    github_repo: str = ""
    github_blockers: list[int | str] = field(default_factory=list)
    spec_identity: str = ""
    owner_comments: str | None = None
    saved_scope_matches: bool = False
    graph_body: str | None = None

    @property
    def is_spec(self) -> bool:
        return SPEC_LABEL in self.labels

    def __post_init__(self) -> None:
        self.title = self.title.strip()


def github_issue_identity(repo: str, tid: str | int) -> str:
    return f"github:{repo.casefold()}#{int(tid)}"


def jira_issue_identity(site: str, issue_id) -> str:
    raw = str(issue_id or "")
    if not isinstance(site, str) or not (raw.isascii() and raw.isdigit()):
        return ""
    url = urlsplit(site)
    if not url.scheme or not url.netloc:
        return ""
    return f"jira:{url.scheme.casefold()}://{url.netloc.casefold()}{url.path.rstrip('/')}:{int(raw)}"


def is_legacy_task_id(tid) -> bool:
    return bool(OLD_TASK_ID.fullmatch(str(tid or "").strip()))


def is_task_id(tid) -> bool:
    s = str(tid or "").strip()
    if TASK_ID.fullmatch(s):
        return True
    if OLD_TASK_ID.fullmatch(s):
        return not tasks_store.is_contracted()
    return False


def ref_for(issue) -> str:
    s = str(issue or "")
    return s if jira.KEY_RE.match(s) or is_task_id(s) or is_legacy_task_id(s) else f"#{s}"


def ticket_name(repo: str, ref: str) -> str:
    return f"{repo}{ref}" if ref.startswith("#") else f"{repo} {ref}"


def issue_name(repo_name: str, issue: int | str) -> str:
    return ticket_name(repo_name, ref_for(issue))


def run_ticket_name(run: dict) -> str:
    return issue_name(run["repo"] or "", run["issue"])


def with_ref(subject: str, ref: str) -> str:
    return subject if re.search(rf"(?<![\w-]){re.escape(ref)}(?!\w)", subject) else f"{subject} ({ref})"


def error_of(call: Callable[[], object]) -> str:
    try:
        call()
    except ERRORS as e:
        return str(e)
    return ""


def batch_ids(t: Ticket) -> list[str]:
    if BATCH_LABEL not in t.labels:
        return [t.id]
    if t.is_spec:
        raise TaskError("a spec cannot also be a batch")
    lines = [line for line in t.body.splitlines() if line.strip()]
    header = BATCH_LINE.fullmatch(lines[0]) if lines else None
    if (not header or not BATCH_REFS.fullmatch(header[1].strip())
            or any(BATCH_LINE.fullmatch(line.lstrip()) for line in lines[1:])):
        raise TaskError("a batch needs its only plain, unindented Batch issues: line first, before any nonblank content, "
                        "with comma-separated #numbers from this repo; repeated directives, even in examples, are refused")
    named = re.findall(r"#([0-9]+)", header[1])
    raw_id = str(t.id).strip()
    if not (raw_id.isascii() and raw_id.isdigit() and int(raw_id) > 0):
        raise TaskError("a batch is only supported for numeric GitHub issues")
    own = str(int(raw_id))
    if own not in named or len(named) > 20:
        raise TaskError("a batch must include its own issue and name at most 20 issues")
    return [own, *sorted(set(named) - {own}, key=int)]




def blocker_of(source, tid: str) -> tuple[str, str]:
    if "blocker" in getattr(source, "__dict__", {}):
        return source.blocker(tid), ""
    if hasattr(source, "blocker_info"):
        return source.blocker_info(tid)
    return source.blocker(tid), ""


def for_repo(cfg: config.Config, repo: config.Repo) -> Tracker:
    if repo.tracker == "local":
        return LocalTracker(repo)
    if repo.tracker == "jira":
        return JiraTracker(repo, cfg.jira, enrolled_repos=tuple(cfg.repos))
    return GitHubTracker(repo, enrolled_repos=tuple(cfg.repos))


def for_ticket(cfg: config.Config, repo: config.Repo, tid: str | int) -> Tracker:
    return LocalTracker(repo) if (is_task_id(tid) or is_legacy_task_id(tid)) else for_repo(cfg, repo)


class GitHubTracker:
    name = "github"
    pr_labels = ("arete",)
    states = config.STATES

    def __init__(self, repo: config.Repo, *, enrolled_repos: tuple[config.Repo, ...] = ()):
        self.repo = repo
        self.owner = repo.github.split("/")[0]
        self.enrolled_repos = tuple(enrolled_repos)
        self._tickets: dict[str, Ticket] = {}
        self._open: dict[int, bool | None] = {}
        self._open_agent_tickets: list[Ticket] = []
        self._dependency_tickets: list[Ticket] = []

    @property
    def queue_hint(self) -> str:
        return f"issues labeled `{LABEL}`"

    def label_name(self, state: str) -> str:
        return f"agent:{state}"

    def normalize(self, tid: str | int) -> str:
        s = str(tid).strip().lstrip("#")
        if not (s.isascii() and s.isdigit()) or int(s) <= 0:
            raise ValueError(f"'{tid}' is not an issue number")
        return str(int(s))

    def ref(self, tid: str) -> str:
        return f"#{tid}"

    @property
    def open_agent_tickets(self) -> tuple[Ticket, ...]:
        return tuple(self._open_agent_tickets)

    @property
    def dependency_tickets(self) -> tuple[Ticket, ...]:
        return tuple(self._dependency_tickets)

    def remember(self, tid: str, issue: dict) -> Ticket:
        tid = str(tid)
        raw_labels = issue.get("labels") if isinstance(issue, dict) else ()
        labels = [label["name"] for label in (raw_labels or ())
                  if isinstance(label, dict) and isinstance(label.get("name"), str)]
        ticket = Ticket(tid, self.ref(tid), issue.get("title") or "", body=issue.get("body") or "",
                        url=issue.get("url", ""), created=issue.get("createdAt", ""),
                        labels=labels, github_repo=self.repo.github)
        try:
            ticket.github_blockers = gh.open_issue_blockers(self.repo.github, int(tid), issue)
        except (gh.GhError, TypeError, ValueError) as error:
            ticket.blocker = f"it waits on GitHub blocking links that Arete could not read: {error}"
        self._tickets[tid] = ticket
        return ticket

    def todo(self, *, parked: Callable[[str], bool] | None = None) -> list[Ticket]:
        failed = self.label_name("failed")
        skip = {ZTE_LABEL, *(self.label_name(s) for s in config.RUN_LABELS if s != "failed")}
        out = []
        self._tickets, self._open = {}, {}
        self._open_agent_tickets, self._dependency_tickets = [], []
        for i in gh.issues(self.repo.github, LABEL, limit=MAX_AGENT_ISSUES):
            tid = str(i["number"])
            ticket = self.remember(tid, i)
            self._open[int(tid)] = True
            ticket.labels.sort()
            names = set(ticket.labels)
            self._open_agent_tickets.append(ticket)
            owned = self.by_owner(i)
            if owned and not names & {ZTE_LABEL, BATCH_LABEL}:
                self._dependency_tickets.append(ticket)
            primary = _sync_and_primary_task("github", f"{self.repo.github}#{tid}", i)
            if ZTE_LABEL in names or not self.by_publisher(i, ticket.is_spec):
                continue
            if primary is not None:
                is_failed = primary["state"] == "needs-you" and primary["fault"] == 1
                if primary["state"] != "ready" and not (is_failed and parked and parked(tid)):
                    continue
            elif names & skip or (failed in names and not (parked and parked(tid))):
                continue
            out.append(ticket)
        return sorted(out, key=lambda t: t.created)

    def queued_failure(self, labels: list[str]) -> bool:
        names = set(labels)
        return (LABEL in names and ZTE_LABEL not in names
                and names & {self.label_name(s) for s in config.RUN_LABELS} == {self.label_name("failed")})

    def failed_queue(self) -> list[str]:
        return [str(i["number"]) for i in gh.issues(self.repo.github, self.label_name("failed"), limit=MAX_AGENT_ISSUES)
                if self.by_owner(i) and self.queued_failure([label["name"] for label in i.get("labels", [])])
                and not any(label["name"] == SPEC_LABEL for label in i.get("labels", []))]

    def by_owner(self, item: dict) -> bool:
        login = (item.get("author") or {}).get("login") or ""
        return bool(login) and login.lower() == self.owner.lower()

    def commenter_allowlist(self) -> tuple[str, ...]:
        return self.repo.github_commenters()

    def by_commenter(self, item: dict) -> bool:
        login = (item.get("author") or item.get("user") or {}).get("login") or ""
        return bool(login) and login.casefold() in {u.casefold() for u in self.commenter_allowlist()}

    def by_publisher(self, item: dict, spec: bool) -> bool:
        if not spec:
            return self.by_owner(item)
        login = (item.get("author") or {}).get("login") or ""
        return bool(login) and login.casefold() == gh.me().casefold()

    def blocker(self, tid: str) -> str:
        return self.blocker_info(tid)[0]

    def blocker_info(self, tid: str) -> tuple[str, str]:
        ticket = self._tickets.get(tid) or self.remember(tid, gh.issue(self.repo.github, int(tid)) or {})
        if ZTE_LABEL in ticket.labels:
            return ZTE_QUEUE, ""
        if err := error_of(lambda: batch_ids(ticket)):
            return err, ""
        return self.ticket_wait_blocker_info(ticket)

    def ticket_wait_blocker(self, ticket: Ticket, *, include_environment: bool = True) -> str:
        return self.ticket_wait_blocker_info(ticket, include_environment=include_environment)[0]

    def ticket_wait_blocker_info(self, ticket: Ticket, *, include_environment: bool = True) -> tuple[str, str]:
        if ticket.blocker:
            return ticket.blocker, ticket.blocker_kind
        own = self.repo.github.casefold()
        waits = github_waits(ticket.body, own)
        if include_environment:
            waits.extend(run_store.environment_waits(self.repo.name, ticket.id))
        refs = [n if repo == own else f"{repo}#{n}" for repo, n in waits]
        native = set(ticket.github_blockers)
        if native:
            from . import cross_repo, spec_graph_delivery
            satisfied = spec_graph_delivery.satisfied_native(self, ticket.id, native)
            satisfied |= cross_repo.satisfied_cross_repo_native(self.enrolled_repos, self.repo, ticket.id, native)
            native -= satisfied
            refs = [ref for ref in refs if ref not in satisfied]
        return wait_blocker_info([*refs, *sorted(native, key=str)], lambda ref: ref in native or self.wait_is_open(ref))

    def wait_is_open(self, ref: int | str) -> bool | None:
        if isinstance(ref, int):
            return self.is_open(ref)
        repo, number = ref.rsplit("#", 1)
        return self.issue_open(repo, int(number))

    def is_open(self, number: int) -> bool | None:
        if number not in self._open:
            self._open[number] = self.issue_open(self.repo.github, number)
        return self._open[number]

    @staticmethod
    def issue_open(repo: str, number: int) -> bool | None:
        try:
            state = (gh.issue(repo, number) or {}).get("state")
        except gh.GhError:
            state = None
        return True if state == "OPEN" else False if state in ("CLOSED", "MERGED") else None

    def replied(self) -> list[Ticket]:
        out = []
        for i in gh.issues(self.repo.github, self.label_name("needs-info")):
            labels = {lb["name"] for lb in i.get("labels", [])}
            if LABEL not in labels or ZTE_LABEL in labels or not self.by_publisher(i, SPEC_LABEL in labels):
                continue
            full = gh.issue(self.repo.github, int(i["number"]))
            ticket = self.remember(str(i["number"]), full)
            if ZTE_LABEL in ticket.labels:
                continue
            mine = [(datetime.fromisoformat(c["createdAt"]), c.get("body") or "") for c in full.get("comments", [])
                    if self.by_publisher(c, ticket.is_spec) and c.get("createdAt")]
            if answered(mine):
                out.append(Ticket(str(i["number"]), f"#{i['number']}", i["title"], url=i.get("url", ""),
                                  created=i.get("createdAt", ""), labels=ticket.labels.copy()))
        return sorted(out, key=lambda t: t.created)

    def reply_since(self, tid: str, since: str) -> list[dict]:
        full = gh.issue(self.repo.github, int(tid))
        labels = {label["name"] for label in full.get("labels", [])}
        if ZTE_LABEL in labels:
            return []
        issue_url = str(full.get("url") or "")
        strict = SPEC_LABEL in labels
        entries: list[dict] = []
        for idx, c in enumerate(full.get("comments", [])):
            if not (self.by_publisher(c, strict) and c.get("createdAt")):
                continue
            body = c.get("body") or ""
            when = datetime.fromisoformat(c["createdAt"])
            cid = str(c.get("id") or c.get("databaseId") or f"{c['createdAt']}-{idx}")
            author = str((c.get("author") or {}).get("login") or self.owner)
            entries.append({
                "id": cid,
                "url": str(c.get("url") or issue_url),
                "time": util.iso(when),
                "_when": when,
                "body": body,
                "author": author,
            })
        return filter_reply_comments(entries, since, strict=strict)

    def save_images(self, t: Ticket, dest: Path, *, fetcher=None, keyframe_extractor=None) -> SavedImages:
        refs = _collect_url_media_refs(t, origin="github")
        if not refs:
            return SavedImages()
        token = "" if fetcher is not None else ticket_media.github_token()
        paths_out, left_out, outcomes = ticket_media.resolve_url_media(
            refs, dest, ticket_ref=t.ref or t.id, fetcher=fetcher,
            keyframe_extractor=keyframe_extractor, token=token,
        )
        return SavedImages(paths=paths_out, left_out=left_out, outcomes=outcomes)

    def get(self, tid: str, *, issue: dict | None = None, saved_comments: str | None = None) -> Ticket:
        i = gh.issue(self.repo.github, int(tid)) if issue is None else issue
        ticket = self.remember(tid, i)
        labels = ticket.labels
        spec = SPEC_LABEL in labels
        author = (i.get("author") or {}).get("login", "")
        comments = [(self.owner if not spec else ((c.get("author") or {}).get("login") or ""),
                     c.get("createdAt", ""), c.get("body") or "")
                    for c in (i.get("comments") or []) if isinstance(c, dict) and self.by_publisher(c, spec)]
        publisher = "the configured GitHub user" if spec else self.owner
        blocker = (ZTE_QUEUE if ZTE_LABEL in labels else "") or (
            "" if self.by_publisher(i, spec) else f"it was opened by {author or 'someone else'}, not {publisher}") or (
            "" if LABEL in labels else f"it has no `{LABEL}` label")
        blocker_kind = ""
        if not blocker:
            blocker, blocker_kind = self.ticket_wait_blocker_info(ticket)
        body = ticket.body or "(no description)"
        owner_comments = scope_comments(comments)
        images = _media_refs_to_images(ticket_media.extract_media_refs(body, owner_comments, origin="github"))
        ticket = replace(ticket, body=body, comments=comments_text(comments),
                         owner_comments=owner_comments, saved_scope_matches=same_comment_scope(comments, comments, saved_comments),
                         open=i.get("state") == "OPEN", kind="fix" if FIX_LABELS & set(labels) else "feat",
                         updated=i.get("updatedAt") or "", blocker=blocker, blocker_kind=blocker_kind, images=images,
                         spec_identity=github_issue_identity(self.repo.github, i["number"]))
        if ZTE_LABEL not in labels:
            batch_ids(ticket)
        return ticket

    def prepare(self) -> list[str]:
        err = gh.ensure_label(self.repo.github, "arete", "5319e7", "Arete pipeline state")
        return [err] if err else []

    def in_zte_queue(self, tid: str) -> bool:
        issue = gh.issue(self.repo.github, int(tid))
        return any(label["name"] == ZTE_LABEL for label in issue.get("labels", []))

    def require_ordinary(self, tid: str) -> None:
        if self.in_zte_queue(tid):
            raise TaskError(ZTE_QUEUE)

    def _check_cached_ordinary(self, tid: str) -> None:
        if (cached := self._tickets.get(str(tid))) is not None and ZTE_LABEL in cached.labels:
            raise TaskError(ZTE_QUEUE)

    def approve(self, tid: str, *, approved_by: str | None = None, c=None) -> None:
        from . import outbox

        self._check_cached_ordinary(tid)
        obj = f"github:{self.repo.github}#{int(tid)}"
        outbox.draft(
            c,
            target="github",
            kind="label",
            object=obj,
            body=json.dumps({"add": [LABEL], "remove": [], "family": ""}),
            drafted_by=approved_by or "arete",
            approved_by=approved_by,
            slot=f"approve:{self.repo.github}#{int(tid)}:{secrets.token_hex(6)}",
            summary=f"add {LABEL} on {self.repo.github}#{int(tid)}",
        )

    def label(self, tid: str, add=(), remove=(), *, run_id: str = "", family: str = "state",
              slot_name: str = "", approved_by: str | None = None, c=None) -> str:
        from . import outbox
        from .store import db as foundation
        from .store import outbox as outbox_store

        if (cached := self._tickets.get(str(tid))) is not None and ZTE_LABEL in cached.labels:
            return ZTE_QUEUE
        obj = f"github:{self.repo.github}#{int(tid)}"
        payload = json.dumps({
            "add": [self.label_name(s) for s in add],
            "remove": [self.label_name(s) for s in remove],
            "family": family,
        })

        def _draft(conn) -> None:
            if run_id:
                name = slot_name or f"state:{outbox_store.run_kind_count(conn, run_id, 'label') + 1}"
                slot = outbox.agent_slot(run_id, "", "label", obj, name)
                drafted_by = f"run:{run_id}"
            else:
                slot = slot_name or f"label:{self.repo.github}#{int(tid)}:{secrets.token_hex(6)}"
                drafted_by = approved_by or "arete"
            outbox.draft(
                conn,
                target="github",
                kind="label",
                object=obj,
                body=payload,
                drafted_by=drafted_by,
                approved_by=approved_by,
                slot=slot,
                run_id=run_id or None,
                task_id=f"{self.repo.name}#{int(tid)}",
                summary=f"label {self.repo.github}#{int(tid)}",
            )

        if c is not None:
            _draft(c)
        else:
            with foundation.tx() as conn:
                _draft(conn)
        return ""

    def comment(self, tid: str, body: str, *, run_id: str = "", slot_name: str = "",
                approved_by: str | None = None, c=None) -> str:
        from . import outbox
        from .store import db as foundation
        from .store import outbox as outbox_store

        if (cached := self._tickets.get(str(tid))) is not None and ZTE_LABEL in cached.labels:
            return ZTE_QUEUE
        obj = f"github:{self.repo.github}#{int(tid)}"

        def _draft(conn) -> None:
            if run_id:
                name = slot_name or f"say:{outbox_store.run_kind_count(conn, run_id, 'comment') + 1}"
                slot = outbox.agent_slot(run_id, "", "comment", obj, name)
                drafted_by = f"run:{run_id}"
            else:
                slot = slot_name or f"comment:{self.repo.github}#{int(tid)}:{secrets.token_hex(6)}"
                drafted_by = approved_by or "arete"
            outbox.draft(
                conn,
                target="github",
                kind="comment",
                object=obj,
                body=body,
                drafted_by=drafted_by,
                approved_by=approved_by,
                slot=slot,
                run_id=run_id or None,
                task_id=f"{self.repo.name}#{int(tid)}",
                summary=f"comment on {self.repo.github}#{int(tid)}",
            )

        if c is not None:
            _draft(c)
        else:
            with foundation.tx() as conn:
                _draft(conn)
        return ""

    def move(self, tid: str, state: str) -> str:
        return ""

    def pr_title(self, subject: str, t: Ticket) -> str:
        return subject

    def pr_link(self, t: Ticket, whole: bool) -> str:
        if ZTE_LABEL in t.labels:
            raise TaskError(ZTE_QUEUE)
        ids = batch_ids(t)
        if t.is_spec or not whole:
            return f"Part of #{t.id}"
        for tid in ids[1:]:
            labels = {label["name"] for label in gh.issue(self.repo.github, int(tid)).get("labels", [])}
            if ZTE_LABEL in labels:
                raise TaskError(ZTE_QUEUE)
            if SPEC_LABEL in labels or spec_store.find(self.repo.name, tid, identity=github_issue_identity(self.repo.github, tid)):
                raise TaskError(f"#{tid} is a spec and cannot be closed by a batch")
        from . import release_proof

        return "\n".join(f"Refs #{tid}" if release_proof.required(self.repo.name, tid) else f"Closes #{tid}"
                         for tid in ids)


class JiraTracker:
    name = "jira"
    pr_labels: tuple[str, ...] = ()
    states = config.RUN_LABELS

    def __init__(self, repo: config.Repo, jcfg: config.JiraConfig, *, enrolled_repos: tuple[config.Repo, ...] = ()):
        self.repo = repo
        self.cfg = jcfg
        self.enrolled_repos = tuple(enrolled_repos)
        self.project = jira_project(repo, jcfg)
        self.route = route_label(repo)
        self._client: jira.Client | None = None

    @property
    def client(self) -> jira.Client:
        if self._client is None:
            self._client = jira.Client.from_env(self.cfg)
        if self.repo.jira_site and self._client.base != self.repo.jira_site:
            raise jira.JiraError(f"{self.repo.name}: connected Jira site differs from the enrolled site")
        return self._client

    @property
    def queue_hint(self) -> str:
        return f"tickets labeled `{LABEL}` and `{self.route}`, assigned to you"

    def label_name(self, state: str) -> str:
        return f"agent-{state}"

    def normalize(self, tid: str | int) -> str:
        key = str(tid).strip().upper()
        if not jira.KEY_RE.match(key):
            raise ValueError(f"'{tid}' is not a Jira key like {self.project or 'ABC'}-1234")
        return key

    def ref(self, tid: str) -> str:
        return tid

    def todo(self, *, parked: Callable[[str], bool] | None = None) -> list[Ticket]:
        if not self.project:
            raise jira.JiraError(f"{self.repo.name}: no Jira project; set [jira] project or jira_project on the repo")
        route = f"labels = {json.dumps(self.route)}"
        fields = [*SEARCH_FIELDS, "description", "status", "updated", "assignee", "parent"]
        failed = self.label_name("failed")
        skip = {self.label_name(s) for s in config.RUN_LABELS if s != "failed"}
        issues = self.client.search(candidates_jql(self.project, route, skip_states=False), fields, limit=20)
        seen = {str(i["key"]) for i in issues if isinstance(i, dict) and i.get("key")}
        if parked:
            jql = candidates_jql(self.project, f"{route} AND labels = {json.dumps(failed)}", include_state=failed)
            for i in self.client.search(jql, fields, limit=20, include=lambda item: parked(item["key"])):
                key = str(i["key"])
                if key not in seen:
                    seen.add(key)
                    issues.append(i)
        out: list[Ticket] = []
        for i in issues:
            key = str(i["key"])
            labels = set((i.get("fields") or {}).get("labels") or ())
            primary = _sync_and_primary_task("jira", key, i)
            if primary is not None:
                is_failed = primary["state"] == "needs-you" and primary["fault"] == 1
                if primary["state"] != "ready" and not (is_failed and parked and parked(key)):
                    continue
            elif labels & skip or (failed in labels and not (parked and parked(key))):
                continue
            out.append(search_ticket(self.client, i))
        return out

    def blocker(self, tid: str) -> str:
        return self.blocker_info(tid)[0]

    def blocker_info(self, tid: str) -> tuple[str, str]:
        issue = self.client.issue(tid, JIRA_FIELDS)
        if approved := check_approval(self.client.me().get("accountId", ""), issue, self.client.changelog(tid), self.route)[0]:
            return approved, ""
        waited, kind = wait_blocker_info(waits_on_jira((issue.get("fields") or {}).get("description") or ""), self.is_open)
        if waited:
            return waited, kind
        return environment_blocker_info(self.repo.name, tid)

    def is_open(self, key: str) -> bool | None:
        try:
            status = (self.client.issue(key, ["status"]).get("fields") or {}).get("status") or {}
        except jira.JiraError:
            return None
        category = (status.get("statusCategory") or {}).get("key")
        return category != "done" if category else None

    def replied(self) -> list[Ticket]:
        jql = candidates_jql(self.project, f"labels = {json.dumps(self.route)} AND labels = {json.dumps(self.label_name('needs-info'))}",
                             skip_states=False)
        me = self.client.me().get("accountId", "")
        out = []
        for i in self.client.search(jql, SEARCH_FIELDS, limit=20):
            mine = [(jira.parse_time(c["created"]), c.get("body") or "") for c in self.client.comments(i["key"])
                    if _authored_by(c, me) and c.get("created")]
            if answered(mine):
                out.append(search_ticket(self.client, i))
        return out

    def reply_since(self, tid: str, since: str, *, strict: bool = False) -> list[dict]:
        me = self.client.me().get("accountId", "")
        browse = self.client.browse_url(tid)
        entries: list[dict] = []
        for idx, c in enumerate(self.client.comments(tid)):
            if not (_authored_by(c, me) and c.get("created")):
                continue
            when = jira.parse_time(c["created"])
            cid = str(c.get("id") or f"{c['created']}-{idx}")
            author = str((c.get("author") or {}).get("displayName") or me)
            entries.append({
                "id": cid,
                "url": str(c.get("self") or browse),
                "time": util.iso(when),
                "_when": when,
                "body": c.get("body") or "",
                "author": author,
            })
        return filter_reply_comments(entries, since, strict=strict)

    def get(self, tid: str, *, include_environment: bool = True, saved_comments: str | None = None) -> Ticket:
        issue = self.client.issue(tid, JIRA_FIELDS)
        me = self.client.me().get("accountId", "")
        history = self.client.changelog(tid)
        blocker, approved_at = check_approval(me, issue, history, self.route)
        f = issue.get("fields") or {}
        labels = list(f.get("labels") or [])
        spec_identity = jira_issue_identity(getattr(self.client, "base", ""), issue.get("id"))
        if SPEC_LABEL in labels:
            creator = (f.get("creator") or {}).get("accountId")
            key = issue.get("key", "")
            if not me or creator != me:
                blocker = blocker or "the Jira spec was not created by the configured Jira user"
            elif (not spec_identity or key != tid or not jira.KEY_RE.fullmatch(key)
                  or key.rsplit("-", 1)[0] != self.project.upper()):
                blocker = blocker or "the Jira spec has no stable identity in the configured project"
            additions = [h for h in history for item in _label_items(h)
                         if SPEC_LABEL in _tokens(item.get("toString")) - _tokens(item.get("fromString"))]
            if additions and not _authored_by(max(additions, key=lambda h: jira.parse_time(h["created"])), me):
                blocker = blocker or "the `spec` label was not added by the configured Jira user"
            if (f.get("issuetype") or {}).get("subtask"):
                blocker = blocker or "a Jira subtask cannot be a bootstrap spec"
        body = f.get("description") or "(no description)"
        blocker_kind = ""
        if not blocker:
            blocker, blocker_kind = wait_blocker_info(waits_on_jira(body), self.is_open)
        if include_environment and not blocker:
            blocker, blocker_kind = environment_blocker_info(self.repo.name, tid)
        parent = f.get("parent") or {}
        if parent.get("key"):
            body = f"Part of {parent['key']}: {(parent.get('fields') or {}).get('summary', '')}\n\n{body}"
        itype = (f.get("issuetype") or {}).get("name", "").lower()
        status = f.get("status") or {}
        approved_comments = trusted(me, approved_at, self.client.comments(tid))
        comments = [((c.get("author") or {}).get("displayName", "someone"), c.get("created", ""), c.get("body") or "")
                    for c in approved_comments]
        directed = [text for c, text in zip(approved_comments, comments, strict=True)
                    if not c.get("updateAuthor") or (c["updateAuthor"].get("accountId") == me)
                    or approved_at and jira.parse_time(c.get("updated") or c["created"]) <= approved_at]
        owner_comments = scope_comments(directed)
        attachments = [x for x in (f.get("attachment") or []) if isinstance(x, dict)]
        images = _jira_media_images(trusted(me, approved_at, attachments), body, owner_comments)
        images.extend(_media_refs_to_images(ticket_media.extract_media_refs(body, owner_comments, origin="jira")))
        return Ticket(tid, tid, f.get("summary", ""), body=body, comments=comments_text(comments), owner_comments=owner_comments,
                      saved_scope_matches=same_comment_scope(comments, directed, saved_comments), open=((status.get("statusCategory") or {}).get("key") != "done"),
                      kind="fix" if itype in FIX_TYPES or FIX_LABELS & set(labels) else "feat",
                      url=self.client.browse_url(tid), created=f.get("created", ""), updated=f.get("updated") or "",
                      labels=labels, blocker=blocker, blocker_kind=blocker_kind, images=images, spec_identity=spec_identity)

    def save_images(self, t: Ticket, dest: Path, *, fetcher=None, keyframe_extractor=None) -> SavedImages:
        out = SavedImages()
        ticket_ref = t.ref or t.id
        accepted = 0
        for img in [item for item in t.images if not item.url]:
            kind = ticket_media.kind_from_hint(name=img.name, mime_type=img.mime_type)
            if kind == "unknown" and img.kind in ("image", "video"):
                kind = img.kind
            ref = ticket_media.MediaRef(
                source=img.source or "body",
                origin="jira",
                kind=kind,
                attachment_id=img.id,
                name=img.name,
                mime_type=img.mime_type,
                size=img.size,
            )
            cap = MAX_VIDEO_BYTES if kind == "video" else MAX_IMAGE_BYTES
            if accepted >= MAX_IMAGES or (img.size and img.size > cap):
                out.left_out.append(img.name)
                reason = (f"over the {MAX_IMAGES} media item cap" if accepted >= MAX_IMAGES
                          else f"exceeds the {cap // (1024 * 1024)} MB cap")
                out.outcomes.append(ticket_media.MediaOutcome(
                    status="unsupported", ref=ref, ticket_ref=ticket_ref,
                    media_kind="" if kind == "unknown" else kind, mime_type=img.mime_type, detail=reason,
                ))
                continue
            try:
                data = self.client.attachment(img.id)
            except jira.JiraError as e:
                out.outcomes.append(ticket_media.MediaOutcome(
                    status="inaccessible", ref=ref, ticket_ref=ticket_ref,
                    mime_type=img.mime_type, detail=ticket_media.sanitize_text(str(e)),
                ))
                continue
            outcome = ticket_media.materialize_media_bytes(
                ref, data, dest, ticket_ref=ticket_ref, prefix=img.id,
                content_type=img.mime_type, keyframe_extractor=keyframe_extractor,
            )
            out.outcomes.append(outcome)
            if outcome.ok:
                accepted += 1
                out.paths.extend(outcome.inspectable_paths)
            elif outcome.status == "unsupported":
                out.left_out.append(img.name)
        url_refs = _collect_url_media_refs(t, origin="jira")
        if url_refs:
            paths_out, left_out, outcomes = ticket_media.resolve_url_media(
                url_refs, dest, ticket_ref=ticket_ref, fetcher=fetcher,
                keyframe_extractor=keyframe_extractor, start_count=accepted,
            )
            out.paths.extend(paths_out)
            out.left_out.extend(left_out)
            out.outcomes.extend(outcomes)
        return out

    def prepare(self) -> list[str]:
        return []

    def label(self, tid: str, add=(), remove=(), *, run_id: str = "", family: str = "state",
              slot_name: str = "", approved_by: str | None = None, c=None) -> str:
        from . import outbox
        from .store import db as foundation
        from .store import outbox as outbox_store

        obj = f"jira:{tid}"
        payload = json.dumps({
            "add": [self.label_name(s) for s in add],
            "remove": [self.label_name(s) for s in remove],
            "family": family,
        })

        def _draft(conn) -> None:
            if run_id:
                name = slot_name or f"state:{outbox_store.run_kind_count(conn, run_id, 'label') + 1}"
                slot = outbox.agent_slot(run_id, "", "label", obj, name)
                drafted_by = f"run:{run_id}"
            else:
                slot = slot_name or f"label:jira:{tid}:{secrets.token_hex(6)}"
                drafted_by = approved_by or "arete"
            outbox.draft(
                conn,
                target="jira",
                kind="label",
                object=obj,
                body=payload,
                drafted_by=drafted_by,
                approved_by=approved_by,
                slot=slot,
                run_id=run_id or None,
                task_id=f"{self.repo.name} {tid}",
                summary=f"label {tid}",
            )

        if c is not None:
            _draft(c)
        else:
            with foundation.tx() as conn:
                _draft(conn)
        return ""

    def comment(self, tid: str, body: str, *, run_id: str = "", slot_name: str = "",
                slot: str = "", approved_by: str | None = None, c=None) -> str:
        from . import outbox
        from .store import db as foundation
        from .store import outbox as outbox_store

        obj = f"jira:{tid}"

        def _draft(conn) -> None:
            if slot:
                resolved_slot = slot
                drafted_by = f"run:{run_id}" if run_id else (approved_by or "arete")
            elif run_id:
                name = slot_name or f"say:{outbox_store.run_kind_count(conn, run_id, 'comment') + 1}"
                resolved_slot = outbox.agent_slot(run_id, "", "comment", obj, name)
                drafted_by = f"run:{run_id}"
            else:
                resolved_slot = slot_name or f"comment:jira:{tid}:{secrets.token_hex(6)}"
                drafted_by = approved_by or "arete"
            outbox.draft(
                conn,
                target="jira",
                kind="comment",
                object=obj,
                body=body,
                drafted_by=drafted_by,
                approved_by=approved_by,
                slot=resolved_slot,
                run_id=run_id or None,
                task_id=f"{self.repo.name} {tid}",
                summary=f"comment on {tid}",
                on_conflict_ignore=bool(slot),
            )

        if c is not None:
            _draft(c)
        else:
            with foundation.tx() as conn:
                _draft(conn)
        return ""

    def move(self, tid: str, state: str, *, keep_open: bool = False, run_id: str = "", slot: str = "") -> str:
        try:
            target = self.cfg.transitions.get(state, "")
            if not target:
                return ""
            if keep_open:
                return self.shift(tid, target, keep_done=True, keep_open=True, run_id=run_id, slot=slot).error
            return self.move_to(tid, target, run_id=run_id, slot=slot)
        except jira.JiraError as e:
            return str(e)

    def move_to(self, tid: str, target: str, *, run_id: str = "", slot: str = "") -> str:
        return self.shift(tid, target, run_id=run_id, slot=slot).error

    def shift(self, tid: str, target: str, stamps: bool = False, keep_done: bool = False, *,
              keep_open: bool = False, run_id: str = "", slot: str = "", slot_name: str = "", c=None) -> Moved:
        if not target:
            return Moved()
        from . import outbox
        from .store import db as foundation
        from .store import outbox as outbox_store

        f = self.client.issue(tid, ["status", "updated"]).get("fields") or {}
        status = (f.get("status") or {}).get("name", "")
        done = ((f.get("status") or {}).get("statusCategory") or {}).get("key") == "done"
        before = f.get("updated") or ""
        if status.lower() == target.lower() or keep_done and done:
            return Moved(before=before)

        obj = f"jira:{tid}"
        payload = json.dumps({"target": target, "keep_open": keep_open, "keep_done": keep_done})

        def _draft(conn) -> None:
            if slot:
                resolved_slot = slot
                drafted_by = f"run:{run_id}" if run_id else "arete"
            elif run_id:
                name = slot_name or f"move:{outbox_store.run_kind_count(conn, run_id, 'transition') + 1}"
                resolved_slot = outbox.agent_slot(run_id, "", "transition", obj, name)
                drafted_by = f"run:{run_id}"
            else:
                resolved_slot = slot_name or f"transition:jira:{tid}:{target}:{secrets.token_hex(6)}"
                drafted_by = "arete"
            outbox.draft(
                conn,
                target="jira",
                kind="transition",
                object=obj,
                body=payload,
                drafted_by=drafted_by,
                slot=resolved_slot,
                run_id=run_id or None,
                task_id=f"{self.repo.name} {tid}",
                summary=f"move {tid} to {target}",
                on_conflict_ignore=bool(slot),
            )

        if c is not None:
            _draft(c)
        else:
            with foundation.tx() as conn:
                _draft(conn)
        after = before if stamps else ""
        return Moved(before=before, after=after, moved=True)

    def pr_title(self, subject: str, t: Ticket) -> str:
        return with_ref(subject, t.ref)

    def pr_link(self, t: Ticket, whole: bool) -> str:
        return f"Jira: [{t.ref}]({t.url})"


class LocalTracker:
    name = "local"
    pr_labels: tuple[str, ...] = ()
    states = config.RUN_LABELS

    def __init__(self, repo: config.Repo):
        self.repo = repo

    @property
    def queue_hint(self) -> str:
        return "local tasks, with `arete task add`"

    def label_name(self, state: str) -> str:
        return state

    def normalize(self, tid: str | int) -> str:
        s = str(tid).strip()
        if TASK_ID.fullmatch(s):
            return s
        if OLD_TASK_ID.fullmatch(s):
            if tasks_store.is_contracted():
                raise ValueError(tasks_store.LEGACY_TASK_REFUSAL)
            num = tasks_store.parse_task_num(s)
            return tasks_store.format_task_id(num) if num is not None else s
        raise ValueError(f"'{tid}' is not a task id like T-1")

    def ref(self, tid: str) -> str:
        return tid

    def todo(self, *, parked: Callable[[str], bool] | None = None) -> list[Ticket]:
        rows = tasks_store.local_todo_tasks(self.repo.name, include_failed=bool(parked))
        out = []
        for row in rows:
            is_failed = row["state"] == "needs-you" and int(row.get("fault") or 0) == 1
            if is_failed and not (parked and parked(row["id"])):
                continue
            out.append(task_ticket(row))
        return out

    def by_owner(self, item: dict) -> bool:
        return True

    def _waits_for_row(self, row: dict) -> list[str]:
        num = row.get("num")
        if num is not None:
            from .store import db as foundation

            with foundation.reader() as c:
                if tasks_store.has_identity_expand(c):
                    links = tasks_store.TaskStore.task_links(c, int(num), kind="waits_on")
                    return [
                        link["other_task"] if link["other_task"] is not None else str(link["other_key"])
                        for link in links
                    ]
        return waits_on_tasks(row["body"])

    def blocker(self, tid: str) -> str:
        return self.blocker_info(tid)[0]

    def blocker_info(self, tid: str) -> tuple[str, str]:
        if (row := tasks_store.task_get(tid)) is None:
            return f"there is no task {tid}", ""
        waited, kind = task_wait_blocker_info(self._waits_for_row(row), task_state)
        if waited:
            return waited, kind
        return environment_blocker_info(self.repo.name, tid)

    def replied(self) -> list[Ticket]:
        return [task_ticket(row) for row in tasks_store.tasks_replied(self.repo.name)]

    def reply_since(self, tid: str, since: str) -> list[dict]:
        entries: list[dict] = []
        for idx, c in enumerate(tasks_store.task_comments(tid)):
            if not (principals.is_person(c["author"]) and c["ts"]):
                continue
            when = util.parse_iso(c["ts"])
            cid = str(c.get("id") or f"{c['ts']}-{idx}")
            entries.append({
                "id": cid,
                "url": "",
                "time": util.iso(when),
                "_when": when,
                "body": c["body"] or "",
                "author": str(c.get("author") or ""),
            })
        return filter_reply_comments(entries, since)

    def save_images(self, t: Ticket, dest: Path, *, fetcher=None, keyframe_extractor=None) -> SavedImages:
        refs = _collect_url_media_refs(t, origin="local")
        if not refs:
            return SavedImages()
        paths_out, left_out, outcomes = ticket_media.resolve_url_media(
            refs, dest, ticket_ref=t.ref or t.id, fetcher=fetcher, keyframe_extractor=keyframe_extractor,
        )
        return SavedImages(paths=paths_out, left_out=left_out, outcomes=outcomes)

    def get(self, tid: str, *, include_environment: bool = True) -> Ticket:
        if (row := tasks_store.task_get(tid)) is None:
            raise TaskError(f"no task {tid}")
        history = tasks_store.task_comments(tid)
        comments = [("Owner" if principals.is_person(c["author"]) else "Arete", c["ts"] or "", c["body"] or "")
                    for c in history]
        directed = [text for c, text in zip(history, comments, strict=True) if principals.is_person(c["author"])]
        blocker_kind = ""
        if row["repo"] != self.repo.name:
            blocker = f"it is a task of {row['repo']}, not {self.repo.name}"
        else:
            blocker, blocker_kind = task_wait_blocker_info(self._waits_for_row(row), task_state)
        if include_environment and not blocker:
            blocker, blocker_kind = environment_blocker_info(self.repo.name, tid)
        return replace(task_ticket(row, comments_text(comments), blocker), blocker_kind=blocker_kind,
                       owner_comments=scope_comments(directed))

    def prepare(self) -> list[str]:
        return []

    def approve(self, tid: str) -> None:
        if not tasks_store.task_set_state(tid, "ready", 0):
            raise TaskError(f"no task {tid}")

    def label(self, tid: str, add=(), remove=(), *, run_id: str = "") -> str:
        from . import worker_lease

        if tasks_store.task_get(tid) is None:
            return f"no task {tid}"
        adopted = worker_lease.current()
        if add:
            if add[0] not in config.ALL_TASK_STATES:
                return f"'{add[0]}' is not a task state; use {', '.join(config.TASK_STATES)}"
            state, fault = config.canonical_task_state(add[0])
            if adopted is not None:
                adopted.note(task_state={"task_id": tid, "state": state, "fault": fault})
            else:
                tasks_store.task_set_state(tid, state, fault)
        elif remove:
            if adopted is not None:
                adopted.note(task_state={"task_id": tid, "state": "ready", "fault": 0, "from_states": list(remove)})
            else:
                tasks_store.task_set_state(tid, "ready", 0, from_states=tuple(remove))
        return ""

    def comment(self, tid: str, body: str, *, run_id: str = "") -> str:
        from . import worker_lease

        if (adopted := worker_lease.current()) is not None:
            adopted.note(task_comment={"task_id": tid, "author": "arete", "body": body})
            return ""
        return "" if tasks_store.task_comment(tid, "arete", body) else f"no task {tid}"

    def move(self, tid: str, state: str) -> str:
        return ""

    def pr_title(self, subject: str, t: Ticket) -> str:
        return with_ref(subject, t.ref)

    def pr_link(self, t: Ticket, whole: bool) -> str:
        return ""


Tracker = GitHubTracker | JiraTracker | LocalTracker


def spec_blocker(cfg: config.Config, tk: Tracker, ticket: Ticket, *, require_open: bool = True) -> str:
    if not ticket.is_spec or not isinstance(tk, (GitHubTracker, JiraTracker)):
        return "the ticket no longer carries spec publication authority"
    if {"no-agent", "agent:hold"} & set(ticket.labels):
        return "the owner has placed this spec on hold"
    if require_open and not ticket.open:
        return "the spec is not open"
    if ticket.blocker or not ticket.spec_identity:
        return ticket.blocker or "the spec has no stable tracker identity"
    if not tk.repo.pipeline or not tk.repo.parts:
        return "the spec needs a configured pipeline checkout and PR target"
    from . import cross_repo

    authorized, auth_error = cross_repo.authorized_repos(cfg, tk.repo, ticket)
    if auth_error:
        return auth_error
    if isinstance(tk, JiraTracker):
        routed = [r.name for r in cfg.repos if r.tracker == "jira" and r.pipeline
                  and (r.jira_project or cfg.jira.project).upper() == tk.project.upper()
                  and route_label(r) in ticket.labels]
        if len(authorized) == 1:
            if routed != [tk.repo.name]:
                return "the Jira spec must route to exactly one configured pipeline checkout"
        else:
            primary = authorized[0].name
            allowed_names = {r.name for r in authorized}
            if tk.repo.name != primary:
                return f"this multi-repo spec is orchestrated by {primary}"
            if not routed or tk.repo.name not in routed or set(routed) - allowed_names:
                return "the multi-repo Jira spec route labels do not match its authorized repositories"
    if require_open and (peer_wait := cross_repo.peer_blocker(cfg, tk.repo, ticket)):
        return peer_wait
    return ""


def _primary_task_for_ref(system: str, key: str, fallback_key: str = "") -> dict | None:
    from . import paths
    from .store import db as foundation

    if not paths.DB_FILE.is_file():
        return None
    try:
        with foundation.reader() as c:
            if not tasks_store.has_identity_expand(c):
                return None
            keys = [key] + ([fallback_key] if fallback_key and fallback_key != key else [])
            for k in keys:
                if tasks_store.is_contracted(c):
                    row = c.execute(
                        "SELECT t.id, t.state, t.fault FROM refs r "
                        "JOIN task_refs tr ON tr.ref_id = r.id AND tr.role = 'primary' "
                        "JOIN tasks t ON t.id = tr.task_id "
                        "WHERE r.system = ? AND r.key = ? LIMIT 1",
                        (system, k),
                    ).fetchone()
                else:
                    row = c.execute(
                        "SELECT t.num AS id, t.state, t.fault FROM refs r "
                        "JOIN task_refs tr ON tr.ref_id = r.id AND tr.role = 'primary' "
                        "JOIN tasks t ON t.num = tr.task_id "
                        "WHERE r.system = ? AND r.key = ? LIMIT 1",
                        (system, k),
                    ).fetchone()
                if row is not None:
                    state, fault = config.canonical_task_state(str(row["state"] or "ready"), int(row["fault"] or 0))
                    return {"id": int(row["id"]), "state": state, "fault": fault}
    except Exception:
        return None
    return None


def _sync_and_primary_task(system: str, key: str, payload: dict) -> dict | None:
    from . import paths
    from . import sync as sync_mod
    from .store import db as foundation

    if not paths.DB_FILE.is_file():
        return None
    try:
        ref_id: int | None = None
        with foundation.tx() as c:
            if not tasks_store.has_identity_expand(c):
                return None
            existing = c.execute(
                "SELECT id, kind FROM refs WHERE system = ? AND key = ?", (system, key)
            ).fetchone()
            if existing is not None:
                if existing["kind"] == "pr":
                    return None
                ref_id = int(existing["id"])
            else:
                kind = "issue" if system == "github" else "ticket"
                ref_dict, _ = tasks_store.TaskStore.ensure_ref(c, system, key, kind=kind, emit_event=False)
                ref_id = int(ref_dict["num"])
        if ref_id is not None:
            sync_mod.fetch(ref_id, payload=payload)
        return _primary_task_for_ref(system, key)
    except Exception:
        return None


def item_state(tk: Tracker, t: Ticket) -> str:
    if isinstance(tk, GitHubTracker):
        primary = _primary_task_for_ref("github", f"{tk.repo.github}#{t.id}", f"{tk.repo.name}#{t.id}")
        if primary is not None:
            return primary["state"]
    elif isinstance(tk, JiraTracker):
        primary = _primary_task_for_ref("jira", str(t.id))
        if primary is not None:
            return primary["state"]
    return next((s for s in config.RUN_LABELS if tk.label_name(s) in t.labels), "open" if t.open else "closed")


def task_state(tid: str) -> str | None:
    return (tasks_store.task_get(tid) or {}).get("state")


def task_ticket(row: dict, comments: str = "", blocker: str = "") -> Ticket:
    return Ticket(row["id"], row["id"], row["title"] or "", body=row["body"] or "(no description)",
                  comments=comments, open=row["state"] not in config.TASK_FINISHED,
                  kind=row["kind"] if row["kind"] in config.KINDS else "feat", created=row["created"] or "",
                  updated=row["updated"] or "", blocker=blocker)


def jira_project(repo: config.Repo, jcfg: config.JiraConfig) -> str:
    return repo.jira_project or jcfg.project


def route_label(repo: config.Repo) -> str:
    if repo.jira_label:
        return repo.jira_label
    return "repo-" + (repo.github.split("/")[-1] if repo.github else repo.name)


def candidates_jql(project: str, extra: str = "", skip_states: bool = True, *, include_state: str = "") -> str:
    skip = ", ".join(json.dumps(s) for s in sorted(JIRA_STATE_LABELS - {include_state}))
    parts = [f"project = {json.dumps(project)}", f"labels = {json.dumps(LABEL)}", "assignee = currentUser()", "statusCategory != Done"]
    if skip_states:
        parts.append(f"labels not in ({skip})")
    if extra:
        parts.append(extra)
    return " AND ".join(parts) + " ORDER BY created ASC"


def _tokens(s: str | None) -> set[str]:
    return set((s or "").split())


def _label_items(h: dict) -> list[dict]:
    return [it for it in h.get("items", []) if it.get("field") == "labels"]


def is_arete_edit(h: dict) -> bool:
    items = _label_items(h)
    if not items or len(items) != len(h.get("items", [])):
        return False
    added: set[str] = set()
    removed: set[str] = set()
    for it in items:
        before, after = _tokens(it.get("fromString")), _tokens(it.get("toString"))
        added |= after - before
        removed |= before - after
    if not added:
        return removed == {JIRA_LABEL_ARETE_LEAVES}
    return (added | removed) <= JIRA_STATE_LABELS


def _authored_by(item: dict, account_id: str) -> bool:
    return (item.get("author") or {}).get("accountId") == account_id


def check_approval(me: str, issue: dict, history: list[dict], route: str) -> tuple[str, datetime | None]:
    f = issue.get("fields") or {}
    for needed in (LABEL, route):
        if needed not in (f.get("labels") or []):
            return f"it has no `{needed}` label", None
    assignee = f.get("assignee") or {}
    if assignee.get("accountId") != me:
        return (f"it is assigned to {assignee['displayName']}, not you" if assignee.get("displayName")
                else "it is not assigned to you"), None
    created = jira.parse_time(f["created"]) if f.get("created") else None
    creator = f.get("creator") or f.get("reporter") or {}
    history = sorted(history, key=lambda h: jira.parse_time(h["created"]))

    label_adds = [h for h in history for it in _label_items(h)
                  if LABEL in _tokens(it.get("toString")) and LABEL not in _tokens(it.get("fromString"))]
    adder = (label_adds[-1].get("author") or {}) if label_adds else creator
    if adder.get("accountId") != me:
        return f"`{LABEL}` was added by {adder.get('displayName') or 'someone else'}, not you", None

    my_approvals = [jira.parse_time(h["created"]) for h in history
                    if _authored_by(h, me) and _label_items(h) and not is_arete_edit(h)]
    if creator.get("accountId") == me and created:
        my_approvals.append(created)
    approved_at = max(my_approvals) if my_approvals else created
    for h in history:
        changed = [it for it in h.get("items", []) if it.get("field") in ("summary", "description")]
        if approved_at and jira.parse_time(h["created"]) > approved_at and not _authored_by(h, me) and changed:
            who = (h.get("author") or {}).get("displayName") or "someone else"
            return (f"{who} changed the {changed[0]['field']} after you approved it; "
                    f"touch its labels to approve it again"), approved_at
    return "", approved_at


def trusted(me: str, approved_at: datetime | None, items: list[dict]) -> list[dict]:
    out = []
    for c in items:
        if _authored_by(c, me) or approved_at and jira.parse_time(c.get("updated") or c["created"]) <= approved_at:
            out.append(c)
    return out


def safe_filename(name: str) -> str:
    return re.sub(r"[^\w.-]+", "-", name).strip(".-") or "image"


def _ticket_media_comments(t: Ticket) -> str:
    return t.owner_comments if t.owner_comments is not None else t.comments


def _media_refs_to_images(refs: list[ticket_media.MediaRef]) -> list[Image]:
    return [
        Image(
            id=f"url-{idx}",
            name=ref.name or f"media-{idx}",
            size=ref.size,
            mime_type=ref.mime_type,
            source=ref.source,
            url=ref.url,
            kind=ref.kind,
        )
        for idx, ref in enumerate(refs, 1)
    ]


def _collect_url_media_refs(t: Ticket, *, origin: str) -> list[ticket_media.MediaRef]:
    refs: list[ticket_media.MediaRef] = []
    seen: set[str] = set()
    for img in t.images:
        if not img.url or img.url in seen:
            continue
        seen.add(img.url)
        kind = img.kind if img.kind in ("image", "video", "unknown") else ticket_media.kind_from_hint(
            url=img.url, name=img.name, mime_type=img.mime_type,
        )
        refs.append(ticket_media.MediaRef(
            source=img.source or "body",
            origin=origin,
            kind=kind,
            url=img.url,
            name=img.name,
            mime_type=img.mime_type,
            size=img.size,
        ))
    for ref in ticket_media.extract_media_refs(t.body, _ticket_media_comments(t), origin=origin):
        if ref.url not in seen:
            seen.add(ref.url)
            refs.append(ref)
    return refs


def _jira_is_media_attachment(att: dict) -> bool:
    mime = (att.get("mimeType") or "").lower()
    if mime.startswith(("image/", "video/")):
        return True
    name = att.get("filename") or ""
    return (not mime or mime == "application/octet-stream") and Path(name).suffix.lower() in ticket_media.MEDIA_EXTENSIONS


def _jira_attachment_referenced(att: dict, text: str) -> bool:
    if not text:
        return False
    att_id = str(att.get("id") or "")
    name = att.get("filename") or ""
    content_url = att.get("content") or ""
    if att_id and f"[attachment {att_id}]" in text:
        return True
    if content_url and content_url in text:
        return True
    return bool(name and (f"!{name}" in text or f"[^{name}]" in text or name in text))


def _jira_media_images(attachments: list[dict], body: str, comments: str) -> list[Image]:
    out: list[Image] = []
    for att in attachments:
        if not isinstance(att, dict) or att.get("id") is None or not _jira_is_media_attachment(att):
            continue
        mime = str(att.get("mimeType") or "")
        name = str(att.get("filename") or "media")
        kind = ticket_media.kind_from_hint(name=name, mime_type=mime)
        in_comment = _jira_attachment_referenced(att, comments)
        in_body = _jira_attachment_referenced(att, body)
        source = "comment" if in_comment and not in_body else "body"
        try:
            size = max(0, int(att.get("size") or 0))
        except (TypeError, ValueError):
            size = 0
        out.append(Image(
            id=str(att["id"]),
            name=name,
            size=size,
            mime_type=mime,
            source=source,
            kind="image" if kind == "unknown" else kind,
        ))
    return out


def from_arete(body: str) -> bool:
    return body.lstrip().startswith(ARETE_TAG)


DELIVERY_DIRECTION = re.compile(r"Assign release observation [0-9a-f]{24} to delivery")


def filter_reply_comments(entries: list[dict], since: str, *, strict: bool = False) -> list[dict]:
    cutoff = util.parse_iso(since)
    out: list[dict] = []
    for entry in sorted(entries, key=lambda c: c["_when"]):
        when = entry["_when"]
        body = str(entry.get("body") or "")
        if not ((when > cutoff if strict else when >= cutoff) and body.strip()):
            continue
        if from_arete(body) or DELIVERY_DIRECTION.fullmatch(body.strip()):
            continue
        out.append({k: v for k, v in entry.items() if k != "_when"})
    return out


def reply_text(comments: list, since: str = "", *, strict: bool = False) -> str:
    if not comments:
        return ""
    if isinstance(comments[0], dict):
        if since:
            cutoff = util.parse_iso(since)
            filtered = []
            for c in sorted(comments, key=lambda x: util.parse_iso(str(x.get("time") or ""))):
                when = util.parse_iso(str(c.get("time") or ""))
                body = str(c.get("body") or "")
                if ((when > cutoff if strict else when >= cutoff) and body.strip()
                        and not from_arete(body) and not DELIVERY_DIRECTION.fullmatch(body.strip())):
                    filtered.append(body.strip())
            return "\n\n".join(filtered)
        return "\n\n".join(
            body.strip()
            for c in comments
            if (body := str(c.get("body") or "")).strip()
            and not from_arete(body)
            and not DELIVERY_DIRECTION.fullmatch(body.strip())
        )
    cutoff = util.parse_iso(since)
    return "\n\n".join(body.strip() for when, body in sorted(comments, key=lambda c: c[0])
                       if (when > cutoff if strict else when >= cutoff) and body.strip()
                       and not from_arete(body) and not DELIVERY_DIRECTION.fullmatch(body.strip()))


def answered(comments: list[tuple[datetime, str]]) -> bool:
    asked = [when for when, body in comments if from_arete(body)]
    replies = [when for when, body in comments if not from_arete(body) and not DELIVERY_DIRECTION.fullmatch(body.strip())]
    return bool(asked and replies) and max(replies) > max(asked)


def spec_observation(body: str) -> tuple[str, str, str] | None:
    lines = [line.strip() for line in body.splitlines() if line.strip()]
    if (len(lines) != 3 or not (token := re.fullmatch(r"Spec evidence ([0-9a-f]{24})", lines[0]))
            or not lines[1].startswith("How:") or not lines[2].startswith("Saw:")):
        return None
    how, saw = [line.partition(":")[2].strip() for line in lines[1:]]
    return (token[1], how, saw) if how and saw else None


def graph_resolution(body: str):
    lines = body.strip().splitlines()
    header = re.fullmatch(r"Graph amendment ([0-9a-f]{24})", lines[0]) if lines else None
    if not header or not 2 <= len(lines) <= 21:
        return None
    if lines[1:] == ["No child acceptance changes"]:
        return header[1], {}
    mapped = {}
    for line in lines[1:]:
        match = re.fullmatch(r"([a-z][a-z0-9-]{0,39}): (\S[^\r\n]{0,999})", line)
        if not match or match[2] in mapped.setdefault(match[1], []):
            return None
        mapped[match[1]].append(match[2])
    return header[1], mapped


def scope_comments(comments: list[tuple[str, str, str]]) -> str:
    return comments_text([c for c in comments if c[0] != "Arete" and c[2].strip() and not from_arete(c[2])
                          and not gh.has_arete_mark(c[2]) and not spec_observation(c[2]) and not graph_resolution(c[2])
                          and not re.fullmatch(r"Promote [0-9a-f]{40} to production", c[2].strip())
                          and not DELIVERY_DIRECTION.fullmatch(c[2].strip())])


def same_comment_scope(history, directed, saved: str | None) -> bool:
    """Compare an old displayed snapshot to actual tracker records, including interleaved machine notices."""
    if saved is None:
        return False
    current = scope_comments(directed)
    approved = set(directed)
    for end in range(len(history), -1, -1):
        if comments_text(history[max(0, end - MAX_COMMENTS):end]) == saved:
            if scope_comments([row for row in history[:end] if row in approved]) == current:
                return True
    return False


def comments_text(comments: list[tuple[str, str, str]]) -> str:
    if not comments:
        return ""
    parts = []
    for who, when, body in comments[-MAX_COMMENTS:]:
        text = body.strip()
        if from_arete(text):
            who, text = "Arete", text.removeprefix(ARETE_TAG).lstrip()
        heading = who + (f" on {when[:10]}" if when else "")
        parts.append(f"### {heading}\n\n{text}")
    return "## Comments\n\n" + "\n\n".join(parts)


def search_ticket(client: jira.Client, issue: dict, blocker: str = "") -> Ticket:
    f = issue.get("fields") or {}
    return Ticket(issue["key"], issue["key"], f.get("summary", ""), body=f.get("description") or "",
                  url=client.browse_url(issue["key"]),
                  created=f.get("created", ""), labels=list(f.get("labels") or []), blocker=blocker)


def route_blocker(routes: set[str], labels: list[str]) -> str:
    hits = routes & set(labels)
    if not hits:
        return f"it has no route label; add one of {', '.join(f'`{r}`' for r in sorted(routes))}"
    if len(hits) > 1:
        return f"it has more than one route label: {', '.join(sorted(hits))}"
    return ""


WAIT_LINE = re.compile(r"^[ \t]*(?:[-*+][ \t]+|#{1,6}[ \t]+)?(?:\*\*|__)?"
                       r"(?:waits[ \t]+on|blocked[ \t]+by)\b(?:\*\*|__)?[ \t]*:?[ \t]*(?:\*\*|__)?(.*)$",
                       re.IGNORECASE | re.MULTILINE)
WAIT_REF = re.compile(r"(?<![\w/])#([1-9][0-9]{0,18})(?![0-9])")
WAIT_GITHUB = re.compile(
    r"(?<![\w./-])(?:([A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*)#([1-9][0-9]{0,18})(?![0-9])|"
    r"https://github\.com/([A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*)/issues/([1-9][0-9]{0,18})(?![0-9])|"
    r"#([1-9][0-9]{0,18})(?![0-9]))",
    re.IGNORECASE,
)
WAIT_TASK = re.compile(r"(?<![\w-])(?:T-[0-9]+|t-[0-9a-f]{4,})(?![\w-])")
WAIT_JIRA = re.compile(r"(?<![\w-])[A-Z][A-Z0-9_]+-\d+(?![\w-])", re.IGNORECASE)


def waits_on(body: str) -> list[int]:
    found = []
    for rest in WAIT_LINE.findall(body or ""):
        for number in WAIT_REF.findall(rest):
            try:
                num = int(number)
            except ValueError:
                continue
            if num > 0:
                found.append(num)
    return list(dict.fromkeys(found))


def github_waits(body: str, repo: str) -> list[tuple[str, int]]:
    found = []
    for line in WAIT_LINE.findall(body or ""):
        for qualified, number, url_repo, url_number, local in WAIT_GITHUB.findall(line):
            try:
                issue = int(number or url_number or local)
            except ValueError:
                continue
            target_repo = (qualified or url_repo or repo).casefold()
            parts = target_repo.split("/")
            if issue <= 0 or len(parts) != 2 or any(p in ("", ".", "..") or p.startswith("-") for p in parts):
                continue
            found.append((target_repo, issue))
    return list(dict.fromkeys(found))


def waits_on_tasks(body: str) -> list[str]:
    found = [tid for rest in WAIT_LINE.findall(body or "") for tid in WAIT_TASK.findall(rest)]
    return list(dict.fromkeys(found))


def waits_on_jira(body: str) -> list[str]:
    found = [key.upper() for rest in WAIT_LINE.findall(body or "") for key in WAIT_JIRA.findall(rest)]
    return list(dict.fromkeys(found))


def joined(names: list[str]) -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def _refs(references: Iterable[int | str]) -> str:
    return joined([ref if isinstance(ref, str) and "#" in ref else ref_for(ref) for ref in references])


def task_wait_blocker_info(waits: list[str], state_of: Callable[[str], str | None]) -> tuple[str, str]:
    seen = {tid: state_of(tid) for tid in waits}
    held = [f"{tid} ({s})" for tid, s in seen.items() if s is not None and s not in config.TASK_FINISHED]
    missing = [tid for tid, s in seen.items() if s is None]
    parts = []
    if held:
        parts.append(f"it waits on {joined(held)}, not yet done or closed")
    if missing:
        parts.append(f"it waits on {joined(missing)}, which {'matches' if len(missing) == 1 else 'match'} no task")
    reason = "; ".join(parts)
    return reason, DEPENDENCY_WAIT if held and not missing else ""


def task_wait_blocker(waits: list[str], state_of: Callable[[str], str | None]) -> str:
    return task_wait_blocker_info(waits, state_of)[0]


def wait_blocker_info[T: (int, str)](waits: list[T], is_open: Callable[[T], bool | None]) -> tuple[str, str]:
    seen = {n: is_open(n) for n in waits}
    still = [n for n, v in seen.items() if v is True]
    unread = [n for n, v in seen.items() if v is None]
    parts = []
    if still:
        parts.append(f"it waits on {_refs(still)}, which {'is' if len(still) == 1 else 'are'} still open")
    if unread:
        parts.append(f"it waits on {_refs(unread)}, which arete could not read")
    reason = "; ".join(parts)
    return reason, DEPENDENCY_WAIT if still and not unread else ""


def wait_blocker[T: (int, str)](waits: list[T], is_open: Callable[[T], bool | None]) -> str:
    return wait_blocker_info(waits, is_open)[0]


def environment_blocker_info(repo: str, tid: str) -> tuple[str, str]:
    refs = {f"{remote}#{number}": (remote, number) for remote, number in run_store.environment_waits(repo, tid)}
    return wait_blocker_info(list(refs), lambda ref: GitHubTracker.issue_open(*refs[ref]))


def environment_blocker(repo: str, tid: str) -> str:
    return environment_blocker_info(repo, tid)[0]


def jira_unrouted(project: str, routes: set[str], client: jira.Client) -> list[Ticket]:
    jql = candidates_jql(project)
    out = []
    for i in client.search(jql, SEARCH_FIELDS, limit=50):
        if blocker := route_blocker(routes, (i.get("fields") or {}).get("labels") or []):
            out.append(search_ticket(client, i, blocker))
    return out
