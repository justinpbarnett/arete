import { prepareWrite, sendWrite } from "./ui-write.js";
import { webFetch } from "./ui-request.js";
import { cursor } from "./ui-snapshot.js";

const snapshots = new Map();

export function clearSnapshots() { snapshots.clear(); }

export async function snapshotRead(url, signal) {
  const saved = snapshots.get(url);
  const headers = saved?.etag ? { "If-None-Match": saved.etag } : {};
  const response = await webFetch(url, { headers, signal, cache: "no-store" });
  const seq = response.headers.get("Arete-Seq");
  if (response.status === 304 && saved) return { data: saved.data, unchanged: true };
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    return { seq, error: { status: response.status, message: body?.detail ?? body?.error ?? `HTTP ${response.status}` } };
  }
  const body = await response.json().catch(() => null);
  const position = seq ?? body?.seq;
  if (!body || typeof body !== "object" || Array.isArray(body) || !cursor(position)) {
    return { error: { status: response.status, message: "Malformed snapshot" } };
  }
  const data = { ...body, seq: position };
  const received = Date.now();
  if (!signal.aborted) {
    snapshots.delete(url);
    snapshots.set(url, { etag: response.headers.get("ETag"), data });
    if (snapshots.size > 32) snapshots.delete(snapshots.keys().next().value);
  }
  return { data, received };
}

export const screen = (view, id = "") => `/api/v1/screen?${new URLSearchParams(id ? { view, id } : { view })}`;
export const lineStream = (run, after) => `/api/v1/line-stream?${new URLSearchParams({ run, after })}`;
export const sortTasks = (tasks) => [...tasks].sort((a, b) => b.updated.localeCompare(a.updated) || a.id.localeCompare(b.id));

export async function boardTasks(read, readTasks) {
  const board = await read(screen("board"));
  const fallback = board.error?.status === 404 || board.error?.status === 400;
  const result = fallback ? await readTasks() : board;
  const { view, tasks = view?.tasks } = result.data ?? {};
  if (!Array.isArray(tasks) || tasks.some((task) => typeof task?.updated !== "string" || typeof task.id !== "string")) {
    return { error: result.error ?? { status: null, message: "Malformed response" } };
  }
  return { ...result, source: fallback ? "fallback" : "board", data: { tasks: sortTasks(tasks) } };
}

export function visit(row) {
  return sendWrite(prepareWrite("/api/usage",{ kind: "visit", ...row }, null, { keepalive: true })).catch(() => null);
}

export const RUN_LIMIT = 500;
export const runs = (limit = RUN_LIMIT) => `/api/runs?limit=${limit}`;

export function run(id) {
  const name = encodeURIComponent(id);
  const root = `/api/runs/${name}`;
  return {
    detail: root,
    feed: (after) => `/api/feed/${name}?after=${after}`,
    log: `/api/log/${name}`,
    events: (from, follow = false) => `${root}/events?from=${from}${follow ? "&follow=1" : ""}`,
    stop: `/api/v1/runs/${name}/stop`,
    steer: `/api/v1/runs/${name}/steer`,
    sandbox: `/api/v1/runs/${name}/sandbox`,
    diff: `/api/v1/runs/${name}/diff`,
    resume: `/api/runs/${name}/resume`,
    repair: `/api/runs/${name}/repair`,
    answer: `/api/runs/${name}/answer`,
    steps: (step) => `/api/runs/${name}/steps/${encodeURIComponent(step)}`,
  };
}

export const runHash = (id) => `#run/${encodeURIComponent(id)}`;
export const taskHash = (id, repo = "") => `#task/${encodeURIComponent(id)}${repo ? `/${encodeURIComponent(repo)}` : ""}`;
export const askHash = (id) => `#triage/ask/${encodeURIComponent(id)}`;
export const triageHash = (id = "") => id ? `#triage/${encodeURIComponent(id)}` : "#triage";
export const outboxHash = (id) => `#outbox/${encodeURIComponent(id)}`;
export const taskDetail = (id, repo) => `/api/tasks/${encodeURIComponent(id)}${repo ? `?${new URLSearchParams({ repo })}` : ""}`;
export const triageScreen = () => "/api/v1/screens/triage";
export const inboxList = (state = "open") => `/api/v1/inbox?${new URLSearchParams({ state })}`;
export const inboxOpen = () => "/api/v1/inbox?state=open";
export const inboxParked = () => "/api/v1/inbox?state=snoozed,shelved";
export const inboxItem = (id) => `/api/v1/inbox/${encodeURIComponent(id)}`;
export const inboxResolve = (id) => `/api/v1/inbox/${encodeURIComponent(id)}/resolve`;
export const inboxSnooze = (id) => `/api/v1/inbox/${encodeURIComponent(id)}/snooze`;
export const inboxShelve = (id) => `/api/v1/inbox/${encodeURIComponent(id)}/shelve`;
export const inboxReopen = (id) => `/api/v1/inbox/${encodeURIComponent(id)}/reopen`;
export const inboxRetry = (id) => `/api/v1/inbox/${encodeURIComponent(id)}/retry`;
export const outboxDetail = (id) => `/api/v1/outbox/${encodeURIComponent(id)}`;
export const secretCheck = (scope, name) => `/api/v1/secrets/${encodeURIComponent(scope)}/${encodeURIComponent(name)}/check`;
export const batchRoute = () => "/api/v1/batch";

export function floor() { return { title: "Floor", subtitle: "The work in flight", queue: "Lines", focus: "Line detail" }; }
export function triage() { return { title: "Triage", subtitle: "Work that needs you", queue: "Queue", focus: "Focus" }; }
export function board(view = "") {
  const isRoute = Boolean(view && typeof view === "object");
  const slug = isRoute ? (view.path?.[0] ?? "") : String(view ?? "");
  const query = new URLSearchParams();
  if (slug && slug !== "projects" && slug !== "open-work") {
    if (isRoute && view.kind === "project") query.set("project", slug);
    else if (!isRoute || view.kind === "view") query.set("id", slug);
  }
  const qs = query.toString();
  const screenUrl = qs ? `/api/v1/screens/board?${qs}` : "/api/v1/screens/board";
  const title = slug === "projects" ? "Projects" : slug === "open-work" ? "Open work" : slug || "Board";
  const subtitle = slug === "projects" ? "Projects and their tasks" : "Tasks by state";
  return {
    title,
    subtitle,
    queue: slug === "projects" ? "Projects" : "Board",
    focus: slug === "projects" ? "Project" : "Overview",
    screen: screenUrl,
    boardView: (id) => `/api/v1/screens/board?${new URLSearchParams({ id })}`,
    boardProject: (project) => `/api/v1/screens/board?${new URLSearchParams({ project })}`,
    views: "/api/v1/views",
    view: (id) => `/api/v1/views/${encodeURIComponent(id)}`,
    tasks: "/api/v1/tasks",
    task: (id) => `/api/v1/tasks/${encodeURIComponent(id)}`,
    history: (id) => `/api/v1/tasks/${encodeURIComponent(id)}/history`,
    inbox: "/api/v1/inbox?state=open",
  };
}
export function projects() {
  return {
    list: "/api/v1/projects",
    views: "/api/v1/views",
    board: "/api/v1/screens/board",
  };
}
export function task(id = "") {
  const raw = id && typeof id === "object" ? (id.path?.[0] ?? "") : String(id ?? "");
  const slug = raw.trim();
  const encoded = encodeURIComponent(slug);
  return {
    title: "Task",
    subtitle: "Work, activity and runs",
    queue: "Tasks",
    focus: "Overview",
    screen: slug ? `/api/v1/screens/task?${new URLSearchParams({ task: slug })}` : "/api/v1/screens/task",
    siblings: (project = "") => project ? `/api/v1/tasks?${new URLSearchParams({ project })}` : "/api/v1/tasks",
    allTasks: "/api/v1/tasks",
    runs: (taskId = slug) => `/api/v1/runs?${new URLSearchParams({ task: taskId })}`,
    intake: (item) => `/api/v1/intake/${encodeURIComponent(item)}`,
    outbox: (taskId = slug) => `/api/v1/outbox?${new URLSearchParams({ task: taskId })}`,
    sync: (taskId = slug) => `/api/v1/tasks/${encodeURIComponent(taskId)}/sync`,
    detail: slug ? `/api/v1/tasks/${encoded}` : "/api/v1/tasks",
    settings: "/api/v1/settings",
    insights: "/api/v1/screens/insights?days=7",
    costByDay: "/api/v1/insights/cost?by=day&days=7",
  };
}
export function taskActivity(id = "") {
  const slug = String(id ?? "").trim();
  const encoded = encodeURIComponent(slug);
  return {
    history: `/api/v1/tasks/${encoded}/history`,
    events: `/api/v1/events?${new URLSearchParams({ task: slug })}`,
    comments: `/api/v1/tasks/${encoded}/comments`,
    run: (runId) => `/api/v1/runs/${encodeURIComponent(runId)}`,
    runSteps: (runId) => `/api/v1/runs/${encodeURIComponent(runId)}/steps`,
    stepTurns: (runId, node, attempt = 1) =>
      `/api/v1/runs/${encodeURIComponent(runId)}/steps/${encodeURIComponent(node)}/${encodeURIComponent(String(attempt))}/turns`,
  };
}
export function intake(id = "") {
  const raw = id && typeof id === "object" ? (id.path?.[0] ?? "") : String(id ?? "");
  const slug = raw.trim();
  const itemPath = (item) => `/api/v1/intake/${encodeURIComponent(item)}`;
  return {
    title: "Intake",
    subtitle: "Incoming work",
    queue: "Intake",
    focus: "Focus",
    list: "/api/v1/intake",
    create: "/api/v1/intake",
    item: itemPath,
    detail: slug ? itemPath(slug) : "/api/v1/intake",
    accept: (item) => `${itemPath(item)}/accept`,
    dismiss: (item) => `${itemPath(item)}/dismiss`,
    sources: "/api/v1/sources",
    tasks: "/api/v1/tasks",
    blob: (sha) => `/api/v1/blobs/${encodeURIComponent(sha)}`,
    hash: (item = "") => item ? `#intake/${encodeURIComponent(item)}` : "#intake",
  };
}
export function taskRuns(id = "") {
  const slug = String(id ?? "").trim();
  return {
    list: slug ? `/api/v1/runs?${new URLSearchParams({ task: slug })}` : "/api/v1/runs",
    detail: (runId) => `/api/v1/runs/${encodeURIComponent(runId)}`,
    steps: (runId) => `/api/v1/runs/${encodeURIComponent(runId)}/steps`,
    hash: (runId) => runHash(runId),
  };
}
export function taskOutbox(id = "") {
  const slug = String(id ?? "").trim();
  return {
    list: slug ? `/api/v1/outbox?${new URLSearchParams({ task: slug })}` : "/api/v1/outbox",
    item: (itemId) => `/api/v1/outbox/${encodeURIComponent(itemId)}`,
    hash: (itemId) => outboxHash(itemId),
  };
}
export function outbox(id = "") {
  const raw = id && typeof id === "object" ? (id.path?.[0] ?? "") : String(id ?? "");
  const slug = raw.trim();
  const base = (item = slug) => `/api/v1/outbox/${encodeURIComponent(item)}`;
  return {
    title: "Outbox",
    subtitle: "Drafts and deliveries waiting for review",
    queue: "Delivery queue",
    focus: "Review",
    list: "/api/v1/outbox",
    listByState: (state) => `/api/v1/outbox?${new URLSearchParams({ state })}`,
    listByTask: (taskId) => `/api/v1/outbox?${new URLSearchParams({ task: taskId })}`,
    item: base,
    detail: slug ? base(slug) : "/api/v1/outbox",
    preview: (item = slug) => `${base(item)}/preview`,
    edit: base,
    open: (item = slug) => `${base(item)}/open`,
    approve: (item = slug) => `${base(item)}/approve`,
    hold: (item = slug) => `${base(item)}/hold`,
    release: (item = slug) => `${base(item)}/release`,
    discard: (item = slug) => `${base(item)}/discard`,
    reject: (item = slug) => `${base(item)}/reject`,
    undo: (item = slug) => `${base(item)}/undo`,
    retry: (item = slug) => `${base(item)}/retry`,
    history: (item = slug) => `${base(item)}/history`,
    targets: "/api/v1/config/target",
    target: (name) => `/api/v1/config/target/${encodeURIComponent(name)}`,
    targetDraft: (name) => `/api/v1/config/target/${encodeURIComponent(name)}/draft`,
    rules: "/api/v1/config/rule",
    hash: (item = "") => item ? `#outbox/${encodeURIComponent(item)}` : "#outbox",
  };
}
export function prompts() {
  const promptBase = (name) => `/api/v1/config/prompt/${encodeURIComponent(name)}`;
  return {
    title: "Prompts",
    subtitle: "Prompt library",
    queue: "Prompts",
    focus: "Prompt",
    extra: "History & Agent",
    list: "/api/v1/config/prompt",
    item: (name, level = "") => `${promptBase(name)}${level ? `?${new URLSearchParams({ level })}` : ""}`,
    draft: (name) => `${promptBase(name)}/draft`,
    activate: (name) => `${promptBase(name)}/activate`,
    rollback: (name) => `${promptBase(name)}/rollback`,
    versions: (name) => `${promptBase(name)}/versions`,
    diff: (name, from, to) => {
      const params = new URLSearchParams();
      if (from != null && from !== "") params.set("from", String(from));
      if (to != null && to !== "") params.set("to", String(to));
      const qs = params.toString();
      return `${promptBase(name)}/diff${qs ? `?${qs}` : ""}`;
    },
    ask: (name) => `${promptBase(name)}/ask`,
    tryDraft: (name) => `${promptBase(name)}/try`,
    promote: (name) => `${promptBase(name)}/promote`,
    loops: "/api/v1/config/loop",
    loopFile: (name, file = "", level = "") => {
      const params = new URLSearchParams();
      if (file) params.set("file", file);
      if (level) params.set("level", level);
      const qs = params.toString();
      return `/api/v1/config/loop/${encodeURIComponent(name)}${qs ? `?${qs}` : ""}`;
    },
    adws: "/api/v1/config/adw",
    adw: (name) => `/api/v1/config/adw/${encodeURIComponent(name)}`,
    library: "/api/v1/config/library/adw",
    drafts: "/api/v1/drafts",
    draftItem: (id) => `/api/v1/drafts/${encodeURIComponent(id)}`,
    draftDiscard: (id) => `/api/v1/drafts/${encodeURIComponent(id)}/discard`,
    hash: (path = "") => `#prompts${path ? `/${String(path).split("/").filter(Boolean).map(encodeURIComponent).join("/")}` : ""}`,
  };
}
export function adws() {
  const base = (name) => `/api/v1/config/adw/${encodeURIComponent(name)}`;
  return {
    title: "ADWs",
    subtitle: "Agent development workflows",
    queue: "ADWs",
    focus: "Canvas",
    extra: "Properties",
    list: "/api/v1/config/adw",
    item: (name) => base(name),
    library: "/api/v1/config/library/adw",
    stats: (name) => `${base(name)}/stats`,
    versions: (name) => `${base(name)}/versions`,
    draft: (name) => `${base(name)}/draft`,
    check: (name) => `${base(name)}/check`,
    activate: (name) => `${base(name)}/activate`,
    rollback: (name) => `${base(name)}/rollback`,
    ask: (name) => `${base(name)}/ask`,
    drafts: "/api/v1/drafts?kind=adw",
    draftDiscard: (id) => `/api/v1/drafts/${encodeURIComponent(id)}/discard`,
    prompts: "/api/v1/config/prompt",
    prompt: (name) => `/api/v1/config/prompt/${encodeURIComponent(name)}`,
    models: "/api/v1/config/models",
    settings: "/api/v1/settings",
    runs: "/api/v1/runs",
    hash: (name = "", ...rest) => `#adws${name ? `/${[name, ...rest].filter(Boolean).map(encodeURIComponent).join("/")}` : ""}`,
  };
}
export function insights() { return { title: "Insights", subtitle: "Work over time", queue: "Charts", focus: "Chart" }; }
const settingsTitles = {
  health: "Health", credentials: "Credentials", connectors: "Connectors", devices: "Devices",
  models: "Models and routing", lines: "Lines", sources: "Sources", attention: "Attention budget",
  "outbox rules": "Outbox rules", "outbox-rules": "Outbox rules", "intake rules": "Intake rules",
  "intake-rules": "Intake rules", sound: "Sound", display: "Display and density", about: "About",
};
export function settings(route) {
  return { title: "Settings", subtitle: "Health and configuration", queue: "Sections",
    focus: settingsTitles[route?.path?.[0] || "health"] ?? "Health" };
}
