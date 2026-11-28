import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { signal } from "./vendor-signals.js";
import { task as taskRoutes, runHash, taskHash, outboxHash } from "./ui-data.js";
import { webFetch } from "./ui-request.js";
import { onStreamEvent } from "./ui-live.js";
import { boardTask } from "./ui-events.js";
import { notice } from "./ui-notice.js";
import { Menu } from "./ui-menu.js";
import { pane, selectItem, syncList, refreshKeybar } from "./ui-keys.js";
import { Empty, Fault, Loading } from "./ui-states.js";
import { safeLink } from "./ui-operations.js";
import { RunWaterfall } from "./ui-run-waterfall.js";
import {
  boardUiState,
  needsYouKind,
  sourceKey,
  sourceName,
  syncGlyph,
} from "./ui-board.js";
import {
  STATES,
  STATE_LABELS,
  STATE_NAMES,
  allBoardState,
  canonicalState,
  inboxState,
  isFaultTask,
  isHumanOwner,
  ownerLabel,
  startBoardSidebarSync,
  taskNeedsYou,
  taskSyncState,
} from "./ui-board-projects.js";

const html = htm.bind(h);

export const TASK_SCREEN_URL = "/api/v1/screens/task";
export const TASK_TABS = ["overview", "activity", "runs", "outbox"];

const WAITING_OUTBOX_STATES = new Set(["draft", "edited", "failed"]);
const PENDING_OUTBOX_STATES = new Set(["draft", "edited", "approved", "sending", "failed"]);
const LIVE_RUN_STATES = new Set(["running", "waiting", "needs-info", "queued"]);

const taskTabsRegistry = new Map();
let approveOutboxHandler = null;

export function registerTaskTab(id, config) {
  taskTabsRegistry.set(id, config);
  taskUiState.value = { ...taskUiState.peek(), registryRev: taskUiState.peek().registryRev + 1 };
}

export function getTaskTab(id) {
  return taskTabsRegistry.get(id) ?? null;
}

export function registerTaskOutboxApprover(fn) {
  approveOutboxHandler = typeof fn === "function" ? fn : null;
}

export const taskScreenState = signal({
  id: "",
  task: null,
  sources: [],
  runs: [],
  children: [],
  comments: [],
  outbox: [],
  intake: null,
  activeRunDetail: null,
  loaded: false,
  error: null,
});

export const taskUiState = signal({
  tab: "overview",
  filters: [],
  sort: "state",
  query: "",
  siblings: [],
  siblingsLoaded: false,
  siblingsError: null,
  buildModel: "",
  daySpend: null,
  dayBudget: null,
  registryRev: 0,
  waterfallSummary: null,
});

let taskLiveUnsub = null;
let loadController = null;
let siblingsController = null;
let metaLoaded = false;
let loadSeq = 0;
let refreshTimer = null;

export function observeTaskSignals() {
  taskScreenState.value;
  taskUiState.value;
}

function patchScreen(change) {
  taskScreenState.value = { ...taskScreenState.peek(), ...change };
}

function patchUi(change) {
  taskUiState.value = { ...taskUiState.peek(), ...change };
}

export function setTaskTab(tabId) {
  if (!TASK_TABS.includes(tabId)) return;
  if (taskUiState.peek().tab === tabId) return;
  patchUi({ tab: tabId });
  const handler = taskTabsRegistry.get(tabId);
  handler?.onActivate?.(currentTabContext());
  refreshKeybar();
}

export function cycleTaskTab(delta) {
  const cur = taskUiState.peek().tab;
  const idx = Math.max(0, TASK_TABS.indexOf(cur));
  const next = TASK_TABS[(idx + delta + TASK_TABS.length) % TASK_TABS.length];
  setTaskTab(next);
}

export function toggleTaskFilter(filterId) {
  const prev = taskUiState.peek().filters;
  const next = prev.includes(filterId) ? prev.filter((item) => item !== filterId) : [...prev, filterId];
  patchUi({ filters: next });
}

export function setTaskSort(sortId) {
  patchUi({ sort: sortId });
}

export function setTaskQuery(query) {
  patchUi({ query: String(query ?? "") });
}

export function resolveDefaultTaskId(tasks) {
  const list = Array.isArray(tasks) ? tasks : [];
  if (!list.length) return "";
  const ny = list.find((item) => taskNeedsYou(item));
  return (ny ?? list[0])?.id ?? "";
}

export function shortRunId(id) {
  const text = String(id ?? "");
  const parts = text.split("-");
  return parts.length > 2 ? parts.at(-1) : text;
}

export function externalShort(task) {
  const ref = task?.primary_ref;
  if (!ref) return "local only";
  const sys = String(ref.system || "external");
  const titleSys = sys === "github" ? "GitHub" : sys === "jira" ? "Jira" : sys === "slack" ? "Slack" : sys;
  const extState = String(ref.ext_state || "open").split(" · ")[0];
  if (ref.key) return `${titleSys} ${ref.key} ${extState}`.trim();
  return `${titleSys} ${extState}`.trim();
}

export function syncWord(task, outbox = []) {
  const sync = taskSyncState(task);
  const pendingCount = (Array.isArray(outbox) ? outbox : []).filter((o) => PENDING_OUTBOX_STATES.has(o.state)).length;
  if (sync === "ahead") return pendingCount > 0 ? `↑${pendingCount} local ahead` : "↑ local ahead";
  if (sync === "behind") return "↓ remote ahead";
  if (sync === "conflict") return "↕ conflict";
  if (sync === "synced") return pendingCount > 0 ? `↑${pendingCount} local ahead` : "in sync";
  if (sync === "off") return "sync off";
  return pendingCount > 0 ? `↑${pendingCount} local ahead` : "local only";
}

function money(value) {
  return Number.isFinite(value) ? `$${Number(value).toFixed(2)}` : "";
}

function formatHm(iso) {
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return "";
  const d = new Date(ts);
  return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
}

function formatStamp(iso) {
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return "";
  const d = new Date(ts);
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  return `${months[d.getMonth()]} ${d.getDate()} ${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
}

function formatPriority(priority) {
  if (priority === 1 || priority === "1" || priority === "P1") return "P1";
  if (priority === 2 || priority === "2" || priority === "P2") return "P2";
  if (priority === 3 || priority === "3" || priority === "P3") return "P3";
  return priority ? String(priority) : "none";
}

function priorityRank(priority) {
  if (priority === 1 || priority === "1" || priority === "P1") return 1;
  if (priority === 2 || priority === "2" || priority === "P2") return 2;
  if (priority === 3 || priority === "3" || priority === "P3") return 3;
  return 9;
}

function formatEstimate(estimate) {
  if (!estimate) return "";
  if (typeof estimate === "string") return estimate;
  if (typeof estimate === "object") {
    const parts = [];
    if (estimate.size) parts.push(String(estimate.size));
    if (estimate.lines != null) parts.push(`${estimate.lines} lines`);
    return parts.join(" · ");
  }
  return String(estimate);
}

function taskLabels(task) {
  if (Array.isArray(task?.labels) && task.labels.length) return task.labels.map(String);
  const refLabels = task?.primary_ref?.facts?.labels;
  if (Array.isArray(refLabels) && refLabels.length) return refLabels.map(String);
  return [];
}

export function pickLiveRun(runs) {
  const list = Array.isArray(runs) ? runs : [];
  if (!list.length) return null;
  const active = list.find((r) => LIVE_RUN_STATES.has(String(r?.status || "")));
  if (active) return active;
  return [...list].sort((a, b) => Date.parse(b.started || b.created || 0) - Date.parse(a.started || a.created || 0))[0] ?? list[0];
}

export function filterAndSortSiblings(allTasks, currentTask, { filters = [], sort = "state", query = "" } = {}) {
  const tasks = Array.isArray(allTasks) ? allTasks : [];
  const project = currentTask?.project || "";
  const repo = currentTask?.repo || "";
  let scoped = tasks;
  if (project) {
    const byProject = tasks.filter((t) => t.project === project || (!t.project && repo && t.repo === repo));
    if (byProject.length) scoped = byProject;
  } else if (repo) {
    const byRepo = tasks.filter((t) => t.repo === repo);
    if (byRepo.length) scoped = byRepo;
  }
  const needle = String(query ?? "").trim().toLowerCase();
  const filtered = scoped.filter((t) => {
    if (filters.includes("mine") && !isHumanOwner(t.owner) && t.id !== currentTask?.id) return false;
    if (filters.includes("ny") && !taskNeedsYou(t) && t.id !== currentTask?.id) return false;
    if (needle) {
      const hay = `${t.id} ${t.title || ""} ${t.repo || ""} ${t.project || ""} ${t.primary_ref?.key || ""}`.toLowerCase();
      if (!hay.includes(needle)) return false;
    }
    return true;
  });
  const sorted = [...filtered].sort((a, b) => {
    if (sort === "priority") {
      return priorityRank(a.priority) - priorityRank(b.priority)
        || String(b.updated || "").localeCompare(String(a.updated || ""))
        || String(a.id).localeCompare(String(b.id));
    }
    return STATES.indexOf(canonicalState(a)) - STATES.indexOf(canonicalState(b))
      || priorityRank(a.priority) - priorityRank(b.priority)
      || String(b.updated || "").localeCompare(String(a.updated || ""))
      || String(a.id).localeCompare(String(b.id));
  });
  return { scoped, filtered: sorted };
}

export function buildTaskProperties(task, runs, outbox, { activeRunDetail = null, buildModel = "", daySpend = null, dayBudget = null } = {}) {
  const runList = Array.isArray(runs) ? runs : [];
  const outboxList = Array.isArray(outbox) ? outbox : [];
  const liveRun = pickLiveRun(runList);
  const steps = Array.isArray(activeRunDetail?.steps) ? activeRunDetail.steps : [];
  const activeStep = steps.find((s) => s.status === "running" || s.status === "waiting" || s.status === "fault")
    ?? steps.at(-1)
    ?? null;
  const currentStepName = activeStep?.node || activeStep?.name || liveRun?.step || "";
  const model = activeStep?.model || liveRun?.model || buildModel || "none";
  const pendingDrafts = outboxList.filter((o) => PENDING_OUTBOX_STATES.has(o.state));
  const ref = task?.primary_ref ?? null;
  const runCost = Number.isFinite(activeRunDetail?.run?.cost_usd)
    ? activeRunDetail.run.cost_usd
    : (Number.isFinite(liveRun?.cost_usd) ? liveRun.cost_usd : null);
  return {
    state: canonicalState(task),
    fault: isFaultTask(task),
    needsYou: taskNeedsYou(task),
    external: ref
      ? {
          tracker: ref.system || "",
          key: ref.key || "",
          state: ref.ext_state || "open",
          fetchedAt: ref.fetched_at || ref.remote_updated || "",
          url: safeLink(ref.url),
        }
      : null,
    sync: syncWord(task, outboxList),
    pendingDrafts,
    project: task?.project || "",
    repo: task?.repo || "",
    priority: formatPriority(task?.priority),
    line: task?.line || "none",
    owner: ownerLabel(task?.owner),
    model,
    modelSub: liveRun ? [currentStepName, `run ${shortRunId(liveRun.id)}`].filter(Boolean).join(" · ") : "",
    runCost,
    hasRun: Boolean(liveRun),
    daySpend,
    dayBudget,
    estimate: formatEstimate(task?.estimate) || "none",
    labels: taskLabels(task),
    source: sourceName(task),
    sourceKey: sourceKey(task),
    runs: runList,
    updated: task?.updated || "",
    created: task?.created || "",
  };
}

function externalUrlFor(task, sources, intake) {
  const candidates = [
    task?.primary_ref?.url,
    ...(Array.isArray(sources) ? sources.map((s) => s?.url || s?.ref_detail?.url) : []),
    intake?.item?.origin_url,
  ];
  for (const raw of candidates) {
    const clean = safeLink(raw);
    if (clean) return clean;
  }
  return null;
}

export function openTaskExternalLink(task = taskScreenState.peek().task, sources = taskScreenState.peek().sources, intake = taskScreenState.peek().intake) {
  const href = externalUrlFor(task, sources, intake);
  if (!href) {
    notice.value = "No external link on this task";
    return false;
  }
  globalThis.open?.(href, "_blank", "noopener,noreferrer");
  return true;
}

export function copyTaskId(task = taskScreenState.peek().task) {
  const id = task?.id || taskScreenState.peek().id;
  if (!id) return false;
  const link = globalThis.location ? `${location.origin}${location.pathname}${taskHash(id)}` : taskHash(id);
  const text = `${id} ${link}`;
  if (globalThis.navigator?.clipboard?.writeText) {
    navigator.clipboard.writeText(id).catch(() => {});
  }
  notice.value = `Copied ${id}`;
  return text;
}

export function navigateBackToBoard(task = taskScreenState.peek().task) {
  const project = task?.project || "";
  const boardId = project || "all";
  if (task?.id) {
    const ui = boardUiState.peek();
    boardUiState.value = {
      ...ui,
      selectedByBoard: {
        ...ui.selectedByBoard,
        [boardId]: task.id,
        all: task.id,
        "open-work": task.id,
      },
    };
  }
  const target = project ? `#board/${encodeURIComponent(project)}` : "#board";
  if (globalThis.location) location.hash = target;
  return target;
}

async function readJson(url, signal) {
  const response = await webFetch(url, { cache: "no-store", signal });
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    return { error: { status: response.status, message: body?.detail ?? body?.error ?? `HTTP ${response.status}` } };
  }
  return { data: body };
}

async function loadMetaOnce(signal) {
  if (metaLoaded) return;
  metaLoaded = true;
  const routes = taskRoutes("");
  const [settingsRes, insightsRes, costRes] = await Promise.all([
    readJson(routes.settings, signal).catch(() => null),
    readJson(routes.insights, signal).catch(() => null),
    readJson(routes.costByDay, signal).catch(() => null),
  ]);
  if (signal?.aborted) return;
  const roles = settingsRes?.data?.settings?.roles ?? settingsRes?.data?.roles ?? [];
  const buildRole = Array.isArray(roles) ? roles.find((r) => r?.role === "build") : null;
  const buildModel = buildRole?.model || settingsRes?.data?.settings?.models?.build || "";
  const budgetDaily = insightsRes?.data?.budgetDailyUsd;
  const groups = costRes?.data?.series?.groups;
  const todayCost = Array.isArray(groups) && groups.length ? Number(groups.at(-1)?.cost_usd) : null;
  patchUi({
    buildModel,
    dayBudget: Number.isFinite(budgetDaily) ? budgetDaily : null,
    daySpend: Number.isFinite(todayCost) ? todayCost : null,
  });
}

export async function loadSiblings() {
  siblingsController?.abort();
  const controller = siblingsController = new AbortController();
  const routes = taskRoutes("");
  try {
    const res = await readJson(routes.allTasks, controller.signal);
    if (controller.signal.aborted) return;
    if (res.error) {
      patchUi({ siblingsError: res.error, siblingsLoaded: true });
      return;
    }
    const list = Array.isArray(res.data?.tasks) ? res.data.tasks : [];
    patchUi({ siblings: list, siblingsLoaded: true, siblingsError: null });
  } catch (error) {
    if (!controller.signal.aborted) {
      patchUi({ siblingsError: { status: null, message: error?.message || "Network error" }, siblingsLoaded: true });
    }
  }
}

export async function loadTaskScreen(id, { silent = false } = {}) {
  const cleanId = String(id ?? "").trim();
  if (!cleanId) return;
  loadController?.abort();
  const controller = loadController = new AbortController();
  const seq = ++loadSeq;
  const routes = taskRoutes(cleanId);
  if (!silent && taskScreenState.peek().id !== cleanId) {
    patchScreen({
      id: cleanId,
      task: null,
      sources: [],
      runs: [],
      children: [],
      comments: [],
      outbox: [],
      intake: null,
      activeRunDetail: null,
      loaded: false,
      error: null,
    });
    patchUi({ waterfallSummary: null });
  }
  try {
    const [screenRes, outboxRes] = await Promise.all([
      readJson(routes.screen, controller.signal),
      readJson(routes.outbox(cleanId), controller.signal).catch(() => ({ data: { items: [] } })),
    ]);
    if (controller.signal.aborted || seq !== loadSeq) return;
    if (screenRes.error) {
      patchScreen({ id: cleanId, loaded: true, error: screenRes.error });
      return;
    }
    const payload = screenRes.data ?? {};
    const taskObj = payload.task ?? null;
    const sources = Array.isArray(payload.sources) ? payload.sources : [];
    const runs = Array.isArray(payload.runs) ? payload.runs : [];
    const children = Array.isArray(payload.children) ? payload.children : [];
    const comments = Array.isArray(payload.comments) ? payload.comments : [];
    const outbox = Array.isArray(outboxRes?.data?.items) ? outboxRes.data.items : [];

    patchScreen({
      id: taskObj?.id || cleanId,
      task: taskObj,
      sources,
      runs,
      children,
      comments,
      outbox,
      loaded: true,
      error: null,
    });

    const intakeId = Array.isArray(taskObj?.intake) && taskObj.intake.length ? taskObj.intake[0]
      : sources.find((s) => s?.intake_item)?.intake_item || "";
    const liveRun = pickLiveRun(runs);

    const followUps = [loadMetaOnce(controller.signal)];
    if (intakeId) {
      followUps.push(
        readJson(routes.intake(intakeId), controller.signal)
          .then((res) => {
            if (!controller.signal.aborted && seq === loadSeq && res.data?.item) {
              patchScreen({ intake: res.data });
            }
          })
          .catch(() => {}),
      );
    } else if (taskScreenState.peek().intake) {
      patchScreen({ intake: null });
    }
    if (liveRun?.id) {
      followUps.push(
        readJson(`/api/v1/runs/${encodeURIComponent(liveRun.id)}`, controller.signal)
          .then((res) => {
            if (!controller.signal.aborted && seq === loadSeq && res.data?.run) {
              patchScreen({ activeRunDetail: res.data });
            }
          })
          .catch(() => {}),
      );
    }
    await Promise.all(followUps);
  } catch (error) {
    if (!controller.signal.aborted && seq === loadSeq) {
      patchScreen({ id: cleanId, loaded: true, error: { status: null, message: error?.message || "Network error" } });
    }
  }
}

function taskMatchesEvent(event, currentId) {
  if (!currentId) return false;
  const sub = String(event?.subject || "");
  if (sub === `task:${currentId}`) return true;
  if (/^T-\d+$/i.test(currentId) && sub === `task:${currentId.slice(2)}`) return true;
  const d = event?.data ?? {};
  if (d.id === currentId || d.task === currentId || d.task_id === currentId) return true;
  if (/^T-\d+$/i.test(currentId) && String(d.task_id ?? "") === currentId.slice(2)) return true;
  return false;
}

function scheduleRefresh(id) {
  if (!id) return;
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(() => {
    refreshTimer = null;
    if (taskScreenState.peek().id === id) loadTaskScreen(id, { silent: true });
  }, 120);
}

function ensureLiveSync() {
  if (taskLiveUnsub) return;
  taskLiveUnsub = onStreamEvent((event) => {
    const cur = taskScreenState.peek();
    const ui = taskUiState.peek();
    if (event.kind === "reset") {
      loadSiblings();
      if (cur.id) loadTaskScreen(cur.id, { silent: true });
      return;
    }
    if (event.kind === "task.created" || event.kind === "task.changed") {
      const patch = boardTask(event);
      if (patch?.id && ui.siblings.length) {
        const exists = ui.siblings.some((t) => t.id === patch.id);
        const nextSibs = exists
          ? ui.siblings.map((t) => (t.id === patch.id ? { ...t, ...patch } : t))
          : [patch, ...ui.siblings];
        patchUi({ siblings: nextSibs });
      }
      if (taskMatchesEvent(event, cur.id)) {
        if (patch && cur.task && (!cur.task.version || !patch.version || patch.version >= cur.task.version)) {
          patchScreen({ task: { ...cur.task, ...patch } });
        }
        scheduleRefresh(cur.id);
      }
      return;
    }
    if (event.kind === "ref.changed" || event.kind === "comment.changed" || event.kind.startsWith("outbox.")) {
      if (cur.id && (taskMatchesEvent(event, cur.id) || event.kind.startsWith("outbox.") || event.kind === "ref.changed")) {
        scheduleRefresh(cur.id);
      }
      return;
    }
    if (event.kind.startsWith("run.") || event.kind.startsWith("step.")) {
      const runId = event.data?.run || event.data?.run_id || event.data?.id
        || (typeof event.subject === "string" && event.subject.startsWith("run:") ? event.subject.slice(4) : "")
        || (typeof event.subject === "string" && event.subject.startsWith("step:") ? event.subject.slice(5).split("/")[0] : "");
      if (cur.id && (cur.runs.some((r) => r.id === runId) || taskMatchesEvent(event, cur.id))) {
        scheduleRefresh(cur.id);
      }
    }
  });
}

function currentTabContext() {
  const s = taskScreenState.peek();
  const ui = taskUiState.peek();
  return {
    id: s.id,
    task: s.task,
    sources: s.sources,
    runs: s.runs,
    children: s.children,
    comments: s.comments,
    outbox: s.outbox,
    intake: s.intake,
    activeRunDetail: s.activeRunDetail,
    tab: ui.tab,
    setTab: setTaskTab,
    refresh: () => loadTaskScreen(s.id, { silent: true }),
  };
}

function handleWaitboxApprove(firstOpen) {
  if (!firstOpen) {
    setTaskTab("outbox");
    return;
  }
  if (approveOutboxHandler) {
    approveOutboxHandler(firstOpen, currentTabContext());
  } else {
    setTaskTab("outbox");
  }
}

function renderStateBadge(task) {
  const st = canonicalState(task);
  if (isFaultTask(task)) return html`<span class="chip fault">▲ FAULT</span>`;
  if (st === "needs-you") return html`<span class="chip ny">◆ NEEDS YOU</span>`;
  if (st === "running") return html`<span class="task-st run">● RUNNING</span>`;
  if (st === "review") return html`<span class="task-st review">● REVIEW</span>`;
  if (st === "done") return html`<span class="task-st ok">✓ DONE</span>`;
  if (st === "intake") return html`<span class="task-st idle">○ INTAKE</span>`;
  return html`<span class="task-st idle">○ READY</span>`;
}

function renderRunStateBadge(status) {
  const st = String(status || "").toLowerCase();
  if (st === "running") return html`<span class="task-st run">● RUNNING</span>`;
  if (st === "waiting" || st === "needs-info") return html`<span class="chip ny">◆ NEEDS YOU</span>`;
  if (st === "failed" || st === "interrupted" || st === "fault") return html`<span class="task-st fault">▲ FAULT</span>`;
  if (st === "done" || st === "merged" || st === "pr") return html`<span class="task-st ok">✓ DONE</span>`;
  return html`<span class="task-st idle">○ ${st.toUpperCase() || "QUEUED"}</span>`;
}

function renderInlineCode(text) {
  const parts = String(text ?? "").split(/(`[^`]+`)/g);
  return parts.map((part, idx) => (part.startsWith("`") && part.endsWith("`") && part.length > 2
    ? html`<code key=${idx} class="task-code">${part.slice(1, -1)}</code>`
    : part));
}

function renderTaskBody(body) {
  const trimmed = String(body ?? "").trim();
  if (!trimmed) {
    return html`<p class="muted task-empty-body">No description; the source below is the spec.</p>`;
  }
  const blocks = [];
  const lines = trimmed.split(/\r?\n/);
  let listItems = [];
  let paraLines = [];

  const flushPara = () => {
    if (!paraLines.length) return;
    blocks.push({ kind: "p", text: paraLines.join(" ") });
    paraLines = [];
  };
  const flushList = () => {
    if (!listItems.length) return;
    blocks.push({ kind: "ul", items: listItems });
    listItems = [];
  };

  for (const line of lines) {
    const bullet = /^\s*[-*]\s+(.+)$/.exec(line);
    if (bullet) {
      flushPara();
      listItems.push(bullet[1]);
    } else if (!line.trim()) {
      flushPara();
      flushList();
    } else {
      flushList();
      paraLines.push(line.trim());
    }
  }
  flushPara();
  flushList();

  return html`<div class="task-para">${blocks.map((block, idx) => (block.kind === "ul"
    ? html`<ul key=${idx} class="task-ul">${block.items.map((item, j) => html`<li key=${j}>${renderInlineCode(item)}</li>`)}</ul>`
    : html`<p key=${idx}>${renderInlineCode(block.text)}</p>`))}</div>`;
}

function extractIntakeQuote(intake, task) {
  const item = intake?.item;
  const candidates = Array.isArray(intake?.candidates) ? intake.candidates : [];
  const cand = candidates.find((c) => c.task_id === task?.id) ?? candidates[0] ?? null;
  let quote = "";
  if (cand && item?.raw && Number.isInteger(cand.quote_start) && Number.isInteger(cand.quote_end) && cand.quote_end > cand.quote_start) {
    quote = item.raw.slice(cand.quote_start, cand.quote_end).trim();
  }
  if (!quote) quote = cand?.title || item?.raw?.trim() || item?.title || task?.title || "";
  const fields = cand?.fields && typeof cand.fields === "object" ? cand.fields : {};
  return { item, cand, quote, fields };
}

function renderSourceSection(task, sources, intake) {
  if (intake?.item) {
    const { item, quote, fields } = extractIntakeQuote(intake, task);
    const fieldEntries = Object.entries(fields).filter(([, v]) => v != null && String(v).trim() !== "");
    const attribution = [item.author, item.source, formatStamp(item.received)].filter(Boolean).join(" · ");
    return html`<section class="task-sec" aria-label="Source">
      <div class="task-sec-lbl">Source · <a class="task-link" href=${`#intake/${encodeURIComponent(item.id)}`}>${item.id}</a></div>
      <div class="task-source-grid">
        <div class="task-panel task-pad">
          <blockquote class="task-quote">“${quote}”</blockquote>
          ${attribution ? html`<div class="task-source-attr mono muted">${attribution}</div>` : null}
        </div>
        <div class="task-panel task-pad">
          <div class="task-sec-lbl">Extracted fields</div>
          ${fieldEntries.length
            ? html`<dl class="task-kv">${fieldEntries.map(([k, v]) => html`<dt key=${`k-${k}`} class="task-kv-k">${k}</dt>
                <dd key=${`v-${k}`} class="task-kv-v mono">${Array.isArray(v) ? v.join(", ") : String(v)}</dd>`)}</dl>`
            : html`<p class="muted task-note">No extracted fields recorded.</p>`}
        </div>
      </div>
    </section>`;
  }
  const ref = task?.primary_ref ?? sources?.[0]?.ref_detail ?? sources?.[0] ?? null;
  const label = ref ? `${ref.system || "external"} ${ref.key || ""}`.trim() : sourceName(task);
  const keyText = sourceKey(task) || ref?.key || "";
  const href = externalUrlFor(task, sources, intake);
  return html`<section class="task-sec" aria-label="Source">
    <div class="task-sec-lbl">Source</div>
    <div class="task-panel task-pad">
      <blockquote class="task-quote task-quote-compact">${label}: “${task?.title || task?.id || ""}”</blockquote>
      <div class="task-source-attr mono muted">
        ${keyText}
        ${href ? html` · <a class="task-link" href=${href} target="_blank" rel="noopener noreferrer">Open external link</a>` : null}
      </div>
    </div>
  </section>`;
}

function renderPropertiesPanel(props, task, inboxItems) {
  const nyKind = needsYouKind(task, inboxItems);
  const showNyChip = props.needsYou && !props.fault && props.state !== "needs-you";
  const showKindChip = props.needsYou && !props.fault && nyKind && nyKind !== "you";
  const budgetSub = props.daySpend != null && props.dayBudget != null
    ? `day ${money(props.daySpend)} of ${money(props.dayBudget)}`
    : props.dayBudget != null
      ? `day budget ${money(props.dayBudget)}`
      : "";

  return html`<div class="task-props">
    <div class="task-props-head">Properties</div>
    <div class="task-prop">
      <span class="task-prop-lbl">Internal</span>
      <span class="task-prop-val">
        ${renderStateBadge(task)}
        ${showNyChip ? html` <span class="chip ny">◆ ${nyKind ? nyKind.toUpperCase() : "NEEDS YOU"}</span>` : null}
        ${!showNyChip && showKindChip ? html` <span class="chip ny">◆ ${nyKind.toUpperCase()}</span>` : null}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">External</span>
      <span class="task-prop-val">
        ${props.external
          ? html`<span class="mono">${props.external.tracker} ${props.external.key}</span>
              <span class="task-prop-sub">${props.external.state}${props.external.fetchedAt ? ` · fetched ${formatHm(props.external.fetchedAt)}` : ""}</span>`
          : html`<span class="muted">local only</span>`}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Sync</span>
      <span class="task-prop-val">
        <span class="mono">${props.sync}</span>
        ${props.pendingDrafts.length
          ? html`<span class="task-prop-sub">${props.pendingDrafts.map((o, i) => html`${i > 0 ? " · " : ""}<a key=${o.id} class="task-link" href=${outboxHash(o.id)}>${o.id}</a> ${o.state}`)}</span>`
          : null}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Project</span>
      <span class="task-prop-val mono">
        ${props.project
          ? html`<a class="task-link" href=${`#board/${encodeURIComponent(props.project)}`} onClick=${(e) => { e.preventDefault(); navigateBackToBoard(task); }}>${props.project}</a>`
          : (props.repo || "none")}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Priority</span>
      <span class="task-prop-val mono">${props.priority}</span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Line</span>
      <span class="task-prop-val mono">${props.line}</span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Owner</span>
      <span class="task-prop-val mono">${props.owner}</span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Model</span>
      <span class="task-prop-val">
        <span class="mono">${props.model}</span>
        ${props.modelSub ? html`<span class="task-prop-sub">${props.modelSub}</span>` : null}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Budget</span>
      <span class="task-prop-val">
        ${props.hasRun
          ? html`<span class="mono">${props.runCost != null ? `${money(props.runCost)} this run` : "run recorded"}</span>`
          : html`<span class="mono muted">no run yet</span>`}
        ${budgetSub ? html`<span class="task-prop-sub">${budgetSub}</span>` : null}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Estimate</span>
      <span class="task-prop-val mono">${props.estimate}</span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Labels</span>
      <span class="task-prop-val">
        ${props.labels.length
          ? html`<span class="task-labels">${props.labels.map((lbl) => html`<span key=${lbl} class="chip plain">${lbl}</span>`)}</span>`
          : html`<span class="mono">none</span>`}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Source</span>
      <span class="task-prop-val">
        <span class="mono">${props.source}</span>
        ${props.sourceKey ? html`<span class="task-prop-sub">${props.sourceKey}</span>` : null}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Runs</span>
      <span class="task-prop-val">
        ${props.runs.length
          ? html`<span class="task-prop-runs">${props.runs.map((r) => html`<span key=${r.id} class="task-prop-run">
              <a class="task-link mono" href=${runHash(r.id)}>${shortRunId(r.id)}</a>
              ${renderRunStateBadge(r.status)}
            </span>`)}</span>`
          : html`<span class="mono">none</span>`}
      </span>
    </div>
    <div class="task-prop">
      <span class="task-prop-lbl">Updated</span>
      <span class="task-prop-val">
        <span class="mono">${formatStamp(props.updated) || "—"}</span>
        ${props.created ? html`<span class="task-prop-sub">created ${formatStamp(props.created)}</span>` : null}
      </span>
    </div>
  </div>`;
}

function menuChoice(label, checked, onClick, count) {
  return html`<button type="button" role="menuitemcheckbox" aria-checked=${checked} onClick=${onClick}>
    <span>${checked ? "✓" : "　"} ${label}</span>
    ${count == null ? null : html`<b>${count}</b>`}
  </button>`;
}

function buildTaskHints() {
  const s = taskScreenState.peek();
  const ui = taskUiState.peek();
  const waiting = s.outbox.filter((o) => WAITING_OUTBOX_STATES.has(o.state));
  const out = [];
  if (waiting.length && ui.tab !== "outbox") out.push([["Cmd Enter"], "approve and send"]);
  if (ui.tab === "activity") {
    out.push([["Enter"], "expand"], [["i"], "note"]);
  }
  out.push([["j", "k"], "move"], [["h", "l"], "pane"], [["gt", "gT"], "tab"], [["-"], "up"], [["gx"], "link"], [["y"], "copy"]);
  return out;
}

export class TaskQueue extends Component {
  componentDidMount() {
    startBoardSidebarSync();
    ensureLiveSync();
    loadSiblings();
    this.syncSelection();
  }

  componentDidUpdate() {
    this.syncSelection();
  }

  syncSelection() {
    const { route } = this.props;
    const requestedId = route?.path?.[0] || "";
    const ui = taskUiState.peek();
    const allTasks = ui.siblings.length ? ui.siblings : allBoardState.peek().tasks;
    if (!requestedId && allTasks.length && globalThis.location) {
      const defId = resolveDefaultTaskId(allTasks);
      if (defId) {
        location.hash = taskHash(defId);
        return;
      }
    }
    const host = this.base;
    if (!host) return;
    host.uiContext = () => ({
      openLink: () => openTaskExternalLink(),
      copy: () => copyTaskId(),
      up: () => navigateBackToBoard(),
      hints: buildTaskHints(),
      submit: () => {
        if (taskUiState.peek().tab === "outbox") {
          document.querySelector('[data-list="task-outbox"]')?.uiContext?.()?.submit?.();
          return;
        }
        const s = taskScreenState.peek();
        const waiting = s.outbox.filter((o) => WAITING_OUTBOX_STATES.has(o.state));
        if (waiting.length) {
          handleWaitboxApprove(waiting[0]);
        }
      },
    });
    syncList(host);
    if (requestedId && pane.peek() !== "focus") {
      const cur = host.querySelector(`[data-row][data-item="${CSS?.escape ? CSS.escape(requestedId) : requestedId}"]`);
      if (cur) selectItem("task-siblings", requestedId, pane.peek() || "queue");
    }
  }

  render({ route, retry }) {
    const ui = taskUiState.value;
    const screen = taskScreenState.value;
    const boardTasks = allBoardState.value.tasks;
    const allTasks = ui.siblings.length ? ui.siblings : boardTasks;
    const requestedId = route?.path?.[0] || screen.id || "";
    const currentTask = screen.task ?? allTasks.find((t) => t.id === requestedId) ?? null;

    if (!ui.siblingsLoaded && !allTasks.length) {
      return html`<div class="task-list-shell"><${Loading} what="tasks" /></div>`;
    }
    if (ui.siblingsError && !allTasks.length) {
      return html`<div class="task-list-shell"><${Fault} what="Tasks" fault=${ui.siblingsError} retry=${() => { loadSiblings(); retry?.(); }} /></div>`;
    }

    const { scoped, filtered } = filterAndSortSiblings(allTasks, currentTask, {
      filters: ui.filters,
      sort: ui.sort,
      query: ui.query,
    });
    const mineCount = scoped.filter((t) => isHumanOwner(t.owner)).length;
    const nyCount = scoped.filter((t) => taskNeedsYou(t)).length;
    const groups = STATES.map((st) => [st, filtered.filter((t) => canonicalState(t) === st)]).filter(([, rows]) => rows.length > 0);
    const activeFilters = [
      ui.filters.includes("mine") ? ["mine", "Mine"] : null,
      ui.filters.includes("ny") ? ["ny", "◆ Needs you"] : null,
    ].filter(Boolean);

    return html`<div class="task-list-shell" data-list="task-siblings" data-up="#board">
      <div class="ui-list-header task-list-header">
        <${Menu} label="Filter" title="Filter tasks">${() => [
          menuChoice("Mine", ui.filters.includes("mine"), () => toggleTaskFilter("mine"), mineCount),
          menuChoice("◆ Needs you", ui.filters.includes("ny"), () => toggleTaskFilter("ny"), nyCount),
        ]}<//>
        ${activeFilters.length ? html`<div class="ui-list-chips">${activeFilters.map(([id, label]) => html`
          <button key=${id} type="button" class="ui-list-chip" title=${`Remove ${label}`} onClick=${() => toggleTaskFilter(id)}>
            <span>${label}</span><span aria-hidden="true">×</span>
          </button>`)}</div>` : null}
        <input type="search" data-search="" aria-label="Search tasks" placeholder="/ search"
          value=${ui.query} spellcheck="false" autoComplete="off"
          onInput=${(e) => setTaskQuery(e.currentTarget.value)} />
        <span class="ui-list-count" title=${`${filtered.length} of ${scoped.length}`}>${filtered.length}/${scoped.length}</span>
        <${Menu} label="⇅" title=${`Sort: ${ui.sort === "priority" ? "Priority" : "State"}`}>${(close) => [
          menuChoice("State", ui.sort === "state", () => { setTaskSort("state"); close(); }),
          menuChoice("Priority", ui.sort === "priority", () => { setTaskSort("priority"); close(); }),
        ]}<//>
      </div>
      <div class="task-list-scroll">
        ${groups.length ? groups.map(([st, rows]) => {
          const parts = (STATE_LABELS[st] || st).split(" ");
          const glyph = parts[0];
          const label = parts.slice(1).join(" ") || STATE_NAMES[st] || st;
          return html`<section key=${st} class="task-grp-sec">
            <div class="task-grp-h" title=${`${label}: ${rows.length}`}>
              <span class=${`task-grp-lbl${st === "needs-you" ? " ny" : ""}`}>
                <span aria-hidden="true">${glyph}</span> ${label}
              </span>
              <span class="task-grp-n mono muted">${rows.length}</span>
            </div>
            ${rows.map((t) => {
              const selected = t.id === requestedId;
              const ny = taskNeedsYou(t);
              const fault = isFaultTask(t);
              const sync = syncGlyph(t);
              return html`<a key=${t.id} class=${`task-sib-row${selected ? " sel" : ""}`}
                data-row="" data-item=${t.id} href=${taskHash(t.id)}
                aria-current=${selected ? "page" : undefined}
                title=${`${t.id} ${t.title || ""}`}>
                <span class=${`task-sib-mark${fault ? " fault" : ny ? " ny" : ""}`} aria-hidden="true">${fault ? "▲" : ny ? "◆" : ""}</span>
                <span class="task-sib-id mono">${t.id}</span>
                <span class="task-sib-title">${t.title || t.id}</span>
                ${sync ? html`<span class="task-sib-sync mono" title=${taskSyncState(t)}>${sync}</span>` : null}
              </a>`;
            })}
          </section>`;
        }) : html`<${Empty} what=${ui.query || ui.filters.length ? "No matching tasks." : "No tasks in this project."} />`}
      </div>
    </div>`;
  }
}

export class TaskFocus extends Component {
  componentDidMount() {
    ensureLiveSync();
    this.syncRoute();
    this.wireContext();
  }

  componentDidUpdate(prevProps) {
    if (prevProps.route?.path?.[0] !== this.props.route?.path?.[0]) {
      this.syncRoute();
    }
    this.wireContext();
  }

  syncRoute() {
    const id = this.props.route?.path?.[0] || "";
    if (id && taskScreenState.peek().id !== id) {
      loadTaskScreen(id);
    }
  }

  wireContext() {
    const host = this.base;
    if (!host) return;
    const task = taskScreenState.peek().task;
    const project = task?.project || "";
    host.dataset.up = project ? `#board/${encodeURIComponent(project)}` : "#board";
    host.uiContext = () => ({
      openLink: () => openTaskExternalLink(),
      copy: () => copyTaskId(),
      up: () => navigateBackToBoard(),
      hints: buildTaskHints(),
      submit: () => {
        if (taskUiState.peek().tab === "outbox") {
          document.querySelector('[data-list="task-outbox"]')?.uiContext?.()?.submit?.();
          return;
        }
        const s = taskScreenState.peek();
        const waiting = s.outbox.filter((o) => WAITING_OUTBOX_STATES.has(o.state));
        if (waiting.length) {
          handleWaitboxApprove(waiting[0]);
        }
      },
    });
  }

  render({ route, now, retry }) {
    const requestedId = route?.path?.[0] || "";
    const screen = taskScreenState.value;
    const ui = taskUiState.value;
    const inboxItems = inboxState.value.items;

    if (!requestedId) {
      return html`<div class="task-empty-pane"><${Loading} what="task" /></div>`;
    }
    if (!screen.loaded || (screen.id !== requestedId && !screen.task)) {
      return html`<div class="task-empty-pane"><${Loading} what=${`task ${requestedId}`} /></div>`;
    }
    if (screen.error && !screen.task) {
      return html`<div class="task-empty-pane"><${Fault} what=${`Task ${requestedId}`} fault=${screen.error} retry=${() => { loadTaskScreen(requestedId); retry?.(); }} /></div>`;
    }
    const task = screen.task;
    if (!task) {
      return html`<div class="task-empty-pane"><${Empty} what=${`Task ${requestedId} not found.`} /></div>`;
    }

    const runs = screen.runs;
    const outbox = screen.outbox;
    const waiting = outbox.filter((o) => WAITING_OUTBOX_STATES.has(o.state));
    const firstWaiting = waiting[0] ?? null;
    const activeTab = ui.tab;
    const tabCtx = {
      id: task.id,
      task,
      sources: screen.sources,
      runs,
      children: screen.children,
      comments: screen.comments,
      outbox,
      intake: screen.intake,
      activeRunDetail: screen.activeRunDetail,
      now,
      tab: activeTab,
      setTab: setTaskTab,
      refresh: () => loadTaskScreen(task.id, { silent: true }),
    };

    const activityReg = taskTabsRegistry.get("activity");
    const runsReg = taskTabsRegistry.get("runs");
    const outboxReg = taskTabsRegistry.get("outbox");
    const activityCount = activityReg?.count ? activityReg.count(tabCtx) : screen.comments.length;
    const runsCount = runsReg?.count ? runsReg.count(tabCtx) : runs.length;
    const outboxCount = outboxReg?.count ? outboxReg.count(tabCtx) : outbox.length;

    const tabs = [
      { id: "overview", label: "Overview", count: null },
      { id: "activity", label: "Activity", count: activityCount },
      { id: "runs", label: "Runs", count: runsCount },
      { id: "outbox", label: "Outbox", count: outboxCount },
    ];

    const liveRun = pickLiveRun(runs);
    const props = buildTaskProperties(task, runs, outbox, {
      activeRunDetail: screen.activeRunDetail,
      buildModel: ui.buildModel,
      daySpend: ui.daySpend,
      dayBudget: ui.dayBudget,
    });
    const wfSummary = ui.waterfallSummary;
    const liveRunView = liveRun
      ? {
          id: liveRun.id,
          detail: { run: screen.activeRunDetail?.run?.id === liveRun.id ? screen.activeRunDetail.run : liveRun },
          events: [],
        }
      : null;

    let tabBody;
    if (activeTab === "overview") {
      const estLabel = formatEstimate(task.estimate);
      const stepLabel = wfSummary?.stepName && wfSummary?.stepCount
        ? `${wfSummary.stepName} ${wfSummary.stepIndex} of ${wfSummary.stepCount}`
        : (liveRun?.step || "");
      tabBody = html`<div class="task-overview">
        ${liveRun ? html`<section class="task-sec task-sec-first" aria-label="Live run">
          <div class="task-sec-lbl">
            Live run · <a class="task-link" href=${runHash(liveRun.id)}>${shortRunId(liveRun.id)}</a>
            ${stepLabel ? ` · ${stepLabel}` : ""}
            ${estLabel ? ` · ${estLabel}` : ""}
          </div>
          <div class="task-wf-wrap">
            <${RunWaterfall}
              runId=${liveRun.id}
              view=${liveRunView}
              now=${now}
              compact=${true}
              onSummary=${(summary) => patchUi({ waterfallSummary: summary })} />
          </div>
        </section>` : null}
        <section class=${`task-sec${liveRun ? "" : " task-sec-first"}`} aria-label="Description">
          <div class="task-sec-lbl">Description</div>
          ${renderTaskBody(task.body)}
        </section>
        ${renderSourceSection(task, screen.sources, screen.intake)}
      </div>`;
    } else if (activeTab === "activity") {
      tabBody = activityReg?.render
        ? activityReg.render(tabCtx)
        : html`<div class="task-empty-tab"><${Empty} what="No activity recorded for this task." /></div>`;
    } else if (activeTab === "runs") {
      tabBody = runsReg?.render
        ? runsReg.render(tabCtx)
        : html`<div class="task-empty-tab">
            ${runs.length
              ? html`<div class="task-panel">${runs.map((r) => html`<a key=${r.id} class="task-simple-row" href=${runHash(r.id)}>
                  ${renderRunStateBadge(r.status)}
                  <span class="mono">${shortRunId(r.id)}</span>
                  <span class="muted mono">${r.adw || r.kind || ""}</span>
                  <span class="task-spacer"></span>
                  <span class="muted mono">${r.cost_usd != null ? money(r.cost_usd) : ""}</span>
                </a>`)}</div>`
              : html`<${Empty} what="No runs recorded for this task." />`}
          </div>`;
    } else {
      tabBody = outboxReg?.render
        ? outboxReg.render(tabCtx)
        : html`<div class="task-empty-tab">
            ${outbox.length
              ? html`<div class="task-panel">${outbox.map((o) => html`<a key=${o.id} class="task-simple-row" href=${outboxHash(o.id)}>
                  <span class="mono">${o.id}</span>
                  <span class="chip plain">${o.state}</span>
                  <span class="task-ell">${o.plain_summary || o.summary || `${o.kind} to ${o.object}`}</span>
                </a>`)}</div>`
              : html`<${Empty} what="No outbox drafts for this task." />`}
          </div>`;
    }

    const sync = syncGlyph(task);
    const projectLabel = task.project || task.repo || "Board";
    const propsNode = renderPropertiesPanel(props, task, inboxItems);

    return html`<div class="task-focus-layout" data-task-id=${task.id}>
      <div class="task-main">
        <header class="task-head">
          <div class="task-meta">
            <a class="task-link" href=${task.project ? `#board/${encodeURIComponent(task.project)}` : "#board"}
              onClick=${(e) => { e.preventDefault(); navigateBackToBoard(task); }}>${projectLabel}</a>
            <span aria-hidden="true">›</span>
            <span class="mono">${task.id}</span>
            <span>${externalShort(task)}</span>
            <span class="task-spacer"></span>
            ${renderStateBadge(task)}
            ${sync ? html`<span class="task-sync mono" title=${props.sync}>${sync}</span>` : null}
          </div>
          <h2 class="task-title">${task.title || task.id}</h2>
          ${waiting.length && activeTab !== "outbox" ? html`<div class="task-waitbox" data-waitbox="">
            <div class="task-waitbox-row">
              <span class="chip ny">◆ ${waiting.length} WAIT${waiting.length === 1 ? "S" : ""} ON YOU</span>
              <span class="mono muted task-ell task-waitbox-text">
                ${firstWaiting.id} ${firstWaiting.kind} to ${firstWaiting.object}${waiting.length > 1 ? ` and ${waiting.length - 1} more` : ""}
              </span>
              <button type="button" class="task-btn" data-primary-candidate="" onClick=${() => handleWaitboxApprove(firstWaiting)}>
                Approve and send <kbd>⌘↵</kbd>
              </button>
              <button type="button" class="task-btn" onClick=${() => setTaskTab("outbox")}>Open drafts</button>
            </div>
          </div>` : null}
          <div class="task-tabs" role="tablist" aria-label="Task sections">
            ${tabs.map((t) => html`<button key=${t.id} type="button" role="tab"
              aria-selected=${activeTab === t.id ? "true" : "false"}
              data-tab=${t.id}
              class=${`task-tab${activeTab === t.id ? " sel" : ""}`}
              onClick=${() => setTaskTab(t.id)}>
              <span>${t.label}</span>
              ${t.count != null ? html`<span class="task-tab-n mono">${t.count}</span>` : null}
            </button>`)}
            <span class="task-tab-hint"><kbd>gT</kbd><kbd>gt</kbd> tab</span>
          </div>
        </header>
        <div class="task-body">
          <div class="task-body-inner">
            ${tabBody}
            <div class="task-props-fold" aria-label="Task properties">${propsNode}</div>
          </div>
        </div>
      </div>
      <aside class="task-side" aria-label="Task properties">${propsNode}</aside>
    </div>`;
  }
}
