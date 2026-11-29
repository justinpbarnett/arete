import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { signal } from "./vendor-signals.js";
import { prompts as promptsMeta, run as runMeta } from "./ui-data.js";
import { createList, ListHeader } from "./ui-list.js";
import { pane, refreshKeybar, selectItem, syncList } from "./ui-keys.js";
import { register as registerPalette } from "./ui-palette.js";
import { onLiveEvent } from "./ui-live.js";
import { notice, staleWrite } from "./ui-notice.js";
import { webFetch } from "./ui-request.js";
import { Empty, Fault, Gate, Loading } from "./ui-states.js";
import { replaceHash } from "./ui-safe.js";
import {
  PromptEditorPanel,
  dirtyRevision,
  isPromptDirty,
  revertPromptToDefault,
  savePromptOverride,
  setUnsavedText,
  splitFrontMatter,
  unsavedText,
} from "./ui-prompt-editor.js";
import { PromptHistory, compareHeading, normalizeVersionEntries } from "./ui-prompt-history.js";
import {
  PromptChat,
  acceptProposal,
  askPromptChange,
  askRevision,
  discardProposal,
  findPendingProposals,
  isVersionConflictRun,
  promotePromptToDefault,
  tryProposal,
} from "./ui-prompt-chat.js";

const html = htm.bind(h);
const TIMEOUT_MS = 3000;
const REFRESH_MS = 5000;
const PROMPT_LIST_URL = "/api/v1/config/prompt";
const DRAFTS_URL = "/api/v1/drafts";
const PENDING_STATES = new Set(["draft", "valid", "invalid"]);
const BUILTIN_ADWS = ["feature", "patch", "repair", "revise"];
const DEFAULT_STEP_PROMPTS = {
  plan: "plan",
  patch: "patch",
  revise: "revise",
  repair: "repair",
  implement: "build",
  verify: "verify",
  review: "review",
  learn: "learn",
  document: "document",
  ci: "ci_fix",
};

export const NEW_PROMPT_NOTICE = "A new prompt needs an engine call bound to it, and config may only override a prompt the engine has";

export function notifyNewPrompt() {
  notice.value = NEW_PROMPT_NOTICE;
}

export const promptPath = (route) => (route?.path ?? []).filter(Boolean).join("/");

export function promptFileName(path, name = "") {
  const clean = String(path || "").split("/").filter(Boolean).pop();
  if (clean) return clean;
  return name ? (name.includes(".") ? name : `${name}.md`) : "";
}

export const isLocalOverride = (item) => Boolean(item?.overrides || item?.override);

export function versionLabel(item) {
  if (typeof item?.version === "string" && item.version) {
    return item.version.startsWith("v") ? item.version : `v${item.version}`;
  }
  if (Number.isInteger(item?.version)) return `v${item.version}`;
  return "";
}

export function versionNumber(item) {
  if (typeof item?.version === "number" && Number.isFinite(item.version)) return item.version;
  const match = String(item?.version ?? "").match(/\d+/);
  return match ? Number(match[0]) : 0;
}

export function normalizePromptName(value) {
  const raw = String(value ?? "").trim();
  if (!raw) return "";
  const base = raw.split("/").filter(Boolean).pop() ?? raw;
  return base.replace(/\.md$/i, "");
}

export function promptCounts(items, drafts) {
  const list = Array.isArray(items) ? items : [];
  const pendingDrafts = (Array.isArray(drafts) ? drafts : [])
    .filter((draft) => draft?.kind === "prompt" && PENDING_STATES.has(draft.state));
  return {
    total: list.length,
    overrides: list.filter(isLocalOverride).length,
    pending: pendingDrafts.length,
  };
}

function pendingByPrompt(drafts) {
  const counts = new Map();
  for (const draft of Array.isArray(drafts) ? drafts : []) {
    if (draft?.kind !== "prompt" || !PENDING_STATES.has(draft.state)) continue;
    const key = draft.name || normalizePromptName(draft.path);
    if (!key) continue;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  return counts;
}

export function matchPromptItem(items, routePath) {
  if (!routePath || !Array.isArray(items) || !items.length) return null;
  const exact = items.find((item) => item.path === routePath);
  if (exact) return exact;
  const byOverride = items.find((item) => item.overrides === routePath);
  if (byOverride) return byOverride;
  const stripped = routePath.replace(/^arete\//, "");
  const byPrefixed = items.find((item) => item.path === stripped || `arete/${item.path}` === routePath);
  if (byPrefixed) return byPrefixed;
  const nameMatch = routePath.match(/^(?:arete\/)?(?:prompts\/)?([^/]+?)(?:\.md)?$/);
  if (nameMatch) {
    const wanted = nameMatch[1];
    return items.find((item) => item.name === wanted) ?? null;
  }
  return null;
}

export function parseLoopTarget(routePath, loops = []) {
  if (!routePath) return null;
  const found = (Array.isArray(loops) ? loops : []).find(
    (item) => item.path === routePath || `arete/${item.path}` === routePath || item.path === routePath.replace(/^arete\//, ""),
  );
  if (found) {
    return {
      kind: "loop",
      name: found.name,
      file: promptFileName(found.path, "loop.toml"),
      path: found.path,
      level: found.level || "",
      item: found,
    };
  }
  const loopMatch = routePath.match(/^(arete\/)?(?:layers\/([^/]+)\/)?loops\/([^/]+)\/(.+)$/);
  if (loopMatch) {
    const [, enginePrefix, repoName, loopName, subfile] = loopMatch;
    const name = repoName ? `${repoName.replaceAll(".", "..")}.${loopName}` : loopName;
    const isScript = /\.(?:py|sh|js|mjs)$/i.test(subfile);
    return {
      kind: isScript ? "script" : "loop",
      name,
      file: subfile,
      path: routePath,
      level: enginePrefix ? "engine" : "",
      item: null,
    };
  }
  if (/^(?:arete\/)?(?:scripts|tools)\//.test(routePath) || /\.(?:py|sh|toml)$/i.test(routePath)) {
    return {
      kind: "script",
      name: "",
      file: promptFileName(routePath),
      path: routePath,
      level: "",
      item: null,
    };
  }
  return null;
}

function stepPromptMap(librarySteps) {
  const map = { ...DEFAULT_STEP_PROMPTS };
  for (const step of Array.isArray(librarySteps) ? librarySteps : []) {
    if (step?.id && step.prompt) map[step.id] = normalizePromptName(step.prompt);
  }
  return map;
}

function parseAdwTomlUses(content, stepMap) {
  const uses = [];
  if (typeof content !== "string" || !content) return uses;
  const nodeBlocks = content.split(/^\[\[node\]\]\s*$/m).slice(1);
  if (nodeBlocks.length) {
    for (const block of nodeBlocks) {
      const section = block.split(/^\[\[/m)[0];
      const stepMatch = section.match(/^\s*step\s*=\s*"([^"]+)"/m);
      const promptMatch = section.match(/^\s*prompt\s*=\s*"([^"]+)"/m);
      const idMatch = section.match(/^\s*id\s*=\s*"([^"]+)"/m);
      const promptName = promptMatch ? normalizePromptName(promptMatch[1]) : (stepMatch ? stepMap[stepMatch[1]] ?? "" : "");
      if (promptName) uses.push({ prompt: promptName, step: stepMatch?.[1] || idMatch?.[1] || "" });
    }
    return uses;
  }
  for (const match of content.matchAll(/\bdo\s*=\s*"([^"]+)"/g)) {
    const stepId = match[1];
    const promptName = stepMap[stepId] ?? "";
    if (promptName) uses.push({ prompt: promptName, step: stepId });
  }
  return uses;
}

export function extractUsedBy(adws, librarySteps = []) {
  const stepMap = stepPromptMap(librarySteps);
  const byPrompt = new Map();
  const add = (promptName, label) => {
    if (!promptName || !label) return;
    if (!byPrompt.has(promptName)) byPrompt.set(promptName, []);
    const list = byPrompt.get(promptName);
    if (!list.includes(label)) list.push(label);
  };
  for (const adw of Array.isArray(adws) ? adws : []) {
    const adwName = adw?.name || "";
    if (!adwName) continue;
    if (Array.isArray(adw.nodes)) {
      for (const node of adw.nodes) {
        const direct = node?.prompt ?? node?.config?.prompt;
        const stepId = node?.step ?? node?.do ?? node?.id ?? "";
        const promptName = direct ? normalizePromptName(direct) : (stepId ? stepMap[stepId] ?? "" : "");
        add(promptName, stepId ? `${adwName} · ${stepId}` : adwName);
      }
      continue;
    }
    for (const use of parseAdwTomlUses(adw.content, stepMap)) {
      add(use.prompt, use.step ? `${adwName} · ${use.step}` : adwName);
    }
  }
  return Object.fromEntries([...byPrompt.entries()].map(([key, values]) => [key, values.sort()]));
}

export function extractLoopMeta(detail, target) {
  const content = typeof detail?.content === "string" ? detail.content : "";
  const descMatch = content.match(/^\s*description\s*=\s*"([^"]*)"/m);
  const description = detail?.description || descMatch?.[1] || (target?.kind === "script" ? "Read-only script file" : "Read-only loop file");
  const usedBy = Array.isArray(detail?.usedBy) && detail.usedBy.length
    ? detail.usedBy.join(", ")
    : target?.name ? `loop ${target.name}` : "—";
  const lines = content ? content.split("\n").length : (detail?.lines ?? "—");
  const updated = detail?.updated || detail?.at || detail?.content_version || "—";
  return { description, usedBy, lines: String(lines), updated };
}

let openPromptId = "";

export const promptList = createList({
  rows: [],
  empty: "No prompt files found",
  sort: "name",
  total: 0,
  facets: [
    { key: "overrideFlag", label: "Overrides", values: ["Local overrides"] },
    { key: "pendingFlag", label: "Pending", values: ["Pending changes"] },
  ],
  sorts: [
    { id: "name", label: "Name", key: "title" },
    { id: "version", label: "Version", key: "versionNum", direction: -1 },
  ],
});

const baseListRows = promptList.rows.bind(promptList);
promptList.rows = () => {
  const found = baseListRows();
  const query = promptList.state.query.trim();
  if (!query || !openPromptId) return found;
  if (found.some((row) => row.id === openPromptId)) return found;
  const open = promptList.state.rows.find((row) => row.id === openPromptId);
  if (!open) return found;
  const matchesFacets = Object.entries(promptList.state.facets)
    .every(([key, values]) => !values.length || values.includes(open[key]));
  if (!matchesFacets) return found;
  const merged = [...found, open];
  const sort = promptList.options.sorts?.find((one) => one.id === promptList.state.sort);
  if (sort?.key) {
    merged.sort((a, b) => {
      const av = a[sort.key];
      const bv = b[sort.key];
      const cmp = typeof av === "number" && typeof bv === "number" ? av - bv : String(av).localeCompare(String(bv));
      return (sort.direction ?? 1) * cmp || String(a.id).localeCompare(String(b.id));
    });
  }
  return merged;
};

const blankState = () => ({
  items: [],
  loops: [],
  drafts: [],
  usedBy: {},
  selectedPath: "",
  selectedKind: "prompt",
  target: null,
  detail: null,
  engineContent: null,
  versions: [],
  versionsLoading: false,
  versionsError: null,
  compare: null,
  proposal: null,
  problems: [],
  saving: false,
  busyAction: "",
  askRun: null,
  listError: null,
  detailError: null,
  settled: false,
  detailLoading: false,
});

export const promptsView = signal(blankState());

export function observePromptSignals() {
  dirtyRevision.value;
  askRevision.value;
  return promptsView.value;
}

const etagCache = new Map();
const engineCache = new Map();
const adwCache = new Map();
let libraryStepsCache = null;
let activeController = null;
let compareController = null;
let refreshTimer = null;
let currentRoute = null;
let readGeneration = 0;
let unsubscribeLive = null;
let unregisterPalette = null;

function routes() {
  return {
    list: PROMPT_LIST_URL,
    drafts: DRAFTS_URL,
    ...promptsMeta(),
  };
}

function invalidatePromptCache(name = "") {
  if (!name) {
    etagCache.clear();
    return;
  }
  const needle = `/api/v1/config/prompt/${encodeURIComponent(name)}`;
  for (const key of [...etagCache.keys()]) {
    if (key.startsWith(needle)) etagCache.delete(key);
  }
}

async function fetchJson(url, signal, conditional = false) {
  const controller = new AbortController();
  if (signal?.aborted) return { aborted: true };
  const abort = () => controller.abort();
  const expiry = setTimeout(abort, TIMEOUT_MS);
  signal?.addEventListener("abort", abort, { once: true });
  const cached = conditional ? etagCache.get(url) : null;
  const headers = cached?.etag ? { "If-None-Match": cached.etag } : {};
  try {
    const response = await webFetch(url, { headers, cache: "no-store", signal: controller.signal });
    if (response.status === 304 && cached) return { data: cached.data, unchanged: true };
    const body = await response.json().catch(() => null);
    if (!response.ok) {
      return { error: { status: response.status, message: body?.detail ?? body?.error ?? `HTTP ${response.status}` } };
    }
    if (!body || typeof body !== "object") return { error: { status: response.status, message: "Malformed response" } };
    const etag = response.headers.get("ETag");
    if (conditional && etag) {
      etagCache.delete(url);
      etagCache.set(url, { etag, data: body });
      if (etagCache.size > 48) etagCache.delete(etagCache.keys().next().value);
    }
    return { data: body };
  } catch (error) {
    if (signal?.aborted) return { aborted: true };
    return { error: { status: null, message: error?.name === "AbortError" ? "Request timed out" : "Network error" } };
  } finally {
    clearTimeout(expiry);
    signal?.removeEventListener("abort", abort);
  }
}

function applyRows(items, drafts, activeId) {
  const openChanged = openPromptId !== activeId;
  openPromptId = activeId;
  const pending = pendingByPrompt(drafts);
  const rows = items.map((item) => {
    const override = isLocalOverride(item);
    const pendingCount = pending.get(item.name) ?? 0;
    const title = promptFileName(item.path, item.name);
    return {
      id: item.path,
      path: item.path,
      name: item.name,
      title,
      state: override ? "local" : "default",
      repo: item.level ?? "",
      priority: "",
      number: versionLabel(item),
      version: versionLabel(item),
      versionNum: versionNumber(item),
      override,
      overrideFlag: override ? "Local overrides" : "",
      pending: pendingCount,
      pendingFlag: pendingCount > 0 ? "Pending changes" : "",
      item,
    };
  });
  promptList.options.total = rows.length;
  if (openChanged || JSON.stringify(rows) !== JSON.stringify(promptList.state.rows)) promptList.setRows(rows);
}

function updatePaletteRegistration(state) {
  const api = routes();
  const detail = state.selectedKind === "prompt" ? state.detail : null;
  const title = detail ? promptFileName(detail.path, detail.name) : "";
  const override = detail ? isLocalOverride(detail) : false;
  const items = (state.items ?? []).map((item) => ({
    id: `prompt:${item.path}`,
    title: promptFileName(item.path, item.name),
    description: `${item.path}${versionLabel(item) ? ` · ${versionLabel(item)}` : ""}${isLocalOverride(item) ? " · local override" : ""}`,
    glyph: "≡",
    href: api.hash(item.path),
  }));
  const commands = [];
  if (detail && override) {
    commands.push({
      id: "prompt-revert-default",
      title: "Revert to default",
      description: `Drop the local override on ${title}`,
      glyph: "≡",
      run: () => handleRevertPrompt(detail),
    });
    commands.push({
      id: "prompt-make-default",
      title: "Make it default",
      description: `Draft an outbox PR to promote ${title}`,
      glyph: "↑",
      run: () => handlePromotePrompt(detail),
    });
  }
  unregisterPalette?.();
  unregisterPalette = registerPalette("prompts", items, commands);
}

async function readUsedBy(api, signal) {
  const [adwListRes, libRes] = await Promise.all([
    fetchJson(api.adws, signal, false),
    libraryStepsCache ? Promise.resolve({ data: { item: { content: { step: libraryStepsCache } } } })
      : fetchJson(api.library, signal, false),
  ]);
  if (signal?.aborted) return null;
  const librarySteps = Array.isArray(libRes.data?.item?.content?.step) ? libRes.data.item.content.step : [];
  if (librarySteps.length) libraryStepsCache = librarySteps;
  const listed = Array.isArray(adwListRes.data?.items) ? adwListRes.data.items : [];
  const names = listed.length ? listed : (librarySteps.length ? BUILTIN_ADWS.map((name) => ({ name })) : []);
  const detailed = await Promise.all(names.map(async (entry) => {
    if (Array.isArray(entry.nodes) || typeof entry.content === "string") return entry;
    const cacheKey = `${entry.name}:${entry.content_version || entry.version || ""}`;
    if (adwCache.has(cacheKey)) return adwCache.get(cacheKey);
    const res = await fetchJson(api.adw(entry.name), signal, true);
    const item = res.data?.item;
    if (item) adwCache.set(cacheKey, item);
    return item ?? null;
  }));
  if (signal?.aborted) return null;
  return extractUsedBy(detailed.filter(Boolean), librarySteps);
}

async function readDetail(api, routePath, items, loops, signal) {
  const loopTarget = parseLoopTarget(routePath, loops);
  if (loopTarget) {
    if (!loopTarget.name) {
      return { kind: loopTarget.kind, target: loopTarget, detail: { kind: loopTarget.kind, path: loopTarget.path, content: "" }, error: null };
    }
    let res = await fetchJson(api.loopFile(loopTarget.name, loopTarget.file, loopTarget.level), signal, true);
    if (res.error?.status === 404 && !loopTarget.level) {
      res = await fetchJson(api.loopFile(loopTarget.name, loopTarget.file, "engine"), signal, true);
    }
    return { kind: loopTarget.kind, target: loopTarget, detail: res.data?.item ?? null, error: res.error ?? null };
  }
  const matched = matchPromptItem(items, routePath);
  const name = matched?.name || normalizePromptName(routePath);
  if (!name) return { kind: "prompt", target: null, detail: null, error: null };
  const level = matched?.level || "";
  let res = await fetchJson(api.item(name, level), signal, true);
  if (res.error?.status === 404 && level) {
    res = await fetchJson(api.item(name, ""), signal, true);
  }
  return { kind: "prompt", target: matched, detail: res.data?.item ?? null, error: res.error ?? null };
}

async function readEngineDefault(api, detail, signal) {
  if (!detail?.name) return null;
  if (detail.level === "engine" && typeof detail.content === "string") {
    engineCache.set(detail.name, detail.content);
    return detail.content;
  }
  if (engineCache.has(detail.name)) return engineCache.get(detail.name);
  const res = await fetchJson(api.item(detail.name, "engine"), signal, true);
  if (typeof res.data?.item?.content === "string") {
    engineCache.set(detail.name, res.data.item.content);
    return res.data.item.content;
  }
  return detail.content ?? "";
}

async function readPromptExtras(api, detail, drafts, signal) {
  if (!detail?.name) {
    return { engineContent: null, versions: [], versionsError: null, proposal: null };
  }
  const pendingSummary = findPendingProposals(drafts, detail.name)[0] ?? null;
  const [engineContent, versionsRes, draftRes] = await Promise.all([
    readEngineDefault(api, detail, signal),
    fetchJson(api.versions(detail.name), signal, false),
    pendingSummary ? fetchJson(api.draftItem(pendingSummary.id), signal, false) : Promise.resolve({ data: null }),
  ]);
  if (signal?.aborted) return null;
  const versions = normalizeVersionEntries(versionsRes.data, detail);
  const proposal = draftRes?.data?.draft ?? pendingSummary;
  return {
    engineContent,
    versions,
    versionsError: versionsRes.error ?? null,
    proposal,
  };
}

async function checkAskRunStatus(askRun, signal) {
  if (!askRun?.id) return askRun;
  const res = await fetchJson(runMeta(askRun.id).detail, signal, false);
  if (signal?.aborted) return askRun;
  const run = res.data?.run ?? res.data;
  if (!run?.status || run.status === "queued" || run.status === "running") return askRun;
  if (isVersionConflictRun(run)) {
    staleWrite.value = "This item changed. Review the latest version before trying again.";
  } else if (run.status === "failed") {
    notice.value = `Failed: ${run.summary || run.error || "Ask run failed"}`;
  }
  return null;
}

async function loadPrompts(route, background = false) {
  const api = routes();
  const routePath = promptPath(route);
  const generation = ++readGeneration;
  activeController?.abort();
  const controller = activeController = new AbortController();
  const { signal: abortSignal } = controller;
  const previous = promptsView.peek();
  const pathChanged = routePath !== previous.selectedPath;
  if (!background && pathChanged) {
    compareController?.abort();
    compareController = null;
    promptsView.value = {
      ...previous,
      selectedPath: routePath,
      detailError: null,
      detailLoading: Boolean(routePath),
      versionsLoading: Boolean(routePath),
      versionsError: null,
      compare: null,
      problems: [],
    };
  }
  const [listRes, draftsRes, loopsRes, usedBy] = await Promise.all([
    fetchJson(api.list, abortSignal, false),
    fetchJson(api.drafts, abortSignal, false),
    fetchJson(api.loops, abortSignal, false),
    readUsedBy(api, abortSignal),
  ]);
  if (abortSignal.aborted || generation !== readGeneration) return;
  const items = Array.isArray(listRes.data?.items) ? listRes.data.items : previous.items;
  const drafts = Array.isArray(draftsRes.data?.drafts) ? draftsRes.data.drafts : previous.drafts;
  const loops = Array.isArray(loopsRes.data?.items) ? loopsRes.data.items : previous.loops;
  const listError = listRes.error ?? null;
  const matched = matchPromptItem(items, routePath);
  const activeId = matched?.path ?? routePath;
  applyRows(items, drafts, activeId);
  if (!routePath && items.length) {
    const first = promptList.rows()[0] ?? items[0];
    if (first && typeof location !== "undefined") {
      promptsView.value = { ...promptsView.peek(), items, loops, drafts, usedBy: usedBy ?? previous.usedBy, listError, settled: true };
      replaceHash(api.hash(first.path));
      return;
    }
  }
  const resolved = routePath ? await readDetail(api, routePath, items, loops, abortSignal)
    : { kind: "prompt", target: null, detail: null, error: null };
  if (abortSignal.aborted || generation !== readGeneration) return;
  const nextDetail = resolved.detail ?? (pathChanged ? null : previous.detail);
  const extras = resolved.kind === "prompt" && nextDetail
    ? await readPromptExtras(api, nextDetail, drafts, abortSignal)
    : { engineContent: null, versions: [], versionsError: null, proposal: null };
  if (abortSignal.aborted || generation !== readGeneration || !extras) return;
  const currentAskRun = promptsView.peek().askRun;
  const nextAskRun = currentAskRun && currentAskRun.name === nextDetail?.name
    ? await checkAskRunStatus(currentAskRun, abortSignal)
    : (pathChanged ? null : currentAskRun);
  if (abortSignal.aborted || generation !== readGeneration) return;
  const nextState = {
    ...promptsView.peek(),
    items,
    loops,
    drafts,
    usedBy: usedBy ?? previous.usedBy,
    selectedPath: routePath,
    selectedKind: resolved.kind,
    target: resolved.target,
    detail: nextDetail,
    engineContent: extras.engineContent,
    versions: extras.versions,
    versionsLoading: false,
    versionsError: extras.versionsError,
    compare: pathChanged ? null : promptsView.peek().compare,
    proposal: extras.proposal,
    problems: pathChanged ? [] : promptsView.peek().problems,
    askRun: nextAskRun,
    listError,
    detailError: resolved.error,
    settled: true,
    detailLoading: false,
  };
  promptsView.value = nextState;
  updatePaletteRegistration(nextState);
  refreshKeybar();
  if (pathChanged && typeof document !== "undefined") {
    const focus = document.getElementById("pane-focus");
    if (focus) focus.scrollTop = 0;
  }
}

export async function reloadCurrentPrompt(name = "") {
  invalidatePromptCache(name);
  if (currentRoute?.screen === "prompts") await loadPrompts(currentRoute, true);
}

export async function selectVersionCompare(row, liveEntry) {
  const state = promptsView.peek();
  const detail = state.detail;
  if (!detail?.name || !row) return;
  if (row.live || !liveEntry || row.selector === liveEntry.selector) {
    compareController?.abort();
    compareController = null;
    promptsView.value = { ...state, compare: null };
    return;
  }
  const heading = compareHeading(row, liveEntry);
  compareController?.abort();
  const controller = compareController = new AbortController();
  promptsView.value = {
    ...state,
    compare: { selector: row.selector, heading, diff: "", loading: true, error: null },
  };
  const api = routes();
  const res = await fetchJson(api.diff(detail.name, row.selector, liveEntry.selector), controller.signal, false);
  if (controller.signal.aborted) return;
  promptsView.value = {
    ...promptsView.peek(),
    compare: {
      selector: row.selector,
      heading,
      diff: res.data?.diff ?? "",
      loading: false,
      error: res.error?.message ?? null,
    },
  };
}

export function clearVersionCompare() {
  compareController?.abort();
  compareController = null;
  if (promptsView.peek().compare) {
    promptsView.value = { ...promptsView.peek(), compare: null };
  }
}

export function editorTextFor(detail) {
  if (!detail) return "";
  const buffered = unsavedText(detail.path);
  if (buffered != null) return buffered;
  return splitFrontMatter(detail.content ?? "").body;
}

export async function handleSavePrompt(detailOverride = null) {
  const state = promptsView.peek();
  const detail = detailOverride ?? state.detail;
  if (!detail?.name || state.saving) return { ok: false };
  const title = promptFileName(detail.path, detail.name);
  const editorText = editorTextFor(detail);
  promptsView.value = { ...state, saving: true };
  try {
    return await savePromptOverride({
      detail,
      title,
      editorText,
      onProblems: (problems) => {
        promptsView.value = { ...promptsView.peek(), problems };
      },
      onSaved: async () => {
        await reloadCurrentPrompt(detail.name);
      },
    });
  } finally {
    promptsView.value = { ...promptsView.peek(), saving: false };
  }
}

export function handleRevertPrompt(detailOverride = null) {
  const state = promptsView.peek();
  const detail = detailOverride ?? state.detail;
  if (!detail?.name || !isLocalOverride(detail)) return;
  const title = promptFileName(detail.path, detail.name);
  revertPromptToDefault({
    detail,
    title,
    onReverted: () => {
      promptsView.value = { ...promptsView.peek(), problems: [], compare: null };
      reloadCurrentPrompt(detail.name);
    },
  });
}

export async function handlePromotePrompt(detailOverride = null) {
  const state = promptsView.peek();
  const detail = detailOverride ?? state.detail;
  if (!detail?.name || !isLocalOverride(detail)) return { ok: false };
  const title = promptFileName(detail.path, detail.name);
  return promotePromptToDefault({ detail, title });
}

export async function handleAskPrompt(instruction) {
  const state = promptsView.peek();
  const detail = state.detail;
  if (!detail?.name || state.busyAction) return { ok: false };
  const title = promptFileName(detail.path, detail.name);
  promptsView.value = { ...state, busyAction: "ask" };
  try {
    return await askPromptChange({
      detail,
      title,
      instruction,
      onStarted: (run) => {
        promptsView.value = {
          ...promptsView.peek(),
          askRun: { id: run.id, name: detail.name, path: detail.path },
        };
      },
    });
  } finally {
    promptsView.value = { ...promptsView.peek(), busyAction: "" };
  }
}

export async function handleAcceptProposal(proposalOverride = null) {
  const state = promptsView.peek();
  const detail = state.detail;
  const proposal = proposalOverride ?? state.proposal;
  if (!detail?.name || !proposal?.id || state.busyAction) return { ok: false };
  const title = promptFileName(detail.path, detail.name);
  promptsView.value = { ...state, busyAction: "accept" };
  try {
    return await acceptProposal({
      detail,
      title,
      proposal,
      onAccepted: async () => {
        promptsView.value = { ...promptsView.peek(), problems: [], compare: null };
        await reloadCurrentPrompt(detail.name);
      },
    });
  } finally {
    promptsView.value = { ...promptsView.peek(), busyAction: "" };
  }
}

export async function handleTryProposal(proposalOverride = null) {
  const state = promptsView.peek();
  const detail = state.detail;
  const proposal = proposalOverride ?? state.proposal;
  if (!detail?.name || !proposal?.id || state.busyAction) return { ok: false };
  const used = state.usedBy?.[detail.name] ?? state.usedBy?.[normalizePromptName(detail.path)] ?? [];
  promptsView.value = { ...state, busyAction: "try" };
  try {
    return await tryProposal({
      detail,
      proposal,
      usedBy: used,
      onTried: async () => {
        await reloadCurrentPrompt(detail.name);
      },
    });
  } finally {
    promptsView.value = { ...promptsView.peek(), busyAction: "" };
  }
}

export function handleDiscardProposal(proposalOverride = null) {
  const state = promptsView.peek();
  const proposal = proposalOverride ?? state.proposal;
  if (!proposal?.id) return;
  discardProposal({
    proposal,
    onDiscarded: () => {
      reloadCurrentPrompt(state.detail?.name || "");
    },
  });
}

function handleLiveEvent(event) {
  if (!currentRoute || currentRoute.screen !== "prompts") return;
  if (event.kind === "draft.changed" || event.kind === "config.prompt.changed" || event.kind === "reset") {
    const name = promptsView.peek().detail?.name || "";
    if (event.kind !== "draft.changed") invalidatePromptCache(name);
    loadPrompts(currentRoute, true);
    return;
  }
  if (event.kind === "run.ended") {
    const askRun = promptsView.peek().askRun;
    if (askRun && event.data?.id === askRun.id) {
      if (isVersionConflictRun(event.data)) {
        staleWrite.value = "This item changed. Review the latest version before trying again.";
      } else if (event.data?.status === "failed") {
        notice.value = `Failed: ${event.data.summary || event.data.error || "Ask run failed"}`;
      }
      promptsView.value = { ...promptsView.peek(), askRun: null };
      loadPrompts(currentRoute, true);
    }
  }
}

export function stopPrompts() {
  activeController?.abort();
  activeController = null;
  compareController?.abort();
  compareController = null;
  if (refreshTimer != null) {
    clearInterval(refreshTimer);
    refreshTimer = null;
  }
  unsubscribeLive?.();
  unsubscribeLive = null;
  unregisterPalette?.();
  unregisterPalette = null;
  currentRoute = null;
}

export function syncPrompts(route) {
  if (route?.screen !== "prompts") {
    stopPrompts();
    return;
  }
  const sameHash = currentRoute?.hash === route.hash;
  currentRoute = route;
  if (!unsubscribeLive) unsubscribeLive = onLiveEvent(handleLiveEvent);
  if (!sameHash) loadPrompts(route, false);
  if (refreshTimer == null && typeof setInterval !== "undefined") {
    refreshTimer = setInterval(() => {
      if (typeof document !== "undefined" && document.hidden) return;
      if (currentRoute?.screen === "prompts") loadPrompts(currentRoute, true);
    }, REFRESH_MS);
  }
}

export function retryPrompts() {
  if (currentRoute?.screen === "prompts") {
    invalidatePromptCache(promptsView.peek().detail?.name || "");
    loadPrompts(currentRoute, false);
  }
}

class WatchingPrompts extends Component {
  state = { revision: 0 };
  componentDidMount() {
    this.unsubscribe = promptList.subscribe((before) => {
      if (!before) this.setState({ revision: this.state.revision + 1 });
    });
    this.settle?.();
  }
  componentDidUpdate() { this.settle?.(); }
  componentWillUnmount() { this.unsubscribe?.(); }
}

export function PromptCrumbs({ route, view }) {
  const state = view ?? promptsView.value;
  const activePath = promptPath(route) || state.detail?.path;
  const name = activePath ? promptFileName(activePath, state.detail?.name) : "";
  return html`<nav class="pr-crumbs" aria-label="Breadcrumb">
    <a href="#floor">Arete</a>
    <span class="pr-crumb-sep" aria-hidden="true">/</span>
    <a href="#prompts">Prompts</a>
    ${name ? html`<span class="pr-crumb-sep" aria-hidden="true">/</span><span class="pr-crumb-cur mono">${name}</span>` : null}
  </nav>`;
}

export function PromptSubtitle({ view }) {
  const state = view ?? promptsView.value;
  if (!state.settled && !state.items.length) return "Prompt library";
  const { total, overrides, pending } = promptCounts(state.items, state.drafts);
  return `${total} ${total === 1 ? "prompt" : "prompts"} · ${overrides} local override${overrides === 1 ? "" : "s"} · ${pending} pending`;
}

export class PromptQueue extends WatchingPrompts {
  settle() {
    if (!this.base) return;
    this.base.uiCreate = notifyNewPrompt;
    this.base.uiContext = () => {
      const state = promptsView.peek();
      const detail = state.selectedKind === "prompt" ? state.detail : null;
      if (!detail) return null;
      const proposal = state.proposal;
      const validProposal = Boolean(proposal && proposal.state !== "invalid" && proposal.check_report?.ok !== false);
      const dirty = isPromptDirty(detail.path);
      const listHints = [
        [["c"], "new prompt"],
        [["Cmd Enter"], dirty || !validProposal ? "save as override" : "accept"],
        ...(proposal ? [[["dd"], "discard"]] : []),
        [["i"], "insert"],
        [["j", "k"], "move"],
        [["h", "l"], "pane"],
        [["u"], "undo"],
      ];
      return {
        hints: listHints,
        onPrimary: () => {
          if (dirty || !validProposal) handleSavePrompt(detail);
          else handleAcceptProposal(proposal);
        },
        remove: proposal ? () => handleDiscardProposal(proposal) : null,
      };
    };
    syncList(this.base);
    const active = this.activeId();
    if (active && this.shown !== active) {
      this.shown = active;
      selectItem("prompts-list", active, pane.peek());
    }
  }
  activeId() {
    const state = this.props.view ?? promptsView.value;
    const routePath = promptPath(this.props.route);
    const matched = matchPromptItem(state.items, routePath);
    return matched?.path ?? routePath;
  }
  render({ route, view, retry }) {
    dirtyRevision.value;
    const state = view ?? promptsView.value;
    const api = routes();
    const active = this.activeId();
    const rows = promptList.rows();
    const total = promptList.state.rows.length;
    const query = promptList.state.query.trim().toLowerCase();
    const loopRows = (state.loops ?? []).filter((item) => !query || `${item.name} ${item.path}`.toLowerCase().includes(query) || item.path === active);
    const countLabel = rows.length === total ? String(rows.length) : `${rows.length} of ${total}`;
    const hasCached = state.items.length > 0;
    return html`<div class="ui-list pr-queue" data-list="prompts-list">
      <${ListHeader} controller=${promptList} queue=${true} id="prompts-list" />
      ${state.listError && hasCached ? html`<${Fault} what="Prompts" fault=${state.listError} retry=${retry} />` : null}
      <div class="ui-list-scroll">
        <${Gate} pending=${!state.settled} fault=${hasCached ? null : state.listError} what="Prompts" retry=${retry}>
          <div class="pr-group-head"><span>Prompts</span><span class="pr-group-count">${countLabel}</span></div>
          ${rows.length ? rows.map((row) => {
            const selected = row.path === active;
            const dirty = isPromptDirty(row.path);
            return html`<a key=${row.path} class=${`pr-row${selected ? " selected" : ""}`} href=${api.hash(row.path)}
              title=${row.path} data-row="" data-item=${row.path} aria-current=${selected ? "page" : undefined}>
              <span class="pr-row-name">${row.title}${dirty ? html`<span class="pr-dirty-dot" title="Unsaved changes" aria-label="unsaved">•</span>` : null}</span>
              ${row.pending > 0 ? html`<span class="pr-chip pr-pending">◆ ${row.pending}</span>` : null}
              ${row.override ? html`<span class="pr-chip pr-plain">local</span>` : null}
              <span class="pr-row-ver">${row.version}</span>
            </a>`;
          }) : html`<${Empty} what=${total ? "No matching prompts. Clear search or remove a filter." : "No prompt files found"} />`}
          ${loopRows.length ? html`<div class="pr-group-head"><span>Loop files</span><span class="pr-group-count">${loopRows.length}</span></div>
            ${loopRows.map((item) => {
              const selected = item.path === active;
              return html`<a key=${item.path} class=${`pr-row${selected ? " selected" : ""}`} href=${api.hash(item.path)}
                title=${item.path} data-row="" data-item=${item.path} data-kind="loop" aria-current=${selected ? "page" : undefined}>
                <span class="pr-row-name">${item.name}/${promptFileName(item.path)}</span>
                <span class="pr-chip pr-plain">loop</span>
                <span class="pr-row-ver">${versionLabel(item)}</span>
              </a>`;
            })}` : null}
        <//>
      </div>
    </div>`;
  }
}

function PromptViewer({ content }) {
  const lines = String(content ?? "").split("\n");
  return html`<section class="pr-sec">
    <div class="pr-sec-label">Text</div>
    <div class="pr-viewer" data-viewer="prompt" role="region" aria-label="Prompt text">
      ${lines.map((line, index) => html`<div class="pr-line" key=${index}>
        <span class="pr-ln" aria-hidden="true">${index + 1}</span>
        <span class="pr-code">${line}</span>
      </div>`)}
    </div>
  </section>`;
}

function NonPromptPanel({ detail, target }) {
  const meta = extractLoopMeta(detail, target);
  const path = detail?.path || target?.path || "";
  const title = promptFileName(path, detail?.name || target?.name);
  const ver = versionLabel(detail);
  const kind = detail?.kind || target?.kind || "file";
  return html`<article class="pr-main" data-readonly="true">
    <header class="pr-head">
      <div class="pr-meta">
        <span class="pr-chip pr-plain">read only</span>
        <span>${path}</span>
        ${ver ? html`<span>${ver}</span>` : null}
        <span>${kind}</span>
      </div>
      <h2 class="pr-title">${title}</h2>
    </header>
    <div class="pr-readonly">
      <dl class="pr-kv">
        <dt>Description</dt><dd>${meta.description}</dd>
        <dt>Used by</dt><dd>${meta.usedBy}</dd>
        <dt>Lines</dt><dd>${meta.lines}</dd>
        <dt>Updated</dt><dd>${meta.updated}</dd>
      </dl>
    </div>
    ${typeof detail?.content === "string" && detail.content ? html`<${PromptViewer} content=${detail.content} />` : null}
  </article>`;
}

export function PromptFocus({ route, view, retry }) {
  dirtyRevision.value;
  const state = view ?? promptsView.value;
  const routePath = promptPath(route);
  if (!routePath) {
    if (!state.settled) return html`<div class="pr-main"><${Loading} what="prompt" /></div>`;
    return html`<div class="pr-main"><${Empty} what="Select a prompt from the list" /></div>`;
  }
  if (state.detailLoading && !state.detail) {
    return html`<div class="pr-main"><${Loading} what=${promptFileName(routePath)} /></div>`;
  }
  if (state.detailError && !state.detail) {
    return html`<div class="pr-main"><${Fault} what=${promptFileName(routePath)} fault=${state.detailError} retry=${retry} /></div>`;
  }
  if (!state.detail) {
    return html`<div class="pr-main"><${Empty} what="Select a prompt from the list" /></div>`;
  }
  if (state.selectedKind !== "prompt" || (state.detail.kind && state.detail.kind !== "prompt")) {
    return html`<${NonPromptPanel} detail=${state.detail} target=${state.target} />`;
  }
  const detail = state.detail;
  const override = isLocalOverride(detail);
  const ver = versionLabel(detail);
  const title = promptFileName(detail.path, detail.name);
  const used = state.usedBy?.[detail.name] ?? state.usedBy?.[normalizePromptName(detail.path)] ?? [];
  const runsText = Number.isFinite(detail.runs7d) ? `${detail.runs7d} runs in 7d` : "0 runs in 7d";
  const passText = Number.isFinite(detail.passRate) ? `pass ${detail.passRate}%` : "pass —";
  const liveBody = splitFrontMatter(detail.content ?? "").body;
  const engineBody = splitFrontMatter(state.engineContent ?? detail.content ?? "").body;
  const currentText = unsavedText(detail.path) ?? liveBody;
  const dirty = isPromptDirty(detail.path);
  const liveEntry = (state.versions ?? []).find((entry) => entry.live) ?? null;
  return html`<article class="pr-main" data-prompt=${detail.name || title}>
    ${state.detailError ? html`<${Fault} what=${title} fault=${state.detailError} retry=${retry} />` : null}
    <header class="pr-head">
      <div class="pr-meta">
        ${override ? html`<span class="pr-chip pr-plain">■ local override</span>` : html`<span class="pr-chip pr-plain">default</span>`}
        <span>${detail.path}</span>
        ${ver ? html`<span>live ${ver}</span>` : null}
        ${detail.drift ? html`<span>↑ ahead of main</span>` : null}
        <span>${detail.kind || "prompt"}</span>
      </div>
      <h2 class="pr-title">${title}</h2>
      <div class="pr-meta">
        <span>used by ${used.length ? used.join(", ") : "—"}</span>
        <span>${runsText}</span>
        <span>${passText}</span>
      </div>
    </header>
    <${PromptEditorPanel}
      detail=${detail}
      title=${title}
      editorText=${currentText}
      engineBody=${engineBody}
      liveEntry=${liveEntry}
      override=${override}
      dirty=${dirty}
      saving=${state.saving}
      problems=${state.problems}
      compare=${state.compare}
      onChange=${(next) => {
        setUnsavedText(detail.path, next, liveBody);
        refreshKeybar();
      }}
      onSave=${() => handleSavePrompt(detail)}
      onRevert=${() => handleRevertPrompt(detail)}
      onClearCompare=${clearVersionCompare}
    />
  </article>`;
}

export function PromptAuxiliary({ route, view }) {
  const state = view ?? promptsView.value;
  const routePath = promptPath(route);
  if (!routePath || !state.detail || state.selectedKind !== "prompt" || (state.detail.kind && state.detail.kind !== "prompt")) {
    return null;
  }
  const detail = state.detail;
  const title = promptFileName(detail.path, detail.name);
  return html`<div class="pr-aux" data-prompt-aux=${detail.name || title}>
    <${PromptHistory}
      entries=${state.versions}
      compareSelector=${state.compare?.selector ?? ""}
      loading=${state.versionsLoading}
      error=${state.versionsError}
      onSelect=${selectVersionCompare}
    />
    <${PromptChat}
      detail=${detail}
      title=${title}
      proposal=${state.proposal}
      askRun=${state.askRun}
      busyAction=${state.busyAction}
      onAccept=${handleAcceptProposal}
      onTry=${handleTryProposal}
      onDiscard=${handleDiscardProposal}
      onAsk=${handleAskPrompt}
    />
  </div>`;
}
