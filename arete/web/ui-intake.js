import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { batch, signal } from "./vendor-signals.js";
import { intake as intakeRoutes } from "./ui-data.js";
import { webFetch } from "./ui-request.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite } from "./ui-notice.js";
import { onStreamEvent } from "./ui-live.js";
import { Menu } from "./ui-menu.js";
import { register as registerPalette } from "./ui-palette.js";
import { refreshKeybar, selectItem, syncList } from "./ui-keys.js";
import { safeLink } from "./ui-operations.js";
import { Fault, Loading } from "./ui-states.js";
import {
  CandidateTabs,
  CandidateWaitBox,
  INTAKE_TABS,
  acceptCandidate,
  isCandidateCreated,
  openCandidates,
  openIgnoreReason,
  openLinkTaskPicker,
} from "./ui-intake-candidates.js";

const html = htm.bind(h);

export const INTAKE_API_PATH = "/api/v1/intake";
export const SOURCES_API_PATH = "/api/v1/sources";

const STRUCTURED_KINDS = new Set([
  "structured",
  "github",
  "jira",
  "asana",
  "linear",
  "pipeline",
  "closed-specs",
]);

const SOURCE_TAGS = {
  slack: "SLACK",
  paste: "PASTE",
  email: "EMAIL",
  meetings: "MEET",
  meeting: "MEET",
  llm: "LLM",
  github: "GH",
  jira: "JIRA",
  asana: "ASANA",
  linear: "LINEAR",
};

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

function initialIntakeState() {
  return {
    items: [],
    sources: [],
    details: {},
    selectedId: "",
    tab: "source",
    query: "",
    sort: "newest",
    sourceFilters: [],
    kindFilters: [],
    showHandled: false,
    pasteOpen: false,
    pasteDraft: "",
    pasteTitle: "",
    pasteBusy: false,
    actionBusy: false,
    loaded: false,
    loading: false,
    error: null,
  };
}

export const intakeState = signal(initialIntakeState());
export const intakeNewCount = signal(0);

let streamSubscribed = false;
let reloadTimer = null;
let sourcesTimer = null;
let listAbort = null;
let detailAbort = null;
let paletteCleanup = null;
let lastRouteSlug = "";
let hydratingIds = new Set();

export function observeIntakeSignals() {
  intakeState.value;
  intakeNewCount.value;
}

export function resetIntakeState() {
  clearTimeout(reloadTimer);
  clearTimeout(sourcesTimer);
  reloadTimer = null;
  sourcesTimer = null;
  listAbort?.abort();
  detailAbort?.abort();
  listAbort = null;
  detailAbort = null;
  paletteCleanup?.();
  paletteCleanup = null;
  lastRouteSlug = "";
  hydratingIds = new Set();
  batch(() => {
    intakeState.value = initialIntakeState();
    intakeNewCount.value = 0;
  });
}

export function isSourceDegraded(src, nowMs = Date.now()) {
  if (!src || typeof src !== "object") return false;
  if (src.health && src.health !== "ok") return true;
  if (src.note && src.note !== "ok") return true;
  if (Number(src.error_streak) > 0) return true;
  if (src.backoff_until && Date.parse(src.backoff_until) > nowMs) return true;
  return Boolean(src.why);
}

export function sourceDegradedNote(src) {
  if (!src || typeof src !== "object") return "";
  if (src.note && src.note !== "ok") return String(src.note);
  if (src.healthNote) return String(src.healthNote);
  if (src.why) return String(src.why);
  if (Number(src.error_streak) > 0) return `${src.error_streak} consecutive poll errors`;
  if (src.health && src.health !== "ok") return String(src.health);
  return "degraded";
}

export function isStructuredSource(src, item = null) {
  if (src && typeof src === "object") {
    const kind = String(src.kind ?? "").toLowerCase();
    if (kind === "structured") return true;
    if (kind === "unstructured") return false;
    if (STRUCTURED_KINDS.has(kind)) return true;
    if (String(src.feeds ?? "").toLowerCase() === "pipeline") return true;
    if (!kind && /^(github|jira|asana|linear)(-|$)/i.test(String(src.id ?? ""))) return true;
    return false;
  }
  if (item) {
    const srcName = String(item.source ?? "").toLowerCase();
    const itemKind = String(item.kind ?? "").toLowerCase();
    if (STRUCTURED_KINDS.has(srcName)) return true;
    if (itemKind.startsWith("github.") || itemKind.startsWith("jira.")) return true;
  }
  return false;
}

export function sourceTag(source) {
  const key = String(source ?? "").trim().toLowerCase();
  return SOURCE_TAGS[key] ?? (key ? key.toUpperCase().slice(0, 8) : "INTAKE");
}

export function formatAge(iso, nowMs = Date.now()) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return "";
  const mins = Math.max(0, Math.floor((nowMs - ts) / 60000));
  if (mins < 60) return `${mins}m`;
  if (mins < 1440) {
    const hrs = Math.floor(mins / 60);
    const rem = mins % 60;
    return rem ? `${hrs}h ${rem}m` : `${hrs}h`;
  }
  return `${Math.floor(mins / 1440)}d`;
}

export function formatReceived(iso) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return String(iso ?? "");
  const d = new Date(ts);
  const pad = (n) => String(n).padStart(2, "0");
  return `${MONTHS[d.getMonth()]} ${d.getDate()} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function isSameLocalDay(iso, nowMs = Date.now()) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return false;
  const a = new Date(ts);
  const b = new Date(nowMs);
  return a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate();
}

export function classifyIntakeItem(item, candidates = null) {
  if (!item) return { group: "new", handledOnly: false };
  if (item.status === "dismissed" || item.status === "refused") {
    return { group: "accepted", handledOnly: true };
  }
  const list = Array.isArray(candidates) ? candidates : (Array.isArray(item.candidates) ? item.candidates : null);
  if (list != null) {
    if (!list.length || list.some((c) => c && c.state === "proposed")) {
      return { group: "new", handledOnly: false };
    }
    if (list.some((c) => isCandidateCreated(item.id, c))) {
      return { group: "accepted", handledOnly: false };
    }
    if (list.some((c) => c && c.state === "linked")) {
      return { group: "linked", handledOnly: false };
    }
    return { group: "accepted", handledOnly: true };
  }
  if (item.status === "linked" && Number(item.candidate_count) > 0) {
    return { group: "accepted", handledOnly: false };
  }
  return { group: "new", handledOnly: false };
}

export function itemHasOpenCandidate(item, candidates = null) {
  if (!item || item.status === "dismissed" || item.status === "refused") return false;
  const list = Array.isArray(candidates) ? candidates : (Array.isArray(item.candidates) ? item.candidates : null);
  if (list != null) return openCandidates(list).length > 0;
  return item.status === "extracted" && Number(item.candidate_count) > 0;
}

function itemMatchesQuery(item, candidates, query) {
  const q = String(query ?? "").trim().toLowerCase();
  if (!q) return true;
  const parts = [item.id, item.title, item.source, item.kind, item.author, item.rule];
  for (const cand of Array.isArray(candidates) ? candidates : []) {
    if (cand?.title) parts.push(cand.title);
  }
  return parts.join(" ").toLowerCase().includes(q);
}

function compareItems(a, b, sort) {
  if (sort === "oldest") {
    return String(a.received ?? "").localeCompare(String(b.received ?? "")) || String(a.id).localeCompare(String(b.id));
  }
  if (sort === "source") {
    return String(a.source ?? "").localeCompare(String(b.source ?? ""))
      || String(b.received ?? "").localeCompare(String(a.received ?? ""))
      || String(b.id).localeCompare(String(a.id));
  }
  return String(b.received ?? "").localeCompare(String(a.received ?? "")) || String(b.id).localeCompare(String(a.id));
}

export function computeIntakeView(state, nowMs = Date.now()) {
  const items = Array.isArray(state.items) ? state.items : [];
  const sources = Array.isArray(state.sources) ? state.sources : [];
  const details = state.details ?? {};
  const sourcesById = new Map();
  for (const src of sources) {
    if (src?.id) sourcesById.set(src.id, src);
  }
  for (const item of items) {
    if (item?.source && !sourcesById.has(item.source)) {
      sourcesById.set(item.source, {
        id: item.source,
        kind: isStructuredSource(null, item) ? "structured" : "unstructured",
        note: "ok",
        error_streak: 0,
      });
    }
  }
  const allSources = [...sourcesById.values()].sort((a, b) => String(a.id).localeCompare(String(b.id)));
  const degradedSources = allSources.filter((src) => isSourceDegraded(src, nowMs));

  const enriched = items.map((item) => {
    const detail = details[item.id];
    const candidates = detail?.candidates ?? (Array.isArray(item.candidates) ? item.candidates : null);
    const cls = classifyIntakeItem(item, candidates);
    const srcObj = sourcesById.get(item.source) ?? null;
    const structured = isStructuredSource(srcObj, item);
    const degraded = isSourceDegraded(srcObj, nowMs);
    return {
      item,
      candidates,
      group: cls.group,
      handledOnly: cls.handledOnly,
      hasOpen: itemHasOpenCandidate(item, candidates),
      structured,
      degraded,
      sourceObj: srcObj,
    };
  });

  const basePool = enriched.filter((entry) => state.showHandled || !entry.handledOnly);
  const sourceCounts = new Map();
  let structuredCount = 0;
  let unstructuredCount = 0;
  let newCount = 0;
  let todayCount = 0;
  for (const entry of basePool) {
    sourceCounts.set(entry.item.source, (sourceCounts.get(entry.item.source) ?? 0) + 1);
    if (entry.structured) structuredCount += 1;
    else unstructuredCount += 1;
    if (entry.group === "new") newCount += 1;
    if (isSameLocalDay(entry.item.received, nowMs)) todayCount += 1;
  }

  const kindFilters = Array.isArray(state.kindFilters) ? state.kindFilters : [];
  const sourceFilters = Array.isArray(state.sourceFilters) ? state.sourceFilters : [];

  const filtered = basePool.filter((entry) => {
    if (kindFilters.length) {
      const kindKey = entry.structured ? "structured" : "unstructured";
      if (!kindFilters.includes(kindKey)) return false;
    }
    if (sourceFilters.length && !sourceFilters.includes(entry.item.source)) return false;
    return itemMatchesQuery(entry.item, entry.candidates, state.query);
  });

  filtered.sort((a, b) => compareItems(a.item, b.item, state.sort));

  const groups = [
    { id: "new", label: "New", entries: filtered.filter((e) => e.group === "new") },
    { id: "accepted", label: "Accepted", entries: filtered.filter((e) => e.group === "accepted") },
    { id: "linked", label: "Linked", entries: filtered.filter((e) => e.group === "linked") },
  ].filter((g) => g.entries.length > 0);

  const onlySource = sourceFilters.length === 1 ? sourcesById.get(sourceFilters[0]) ?? null : null;
  const onlyStructured = Boolean(onlySource && isStructuredSource(onlySource));

  return {
    sourcesById,
    allSources,
    degradedSources,
    sourceCounts,
    structuredCount,
    unstructuredCount,
    newCount,
    todayCount,
    baseTotal: basePool.length,
    filtered,
    groups,
    onlySource,
    onlyStructured,
  };
}

export function resolveSelectedIntakeId(route, state, view) {
  const slug = String(route?.path?.[0] ?? "").trim();
  if (slug) {
    const exact = state.items.find((item) => item.id.toLowerCase() === slug.toLowerCase());
    if (exact) return exact.id;
    if (state.details[slug]) return slug;
    if (/^IN-\d+$/i.test(slug) || /^\d+$/.test(slug)) return /^IN-/i.test(slug) ? `IN-${slug.slice(3)}` : `IN-${slug}`;
  }
  if (state.selectedId && view.filtered.some((e) => e.item.id === state.selectedId)) {
    return state.selectedId;
  }
  const firstOpen = view.filtered.find((e) => e.hasOpen) ?? view.filtered.find((e) => e.group === "new");
  if (firstOpen) return firstOpen.item.id;
  return view.filtered[0]?.item.id ?? (view.onlyStructured ? "" : (state.items[0]?.id ?? ""));
}

export function findNextOpenIntakeId(currentId, state) {
  const view = computeIntakeView(state);
  const inFiltered = view.filtered.find((e) => e.item.id !== currentId && e.hasOpen);
  if (inFiltered) return inFiltered.item.id;
  const details = state.details ?? {};
  const anyOpen = state.items.find((item) => item.id !== currentId && itemHasOpenCandidate(item, details[item.id]?.candidates));
  return anyOpen?.id ?? "";
}

function updateNewCount(state) {
  const next = computeIntakeView(state).newCount;
  if (intakeNewCount.peek() !== next) intakeNewCount.value = next;
}

function decodeBlobText(blob) {
  if (!blob || typeof blob !== "object") return "";
  if (blob.encoding === "base64" && typeof blob.data === "string") {
    try {
      const bin = atob(blob.data);
      const bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
      return new TextDecoder("utf-8").decode(bytes);
    } catch {
      return blob.data;
    }
  }
  return typeof blob.data === "string" ? blob.data : "";
}

async function fetchJson(url, signal) {
  const response = await webFetch(url, { cache: "no-store", signal });
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    const message = body?.detail ?? body?.error ?? `HTTP ${response.status}`;
    return { error: { status: response.status, message } };
  }
  return { data: body };
}

export async function loadIntakeItem(id, signal) {
  const cleanId = String(id ?? "").trim();
  if (!cleanId) return null;
  const routes = intakeRoutes(cleanId);
  const res = await fetchJson(routes.item(cleanId), signal);
  if (signal?.aborted) return null;
  if (res.error) {
    const prev = intakeState.peek();
    const next = {
      ...prev,
      details: {
        ...prev.details,
        [cleanId]: { ...(prev.details[cleanId] ?? {}), loaded: true, error: res.error },
      },
    };
    intakeState.value = next;
    return null;
  }
  const item = res.data?.item ?? null;
  const candidates = Array.isArray(res.data?.candidates) ? res.data.candidates : [];
  let rawText = item?.raw != null ? String(item.raw) : "";
  if (item && item.raw == null && item.raw_blob) {
    const blobRes = await fetchJson(routes.blob(item.raw_blob), signal);
    if (!signal?.aborted && blobRes.data?.blob) {
      rawText = decodeBlobText(blobRes.data.blob);
    }
  }
  if (signal?.aborted || !item) return null;
  const prev = intakeState.peek();
  const exists = prev.items.some((row) => row.id === item.id);
  const nextItems = exists
    ? prev.items.map((row) => row.id === item.id ? { ...row, ...item } : row)
    : [item, ...prev.items];
  const next = {
    ...prev,
    items: nextItems,
    details: {
      ...prev.details,
      [item.id]: { item, candidates, rawText, loaded: true, error: null },
    },
  };
  intakeState.value = next;
  updateNewCount(next);
  return { item, candidates, rawText };
}

async function hydrateCandidates(items, signal) {
  const targets = (Array.isArray(items) ? items : [])
    .filter((item) => item && Number(item.candidate_count) > 0 && item.status !== "dismissed" && item.status !== "refused")
    .slice(0, 40);
  const batchSize = 6;
  for (let i = 0; i < targets.length; i += batchSize) {
    if (signal?.aborted) return;
    const slice = targets.slice(i, i + batchSize).filter((item) => {
      const existing = intakeState.peek().details[item.id];
      return !hydratingIds.has(item.id) && (!existing?.loaded || existing.item?.version !== item.version);
    });
    if (!slice.length) continue;
    for (const item of slice) hydratingIds.add(item.id);
    await Promise.all(slice.map((item) => loadIntakeItem(item.id, signal).finally(() => hydratingIds.delete(item.id))));
  }
}

export async function loadIntakeSources(signal) {
  const res = await fetchJson(SOURCES_API_PATH, signal);
  if (signal?.aborted || res.error) return;
  const sources = Array.isArray(res.data?.sources) ? res.data.sources : [];
  intakeState.value = { ...intakeState.peek(), sources };
}

export async function loadIntakeList(signal) {
  const prev = intakeState.peek();
  intakeState.value = { ...prev, loading: true };
  const [itemsRes, sourcesRes] = await Promise.all([
    fetchJson(`${INTAKE_API_PATH}?limit=200`, signal),
    fetchJson(SOURCES_API_PATH, signal),
  ]);
  if (signal?.aborted) return;
  const cur = intakeState.peek();
  if (itemsRes.error) {
    intakeState.value = { ...cur, loading: false, loaded: true, error: itemsRes.error };
    return;
  }
  const items = Array.isArray(itemsRes.data?.items) ? itemsRes.data.items : [];
  const sources = !sourcesRes.error && Array.isArray(sourcesRes.data?.sources) ? sourcesRes.data.sources : cur.sources;
  let sourceFilters = cur.sourceFilters;
  if (lastRouteSlug && !/^IN-\d+$/i.test(lastRouteSlug) && !/^\d+$/.test(lastRouteSlug)
      && !sourceFilters.length
      && (sources.some((s) => s.id === lastRouteSlug) || items.some((i) => i.source === lastRouteSlug))) {
    sourceFilters = [lastRouteSlug];
  }
  const next = { ...cur, items, sources, sourceFilters, loading: false, loaded: true, error: null };
  intakeState.value = next;
  updateNewCount(next);
  hydrateCandidates(items, signal);
}

export function applyIntakeStreamEvent(event) {
  if (!event?.kind) return;
  if (event.kind === "reset") {
    scheduleIntakeReload();
    return;
  }
  if (event.kind === "intake.created" || event.kind === "intake.extracted" || event.kind === "intake.changed") {
    const targetId = event.data?.item
      || (typeof event.subject === "string" && event.subject.startsWith("intake:") ? event.subject.slice(7) : "");
    scheduleIntakeReload(targetId);
    return;
  }
  if (event.kind.startsWith("source.")) {
    clearTimeout(sourcesTimer);
    sourcesTimer = setTimeout(() => {
      sourcesTimer = null;
      loadIntakeSources();
    }, 50);
  }
}

function scheduleIntakeReload(targetId = "") {
  clearTimeout(reloadTimer);
  reloadTimer = setTimeout(() => {
    reloadTimer = null;
    loadIntakeList();
    const id = targetId || intakeState.peek().selectedId;
    if (id) loadIntakeItem(id);
  }, 50);
}

function ensureStreamSubscription() {
  if (streamSubscribed) return;
  streamSubscribed = true;
  onStreamEvent(applyIntakeStreamEvent);
}

export function setIntakeTab(tab) {
  if (!INTAKE_TABS.includes(tab)) return;
  intakeState.value = { ...intakeState.peek(), tab };
}

export function setIntakeQuery(query) {
  intakeState.value = { ...intakeState.peek(), query: String(query ?? "") };
}

export function setIntakeSort(sort) {
  if (!["newest", "oldest", "source"].includes(sort)) return;
  intakeState.value = { ...intakeState.peek(), sort };
}

export function toggleIntakeSourceFilter(sourceId) {
  const prev = intakeState.peek();
  const list = prev.sourceFilters;
  const next = list.includes(sourceId) ? list.filter((s) => s !== sourceId) : [...list, sourceId];
  intakeState.value = { ...prev, sourceFilters: next };
}

export function toggleIntakeKindFilter(kind) {
  const prev = intakeState.peek();
  const list = prev.kindFilters;
  const next = list.includes(kind) ? list.filter((k) => k !== kind) : [...list, kind];
  intakeState.value = { ...prev, kindFilters: next };
}

export function toggleShowHandled() {
  const prev = intakeState.peek();
  intakeState.value = { ...prev, showHandled: !prev.showHandled };
}

export function openPasteBox() {
  intakeState.value = { ...intakeState.peek(), pasteOpen: true };
}

export function closePasteBox() {
  intakeState.value = { ...intakeState.peek(), pasteOpen: false };
}

export function setPasteDraft(text) {
  intakeState.value = { ...intakeState.peek(), pasteDraft: String(text ?? "") };
}

export function setPasteTitle(title) {
  intakeState.value = { ...intakeState.peek(), pasteTitle: String(title ?? "") };
}

export async function submitPaste(customText = null, customTitle = null) {
  const prev = intakeState.peek();
  if (prev.pasteBusy) return { ok: false };
  const text = String(customText != null ? customText : prev.pasteDraft);
  const title = String(customTitle != null ? customTitle : prev.pasteTitle).trim();
  if (!text.trim()) {
    notice.value = "Paste some text first";
    return { ok: false };
  }
  intakeState.value = { ...prev, pasteBusy: true };
  const payload = { source: "paste", kind: "paste", text };
  if (title) payload.title = title;
  const request = prepareWrite(INTAKE_API_PATH, payload);
  try {
    const result = await sendWrite(request);
    const created = result?.item;
    if (!created?.id) throw new Error("Missing created intake item");
    const cur = intakeState.peek();
    const rest = cur.items.filter((row) => row.id !== created.id);
    const next = {
      ...cur,
      items: [created, ...rest],
      details: {
        ...cur.details,
        [created.id]: { item: created, candidates: [], rawText: created.raw ?? text, loaded: true, error: null },
      },
      selectedId: created.id,
      pasteOpen: false,
      pasteDraft: "",
      pasteTitle: "",
      pasteBusy: false,
    };
    intakeState.value = next;
    updateNewCount(next);
    notice.value = `Added ${created.id}`;
    if (globalThis.location) location.hash = intakeRoutes().hash(created.id);
    return { ok: true, item: created };
  } catch (error) {
    intakeState.value = { ...intakeState.peek(), pasteBusy: false };
    failed(error);
    return { ok: false, error };
  }
}

export function applyCandidateResult(result) {
  const item = result?.item;
  if (!item?.id) return;
  const candidates = Array.isArray(result?.candidates) ? result.candidates : [];
  const prev = intakeState.peek();
  const prevDetail = prev.details[item.id];
  const rawText = item.raw != null ? String(item.raw) : (prevDetail?.rawText ?? "");
  const exists = prev.items.some((row) => row.id === item.id);
  const nextItems = exists
    ? prev.items.map((row) => row.id === item.id ? { ...row, ...item } : row)
    : [item, ...prev.items];
  const next = {
    ...prev,
    items: nextItems,
    details: {
      ...prev.details,
      [item.id]: { item, candidates, rawText, loaded: true, error: null },
    },
  };
  intakeState.value = next;
  updateNewCount(next);
}

function advanceAfterHandled(handledItemId) {
  const nextId = findNextOpenIntakeId(handledItemId, intakeState.peek());
  if (!nextId) return;
  intakeState.value = { ...intakeState.peek(), selectedId: nextId };
  if (globalThis.location) location.hash = intakeRoutes().hash(nextId);
  selectItem("intake-queue", nextId, "queue");
}

function handleConflict(itemId) {
  loadIntakeItem(itemId);
  loadIntakeList();
}

function candidateActionOptions() {
  return {
    onBusy: (busy) => { intakeState.value = { ...intakeState.peek(), actionBusy: busy }; },
    onApplied: (result) => { applyCandidateResult(result); refreshKeybar(); },
    onAdvance: (id) => { advanceAfterHandled(id); },
    onConflict: (id) => { handleConflict(id); },
  };
}

function copyIntakeId(item) {
  if (!item?.id) return;
  const text = `${item.id} ${globalThis.location ? `${location.origin}${location.pathname}${intakeRoutes().hash(item.id)}` : intakeRoutes().hash(item.id)}`;
  if (globalThis.navigator?.clipboard?.writeText) {
    navigator.clipboard.writeText(text).catch(() => {});
  }
  notice.value = `Copied ${item.id}`;
}

function openIntakeOrigin(item) {
  const url = safeLink(item?.origin_url);
  if (url) globalThis.open?.(url, "_blank", "noopener,noreferrer");
  else notice.value = "No source link on this item";
}

function syncIntakePalette(state, selectedItemObj, firstOpen) {
  const routes = intakeRoutes();
  const items = state.items.map((row) => ({
    id: row.id,
    title: row.id,
    description: row.title || `${row.source} · ${row.kind}`,
    glyph: "↓",
    href: routes.hash(row.id),
  }));
  const commands = [
    { id: "intake-new-paste", title: "New intake item", description: "paste text to add an intake item", glyph: "+", key: "c", run: () => openPasteBox() },
    { id: "intake-toggle-handled", title: state.showHandled ? "Hide handled intake items" : "Show handled intake items", description: "include dismissed and refused items", glyph: "✓", run: () => toggleShowHandled() },
  ];
  if (selectedItemObj && firstOpen) {
    commands.unshift({
      id: "intake-merge-task",
      title: "Merge into a task",
      description: `link ${selectedItemObj.id}-c${firstOpen.n} to an existing task`,
      glyph: "↓",
      run: () => openLinkTaskPicker(selectedItemObj, firstOpen, candidateActionOptions()),
    });
  }
  paletteCleanup?.();
  paletteCleanup = registerPalette("intake", items, commands);
}

function filterChoice(label, checked, onClick, count, extraClass = "") {
  return html`<button key=${label} type="button" role="menuitemcheckbox" aria-checked=${checked}
    class=${extraClass || undefined} onClick=${onClick}>
    <span>${checked ? "✓" : "　"} ${label}</span>
    ${count != null ? html`<b>${count}</b>` : null}
  </button>`;
}

export function IntakeSubtitle({ now }) {
  const state = intakeState.value;
  const view = computeIntakeView(state, now || Date.now());
  if (!state.loaded && !state.items.length) return "Incoming work";
  const parts = [`${view.newCount} new`, `${view.todayCount} today`];
  if (view.degradedSources.length) {
    parts.push(`${view.degradedSources.length} source${view.degradedSources.length === 1 ? "" : "s"} degraded`);
  }
  return parts.join(" · ");
}

export class IntakeQueue extends Component {
  componentDidMount() {
    ensureStreamSubscription();
    listAbort = new AbortController();
    loadIntakeList(listAbort.signal);
    this.syncRouteFilter(this.props.route);
    this.bindHooks();
  }
  componentDidUpdate(prevProps) {
    if (prevProps.route?.hash !== this.props.route?.hash) {
      this.syncRouteFilter(this.props.route);
    }
    this.bindHooks();
  }
  componentWillUnmount() {
    listAbort?.abort();
    paletteCleanup?.();
    paletteCleanup = null;
  }
  syncRouteFilter(route) {
    const slug = String(route?.path?.[0] ?? "").trim();
    if (!slug || slug === lastRouteSlug) return;
    lastRouteSlug = slug;
    if (/^IN-\d+$/i.test(slug) || /^\d+$/.test(slug)) return;
    const state = intakeState.peek();
    if (state.sources.some((s) => s.id === slug) || state.items.some((i) => i.source === slug)) {
      intakeState.value = { ...state, sourceFilters: [slug] };
    }
  }
  bindHooks() {
    const el = this.base?.querySelector?.('[data-list="intake-queue"]');
    if (!el) return;
    const state = intakeState.peek();
    const view = computeIntakeView(state, this.props.now || Date.now());
    const activeId = resolveSelectedIntakeId(this.props.route, state, view);
    const activeDetail = activeId ? state.details[activeId] : null;
    const activeItem = activeDetail?.item ?? state.items.find((row) => row.id === activeId) ?? null;
    const open = openCandidates(activeDetail?.candidates);
    const firstOpen = open[0] ?? null;

    el.uiSelect = (id) => {
      if (!id) return;
      intakeState.value = { ...intakeState.peek(), selectedId: id };
      const target = intakeRoutes().hash(id);
      if (globalThis.location && location.hash !== target) location.hash = target;
    };
    el.uiCreate = () => openPasteBox();
    el.uiDismiss = () => {
      if (!intakeState.peek().pasteOpen) return false;
      closePasteBox();
      return true;
    };
    el.uiContext = () => {
      const cur = intakeState.peek();
      const curView = computeIntakeView(cur, this.props.now || Date.now());
      const curId = resolveSelectedIntakeId(this.props.route, cur, curView);
      const curDetail = curId ? cur.details[curId] : null;
      const curItem = curDetail?.item ?? cur.items.find((row) => row.id === curId) ?? null;
      const curOpen = openCandidates(curDetail?.candidates)[0] ?? null;
      const primaryWord = curOpen?.action === "link" ? "accept as new" : "accept";
      const hints = [[["c"], "new intake item"]];
      if (curOpen) hints.push([["⌘↵"], primaryWord], [["dd"], "ignore"]);
      hints.push([["j", "k"], "next item"], [["h", "l"], "pane"], [["gt"], "tab"], [[":"], "palette"], [["?"], "keys"]);
      return {
        intake: true,
        item: curItem,
        hints,
        submit: () => {
          if (cur.pasteOpen) { submitPaste(); return; }
          if (curItem && curOpen && !cur.actionBusy) {
            acceptCandidate(curItem, curOpen, { ...candidateActionOptions(), action: "create" });
          }
        },
        remove: () => {
          if (cur.pasteOpen || !curItem) return;
          openIgnoreReason(curItem, curOpen, candidateActionOptions());
        },
        openLink: () => openIntakeOrigin(curItem),
        copy: () => copyIntakeId(curItem),
      };
    };
    syncList(el);
    syncIntakePalette(state, activeItem, firstOpen);
  }
  render({ route, now, retry }) {
    const state = intakeState.value;
    const nowMs = now || Date.now();
    const view = computeIntakeView(state, nowMs);
    const activeId = resolveSelectedIntakeId(route, state, view);
    const chips = [
      ...state.kindFilters.map((k) => ({ key: `kind:${k}`, label: k === "structured" ? "Structured" : "Unstructured", remove: () => toggleIntakeKindFilter(k) })),
      ...state.sourceFilters.map((s) => ({ key: `src:${s}`, label: s, remove: () => toggleIntakeSourceFilter(s) })),
      ...(state.showHandled ? [{ key: "handled", label: "Handled", remove: () => toggleShowHandled() }] : []),
    ];

    return html`<div class="ui-list in-queue-list" data-list="intake-queue">
      <div class="ui-list-header in-list-header">
        <${Menu} label="Filter ▾" title="Filter intake">${() => [
          html`<div key="type">
            <div class="ui-menu-label">Kind</div>
            ${filterChoice("Structured", state.kindFilters.includes("structured"), () => toggleIntakeKindFilter("structured"), view.structuredCount)}
            ${filterChoice("Unstructured", state.kindFilters.includes("unstructured"), () => toggleIntakeKindFilter("unstructured"), view.unstructuredCount)}
            ${filterChoice("Show handled", state.showHandled, () => toggleShowHandled(), null)}
          </div>`,
          html`<div key="sources">
            <div class="ui-menu-label">Sources</div>
            ${view.allSources.map((src) => {
              const bad = isSourceDegraded(src, nowMs);
              const glyph = bad ? "▲" : "✓";
              const label = `${glyph} ${src.id}`;
              const count = view.sourceCounts.get(src.id) ?? 0;
              return filterChoice(label, state.sourceFilters.includes(src.id), () => toggleIntakeSourceFilter(src.id), count, bad ? "in-menu-bad" : "");
            })}
          </div>`,
        ]}<//>
        ${chips.length ? html`<div class="ui-list-chips">${chips.map((chip) => html`
          <button key=${chip.key} type="button" class="ui-list-chip" title=${`Remove ${chip.label}`}
            aria-label=${`Remove ${chip.label}`} onClick=${chip.remove}>
            <span>${chip.label}</span><span aria-hidden="true">×</span>
          </button>`)}</div>` : null}
        <input type="search" data-search="" aria-label="Search intake" placeholder="/ search"
          value=${state.query} spellcheck=${false} autoComplete="off"
          onInput=${(event) => setIntakeQuery(event.currentTarget.value)} />
        <span class="ui-list-count" title=${`${view.filtered.length} of ${view.baseTotal}`}>${view.filtered.length}/${view.baseTotal}</span>
        <${Menu} label="⇅" title=${`Sort: ${state.sort}`}>${(close) => [
          filterChoice("Newest", state.sort === "newest", () => { setIntakeSort("newest"); close(); }, null),
          filterChoice("Oldest", state.sort === "oldest", () => { setIntakeSort("oldest"); close(); }, null),
          filterChoice("Source", state.sort === "source", () => { setIntakeSort("source"); close(); }, null),
        ]}<//>
        <button type="button" class="in-new-btn" data-act="new-intake" title="New intake item (c)"
          aria-label="New intake item" onClick=${() => openPasteBox()}>New <kbd>c</kbd></button>
      </div>
      ${state.error ? html`<${Fault} what="Intake" fault=${state.error} retry=${() => { loadIntakeList(); retry?.(); }} />` : null}
      ${!state.loaded && !state.items.length ? html`<${Loading} what="Intake" />` : null}
      <div class="ui-list-scroll in-list-scroll">
        ${view.groups.length ? view.groups.map((grp) => html`<div key=${grp.id} class="in-grp-wrap" data-group=${grp.id}>
          <div class="in-grp-h">
            <span class=${`in-grp-lbl${grp.id === "new" ? " new" : ""}`}>${grp.id === "new" ? "◆" : "✓"} ${grp.label}</span>
            <span class="in-grp-n mono muted">${grp.entries.length}</span>
          </div>
          ${grp.entries.map(({ item, degraded, candidates }) => {
            const selected = item.id === activeId;
            const candCount = Array.isArray(candidates) ? candidates.length : Number(item.candidate_count || 0);
            return html`<a key=${item.id} class=${`in-row${selected ? " sel" : ""}`} data-row="" data-item=${item.id}
              aria-current=${selected ? "page" : undefined}
              href=${intakeRoutes().hash(item.id)}
              title=${`${item.id} · ${item.source} · ${candCount} candidate${candCount === 1 ? "" : "s"}`}
              onClick=${() => { intakeState.value = { ...intakeState.peek(), selectedId: item.id }; }}>
              <span class="in-rk mono">${degraded ? html`<span class="in-row-bad" aria-label="degraded">▲</span> ` : null}${sourceTag(item.source)}</span>
              <span class="in-rt">${item.title || item.id}</span>
              <span class="in-ra mono muted">${formatAge(item.received, nowMs)}</span>
            </a>`;
          })}
        </div>`) : state.loaded ? html`<div class="in-empty" data-empty="queue">
          ${view.onlyStructured
            ? html`${view.onlySource.id} is structured: its items land as tasks on the <a class="in-link" href="#board">board</a>, so nothing waits here.`
            : state.items.length
              ? "Nothing matches these filters in the queue."
              : "No intake items yet. Press c to paste one."}
        </div>` : null}
      </div>
    </div>`;
  }
}

class PasteBox extends Component {
  componentDidMount() {
    this.base?.querySelector?.("textarea")?.focus();
  }
  render({ draft, title, busy }) {
    return html`<form class="ops-form in-paste-box" data-paste-box="" onSubmit=${(event) => { event.preventDefault(); submitPaste(); }}>
      <div class="in-paste-head">
        <span class="in-lbl">New intake item · paste</span>
        <span class="mono muted in-paste-hint">Cmd+Enter submit · Esc close (keeps draft)</span>
      </div>
      <input type="text" class="in-paste-title" aria-label="Title (optional)" placeholder="Title (optional — defaults to first line)"
        value=${title} disabled=${busy} onInput=${(event) => setPasteTitle(event.currentTarget.value)} />
      <textarea class="in-paste-ta mono" rows="6" aria-label="Paste raw intake text"
        placeholder="Paste a traceback, message, meeting notes, or email…"
        value=${draft} disabled=${busy}
        onInput=${(event) => setPasteDraft(event.currentTarget.value)}></textarea>
      <div class="in-paste-acts">
        <button type="submit" class="in-btn primary" data-primary-candidate="" disabled=${busy || !draft.trim()}>
          Add intake item <kbd>⌘↵</kbd>
        </button>
        <button type="button" class="in-btn ghost" disabled=${busy} onClick=${() => closePasteBox()}>
          Close <kbd>Esc</kbd>
        </button>
      </div>
    </form>`;
  }
}

export class IntakeFocus extends Component {
  componentDidMount() {
    this.ensureDetail();
  }
  componentDidUpdate() {
    this.ensureDetail();
  }
  componentWillUnmount() {
    detailAbort?.abort();
  }
  ensureDetail() {
    const state = intakeState.peek();
    const view = computeIntakeView(state, this.props.now || Date.now());
    const activeId = resolveSelectedIntakeId(this.props.route, state, view);
    if (!activeId) return;
    if (state.selectedId !== activeId) {
      intakeState.value = { ...state, selectedId: activeId };
    }
    const existing = state.details[activeId];
    const listItem = state.items.find((row) => row.id === activeId);
    const staleVersion = Boolean(listItem && existing?.item && existing.item.version !== listItem.version);
    if (!existing?.loaded || staleVersion) {
      if (this.loadingId === activeId && !staleVersion) return;
      this.loadingId = activeId;
      detailAbort?.abort();
      detailAbort = new AbortController();
      loadIntakeItem(activeId, detailAbort.signal).finally(() => {
        if (this.loadingId === activeId) this.loadingId = "";
      });
    }
  }
  render({ route, now, retry }) {
    const state = intakeState.value;
    const nowMs = now || Date.now();
    const view = computeIntakeView(state, nowMs);
    const activeId = resolveSelectedIntakeId(route, state, view);
    const detail = activeId ? state.details[activeId] : null;
    const item = detail?.item ?? state.items.find((row) => row.id === activeId) ?? null;
    const candidates = detail?.candidates ?? (Array.isArray(item?.candidates) ? item.candidates : []);
    const rawText = detail?.rawText ?? (item?.raw != null ? String(item.raw) : "");

    const pasteNode = state.pasteOpen
      ? html`<${PasteBox} draft=${state.pasteDraft} title=${state.pasteTitle} busy=${state.pasteBusy} />`
      : null;

    if (!item) {
      return html`<div class="in-focus-wrap">
        ${pasteNode}
        <div class="in-empty-focus">
          ${state.loaded
            ? view.onlyStructured
              ? html`<p class="muted">${view.onlySource.id} is structured: its items land as tasks on the <a class="in-link" href="#board">board</a>.</p>`
              : html`<p class="muted">Select an intake item or press <kbd>c</kbd> to paste one.</p>`
            : html`<${Loading} what="Intake item" />`}
        </div>
      </div>`;
    }

    const srcObj = view.sourcesById.get(item.source) ?? null;
    const degraded = isSourceDegraded(srcObj, nowMs);
    const cls = classifyIntakeItem(item, detail?.loaded ? candidates : null);
    const statusLabel = item.status === "dismissed" || item.status === "refused"
      ? item.status.toUpperCase()
      : cls.group === "new" ? "NEW" : cls.group.toUpperCase();
    const isNew = statusLabel === "NEW";
    const originHref = safeLink(item.origin_url);
    const receivedShort = formatReceived(item.received);
    const sourceLabel = `${item.source}${item.kind && item.kind !== item.source ? ` · ${item.kind}` : ""}`;
    const opts = candidateActionOptions();

    return html`<div class="in-focus-wrap" data-intake-id=${item.id}>
      ${pasteNode}
      <div class="in-head">
        <div class="in-dmeta">
          ${isNew ? html`<span class="in-chip ny">◆ NEW</span>` : html`<span class="in-st ok">✓ ${statusLabel}</span>`}
          <span class="in-meta-id">${item.id}</span>
          <span class="in-meta-src">${item.source} · ${item.kind}</span>
          ${item.author ? html`<span class="in-ell in-meta-author">${item.author}</span>` : null}
          ${receivedShort ? html`<span>received ${receivedShort}</span>` : null}
          <span>rule ${item.rule || "none"}</span>
          ${originHref ? html`<a class="in-link" href=${originHref} target="_blank" rel="noopener noreferrer">origin ↗</a>` : null}
        </div>
        <h2 class="in-dtitle">${item.title || item.id}</h2>
        ${degraded ? html`<div class="in-degraded" role="status">
          <span class="in-degraded-lbl">▲ ${item.source} degraded</span>
          <span> · ${sourceDegradedNote(srcObj)}</span>
        </div>` : null}
        ${detail?.error ? html`<${Fault} what=${item.id} fault=${detail.error} retry=${() => { loadIntakeItem(item.id); retry?.(); }} />` : null}
        <${CandidateWaitBox}
          item=${item}
          candidates=${candidates}
          busy=${state.actionBusy}
          onAccept=${(cand) => acceptCandidate(item, cand, { ...opts, action: "create" })}
          onLink=${(cand) => openLinkTaskPicker(item, cand, opts)}
          onIgnore=${(cand) => openIgnoreReason(item, cand, opts)} />
      </div>
      <${CandidateTabs}
        item=${item}
        candidates=${candidates}
        rawText=${rawText}
        sourceLabel=${sourceLabel}
        receivedLabel=${receivedShort}
        tab=${state.tab}
        onTab=${(nextTab) => setIntakeTab(nextTab)} />
    </div>`;
  }
}

export { staleWrite };
