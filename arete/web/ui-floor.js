import { Component, h } from "./vendor-preact.js";
import { effect, signal } from "./vendor-signals.js";
import htm from "./vendor-htm.js";
import { webFetch } from "./ui-request.js";
import { onStreamEvent } from "./ui-live.js";
import { isSafeKey, stripUnsafeKeys } from "./ui-safe.js";
import { Menu } from "./ui-menu.js";
import { actions, dispatch } from "./ui-actions.js";
import { register as registerPalette } from "./ui-palette.js";
import { pane, selectItem, syncList } from "./ui-keys.js";
import { selectedLine, selectLine, topbarState } from "./ui-topbar.js";
import { Fault, Loading } from "./ui-states.js";
import { BudgetTicks, Spark14d, StationTicks, WipTicks, normalizeBand } from "./ui-ticks.js";
import {
  LineRunChart,
  LiveMachines,
  RecentActivityDetail,
  RecentActivityList,
  buildLineTimeline,
  buildLiveMachines,
  fetchFloorRuns,
  fetchRunSteps,
  formatHM,
  runMatchesLine,
} from "./ui-floor-chart.js";
import { FloorDisplaySwitch, FloorTimeline } from "./ui-floor-timeline.js";

const html = htm.bind(h);

export const FLOOR_SCREEN_PATH = "/api/v1/screens/floor";
export const LINES_API_PATH = "/api/v1/lines";
export const SOURCES_API_PATH = "/api/v1/sources";
export const DEVICES_API_PATH = "/api/v1/devices";
export const INBOX_API_PATH = "/api/v1/inbox?state=open";
export const COST_TODAY_PATH = "/api/v1/insights/cost?by=day&days=1";
export const INSIGHTS_TODAY_PATH = "/api/v1/screens/insights?days=1";
export const TASKS_API_PATH = "/api/v1/tasks";

const STATUS_RANK = { "needs-you": 0, fault: 1, running: 2, idle: 3 };
const SHIPPED_RUN_STATUSES = new Set(["done", "pr", "merged"]);
const ACTIVE_RUN_STATUSES = new Set(["running", "queued", "waiting", "needs-info"]);

function initialFloorState() {
  return {
    now: "",
    andon: null,
    handledWithoutYouPct: null,
    lines: [],
    live: [],
    series: null,
    runs: [],
    stepsByRun: {},
    inbox: {},
    sources: [],
    devices: [],
    tasks: [],
    spendToday: 0,
    budgetToday: 120,
    frozenOrder: [],
    loaded: false,
    loading: false,
    error: null,
  };
}

export const floorState = signal(initialFloorState());
export const floorLayout = signal("list");
export const floorFilters = signal({ ny: false, fault: false });
export const floorSort = signal("status");

export function resetFloorState() {
  floorState.value = initialFloorState();
  floorLayout.value = "list";
  floorFilters.value = { ny: false, fault: false };
  floorSort.value = "status";
}

function normalizePriority(value) {
  if (value === 1 || value === "1" || value === "high" || value === "HIGH") return 1;
  if (value === 2 || value === "2" || value === "med" || value === "medium" || value === "MED") return 2;
  if (value === 3 || value === "3" || value === "low" || value === "LOW") return 3;
  return 0;
}

function zoneFromCounts(standing, limit, aim, prev) {
  const lim = Number.isFinite(limit) && limit > 0 ? limit : 10;
  const target = Number.isFinite(aim) && aim > 0 ? aim : 5;
  if (standing >= 2 * lim) return ["OVERLOADED", `${standing} standing, at or above twice limit ${lim}`];
  if (standing >= lim) return ["REACTIVE", `${standing} standing, limit ${lim}`];
  if (standing < target) {
    if (prev?.zone === "STABLE" && standing === prev.standing) return [prev.zone, prev.why ?? ""];
    return ["ROBUST", `${standing} standing, under aim ${target}`];
  }
  return ["STABLE", `${standing} standing, under limit ${lim}`];
}

function formatAge(iso, nowMs = Date.now()) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return "";
  const mins = Math.max(0, Math.floor((nowMs - ts) / 60000));
  if (mins < 60) return `${mins}m`;
  if (mins < 1440) return `${Math.floor(mins / 60)}h ${mins % 60}m`;
  return `${Math.floor(mins / 1440)}d`;
}

function todayKey(nowMs = Date.now()) {
  const d = new Date(nowMs);
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, "0");
  const day = String(d.getDate()).padStart(2, "0");
  return `${y}-${m}-${day}`;
}

function isSameLocalDay(iso, nowMs = Date.now()) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return false;
  return todayKey(ts) === todayKey(nowMs);
}

function runCostUsd(run) {
  if (!run || typeof run !== "object") return 0;
  if (Number.isFinite(Number(run.cost_nusd))) return Number(run.cost_nusd) / 1e9;
  if (Number.isFinite(Number(run.cost_usd))) return Number(run.cost_usd);
  return 0;
}

function inboxLineId(item, runsById) {
  if (item?.line) return String(item.line);
  const rid = item?.run_id || (typeof item?.subject === "string" && item.subject.startsWith("run:")
    ? item.subject.slice(4)
    : typeof item?.subject === "string" && item.subject.startsWith("step:")
      ? item.subject.slice(5).split("/")[0]
      : "");
  if (rid && runsById?.get(rid)?.line) return String(runsById.get(rid).line);
  if (rid && runsById?.get(rid)?.repo) return String(runsById.get(rid).repo);
  return "";
}

function extractPatchFields(event) {
  const fields = event?.data?.fields;
  const patch = {};
  if (fields && typeof fields === "object") {
    for (const [key, val] of Object.entries(fields)) {
      if (!isSafeKey(key)) continue;
      patch[key] = val && typeof val === "object"
        ? ("new" in val ? val.new : "after" in val ? val.after : val)
        : val;
    }
  } else if (event?.data && typeof event.data === "object") {
    Object.assign(patch, stripUnsafeKeys(event.data));
  }
  return patch;
}

export function isSourceDegraded(src) {
  if (!src || typeof src !== "object") return false;
  if (src.health && src.health !== "ok") return true;
  if (Number(src.error_streak) > 0) return true;
  if (src.backoff_until && Date.parse(src.backoff_until) > Date.now()) return true;
  return Boolean(src.why);
}

export function sortedSources(sources = []) {
  return [...(Array.isArray(sources) ? sources : [])].sort((a, b) => {
    const ba = isSourceDegraded(a) ? 0 : 1;
    const bb = isSourceDegraded(b) ? 0 : 1;
    if (ba !== bb) return ba - bb;
    return String(a?.id ?? "").localeCompare(String(b?.id ?? ""));
  });
}

export function isDeviceUp(dev) {
  if (!dev || typeof dev !== "object") return false;
  if (dev.state) return dev.state === "up";
  return dev.status === "ok";
}

export function sortedDevices(devices = []) {
  return [...(Array.isArray(devices) ? devices : [])].sort((a, b) => {
    const ba = isDeviceUp(a) ? 1 : 0;
    const bb = isDeviceUp(b) ? 1 : 0;
    if (ba !== bb) return ba - bb;
    return String(a?.id ?? a?.name ?? "").localeCompare(String(b?.id ?? b?.name ?? ""));
  });
}

export function buildRecentActivity(state) {
  const entries = [];
  const tasks = Array.isArray(state?.tasks) ? state.tasks : [];
  for (const task of tasks) {
    if (!task?.id) continue;
    const at = task.updated || task.created || "";
    if (!at) continue;
    entries.push({
      id: `task:${task.id}:${at}`,
      at,
      task: task.id,
      run: "",
      line: task.line || "",
      repo: task.repo || "",
      who: task.owner || task.state || "task",
      text: task.title || `${task.state || "updated"} ${task.id}`,
    });
  }
  const runs = Array.isArray(state?.runs) ? state.runs : [];
  for (const run of runs) {
    if (!run?.id) continue;
    const at = run.finished || run.started || "";
    if (!at) continue;
    const taskRef = run.task || run.issue_key || "";
    entries.push({
      id: `run:${run.id}:${at}`,
      at,
      task: taskRef,
      run: run.id,
      line: run.line || "",
      repo: run.repo || "",
      who: run.adw || run.kind || "run",
      text: run.summary || `${run.status || "run"} · ${run.node || run.kind || run.id}`,
    });
  }
  entries.sort((a, b) => (Date.parse(b.at) || 0) - (Date.parse(a.at) || 0) || a.id.localeCompare(b.id));
  return entries;
}

export function enrichFloorLine(line, state, nowMs = Date.now()) {
  const id = String(line?.id ?? "");
  const repo = String(line?.repo ?? "");
  const runs = Array.isArray(state?.runs) ? state.runs : [];
  const live = Array.isArray(state?.live) ? state.live : [];
  const runsById = new Map();
  for (const r of runs) if (r?.id) runsById.set(r.id, r);
  for (const r of live) if (r?.id) runsById.set(r.id, { ...(runsById.get(r.id) ?? {}), ...r });

  const allLineRuns = [...runsById.values()].filter((r) => runMatchesLine(r, line));
  const runningRuns = allLineRuns.filter((r) => r.status === "running");
  const waitingRuns = allLineRuns.filter((r) => r.status === "waiting" || r.status === "needs-info");
  const faultsToday = allLineRuns.filter((r) =>
    (r.status === "failed" || r.status === "interrupted") && isSameLocalDay(r.finished || r.started, nowMs)
  ).length;

  const openInbox = Object.values(state?.inbox ?? {}).filter((item) => item && item.state === "open");
  const lineInbox = openInbox.filter((item) => {
    const target = inboxLineId(item, runsById);
    return target === id || (repo && target === repo);
  }).sort((a, b) => normalizePriority(a.priority) - normalizePriority(b.priority)
    || (Date.parse(a.raised ?? a.created ?? "") || 0) - (Date.parse(b.raised ?? b.created ?? "") || 0));

  const needItems = lineInbox.filter((item) => {
    const p = normalizePriority(item.priority);
    return p === 1 || p === 2;
  });
  const topNeed = needItems[0] ?? null;
  const stations = Array.isArray(line?.stations) ? line.stations : [];
  const hasWaitingStation = stations.some((s) => s.state === "waiting" || s.state === "needs-you");
  const hasFaultStation = stations.some((s) => s.state === "fault");
  const hasRunningStation = stations.some((s) => s.state === "running" || s.state === "run");

  const runningCount = Math.max(Number(line?.runs_going) || 0, runningRuns.length);
  const waitingCount = Math.max(waitingRuns.length, needItems.length ? Math.min(needItems.length, Math.max(1, waitingRuns.length || 1)) : 0);
  const wipLimit = Math.max(1, Number(line?.wip_limit ?? line?.concurrency ?? 1) || 1);
  const wip = Math.max(runningCount + waitingCount, Number(line?.tasks_in_progress) || 0);

  let status = "idle";
  if (topNeed || waitingRuns.length > 0 || hasWaitingStation) status = "needs-you";
  else if (hasFaultStation || allLineRuns.some((r) => (r.status === "failed" || r.status === "interrupted") && isSameLocalDay(r.finished || r.started, nowMs))) status = "fault";
  else if (runningCount > 0 || hasRunningStation) status = "running";

  const seriesLine = state?.series?.lines?.[id] ?? null;
  const counts = Array.isArray(seriesLine?.counts) ? seriesLine.counts : [];
  const dates = Array.isArray(state?.series?.dates) ? state.series.dates : [];
  const todayDone = counts.length ? (Number(counts.at(-1)) || 0)
    : allLineRuns.filter((r) => SHIPPED_RUN_STATUSES.has(r.status) && isSameLocalDay(r.finished || r.started, nowMs)).length;
  const band = normalizeBand(seriesLine?.band ?? [0, 0]);

  const faultRun = allLineRuns.find((r) => r.status === "failed" || r.status === "interrupted");
  const question = topNeed?.title
    || (status === "fault" ? (faultRun?.summary || `Fault on ${line?.name || id}`) : "");
  const topItem = topNeed?.id || "";
  const topItemAge = topNeed ? formatAge(topNeed.raised || topNeed.created || topNeed.updated, nowMs) : "";

  const adws = [];
  if (line?.adw_route) adws.push(String(line.adw_route));
  for (const r of allLineRuns) {
    if (r.adw && !adws.includes(String(r.adw))) adws.push(String(r.adw));
  }
  const lineSources = (Array.isArray(state?.sources) ? state.sources : [])
    .filter((s) => s && (s.line === id || (repo && s.feeds === repo)))
    .map((s) => s.id);

  const health = line?.paused ? "held"
    : status === "fault" ? "fault"
      : status === "needs-you" ? "waiting on you"
        : lineSources.some((sid) => isSourceDegraded((state?.sources ?? []).find((s) => s.id === sid)))
          ? "source degraded"
          : "healthy";

  return {
    id,
    line,
    status,
    paused: Boolean(line?.paused),
    pausedWhy: String(line?.paused_why ?? ""),
    running: runningCount,
    waiting: waitingCount,
    wip,
    wipLimit,
    stations,
    todayDone,
    band,
    counts,
    dates,
    faultsToday,
    question,
    topItem,
    topItemAge,
    adws,
    sources: lineSources,
    health,
  };
}

function compareEntries(a, b, sortKey) {
  if (sortKey === "name") return String(a.line.name || a.id).localeCompare(String(b.line.name || b.id));
  if (sortKey === "throughput") return b.todayDone - a.todayDone || a.id.localeCompare(b.id);
  if (sortKey === "waiting") return b.waiting - a.waiting || (STATUS_RANK[a.status] ?? 4) - (STATUS_RANK[b.status] ?? 4) || a.id.localeCompare(b.id);
  return (STATUS_RANK[a.status] ?? 4) - (STATUS_RANK[b.status] ?? 4) || String(a.line.name || a.id).localeCompare(String(b.line.name || b.id));
}

export function computeFloorRows(state, filters = floorFilters.peek(), sortKey = floorSort.peek(), nowMs = Date.now()) {
  const enriched = (Array.isArray(state?.lines) ? state.lines : []).map((line) => enrichFloorLine(line, state, nowMs));
  const byId = new Map(enriched.map((entry) => [entry.id, entry]));
  const frozen = Array.isArray(state?.frozenOrder) ? state.frozenOrder : [];
  let ordered;
  if (frozen.length) {
    ordered = [];
    const seen = new Set();
    for (const id of frozen) {
      const entry = byId.get(id);
      if (entry && !seen.has(id)) {
        seen.add(id);
        ordered.push(entry);
      }
    }
    const extras = enriched.filter((entry) => !seen.has(entry.id)).sort((a, b) => compareEntries(a, b, sortKey));
    ordered.push(...extras);
  } else {
    ordered = [...enriched].sort((a, b) => compareEntries(a, b, sortKey));
  }

  const nyCount = enriched.filter((e) => e.status === "needs-you").length;
  const faultCount = enriched.filter((e) => e.status === "fault").length;
  const filtered = ordered.filter((entry) => {
    if (filters?.ny && entry.status !== "needs-you") return false;
    if (filters?.fault && entry.status !== "fault") return false;
    return true;
  });
  return { all: ordered, rows: filtered, nyCount, faultCount };
}

export function resortFloorLines(sortKey = floorSort.peek(), nowMs = Date.now()) {
  const prev = floorState.peek();
  const enriched = (Array.isArray(prev.lines) ? prev.lines : []).map((line) => enrichFloorLine(line, prev, nowMs));
  const nextOrder = [...enriched].sort((a, b) => compareEntries(a, b, sortKey)).map((e) => e.id);
  floorState.value = { ...prev, frozenOrder: nextOrder };
}

export function setFloorSort(sortKey) {
  if (!["status", "name", "throughput", "waiting"].includes(sortKey)) return;
  floorSort.value = sortKey;
  resortFloorLines(sortKey);
}

export function toggleFloorFilter(key) {
  if (key !== "ny" && key !== "fault") return;
  const prev = floorFilters.peek();
  floorFilters.value = { ...prev, [key]: !prev[key] };
}

export function setFloorLayout(next) {
  if (next !== "list" && next !== "timeline") return;
  floorLayout.value = next;
}

export function toggleFloorLayout() {
  floorLayout.value = floorLayout.peek() === "timeline" ? "list" : "timeline";
}

function updateAndonForInbox(state, event) {
  const data = event?.data ?? {};
  const raw = data.id ?? event?.subject ?? "";
  const id = String(raw).replace(/^inbox:/, "");
  if (!isSafeKey(id)) return state;
  const prevMap = state.inbox ?? {};
  const prevItem = Object.hasOwn(prevMap, id) ? prevMap[id] : undefined;
  const nextState = event.kind === "inbox.resolved"
    ? "resolved"
    : String(data.state ?? (event.kind === "inbox.raised" ? "open" : prevItem?.state ?? "open"));
  const nextPrio = normalizePriority(data.priority ?? prevItem?.priority ?? 1);
  const nextMap = { ...prevMap };
  if (nextState === "open") {
    nextMap[id] = {
      id,
      priority: nextPrio,
      state: "open",
      line: data.line ?? prevItem?.line ?? "",
      run_id: data.run_id ?? prevItem?.run_id ?? "",
      subject: data.subject ?? prevItem?.subject ?? "",
      title: data.title ?? prevItem?.title ?? "",
      raised: data.raised ?? prevItem?.raised ?? event.at ?? new Date().toISOString(),
    };
  } else {
    delete nextMap[id];
  }

  const base = state.andon ?? { count: 0, high: 0, med: 0, low: 0, standing: 0, limit: 10, aim: 5, zone: "ROBUST", why: "" };
  let high = Number(base.high) || 0;
  let med = Number(base.med) || 0;
  let low = Number(base.low) || 0;
  const adjust = (prio, delta) => {
    if (prio === 1) high = Math.max(0, high + delta);
    else if (prio === 2) med = Math.max(0, med + delta);
    else if (prio === 3) low = Math.max(0, low + delta);
  };
  const wasOpen = prevItem?.state === "open";
  const isOpen = nextState === "open";
  if (wasOpen) adjust(normalizePriority(prevItem.priority), -1);
  if (isOpen) adjust(nextPrio, 1);
  else if (!wasOpen && event.kind === "inbox.resolved") adjust(nextPrio, -1);

  const count = high + med;
  const standing = high + med + low;
  const [zone, why] = zoneFromCounts(standing, base.limit, base.aim, base);
  return {
    ...state,
    inbox: nextMap,
    andon: { ...base, count, high, med, low, standing, zone, why },
  };
}

function updateLinesForRunAndStep(lines, nextLive, targetLineId, nodeName, stepState, runDelta = 0) {
  return lines.map((line) => {
    const isTarget = Boolean(targetLineId) && line.id === targetLineId;
    const runningOnLine = nextLive.filter((r) => r.status === "running" && runMatchesLine(r, line)).length;
    const runsGoing = isTarget
      ? Math.max(runningOnLine, Math.max(0, (Number(line.runs_going) || 0) + runDelta))
      : (Number(line.runs_going) || 0);
    let stations = line.stations;
    if (Array.isArray(stations) && nodeName && (isTarget || (!targetLineId && stations.some((s) => s.name === nodeName)))) {
      stations = stations.map((st) => {
        if (st.name !== nodeName) return st;
        const wip = stepState === "running" || stepState === "waiting" ? Math.max(1, Number(st.wip) || 0) : 0;
        return { ...st, state: stepState, wip };
      });
    }
    return { ...line, runs_going: runsGoing, stations };
  });
}

function applyFloorRunEvent(state, event, nowMs) {
  const row = event?.data;
  const id = row?.id ?? (typeof event?.subject === "string" && event.subject.startsWith("run:") ? event.subject.slice(4) : "");
  if (!id || typeof row?.status !== "string") return state;

  const prevRuns = Array.isArray(state.runs) ? state.runs : [];
  const prevRun = prevRuns.find((r) => r.id === id) ?? (state.live ?? []).find((r) => r.id === id) ?? null;
  const mergedRun = {
    ...(prevRun ?? {}),
    ...row,
    id,
    started: row.started ?? prevRun?.started ?? event.at ?? new Date(nowMs).toISOString(),
  };

  const runs = prevRun
    ? prevRuns.map((r) => r.id === id ? mergedRun : r)
    : [mergedRun, ...prevRuns];

  const prevLive = Array.isArray(state.live) ? state.live : [];
  const isActive = ACTIVE_RUN_STATUSES.has(mergedRun.status);
  const live = isActive
    ? (prevLive.some((r) => r.id === id) ? prevLive.map((r) => r.id === id ? { ...r, ...mergedRun } : r) : [mergedRun, ...prevLive])
    : prevLive.filter((r) => r.id !== id);

  const costDelta = Math.max(0, runCostUsd(mergedRun) - runCostUsd(prevRun));
  const spendToday = Math.max(0, (Number(state.spendToday) || 0) + costDelta);

  const stepState = mergedRun.status === "running" ? "running"
    : mergedRun.status === "waiting" || mergedRun.status === "needs-info" ? "waiting"
      : mergedRun.status === "failed" || mergedRun.status === "interrupted" ? "fault"
        : "done";
  const matchedLine = (state.lines ?? []).find((l) => runMatchesLine(mergedRun, l));
  const lineId = matchedLine?.id ?? mergedRun.line ?? "";
  const runDelta = Number(mergedRun.status === "running") - Number(prevRun?.status === "running");
  const lines = updateLinesForRunAndStep(state.lines ?? [], live, lineId, mergedRun.node || mergedRun.step || "", stepState, runDelta);

  let series = state.series;
  if (lineId && SHIPPED_RUN_STATUSES.has(mergedRun.status) && !SHIPPED_RUN_STATUSES.has(prevRun?.status ?? "")) {
    const prevSeriesLines = series?.lines ?? {};
    const prevEntry = prevSeriesLines[lineId];
    if (prevEntry && Array.isArray(prevEntry.counts) && prevEntry.counts.length) {
      const nextCounts = [...prevEntry.counts];
      nextCounts[nextCounts.length - 1] = (Number(nextCounts.at(-1)) || 0) + 1;
      series = { ...series, lines: { ...prevSeriesLines, [lineId]: { ...prevEntry, counts: nextCounts } } };
    }
  }

  let next = { ...state, runs, live, lines, spendToday, series };
  if (row.andon && typeof row.andon === "object") {
    next = { ...next, andon: { ...(next.andon ?? {}), ...row.andon } };
  } else if ((mergedRun.status === "waiting" || mergedRun.status === "needs-info")
      && !(prevRun?.status === "waiting" || prevRun?.status === "needs-info")) {
    const hasInbox = Object.values(next.inbox ?? {}).some((it) => it && it.state === "open" && it.run_id === id);
    if (!hasInbox) {
      const base = next.andon ?? { count: 0, high: 0, med: 0, low: 0, standing: 0, limit: 10, aim: 5, zone: "ROBUST", why: "" };
      const prio = normalizePriority(row.priority ?? 1) || 1;
      const high = (Number(base.high) || 0) + (prio === 1 ? 1 : 0);
      const med = (Number(base.med) || 0) + (prio === 2 ? 1 : 0);
      const low = Number(base.low) || 0;
      const count = high + med;
      const standing = high + med + low;
      const [zone, why] = zoneFromCounts(standing, base.limit, base.aim, base);
      next = {
        ...next,
        andon: { ...base, count, high, med, low, standing, zone, why },
        inbox: {
          ...next.inbox,
          [`run:${id}`]: {
            id: row.triage_id || `run:${id}`,
            priority: prio,
            state: "open",
            line: lineId,
            run_id: id,
            subject: `run:${id}`,
            title: row.question || row.summary || `${mergedRun.task || id} needs you`,
            raised: event.at ?? new Date(nowMs).toISOString(),
          },
        },
      };
    }
  }
  return next;
}

function applyFloorStepEvent(state, event, nowMs) {
  const step = event?.data;
  const runId = step?.run ?? step?.run_id ?? (typeof event?.subject === "string" && event.subject.startsWith("step:")
    ? event.subject.slice(5).split("/")[0] : "");
  if (!runId) return state;
  const nodeName = String(step?.node || step?.step || step?.name || "");
  const attempt = Number(step?.try ?? 1) || 1;
  const stepStatus = step?.status ?? (event.kind === "step.started" ? "running" : step?.ok === false ? "fault" : "done");

  const prevSteps = Array.isArray(state.stepsByRun?.[runId]) ? state.stepsByRun[runId] : [];
  const idx = prevSteps.findIndex((s) => (s.node || s.name) === nodeName && (Number(s.try ?? 1) || 1) === attempt);
  const prevStep = idx >= 0 ? prevSteps[idx] : null;
  const mergedStep = {
    ...(prevStep ?? {}),
    ...step,
    run_id: runId,
    node: nodeName,
    name: nodeName,
    try: attempt,
    status: stepStatus,
    queued_at: step?.queued_at ?? prevStep?.queued_at ?? event.at ?? new Date(nowMs).toISOString(),
  };
  const nextSteps = idx >= 0 ? prevSteps.map((s, i) => i === idx ? mergedStep : s) : [...prevSteps, mergedStep];
  const stepsByRun = { ...(state.stepsByRun ?? {}), [runId]: nextSteps };

  const costDelta = Math.max(0, runCostUsd(mergedStep) - runCostUsd(prevStep));
  const spendToday = Math.max(0, (Number(state.spendToday) || 0) + costDelta);

  const targetRun = (state.runs ?? []).find((r) => r.id === runId) ?? (state.live ?? []).find((r) => r.id === runId);
  const matchedLine = targetRun ? (state.lines ?? []).find((l) => runMatchesLine(targetRun, l)) : null;
  const lines = updateLinesForRunAndStep(state.lines ?? [], state.live ?? [], matchedLine?.id ?? targetRun?.line ?? "", nodeName, stepStatus);
  const live = (state.live ?? []).map((r) => r.id === runId ? { ...r, node: nodeName } : r);
  return { ...state, stepsByRun, spendToday, lines, live };
}

function applyFloorLineEvent(state, event) {
  const id = event?.data?.id ?? (typeof event?.subject === "string" && event.subject.startsWith("line:")
    ? event.subject.slice(5) : "");
  if (!id) return state;
  const patch = extractPatchFields(event);
  if (event.ver != null && patch.version == null) patch.version = event.ver;
  const exists = (state.lines ?? []).some((line) => line.id === id);
  const lines = exists
    ? state.lines.map((line) => line.id === id ? { ...line, ...patch } : line).filter((line) => !line.archived)
    : patch.archived ? state.lines : [...state.lines, { id, name: patch.name ?? id, stations: [], ...patch }];
  return { ...state, lines };
}

function applyFloorSourceEvent(state, event, nowMs) {
  const data = event?.data ?? {};
  const id = data.source ?? data.id ?? (typeof event?.subject === "string" && event.subject.startsWith("source:")
    ? event.subject.slice(7) : "");
  if (!id) return state;
  const prev = Array.isArray(state.sources) ? state.sources : [];
  const existing = prev.find((s) => s.id === id);
  const at = event.at ?? new Date(nowMs).toISOString();
  const patch = {};
  if (event.kind === "source.failed") {
    patch.error_streak = Number(data.error_streak ?? ((Number(existing?.error_streak) || 0) + 1));
    patch.why = data.error ?? data.why ?? "poll failed";
    patch.note = data.error ?? data.note ?? existing?.note ?? "";
    patch.backoff_until = data.backoff_until ?? existing?.backoff_until ?? null;
    patch.polled = at;
    patch.health = "degraded";
  } else if (event.kind === "source.polled") {
    patch.error_streak = 0;
    patch.why = null;
    patch.backoff_until = null;
    patch.last_ok = at;
    patch.polled = at;
    patch.health = "ok";
  } else {
    Object.assign(patch, extractPatchFields(event));
  }
  const sources = existing
    ? prev.map((s) => s.id === id ? { ...s, ...patch } : s)
    : [...prev, { id, ...patch }];
  return { ...state, sources };
}

function applyFloorDeviceEvent(state, event) {
  const data = event?.data ?? {};
  const id = data.id ?? data.name ?? data.device ?? (typeof event?.subject === "string" && event.subject.startsWith("device:")
    ? event.subject.slice(7) : "");
  if (!id) return state;
  const prev = Array.isArray(state.devices) ? state.devices : [];
  const existing = prev.find((d) => d.id === id || d.name === id);
  const patch = extractPatchFields(event);
  if (data.status) patch.status = data.status;
  if (data.state) patch.state = data.state;
  const devices = existing
    ? prev.map((d) => (d.id === id || d.name === id) ? { ...d, ...patch } : d)
    : [...prev, { id, status: patch.status ?? "unprobed", leases: [], ...patch }];
  return { ...state, devices };
}

export function applyFloorEvent(state, event, nowMs = Date.now()) {
  if (!event?.kind) return state;
  if (event.kind.startsWith("run.")) return applyFloorRunEvent(state, event, nowMs);
  if (event.kind.startsWith("step.")) return applyFloorStepEvent(state, event, nowMs);
  if (event.kind.startsWith("inbox.")) return updateAndonForInbox(state, event);
  if (event.kind === "line.changed") return applyFloorLineEvent(state, event);
  if (event.kind.startsWith("source.")) return applyFloorSourceEvent(state, event, nowMs);
  if (event.kind === "device.changed") return applyFloorDeviceEvent(state, event);
  return state;
}

async function readJson(url, signal) {
  try {
    const response = await webFetch(url, { cache: "no-store", signal });
    if (!response.ok) return { error: { status: response.status, message: `HTTP ${response.status}` } };
    const body = await response.json().catch(() => null);
    return body && typeof body === "object" ? { data: body } : { error: { status: response.status, message: "Malformed response" } };
  } catch (error) {
    if (error?.name === "AbortError") return { aborted: true };
    return { error: { status: null, message: "Network error" } };
  }
}

export async function loadLineSteps(lineId, signal) {
  const st = floorState.peek();
  const line = (st.lines ?? []).find((l) => l.id === lineId);
  if (!line) return;
  const win = Date.now() - 24 * 3600 * 1000;
  const candidates = [];
  for (const r of [...(st.live ?? []), ...(st.runs ?? [])]) {
    if (!r?.id || !runMatchesLine(r, line)) continue;
    const active = ACTIVE_RUN_STATUSES.has(r.status);
    const recent = Date.parse(r.started ?? "") >= win;
    if ((active || recent) && !st.stepsByRun?.[r.id] && !candidates.includes(r.id)) {
      candidates.push(r.id);
    }
    if (candidates.length >= 6) break;
  }
  if (!candidates.length) return;
  const results = await Promise.all(candidates.map(async (rid) => [rid, await fetchRunSteps(rid, signal)]));
  if (signal?.aborted) return;
  const nextSteps = { ...(floorState.peek().stepsByRun ?? {}) };
  let changed = false;
  for (const [rid, steps] of results) {
    if (isSafeKey(rid) && Array.isArray(steps)) {
      nextSteps[rid] = steps;
      changed = true;
    }
  }
  if (changed) floorState.value = { ...floorState.peek(), stepsByRun: nextSteps };
}

export async function loadFloor(signal) {
  floorState.value = { ...floorState.peek(), loading: true };
  const [floorRes, linesRes, sourcesRes, devicesRes, inboxRes, runsList, costRes, insightsRes, tasksRes] = await Promise.all([
    readJson(FLOOR_SCREEN_PATH, signal),
    readJson(LINES_API_PATH, signal),
    readJson(SOURCES_API_PATH, signal),
    readJson(DEVICES_API_PATH, signal),
    readJson(INBOX_API_PATH, signal),
    fetchFloorRuns(signal),
    readJson(COST_TODAY_PATH, signal),
    readJson(INSIGHTS_TODAY_PATH, signal),
    readJson(TASKS_API_PATH, signal),
  ]);
  if (signal?.aborted) return floorState.peek();

  const prev = floorState.peek();
  const floorBody = floorRes.data ?? null;
  const rawLines = Array.isArray(floorBody?.lines)
    ? floorBody.lines
    : Array.isArray(linesRes.data?.lines) ? linesRes.data.lines : prev.lines;
  const linesById = new Map((Array.isArray(linesRes.data?.lines) ? linesRes.data.lines : []).map((l) => [l.id, l]));
  const mergedLines = rawLines.map((l) => ({ ...(linesById.get(l.id) ?? {}), ...l }));

  const inbox = {};
  if (Array.isArray(inboxRes.data?.items)) {
    for (const item of inboxRes.data.items) {
      if (isSafeKey(item?.id)) inbox[item.id] = item;
    }
  } else {
    Object.assign(inbox, prev.inbox);
  }

  const runs = Array.isArray(runsList) ? runsList : prev.runs;
  const live = Array.isArray(floorBody?.live) ? floorBody.live : prev.live;
  const sources = Array.isArray(sourcesRes.data?.sources) ? sourcesRes.data.sources : prev.sources;
  const devices = Array.isArray(devicesRes.data?.devices) ? devicesRes.data.devices : prev.devices;
  const tasks = Array.isArray(tasksRes.data?.tasks) ? tasksRes.data.tasks : prev.tasks;

  const costData = costRes.data;
  const spendToday = Number.isFinite(Number(costData?.cost_usd))
    ? Number(costData.cost_usd)
    : runs.filter((r) => isSameLocalDay(r.finished || r.started)).reduce((sum, r) => sum + runCostUsd(r), 0);
  const budgetToday = Number(insightsRes.data?.budgetDailyUsd) > 0
    ? Number(insightsRes.data.budgetDailyUsd)
    : prev.budgetToday || 120;

  const nextBase = {
    ...prev,
    now: floorBody?.now ?? prev.now,
    andon: floorBody?.andon ?? prev.andon,
    handledWithoutYouPct: floorBody?.handledWithoutYouPct ?? insightsRes.data?.handledWithoutYouPct ?? prev.handledWithoutYouPct,
    lines: mergedLines,
    live,
    series: floorBody?.series ?? prev.series,
    runs,
    inbox,
    sources,
    devices,
    tasks,
    spendToday,
    budgetToday,
    loaded: true,
    loading: false,
    error: !floorBody && !linesRes.data ? (floorRes.error ?? linesRes.error) : null,
  };

  const enriched = mergedLines.map((l) => enrichFloorLine(l, nextBase));
  const frozenOrder = prev.frozenOrder.length
    ? prev.frozenOrder
    : [...enriched].sort((a, b) => compareEntries(a, b, floorSort.peek())).map((e) => e.id);

  const next = { ...nextBase, frozenOrder };
  floorState.value = next;

  const curSel = selectedLine.peek();
  const validSel = mergedLines.some((l) => l.id === curSel) ? curSel : (frozenOrder[0] || mergedLines[0]?.id || "");
  if (validSel && validSel !== curSel) selectLine(validSel);
  if (validSel) loadLineSteps(validSel, signal);
  return next;
}

export function connectFloor() {
  return onStreamEvent((event) => {
    if (event.kind === "reset") {
      loadFloor();
      return;
    }
    const prev = floorState.peek();
    const next = applyFloorEvent(prev, event);
    if (next !== prev) floorState.value = next;
  });
}

function patchLineInState(updated) {
  if (!updated?.id) return;
  const prev = floorState.peek();
  floorState.value = {
    ...prev,
    lines: (prev.lines ?? []).map((l) => l.id === updated.id ? { ...l, ...updated } : l),
  };
  const top = topbarState.peek();
  if (top.lines?.some((l) => l.id === updated.id)) {
    topbarState.value = {
      ...top,
      lines: top.lines.map((l) => l.id === updated.id ? { ...l, ...updated } : l),
    };
  }
}

export function lineHoldContext(line) {
  if (!line?.id) return null;
  const holding = !line.paused;
  const targetUrl = `${LINES_API_PATH}/${encodeURIComponent(line.id)}`;
  return {
    listId: "floor-lines",
    item: line,
    setAside: actions.resume,
    compatible: holding ? "line:hold" : "line:resume",
    request: () => ({
      url: targetUrl,
      data: holding
        ? { paused: 1, paused_why: "held from the dashboard" }
        : { paused: 0, paused_why: "" },
      options: { method: "PATCH" },
    }),
    commit: (_action, result) => {
      const updated = result?.data ?? {
        ...line,
        paused: holding,
        paused_why: holding ? "held from the dashboard" : "",
        version: (Number(line.version) || 1) + 1,
      };
      patchLineInState(updated);
      return {
        updated,
        label: holding ? `Held ${line.name || line.id}` : `Resumed ${line.name || line.id}`,
        undo: () => patchLineInState({
          ...updated,
          paused: !holding,
          paused_why: !holding ? (line.paused_why || "held from the dashboard") : "",
          version: (Number(updated.version) || 1) + 1,
        }),
      };
    },
    inverse: (_action, result, transition) => {
      const latest = result?.data ?? transition?.updated ?? line;
      return {
        url: targetUrl,
        data: holding
          ? { paused: 0, paused_why: "" }
          : { paused: 1, paused_why: line.paused_why || "held from the dashboard" },
        object: latest,
        options: { method: "PATCH" },
      };
    },
    stale: (current) => {
      if (current?.id) patchLineInState(current);
    },
  };
}

export function holdOrResumeLine(line) {
  const ctx = lineHoldContext(line);
  if (!ctx) return Promise.resolve(false);
  return dispatch(actions.resume, ctx);
}

export function renderLineStatus(entry) {
  const st = entry.status;
  const badge = st === "needs-you"
    ? html`<span class="floor-st st-ny">◆ NEEDS YOU</span>`
    : st === "fault"
      ? html`<span class="floor-st st-fault">▲ FAULT</span>`
      : st === "running"
        ? html`<span class="floor-st st-run">● RUNNING</span>`
        : html`<span class="floor-st st-idle">○ IDLE</span>`;
  return html`<span class="floor-st-wrap">${badge}${entry.paused ? html`<span class="floor-held-chip">HELD</span>` : null}</span>`;
}

export function floorSubtitle(now = Date.now()) {
  const d = new Date(Number.isFinite(now) ? now : Date.now());
  const weekday = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][d.getDay()];
  const month = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][d.getMonth()];
  return `${weekday} ${month} ${d.getDate()} · ${formatHM(d.getTime())}`;
}

function SummaryStrip({ state, rows, snapshot }) {
  const andon = state.andon ?? { count: 0, high: 0, med: 0, low: 0, standing: 0, limit: 10, aim: 5, zone: "ROBUST", why: "" };
  const liveRunning = (state.live ?? []).filter((r) => r.status === "running").length;
  const rowsRunning = rows.reduce((sum, r) => sum + r.running, 0);
  const running = state.loaded ? Math.max(liveRunning, rowsRunning) : (snapshot?.slots ?? 0);
  const slots = snapshot?.capacity ?? Math.max(running, rows.reduce((sum, r) => sum + r.wipLimit, 0), 8);
  const doneToday = rows.reduce((sum, r) => sum + r.todayDone, 0);
  const normLow = rows.reduce((sum, r) => sum + r.band[0], 0);
  const normHigh = rows.reduce((sum, r) => sum + r.band[1], 0);
  const waiting = rows.reduce((sum, r) => sum + r.waiting, 0);
  const faultsToday = rows.reduce((sum, r) => sum + r.faultsToday, 0);
  const spent = Math.max(0, Number(state.spendToday) || 0);
  const budget = Number(state.budgetToday) > 0 ? Number(state.budgetToday) : 120;
  const pctBudget = Math.round((spent / budget) * 100);
  const handled = state.handledWithoutYouPct;

  return html`<section class="ansum" aria-label="Floor summary">
    <a class="big a-big" href="#triage" title="Open triage">
      <span class="floor-lbl">◆ Needs you</span>
      <span class="bignum mono">${andon.count}</span>
      <span class="mono nycnt">
        <span>${`${andon.high} high · ${andon.med} med`}</span>
        <span class="muted">${`${andon.low} low, apart`}</span>
      </span>
    </a>
    <div class="a-run">
      <span class="floor-lbl nw">Running · done today</span>
      <span class="tval nw"><span class="tval-dot">●</span> ${running} <small>${`of ${slots} slots`}</small></span>
      <span class="tnote nw">${`✓ ${doneToday} done · normal ${normLow} to ${normHigh}`}</span>
      <span class="tnote nw">${`◆ ${waiting} waiting · `}<span class=${faultsToday ? "st-fault" : ""}>${`▲ ${faultsToday} faults`}</span></span>
    </div>
    <div class="a-stand">
      <span class="floor-lbl nw">Standing · zone</span>
      <span class="tval nw">${andon.standing} <small>${`limit ${andon.limit}, aim ${andon.aim}`}</small></span>
      <span class="tnote"><span class="floor-zone" data-zone=${andon.zone}>${andon.zone}</span>${andon.why ? ` · ${andon.why}` : ""}</span>
    </div>
    <div class="a-spend" title=${`$${spent.toFixed(2)} of $${budget.toFixed(2)} today${handled != null ? ` · ${handled}% handled without you` : ""}`}>
      <span class="floor-lbl nw">Spend today</span>
      <span class="tval mono nw">${`$${Math.round(spent)} `}<small>${`of $${Math.round(budget)}`}</small></span>
      <span class="trow1">
        <${BudgetTicks} spent=${spent} budget=${budget} />
        <span class="tnote nw">${handled != null ? `${pctBudget}% · ${handled}% without you` : `${pctBudget}% of budget`}</span>
      </span>
    </div>
  </section>`;
}

function FloorListHeader({ filters, sortKey, nyCount, faultCount, shownCount }) {
  const sortLabels = { status: "Status", name: "Name", throughput: "Done today", waiting: "Waiting" };
  return html`<div class="ui-list-header floor-list-header">
    <${Menu} label="Filter" title="Filter lines">${(close) => html`
      <div class="ui-menu-label">Status</div>
      <button type="button" role="menuitemcheckbox" aria-checked=${filters.ny ? "true" : "false"}
        onClick=${() => { toggleFloorFilter("ny"); close(); }}>
        <span>◆ Needs you</span><b>${nyCount}</b>
      </button>
      <button type="button" role="menuitemcheckbox" aria-checked=${filters.fault ? "true" : "false"}
        onClick=${() => { toggleFloorFilter("fault"); close(); }}>
        <span>▲ Fault</span><b>${faultCount}</b>
      </button>
    `}<//>
    <${Menu} label=${`Sort: ${sortLabels[sortKey] || "Status"}`} title="Sort lines">${(close) => html`
      <div class="ui-menu-label">Sort by</div>
      ${[["status", "Status"], ["name", "Name"], ["throughput", "Done today"], ["waiting", "Waiting"]].map(([key, lbl]) =>
        html`<button key=${key} type="button" role="menuitemradio" aria-checked=${sortKey === key ? "true" : "false"}
          onClick=${() => { setFloorSort(key); close(); }}>
          <span>${lbl}</span><b>${sortKey === key ? "●" : ""}</b>
        </button>`
      )}
    `}<//>
    <div class="ui-list-chips">
      ${filters.ny ? html`<button type="button" class="ui-list-chip" onClick=${() => toggleFloorFilter("ny")}><span>◆ Needs you</span><span>×</span></button>` : null}
      ${filters.fault ? html`<button type="button" class="ui-list-chip" onClick=${() => toggleFloorFilter("fault")}><span>▲ Fault</span><span>×</span></button>` : null}
    </div>
    <span class="floor-sp"></span>
    <span class="ui-list-count">${`${shownCount} lines`}</span>
  </div>`;
}

function FloorLinesTable({ rows, selectedId, onSelect }) {
  return html`<div class="floor-table" data-display="list">
    <div class="lhead">
      <span class="floor-lbl">Status</span>
      <span class="floor-lbl">Line</span>
      <span class="floor-lbl">WIP</span>
      <span class="floor-lbl">Stations</span>
      <span class="floor-lbl" title="Done today, then the normal range">Today · norm</span>
      <span class="floor-lbl" title="Done a day, last 14 days, the normal band shaded">14d</span>
      <span class="floor-lbl" title="Running and waiting runs">Run · wait</span>
      <span class="floor-lbl">Why</span>
    </div>
    ${rows.map((entry) => {
      const sel = entry.id === selectedId;
      return html`<div key=${entry.id} class=${`lrow${sel ? " sel" : ""}${entry.status === "needs-you" ? " is-ny" : ""}`}
        data-row="" data-item=${entry.id} data-status=${entry.status}
        aria-selected=${sel ? "true" : "false"}
        onClick=${() => onSelect(entry.id)}>
        <span>${renderLineStatus(entry)}</span>
        <span class="mono nm">${entry.line.name || entry.id}</span>
        <span class="floor-wip-cell">
          <${WipTicks} running=${entry.running} waiting=${entry.waiting} limit=${entry.wipLimit} />
          <span class="mono muted floor-wip-num">${`${entry.wip}/${entry.wipLimit}`}</span>
        </span>
        <span><${StationTicks} stations=${entry.stations} /></span>
        <span class="mono floor-today">${entry.todayDone} <span class="muted">${`· ${entry.band[0]} to ${entry.band[1]}`}</span></span>
        <span><${Spark14d} counts=${entry.counts} dates=${entry.dates} band=${entry.band} width=${64} height=${22}
          label=${`${entry.line.name || entry.id} 14 day throughput`} /></span>
        <span class="mono muted floor-rw">
          ${`● ${entry.running} · ◆ ${entry.waiting}`}
          ${entry.faultsToday ? html` · <span class="st-fault">${`▲ ${entry.faultsToday}`}</span>` : null}
        </span>
        <span class="q" title=${entry.question || ""}>
          ${entry.question
            ? html`<span class=${entry.status === "fault" ? "st-fault" : "st-ny"}>${entry.status === "fault" ? "▲" : "◆"}</span> ${entry.question} ${entry.topItem ? html`<span class="mono muted">${entry.topItem}</span>` : null}`
            : entry.status === "idle"
              ? html`<span class="faint">idle</span>`
              : html`<span class="muted">${entry.adws.join(", ") || "flowing"}</span>`}
        </span>
      </div>`;
    })}
  </div>`;
}

function HealthLists({ sources, devices, now }) {
  const srcs = sortedSources(sources);
  const devs = sortedDevices(devices);
  const srcBad = srcs.filter(isSourceDegraded).length;
  const devUp = devs.filter(isDeviceUp).length;
  const devStopped = devs.length - devUp;

  return html`<div class="health2">
    <div class="health-col" data-health="sources">
      <div class="floor-grp">
        <span class="floor-lbl">Sources</span>
        <span class="floor-n">${srcs.length}</span>
        <span class="floor-sp"></span>
        <span class="mono muted floor-grp-note">${srcBad ? `${srcBad} degraded` : "all ok"}</span>
      </div>
      ${srcs.length ? srcs.map((src) => {
        const bad = isSourceDegraded(src);
        const note = src.why || src.note || src.kind || "";
        return html`<a key=${src.id} class=${`hrow2${bad ? " bad" : ""}`} href=${`#intake/${encodeURIComponent(src.id)}`}
          data-source=${src.id} data-degraded=${bad ? "true" : "false"}
          title=${`${src.id}: ${note}. Opens Intake filtered to ${src.id}`}>
          <span class=${bad ? "st-fault" : "st-ok"}>${bad ? "▲ DEGRADED" : "✓ OK"}</span>
          <span class="nm">${src.id}</span>
          <span class="note">${note}</span>
          <span class="mono">${formatAge(src.last_ok || src.polled, now)}</span>
        </a>`;
      }) : html`<div class="floor-gitem muted">No sources configured.</div>`}
    </div>
    <div class="health-col" data-health="devices">
      <div class="floor-grp">
        <span class="floor-lbl">Devices</span>
        <span class="floor-n">${devs.length}</span>
        <span class="floor-sp"></span>
        <span class="mono muted floor-grp-note">${`${devUp} up · ${devStopped} stopped`}</span>
      </div>
      ${devs.length ? devs.map((dev) => {
        const up = isDeviceUp(dev);
        const label = dev.id || dev.name || "";
        const spec = dev.spec || dev.note || dev.host || dev.kind || "";
        const wip = Array.isArray(dev.leases) ? dev.leases.length : Array.isArray(dev.runs) ? dev.runs.length : 0;
        return html`<a key=${label} class=${`hrow2${up ? "" : " bad"}`} href="#settings/devices"
          data-device=${label} data-up=${up ? "true" : "false"}
          title=${`${label} · ${spec}`}>
          <span class=${up ? "st-ok" : "st-paused"}>${up ? "✓ UP" : "■ STOPPED"}</span>
          <span class="nm">${label}</span>
          <span class="note">${spec}</span>
          <span class="mono">${`wip ${wip}`}</span>
        </a>`;
      }) : html`<div class="floor-gitem muted">No devices configured.</div>`}
    </div>
  </div>`;
}

let floorMountCount = 0;
let floorController = null;
let floorUnsub = null;
let floorPaneUnsub = null;
let lastPane = "";

function attachFloorLifecycle() {
  if (++floorMountCount > 1) return;
  floorController = new AbortController();
  floorUnsub = connectFloor();
  lastPane = pane.peek();
  floorPaneUnsub = effect(() => {
    const currentPane = pane.value;
    if (currentPane !== lastPane) {
      lastPane = currentPane;
      if (floorState.peek().loaded) resortFloorLines();
    }
  });
  loadFloor(floorController.signal);
}

function detachFloorLifecycle() {
  floorMountCount = Math.max(0, floorMountCount - 1);
  if (floorMountCount > 0) return;
  floorController?.abort();
  floorController = null;
  floorUnsub?.();
  floorUnsub = null;
  floorPaneUnsub?.();
  floorPaneUnsub = null;
}

export class FloorQueue extends Component {
  componentDidMount() {
    attachFloorLifecycle();
    this.syncBindings();
    this.registerCommands();
  }

  componentDidUpdate() {
    this.syncBindings();
    this.registerCommands();
  }

  componentWillUnmount() {
    this.unregisterPalette?.();
    detachFloorLifecycle();
  }

  syncBindings() {
    if (!this.listEl) return;
    this.listEl.uiSelect = (id) => {
      if (id) {
        selectLine(id);
        loadLineSteps(id, floorController?.signal);
      }
    };
    this.listEl.uiContext = (id) => {
      const targetId = id || selectedLine.peek();
      const line = (floorState.peek().lines ?? []).find((l) => l.id === targetId);
      return line ? lineHoldContext(line) : null;
    };
    syncList(this.listEl);
  }

  registerCommands() {
    const st = floorState.peek();
    const lineItems = (st.lines ?? []).map((line) => ({
      id: `floor-line:${line.id}`,
      title: line.name || line.id,
      description: `Line · ${line.repo || line.project || ""}`,
      glyph: "▦",
      run: () => {
        selectLine(line.id);
        selectItem("floor-lines", line.id, "queue");
        loadLineSteps(line.id, floorController?.signal);
      },
    }));
    const commands = [
      { id: "floor-timeline", title: "Floor as timeline", description: "Swap Floor between table and 24-hour timeline", key: "gt", run: () => toggleFloorLayout() },
      { id: "floor-list", title: "Floor as list", description: "Show Floor lines table", run: () => setFloorLayout("list") },
      { id: "floor-sort-status", title: "Sort Floor by status", description: "Needs you, fault, running, idle", run: () => setFloorSort("status") },
      { id: "floor-sort-name", title: "Sort Floor by name", description: "Alphabetical line order", run: () => setFloorSort("name") },
      { id: "floor-sort-done", title: "Sort Floor by done today", description: "Most done today first", run: () => setFloorSort("throughput") },
      { id: "floor-sort-waiting", title: "Sort Floor by waiting", description: "Most waiting first", run: () => setFloorSort("waiting") },
    ];
    this.unregisterPalette?.();
    this.unregisterPalette = registerPalette("floor", lineItems, commands);
  }

  selectRow = (id) => {
    selectLine(id);
    selectItem("floor-lines", id, "queue");
    loadLineSteps(id, floorController?.signal);
  };

  render({ snapshot, now = Date.now(), retry }) {
    const st = floorState.value;
    const layout = floorLayout.value;
    const filters = floorFilters.value;
    const sortKey = floorSort.value;
    const { all, rows, nyCount, faultCount } = computeFloorRows(st, filters, sortKey, now);
    const activeId = selectedLine.value || rows[0]?.id || all[0]?.id || "";
    const inboxList = Object.values(st.inbox ?? {});
    const activities = buildRecentActivity(st);

    if (!st.loaded && st.loading) {
      return html`<div class="floor-left"><${Loading} what="Floor" /></div>`;
    }
    if (st.error && !all.length) {
      return html`<div class="floor-left"><${Fault} what="Floor" fault=${st.error} retry=${() => { loadFloor(); retry?.(); }} /></div>`;
    }

    return html`<div class="floor-left">
      <${SummaryStrip} state=${st} rows=${all} snapshot=${snapshot} />
      <${FloorListHeader} filters=${filters} sortKey=${sortKey} nyCount=${nyCount} faultCount=${faultCount} shownCount=${rows.length} />
      <div class="floor-grp floor-lines-grp">
        <span class="floor-lbl">Lines</span>
        <span class="floor-n">${rows.length}</span>
        <span class="floor-sp"></span>
        <${FloorDisplaySwitch} layout=${layout} onChange=${setFloorLayout} />
      </div>
      <div class="lineswrap" data-list="floor-lines" ref=${(el) => { this.listEl = el; }}>
        ${rows.length
          ? (layout === "timeline"
            ? html`<${FloorTimeline} lines=${rows} selectedId=${activeId} runs=${st.runs} stepsByRun=${st.stepsByRun}
                inboxItems=${inboxList} now=${now} onSelect=${this.selectRow} renderStatus=${renderLineStatus} />`
            : html`<${FloorLinesTable} rows=${rows} selectedId=${activeId} onSelect=${this.selectRow} />`)
          : html`<div class="floor-gitem muted">No matching lines.</div>`}
      </div>
      <${HealthLists} sources=${st.sources} devices=${st.devices} now=${now} />
      <${RecentActivityList} activities=${activities} />
    </div>`;
  }
}

export class FloorFocus extends Component {
  componentDidMount() {
    attachFloorLifecycle();
  }

  componentWillUnmount() {
    detachFloorLifecycle();
  }

  render({ now = Date.now() }) {
    const st = floorState.value;
    const { all } = computeFloorRows(st, { ny: false, fault: false }, floorSort.value, now);
    const selId = selectedLine.value;
    const entry = all.find((e) => e.id === selId) ?? all[0] ?? null;

    if (!entry) {
      return html`<div class="floor-detail"><div class="floor-gitem muted">${st.loading ? "Loading lines…" : "No lines configured."}</div></div>`;
    }

    const line = entry.line;
    const inboxList = Object.values(st.inbox ?? {});
    const timeline = buildLineTimeline(st.runs, line, st.stepsByRun, inboxList, now);
    const machines = buildLiveMachines(st.live, st.runs, line, st.stepsByRun, inboxList, now);
    const activities = buildRecentActivity(st);
    const isFault = entry.status === "fault";

    return html`<div class="floor-detail" data-selected-line=${entry.id}>
      <div class="floor-dwrap">
        <div class="floor-dmeta">
          ${renderLineStatus(entry)}
          <span>${entry.adws.length
            ? html`ADWs ${entry.adws.map((adwId, idx) => html`<span key=${adwId}>${idx > 0 ? ", " : ""}<a class="floor-link" href=${`#adws/${encodeURIComponent(adwId)}`}>${adwId}</a></span>`)}`
            : "ADW none"}</span>
          <span>${`repo ${line.repo || "none"}`}</span>
          <span>${`project ${line.project || "none"}`}</span>
        </div>
        <h2 class="floor-dtitle mono">${line.name || line.id}</h2>
        ${entry.question ? html`<div class=${`floor-question${isFault ? " is-fault" : " is-ny"}`}>
          <div class="floor-lbl floor-q-head">
            ${isFault ? "▲ Fault" : "◆ Needs you"}
            ${entry.topItem ? ` · ${entry.topItem}` : ""}
            ${entry.topItemAge ? ` · ${entry.topItemAge}` : ""}
          </div>
          <div class="floor-q-body" title=${entry.question}>${entry.question}</div>
          ${entry.topItem ? html`<div class="floor-acts">
            <a class="floor-btn primary" href=${`#triage/${encodeURIComponent(entry.topItem)}`}>Open in triage <kbd>Enter</kbd></a>
          </div>` : null}
        </div>` : null}
        <section class="floor-sec">
          <div class="floor-lbl">${`Last 24 hours · runs on ${line.name || line.id} · ${timeline.items.length}`}</div>
          <${LineRunChart} line=${line} items=${timeline.items} now=${now} />
        </section>
        <${LiveMachines} machines=${machines} />
        <${RecentActivityDetail} line=${line} activities=${activities} />
        <section class="floor-sec">
          <div class="floor-lbl">Flow today</div>
          <div class="floor-kv">
            <span class="floor-lbl">WIP</span>
            <span class="floor-kv-val"><${WipTicks} running=${entry.running} waiting=${entry.waiting} limit=${entry.wipLimit} /> ${`${entry.wip} of ${entry.wipLimit}`}</span>
            <span class="floor-lbl">Done today</span>
            <span class="floor-kv-val">${`${entry.todayDone}, normal ${entry.band[0]} to ${entry.band[1]}`}</span>
            <span class="floor-lbl">Health</span>
            <span class="floor-kv-val">${entry.health}</span>
            <span class="floor-lbl">Faults today</span>
            <span class="floor-kv-val">${entry.faultsToday ? html`<span class="st-fault">${`▲ ${entry.faultsToday}`}</span>` : "0"}</span>
            <span class="floor-lbl">Sources</span>
            <span class="floor-kv-val">${entry.sources.length ? entry.sources.join(", ") : "none"}</span>
          </div>
        </section>
        <section class="floor-sec">
          <div class="floor-lbl">Stations</div>
          <div class="floor-panel">
            ${entry.stations.length ? entry.stations.map((station, idx) => {
              const sState = String(station.state || "idle");
              const stCls = sState === "running" || sState === "run" ? "st-run"
                : sState === "waiting" || sState === "needs-you" ? "st-ny"
                  : sState === "fault" ? "st-fault"
                    : sState === "done" ? "st-ok" : "st-idle";
              const stLabel = sState === "running" || sState === "run" ? "● RUN"
                : sState === "waiting" || sState === "needs-you" ? "◆ NEEDS YOU"
                  : sState === "fault" ? "▲ FAULT"
                    : sState === "done" ? "✓ DONE"
                      : sState === "queued" ? "○ QUEUED" : "○ IDLE";
              return html`<div key=${`${station.name}-${idx}`} class="floor-gitem">
                <span class="mono floor-station-name">${station.name}</span>
                <span class=${`floor-st ${stCls}`}>${stLabel}</span>
                <span class="floor-sp"></span>
                <span class="mono muted">${`wip ${station.wip ?? 0}`}</span>
              </div>`;
            }) : html`<div class="floor-gitem muted">No stations configured.</div>`}
          </div>
        </section>
        <div class="floor-acts floor-footer-acts">
          <button type="button" class="floor-btn" data-act="hold" data-line=${line.id} onClick=${() => holdOrResumeLine(line)}>
            ${entry.paused ? "Resume line" : "Hold line"} <kbd>s</kbd>
          </button>
          <a class="floor-btn" href=${`#board/${encodeURIComponent(line.id)}`}>Open board</a>
          <a class="floor-btn" href="#run">Runs</a>
        </div>
      </div>
    </div>`;
  }
}
