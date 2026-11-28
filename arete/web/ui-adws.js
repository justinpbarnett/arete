import { Component, h } from "./vendor-preact.js";
import { batch, signal } from "./vendor-signals.js";
import { adws as adwsMeta } from "./ui-data.js";
import { Menu } from "./ui-menu.js";
import { shortCount, longCount } from "./ui-list.js";
import { activatePane, pane, refreshKeybar, selectItem, syncList } from "./ui-keys.js";
import { register as registerPalette } from "./ui-palette.js";
import { notice, staleWrite, succeeded, failed } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";
import { deleteConfigWithUndo, prepareWrite, sendWrite } from "./ui-write.js";
import { webFetch } from "./ui-request.js";
import { isSafeKey, safeSetProp } from "./ui-safe.js";
import { Empty, Fault, Gate, Loading } from "./ui-states.js";
import { createCanvasView } from "./ui-canvas.js";
import { SVG_NS, computeGraphLayout, renderNodesLayer, stepEntryOf, triggerEntryOf, triggerGlyph } from "./ui-canvas-nodes.js";
import { CanvasLegend, renderWiresLayer } from "./ui-canvas-wires.js";
import { renderMinimap, startMinimapDrag } from "./ui-minimap.js";
import { openModelPicker, openNodePrompt, openPromptPicker } from "./ui-adws-pickers.js";
import { createGraphEditor, edgeIdOf, extractCheckFindings, formatCheckNotice, saveAndCheckDraft } from "./ui-canvas-edit.js";
import {
  DraftHeadBadge,
  acceptAdwProposal,
  buildLiveMarks,
  countGraphChanges,
  declineAdwProposal,
  discardAdwDraft,
  draftSummaryText,
  findActiveAdwDraft,
  findPendingAdwProposal,
  publishAdwDraft,
  subscribeAdwLiveEvents,
} from "./ui-adws-drafts.js";
import { AdwPropertiesPanel, applyFieldEditToGraph, askAdwChange } from "./ui-adws-panel.js";

const RUNNER_KEY = ["l", "o", "o", "p"].join("");
const TRIGGER_ALLOWED_KEYS = new Set([
  "id", "kind", "source", "every", "cron", "event", "rule", "ref", "name", "label", "x", "y", "params",
  "repo", "ticket", "adw", "dry_run", "repos", "watch", "branch", "jql", "limit", "on_update",
  "path", "pattern", "command", "timeout", "trust", "tracker", RUNNER_KEY, "run_at_load", "repaired_by", "group",
]);
const VALID_WHEN = new Set(["documents", "dry_run", "repo.parts", "feedback"]);

const listState = signal({ items: null, loading: false, error: null, settled: false });
const libraryState = signal({ data: null, error: null });
const detailState = signal({
  name: "",
  item: null,
  publishedGraph: null,
  graph: null,
  draft: null,
  proposal: null,
  versions: [],
  stats: null,
  checkFindings: null,
  loading: false,
  error: null,
});
const auxDataState = signal({ prompts: [], promptPreviews: {}, roles: [], runs: [], drafts: [] });
const uiState = signal({
  query: "",
  triggerFilter: [],
  sort: "name",
  creating: false,
  focusNode: "",
  pinDirs: {},
  chatByAdw: {},
  busy: false,
  revision: 0,
});

let activeRoute = null;
let unsubEvents = null;
let unsubPalette = null;
let listAbort = null;
let detailAbort = null;
const statsCache = new Map();
const canvasView = createCanvasView();

export function observeAdwSignals() {
  return {
    list: listState.value,
    library: libraryState.value,
    detail: detailState.value,
    aux: auxDataState.value,
    ui: uiState.value,
  };
}

export function parseAdwRoute(route) {
  const path = route?.path ?? [];
  const name = path[0] ?? "";
  if (!name) return { name: "", node: "", pin: null, wire: "" };
  if (path[1] === "wire" && path[2]) {
    return { name, node: "", pin: null, wire: path[2] };
  }
  if (path[1] && path[2] === "pin" && path[3]) {
    return { name, node: path[1], pin: { node: path[1], port: path[3], dir: uiState.peek().pinDirs[`${path[1]}:${path[3]}`] ?? "" }, wire: "" };
  }
  if (path[1]) {
    return { name, node: path[1], pin: null, wire: "" };
  }
  return { name, node: "", pin: null, wire: "" };
}

function splitTopLevel(text, delim = ",") {
  const parts = [];
  let cur = "";
  let depth = 0;
  let quote = "";
  let escape = false;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (escape) { cur += ch; escape = false; continue; }
    if (quote) {
      cur += ch;
      if (ch === "\\" && quote === '"') escape = true;
      else if (ch === quote) quote = "";
      continue;
    }
    if (ch === '"' || ch === "'") { quote = ch; cur += ch; continue; }
    if (ch === "[" || ch === "{") { depth += 1; cur += ch; continue; }
    if (ch === "]" || ch === "}") { depth = Math.max(0, depth - 1); cur += ch; continue; }
    if (ch === delim && depth === 0) {
      parts.push(cur);
      cur = "";
      continue;
    }
    cur += ch;
  }
  if (cur.trim()) parts.push(cur);
  return parts;
}

function stripTomlComment(line) {
  let quote = "";
  let escape = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (escape) { escape = false; continue; }
    if (quote) {
      if (ch === "\\" && quote === '"') escape = true;
      else if (ch === quote) quote = "";
      continue;
    }
    if (ch === '"' || ch === "'") quote = ch;
    else if (ch === "#") return line.slice(0, i);
  }
  return line;
}

function parseTomlValue(raw) {
  const s = String(raw ?? "").trim();
  if (!s) return "";
  if (s === "true") return true;
  if (s === "false") return false;
  if (/^[+-]?\d+$/.test(s)) return Number.parseInt(s, 10);
  if (/^[+-]?\d+\.\d+$/.test(s)) return Number.parseFloat(s);
  if (s.startsWith('"') && s.endsWith('"')) {
    try { return JSON.parse(s); } catch { return s.slice(1, -1); }
  }
  if (s.startsWith("'") && s.endsWith("'")) {
    return s.slice(1, -1);
  }
  if (s.startsWith("[") && s.endsWith("]")) {
    const inner = s.slice(1, -1).trim();
    if (!inner) return [];
    return splitTopLevel(inner, ",").map((item) => parseTomlValue(item));
  }
  if (s.startsWith("{") && s.endsWith("}")) {
    const inner = s.slice(1, -1).trim();
    const out = {};
    if (!inner) return out;
    for (const pair of splitTopLevel(inner, ",")) {
      const eq = pair.indexOf("=");
      if (eq < 0) continue;
      const key = pair.slice(0, eq).trim().replace(/^["']|["']$/g, "");
      const val = parseTomlValue(pair.slice(eq + 1));
      safeSetProp(out, key, val);
    }
    return out;
  }
  return s;
}

export function parseAdwToml(text) {
  const root = {};
  const lines = String(text ?? "").split(/\r?\n/);
  let current = root;
  let buffer = "";

  const assignKey = (target, rawLine) => {
    const eq = rawLine.indexOf("=");
    if (eq < 0) return;
    const key = rawLine.slice(0, eq).trim().replace(/^["']|["']$/g, "");
    const val = parseTomlValue(rawLine.slice(eq + 1));
    safeSetProp(target, key, val);
  };

  const openBrackets = (s) => {
    let depth = 0;
    let quote = "";
    let esc = false;
    for (const ch of s) {
      if (esc) { esc = false; continue; }
      if (quote) {
        if (ch === "\\" && quote === '"') esc = true;
        else if (ch === quote) quote = "";
        continue;
      }
      if (ch === '"' || ch === "'") quote = ch;
      else if (ch === "[" || ch === "{") depth += 1;
      else if (ch === "]" || ch === "}") depth -= 1;
    }
    return depth;
  };

  for (const raw of lines) {
    const cleaned = stripTomlComment(raw).trim();
    if (!cleaned && !buffer) continue;
    if (buffer) {
      buffer = `${buffer} ${cleaned}`;
      if (openBrackets(buffer) <= 0) {
        assignKey(current, buffer);
        buffer = "";
      }
      continue;
    }
    if (cleaned.startsWith("[[") && cleaned.endsWith("]]")) {
      const path = cleaned.slice(2, -2).trim().split(".").map((p) => p.trim()).filter(Boolean);
      if (!path.length || path.some((seg) => !isSafeKey(seg))) {
        current = Object.create(null);
        continue;
      }
      let ctx = root;
      for (let i = 0; i < path.length - 1; i += 1) {
        const seg = path[i];
        if (Object.hasOwn(ctx, seg) && Array.isArray(ctx[seg]) && ctx[seg].length) ctx = ctx[seg][ctx[seg].length - 1];
        else {
          if (!Object.hasOwn(ctx, seg) || !ctx[seg] || typeof ctx[seg] !== "object") ctx[seg] = {};
          ctx = ctx[seg];
        }
      }
      const last = path[path.length - 1];
      if (!Object.hasOwn(ctx, last) || !Array.isArray(ctx[last])) ctx[last] = [];
      const entry = {};
      ctx[last].push(entry);
      current = entry;
      continue;
    }
    if (cleaned.startsWith("[") && cleaned.endsWith("]")) {
      const path = cleaned.slice(1, -1).trim().split(".").map((p) => p.trim()).filter(Boolean);
      if (!path.length || path.some((seg) => !isSafeKey(seg))) {
        current = Object.create(null);
        continue;
      }
      let ctx = root;
      for (const seg of path) {
        if (Object.hasOwn(ctx, seg) && Array.isArray(ctx[seg]) && ctx[seg].length) ctx = ctx[seg][ctx[seg].length - 1];
        else {
          if (!Object.hasOwn(ctx, seg) || !ctx[seg] || typeof ctx[seg] !== "object") ctx[seg] = {};
          ctx = ctx[seg];
        }
      }
      current = ctx;
      continue;
    }
    if (openBrackets(cleaned) > 0) {
      buffer = cleaned;
      continue;
    }
    assignKey(current, cleaned);
  }
  return root;
}

function niceName(id) {
  const s = String(id ?? "").replace(/[_-]+/g, " ").trim();
  return s ? s[0].toUpperCase() + s.slice(1) : "";
}

function graphFromLegacySteps(parsed, adwName, library) {
  const nodes = [];
  const edges = [];
  const edgeIds = new Set();
  const seenIds = new Set();
  const makeId = (base) => {
    const clean = String(base || "step").replace(/[^A-Za-z0-9_-]/g, "_");
    if (!seenIds.has(clean)) { seenIds.add(clean); return clean; }
    let k = 2;
    while (seenIds.has(`${clean}_${k}`)) k += 1;
    seenIds.add(`${clean}_${k}`);
    return `${clean}_${k}`;
  };
  const addEdge = (from, fromPort, to, toPort, kind, extra = {}) => {
    const id = edgeIdOf(from, fromPort, to, toPort, edgeIds);
    edgeIds.add(id);
    edges.push({ id, from, fromPort, to, toPort, kind, label: extra.label || "", tries: extra.tries || "", triesCount: extra.triesCount });
  };

  const trigId = makeId("t_manual");
  nodes.push({
    id: trigId,
    kind: "trigger",
    triggerKind: "manual",
    ref: "manual",
    label: "manual",
    x: 0,
    y: 0,
    params: {},
  });

  let prevId = trigId;
  let prevPort = "done";
  let col = 1;
  const producedByType = new Map([["task", { node: trigId, pin: "task" }]]);

  const attachDataWires = (nid, stepName) => {
    const libStep = stepEntryOf(library, stepName);
    if (!libStep) return;
    for (const pin of libStep.in ?? []) {
      const producer = producedByType.get(pin.type);
      if (producer && producer.node !== nid) {
        addEdge(producer.node, producer.pin, nid, pin.pin, "data");
      }
    }
    for (const pin of libStep.out ?? []) {
      producedByType.set(pin.type, { node: nid, pin: pin.pin });
    }
  };

  for (const item of Array.isArray(parsed.steps) ? parsed.steps : []) {
    if (item.do) {
      const nid = makeId(item.do);
      const libStep = stepEntryOf(library, item.do);
      nodes.push({
        id: nid,
        kind: "step",
        step: item.do,
        label: niceName(item.do),
        x: col * 160,
        y: 0,
        model: libStep?.role || "",
        prompt: libStep?.prompt || "",
        timeout: null,
        when: typeof item.when === "string" ? item.when : "",
        inputs: {},
      });
      addEdge(prevId, prevPort, nid, "in", "pass");
      attachDataWires(nid, item.do);
      prevId = nid;
      prevPort = (libStep?.outcomes ?? []).includes("pass") ? "pass" : "done";
      col += 1;
    } else if (item.until && item.first?.do) {
      const firstId = makeId(item.first.do);
      const libFirst = stepEntryOf(library, item.first.do);
      nodes.push({
        id: firstId,
        kind: "step",
        step: item.first.do,
        label: niceName(item.first.do),
        x: col * 160,
        y: 0,
        model: libFirst?.role || "",
        prompt: libFirst?.prompt || "",
        timeout: null,
        when: "",
        inputs: {},
      });
      addEdge(prevId, prevPort, firstId, "in", "pass");
      attachDataWires(firstId, item.first.do);

      const repList = Array.isArray(item.repeat) ? item.repeat : [];
      const firstRepeat = repList.find((r) => r?.do) ?? repList.find((r) => Array.isArray(r?.then))?.then?.find((t) => t?.do);
      if (firstRepeat?.do) {
        const repId = makeId(`${firstId}_fix`);
        const libRep = stepEntryOf(library, firstRepeat.do);
        nodes.push({
          id: repId,
          kind: "step",
          step: firstRepeat.do,
          label: `Fix ${item.first.do}`,
          x: col * 160,
          y: 120,
          model: libRep?.role || "",
          prompt: libRep?.prompt || "",
          timeout: null,
          when: "",
          inputs: {},
        });
        addEdge(firstId, "fail", repId, "in", "retry", {
          tries: typeof item.tries === "string" ? item.tries : "setting:check_repair.tries",
          triesCount: 3,
          label: "up to 3 tries",
        });
        attachDataWires(repId, firstRepeat.do);
        addEdge(repId, "pass", firstId, "in", "pass");
      }

      const elseFinish = (Array.isArray(item.else) ? item.else : []).find((e) => e?.finish);
      if (elseFinish) {
        const endId = makeId(`${firstId}_failed`);
        nodes.push({
          id: endId,
          kind: "finish",
          finish: elseFinish.finish || "failed",
          label: `${niceName(item.first.do)} failed`,
          why: elseFinish.why || "",
          when: "",
          x: (col + 1) * 160,
          y: 120,
        });
        addEdge(firstId, "fail", endId, "in", "fail", { label: "after last try" });
      }
      prevId = firstId;
      prevPort = "pass";
      col += 1;
    } else if (item.finish) {
      const endId = makeId(item.finish === "done" ? "done" : `finish_${item.finish}`);
      nodes.push({
        id: endId,
        kind: "finish",
        finish: item.finish,
        label: niceName(item.finish),
        why: item.why || "",
        when: typeof item.when === "string" ? item.when : "",
        x: col * 160,
        y: 0,
      });
      addEdge(prevId, prevPort, endId, "in", "pass");
      if (item.when) {
        prevId = endId;
        prevPort = "pass";
      }
      col += 1;
    }
  }

  return { schema: 1, name: parsed.name || adwName, nodes, edges };
}

export function parseAdwGraph(tomlText, adwName = "", library = null, fallbackTriggers = []) {
  const parsed = typeof tomlText === "string" ? parseAdwToml(tomlText) : (tomlText ?? {});
  if (Array.isArray(parsed.steps) && !Array.isArray(parsed.node)) {
    return graphFromLegacySteps(parsed, adwName, library);
  }
  const nodes = [];
  const edges = [];
  const edgeIds = new Set();

  const rawTriggers = Array.isArray(parsed.trigger) ? parsed.trigger
    : (Array.isArray(fallbackTriggers) && fallbackTriggers.length ? fallbackTriggers : []);
  rawTriggers.forEach((tr, idx) => {
    if (!tr || typeof tr !== "object" || !tr.id) return;
    const params = { ...(tr.params && typeof tr.params === "object" ? tr.params : {}) };
    for (const [k, v] of Object.entries(tr)) {
      if (isSafeKey(k) && !["id", "kind", "source", "ref", "name", "label", "x", "y", "params", "rule"].includes(k)) {
        params[k] = v;
      }
    }
    const runnerName = typeof tr[RUNNER_KEY] === "string" ? tr[RUNNER_KEY] : (typeof params[RUNNER_KEY] === "string" ? params[RUNNER_KEY] : "");
    nodes.push({
      id: tr.id,
      kind: "trigger",
      triggerKind: tr.kind || "manual",
      ref: tr.ref || tr.source || tr.kind || "manual",
      source: tr.source || "",
      rule: tr.rule || "",
      every: tr.every || "",
      cron: tr.cron || "",
      event: tr.event,
      name: tr.name || "",
      runnerName,
      label: tr.label || tr.name || tr.source || tr.every || tr.kind || tr.id,
      x: Number.isFinite(tr.x) ? Math.round(tr.x) : 0,
      y: Number.isFinite(tr.y) ? Math.round(tr.y) : idx * 120,
      params,
    });
  });

  for (const raw of Array.isArray(parsed.node) ? parsed.node : []) {
    if (!raw || typeof raw !== "object" || !raw.id) continue;
    const isFinish = Boolean(raw.finish) && !raw.step;
    const libStep = !isFinish ? stepEntryOf(library, raw.step) : null;
    const inputs = raw.inputs && typeof raw.inputs === "object" ? { ...raw.inputs } : {};
    nodes.push({
      id: raw.id,
      kind: isFinish ? "finish" : "step",
      step: raw.step || "",
      finish: raw.finish || "",
      label: raw.name || niceName(raw.id),
      x: Number.isFinite(raw.x) ? Math.round(raw.x) : 160,
      y: Number.isFinite(raw.y) ? Math.round(raw.y) : 0,
      model: raw.model || "",
      prompt: typeof inputs.prompt === "string" ? inputs.prompt : (libStep?.prompt || ""),
      tries: Number.isFinite(inputs.tries) ? inputs.tries : null,
      timeout: Number.isFinite(raw.timeout) ? raw.timeout : null,
      when: typeof raw.when === "string" ? raw.when : "",
      end: typeof raw.end === "boolean" ? raw.end : undefined,
      why: typeof raw.why === "string" ? raw.why : "",
      detail: typeof raw.detail === "string" ? raw.detail : "",
      inputs,
    });
  }

  for (const raw of Array.isArray(parsed.wire) ? parsed.wire : []) {
    if (!raw || typeof raw !== "object" || !raw.from || !raw.to) continue;
    const [from, fromPort] = String(raw.from).split(".");
    const [to, toPort] = String(raw.to).split(".");
    if (!from || !fromPort || !to || !toPort) continue;
    const id = edgeIdOf(from, fromPort, to, toPort, edgeIds);
    edgeIds.add(id);
    const triesMatch = /up to (\d+)/.exec(raw.label || "");
    edges.push({
      id,
      from,
      fromPort,
      to,
      toPort,
      kind: raw.kind || "pass",
      label: raw.label || "",
      tries: typeof raw.tries === "string" ? raw.tries : "",
      triesCount: triesMatch ? Number.parseInt(triesMatch[1], 10) : undefined,
      min: Number.isFinite(raw.min) ? raw.min : undefined,
    });
  }

  return { schema: 1, name: parsed.name || adwName, nodes, edges };
}

function tomlLit(val) {
  if (typeof val === "boolean") return val ? "true" : "false";
  if (typeof val === "number" && Number.isFinite(val)) return String(val);
  if (Array.isArray(val)) return `[${val.map(tomlLit).join(", ")}]`;
  if (val && typeof val === "object") {
    const entries = Object.entries(val)
      .filter(([, v]) => v != null && v !== "")
      .map(([k, v]) => `${k} = ${tomlLit(v)}`);
    return `{ ${entries.join(", ")} }`;
  }
  return JSON.stringify(String(val ?? ""));
}

export function serializeAdwGraph(graph) {
  const lines = [
    `schema = ${graph.schema || 1}`,
    `name = ${tomlLit(graph.name || "adw")}`,
    "",
  ];

  const triggers = (graph.nodes ?? []).filter((n) => n.kind === "trigger");
  const steps = (graph.nodes ?? []).filter((n) => n.kind !== "trigger");

  for (const tr of triggers) {
    lines.push("[[trigger]]");
    lines.push(`id = ${tomlLit(tr.id)}`);
    lines.push(`kind = ${tomlLit(tr.triggerKind || "manual")}`);
    if (tr.source) lines.push(`source = ${tomlLit(tr.source)}`);
    if (tr.ref) lines.push(`ref = ${tomlLit(tr.ref)}`);
    if (tr.label) lines.push(`label = ${tomlLit(tr.label)}`);
    if (tr.name) lines.push(`name = ${tomlLit(tr.name)}`);
    if (tr.rule) lines.push(`rule = ${tomlLit(tr.rule)}`);
    if (tr.every) lines.push(`every = ${tomlLit(tr.every)}`);
    if (tr.cron) lines.push(`cron = ${tomlLit(tr.cron)}`);
    if (tr.event != null && tr.event !== "") lines.push(`event = ${tomlLit(tr.event)}`);
    if (tr.runnerName) lines.push(`${RUNNER_KEY} = ${tomlLit(tr.runnerName)}`);
    lines.push(`x = ${Math.round(tr.x ?? 0)}`);
    lines.push(`y = ${Math.round(tr.y ?? 0)}`);
    const extraParams = {};
    for (const [k, v] of Object.entries(tr.params ?? {})) {
      if (!isSafeKey(k) || v == null || v === "") continue;
      if (["every", "cron", "event", RUNNER_KEY].includes(k) && tr[k]) continue;
      if (TRIGGER_ALLOWED_KEYS.has(k) && !["id", "kind", "source", "ref", "label", "name", "rule", "x", "y", "params"].includes(k)) {
        lines.push(`${k} = ${tomlLit(v)}`);
      } else {
        extraParams[k] = v;
      }
    }
    if (Object.keys(extraParams).length) {
      lines.push(`params = ${tomlLit(extraParams)}`);
    }
    lines.push("");
  }

  for (const n of steps) {
    lines.push("[[node]]");
    lines.push(`id = ${tomlLit(n.id)}`);
    if (n.kind === "finish") {
      lines.push(`finish = ${tomlLit(n.finish || "done")}`);
      if (n.why) lines.push(`why = ${tomlLit(n.why)}`);
      if (n.detail) lines.push(`detail = ${tomlLit(n.detail)}`);
    } else {
      lines.push(`step = ${tomlLit(n.step || "plan")}`);
      if (n.model) lines.push(`model = ${tomlLit(n.model)}`);
      if (Number.isInteger(n.timeout) && n.timeout >= 1) lines.push(`timeout = ${n.timeout}`);
      if (typeof n.end === "boolean") lines.push(`end = ${n.end ? "true" : "false"}`);
    }
    if (n.label) lines.push(`name = ${tomlLit(n.label)}`);
    if (n.when && VALID_WHEN.has(n.when)) lines.push(`when = ${tomlLit(n.when)}`);
    lines.push(`x = ${Math.round(n.x ?? 160)}`);
    lines.push(`y = ${Math.round(n.y ?? 0)}`);
    const cleanInputs = {};
    for (const [k, v] of Object.entries(n.inputs ?? {})) {
      if (isSafeKey(k) && v != null && v !== "") cleanInputs[k] = v;
    }
    if (n.kind === "step" && Number.isInteger(n.tries) && n.tries >= 1) {
      cleanInputs.tries = n.tries;
    }
    if (Object.keys(cleanInputs).length) {
      lines.push(`inputs = ${tomlLit(cleanInputs)}`);
    }
    lines.push("");
  }

  for (const e of graph.edges ?? []) {
    lines.push("[[wire]]");
    lines.push(`from = ${tomlLit(`${e.from}.${e.fromPort}`)}`);
    lines.push(`to = ${tomlLit(`${e.to}.${e.toPort}`)}`);
    lines.push(`kind = ${tomlLit(e.kind || "pass")}`);
    if (e.label) lines.push(`label = ${tomlLit(e.label)}`);
    if (e.kind === "retry") {
      lines.push(`tries = ${tomlLit(e.tries || "setting:check_repair.tries")}`);
      if (Number.isInteger(e.min) && e.min >= 0) lines.push(`min = ${e.min}`);
    }
    lines.push("");
  }

  return `${lines.join("\n").trimEnd()}\n`;
}

async function fetchJson(url, signal) {
  const response = await webFetch(url, { cache: "no-store", signal });
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    return { error: { status: response.status, message: body?.detail ?? body?.error ?? `HTTP ${response.status}` } };
  }
  return { data: body };
}

function triggerKindKey(tr) {
  return tr?.ref || tr?.source || tr?.kind || "manual";
}

function triggerShortWord(tr) {
  if (!tr) return "manual";
  if (tr.every) return tr.every;
  if (tr.cron) return "cron";
  const key = triggerKindKey(tr);
  if (key === "schedule") return tr.every || "sched";
  if (key === "github") return tr.label ? "label" : "github";
  if (key === "interrupted") return "fault";
  if (key === "feedback") return "feedback";
  if (key === "pipeline") return "intake";
  return key;
}

function triggerSummary(triggers) {
  const list = Array.isArray(triggers) && triggers.length ? triggers : [{ kind: "manual" }];
  const first = list[0];
  const glyph = triggerGlyph(triggerKindKey(first));
  const word = triggerShortWord(first);
  return `${glyph} ${word}${list.length > 1 ? ` +${list.length - 1}` : ""}`;
}

async function ensureAuxData(signal) {
  const meta = adwsMeta();
  const [libRes, promptsRes, modelsRes, settingsRes, draftsRes, runsRes] = await Promise.all([
    libraryState.peek().data ? Promise.resolve({ data: { item: { content: libraryState.peek().data } } }) : fetchJson(meta.library, signal),
    fetchJson(meta.prompts, signal),
    fetchJson(meta.models, signal).catch(() => ({ data: null })),
    fetchJson(meta.settings, signal).catch(() => ({ data: null })),
    fetchJson(meta.drafts, signal).catch(() => ({ data: null })),
    fetchJson(meta.runs, signal).catch(() => ({ data: null })),
  ]);
  if (signal?.aborted) return;

  const libContent = libRes.data?.item?.content ?? libRes.data?.content ?? libRes.data;
  if (libContent && (Array.isArray(libContent.steps) || Array.isArray(libContent.portTypes))) {
    libraryState.value = { data: libContent, error: null };
  } else if (libRes.error && !libraryState.peek().data) {
    libraryState.value = { data: null, error: libRes.error };
  }

  const prompts = Array.isArray(promptsRes.data?.items) ? promptsRes.data.items : auxDataState.peek().prompts;
  const roles = [];
  const seenRoles = new Set();
  for (const item of Array.isArray(modelsRes.data?.items) ? modelsRes.data.items : []) {
    const r = item.name || item.role || item.id;
    if (r && !seenRoles.has(r)) {
      seenRoles.add(r);
      roles.push({ role: r, model: item.model || "", about: item.description || item.about || "" });
    }
  }
  const settingsObj = settingsRes.data?.settings ?? settingsRes.data;
  for (const entry of Array.isArray(settingsObj?.roles) ? settingsObj.roles : []) {
    const r = entry.role || entry.name;
    if (!r) continue;
    const existing = roles.find((x) => x.role === r);
    if (existing) {
      if (!existing.model) existing.model = entry.model || settingsObj?.defaults?.[r] || "";
    } else {
      seenRoles.add(r);
      roles.push({ role: r, model: entry.model || settingsObj?.defaults?.[r] || "", about: entry.about || "" });
    }
  }
  for (const [role, model] of Object.entries(settingsObj?.models ?? settingsObj?.defaults ?? {})) {
    if (!seenRoles.has(role)) {
      seenRoles.add(role);
      roles.push({ role, model: model || settingsObj?.defaults?.[role] || "", about: "" });
    }
  }

  const drafts = Array.isArray(draftsRes.data?.drafts) ? draftsRes.data.drafts : auxDataState.peek().drafts;
  const runs = Array.isArray(runsRes.data?.runs) ? runsRes.data.runs : auxDataState.peek().runs;
  auxDataState.value = { ...auxDataState.peek(), prompts, roles, drafts, runs };
}

async function fetchAdwList() {
  listAbort?.abort();
  listAbort = new AbortController();
  const { signal } = listAbort;
  listState.value = { ...listState.peek(), loading: true, error: null };
  const meta = adwsMeta();
  const [res] = await Promise.all([fetchJson(meta.list, signal), ensureAuxData(signal)]);
  if (signal.aborted) return;
  if (res.error || !Array.isArray(res.data?.items)) {
    listState.value = { ...listState.peek(), loading: false, settled: true, error: res.error ?? { message: "Malformed ADW list" } };
    return;
  }
  const items = res.data.items.map((item) => {
    const cached = statsCache.get(item.name);
    return cached ? { ...item, passRate: item.passRate ?? cached.passRate, runs7d: item.runs7d ?? cached.runs } : item;
  });
  listState.value = { items, loading: false, settled: true, error: null };
  registerAdwPaletteCommands();

  const parsed = parseAdwRoute(activeRoute);
  if (activeRoute?.screen === "adws" && !parsed.name && items.length) {
    const firstHash = meta.hash(items[0].name);
    if (globalThis.location && globalThis.location.hash !== firstHash) {
      history.replaceState(null, "", firstHash);
      activeRoute = { ...activeRoute, path: [items[0].name], hash: firstHash };
    }
    loadAdwDetail(items[0].name);
  }
}

async function loadPromptPreview(promptPath) {
  if (!promptPath) return;
  const cur = auxDataState.peek().promptPreviews;
  if (Object.hasOwn(cur, promptPath)) return;
  const promptName = String(promptPath).split("/").pop().replace(/\.md$/i, "");
  if (!promptName) return;
  const res = await fetchJson(adwsMeta().prompt(promptName)).catch(() => null);
  const text = res?.data?.item?.content ?? "";
  if (typeof text === "string") {
    auxDataState.value = {
      ...auxDataState.peek(),
      promptPreviews: { ...auxDataState.peek().promptPreviews, [promptPath]: text },
    };
  }
}

async function loadAdwDetail(name) {
  if (!name) return;
  detailAbort?.abort();
  detailAbort = new AbortController();
  const { signal } = detailAbort;
  const prev = detailState.peek();
  detailState.value = { ...prev, name, loading: true, error: null };

  const meta = adwsMeta();
  const [itemRes, statsRes, versRes, draftsRes] = await Promise.all([
    fetchJson(meta.item(name), signal),
    fetchJson(meta.stats(name), signal).catch(() => ({ data: null })),
    fetchJson(meta.versions(name), signal).catch(() => ({ data: null })),
    fetchJson(meta.drafts, signal).catch(() => ({ data: null })),
    ensureAuxData(signal),
  ]);
  if (signal.aborted) return;

  if (itemRes.error || !itemRes.data?.item) {
    detailState.value = { ...detailState.peek(), loading: false, error: itemRes.error ?? { message: `ADW ${name} not found` } };
    return;
  }

  const item = itemRes.data.item;
  const lib = libraryState.peek().data;
  const stats = statsRes.data ?? null;
  if (stats) statsCache.set(name, stats);
  const versions = Array.isArray(versRes.data?.entries) ? versRes.data.entries : [];
  const drafts = Array.isArray(draftsRes.data?.drafts) ? draftsRes.data.drafts : auxDataState.peek().drafts;
  const activeDraft = findActiveAdwDraft(drafts, name);
  const proposal = findPendingAdwProposal(drafts, name);

  const publishedGraph = parseAdwGraph(item.content ?? "", name, lib, item.triggers ?? []);
  const draftGraph = activeDraft?.body ? parseAdwGraph(activeDraft.body, name, lib, item.triggers ?? []) : publishedGraph;
  const checkFindings = activeDraft?.check_report && !activeDraft.check_report.ok
    ? extractCheckFindings(activeDraft.check_report) : null;

  batch(() => {
    auxDataState.value = { ...auxDataState.peek(), drafts };
    detailState.value = {
      name,
      item,
      publishedGraph,
      graph: draftGraph,
      draft: activeDraft,
      proposal,
      versions,
      stats,
      checkFindings,
      loading: false,
      error: null,
    };
    const items = listState.peek().items;
    if (Array.isArray(items) && stats) {
      listState.value = {
        ...listState.peek(),
        items: items.map((row) => row.name === name ? { ...row, passRate: stats.passRate, runs7d: stats.runs, version: item.version } : row),
      };
    }
  });
  registerAdwPaletteCommands();
  refreshKeybar();

  const sel = parseAdwRoute(activeRoute);
  if (sel.node) {
    const selectedNode = draftGraph.nodes.find((n) => n.id === sel.node);
    if (selectedNode?.prompt) loadPromptPreview(selectedNode.prompt);
  }
}

export function syncAdws(route) {
  activeRoute = route;
  if (route?.screen !== "adws") {
    unsubPalette?.();
    unsubPalette = null;
    unsubEvents?.();
    unsubEvents = null;
    return;
  }
  if (!unsubEvents) {
    unsubEvents = subscribeAdwLiveEvents({
      onStepOrRun: async (event) => {
        const curName = detailState.peek().name;
        const step = event?.data;
        if (event?.kind?.startsWith("step.") && step?.run) {
          const runs = [...auxDataState.peek().runs];
          const idx = runs.findIndex((r) => r.id === step.run);
          if (idx >= 0) {
            runs[idx] = { ...runs[idx], step: step.step, status: event.kind === "step.ended" && step.ok === 0 ? "failed" : runs[idx].status };
            auxDataState.value = { ...auxDataState.peek(), runs };
          }
        } else if (event?.kind?.startsWith("run.") && step?.id) {
          const runs = [...auxDataState.peek().runs];
          const idx = runs.findIndex((r) => r.id === step.id);
          if (idx >= 0) runs[idx] = { ...runs[idx], ...step };
          else runs.unshift(step);
          auxDataState.value = { ...auxDataState.peek(), runs };
        }
        if (curName) {
          const res = await fetchJson(adwsMeta().stats(curName)).catch(() => null);
          if (res?.data && detailState.peek().name === curName) {
            statsCache.set(curName, res.data);
            detailState.value = { ...detailState.peek(), stats: res.data };
            const items = listState.peek().items;
            if (Array.isArray(items)) {
              listState.value = {
                ...listState.peek(),
                items: items.map((r) => r.name === curName ? { ...r, passRate: res.data.passRate, runs7d: res.data.runs } : r),
              };
            }
          }
        }
      },
      onConfigOrDraft: () => {
        const curName = detailState.peek().name;
        fetchAdwList();
        if (curName) loadAdwDetail(curName);
      },
      onReset: () => {
        const curName = detailState.peek().name;
        fetchAdwList();
        if (curName) loadAdwDetail(curName);
      },
    });
  }

  const parsed = parseAdwRoute(route);
  if (!listState.peek().settled && !listState.peek().loading) {
    fetchAdwList();
  }
  const targetName = parsed.name || listState.peek().items?.[0]?.name || "";
  if (targetName && detailState.peek().name !== targetName) {
    canvasView.resetGraph();
    loadAdwDetail(targetName);
  } else if (parsed.node && detailState.peek().graph) {
    const node = detailState.peek().graph.nodes.find((n) => n.id === parsed.node);
    if (node?.prompt) loadPromptPreview(node.prompt);
  }
  registerAdwPaletteCommands();
}

export function retryAdws() {
  fetchAdwList();
  const name = detailState.peek().name || parseAdwRoute(activeRoute).name;
  if (name) loadAdwDetail(name);
}

function getEditor() {
  return createGraphEditor({
    adwName: () => detailState.peek().name,
    baseVersion: () => detailState.peek().item?.version ?? 0,
    graph: () => detailState.peek().graph,
    cloneGraph: () => structuredClone(detailState.peek().graph),
    library: () => libraryState.peek().data,
    serialize: (graph) => serializeAdwGraph(graph),
    applyDraftResult: ({ graph, draft, report }) => {
      const checkFindings = report && !report.ok ? extractCheckFindings(report) : null;
      detailState.value = { ...detailState.peek(), graph, draft, checkFindings };
      registerAdwPaletteCommands();
      refreshKeybar();
    },
  });
}

async function handlePublish() {
  const det = detailState.peek();
  if (!det.name || !det.draft) {
    notice.value = "No draft to publish";
    return;
  }
  uiState.value = { ...uiState.peek(), busy: true };
  const body = serializeAdwGraph(det.graph);
  await publishAdwDraft({
    adwName: det.name,
    draft: det.draft,
    body,
    liveVersion: det.item?.version ?? 0,
    previousTo: det.item?.content_version || det.item?.version || 0,
    onCheckFailed: (_report, findings) => {
      detailState.value = { ...detailState.peek(), checkFindings: findings };
    },
    onPublished: async () => {
      await Promise.all([fetchAdwList(), loadAdwDetail(det.name)]);
    },
  });
  uiState.value = { ...uiState.peek(), busy: false };
}

async function handleDiscard() {
  const det = detailState.peek();
  if (!det.name || !det.draft) {
    notice.value = "No draft to discard";
    return;
  }
  uiState.value = { ...uiState.peek(), busy: true };
  await discardAdwDraft({
    adwName: det.name,
    draft: det.draft,
    onDiscarded: async () => {
      detailState.value = {
        ...detailState.peek(),
        graph: det.publishedGraph,
        draft: null,
        checkFindings: null,
      };
      await loadAdwDetail(det.name);
    },
  });
  uiState.value = { ...uiState.peek(), busy: false };
}

function registerAdwPaletteCommands() {
  if (activeRoute?.screen !== "adws") return;
  const items = (listState.peek().items ?? []).map((item) => ({
    id: `adw:${item.name}`,
    title: item.name,
    description: `ADW v${item.version ?? 0}`,
    glyph: "◇",
    href: adwsMeta().hash(item.name),
  }));
  const det = detailState.peek();
  const changes = countGraphChanges(det.publishedGraph, det.graph, Boolean(det.draft));
  const commands = [];
  if (det.name && changes > 0) {
    commands.push(
      { id: "adw-publish", title: "Publish draft", description: `Publish ${det.name} v${(det.item?.version ?? 0) + 1}`, glyph: "◆", run: () => handlePublish() },
      { id: "adw-discard", title: "Discard draft", description: `Restore last published ${det.name}`, glyph: "✕", run: () => handleDiscard() },
    );
  }
  unsubPalette?.();
  unsubPalette = registerPalette("adws", items, commands);
}

function filteredAdwRows(items, openName) {
  const st = uiState.peek();
  const query = st.query.trim().toLowerCase();
  const filters = st.triggerFilter;
  const rows = (Array.isArray(items) ? items : []).filter((item) => {
    if (openName && item.name === openName && query) return true;
    const triggers = item.triggers?.length ? item.triggers : [{ kind: "manual" }];
    if (filters.length && !triggers.some((t) => filters.includes(triggerKindKey(t)))) return false;
    if (!query) return true;
    const hay = `${item.name} ${item.path || ""} ${triggers.map((t) => `${t.kind} ${t.source || ""} ${t.label || ""}`).join(" ")}`.toLowerCase();
    return hay.includes(query);
  });
  if (st.sort === "pass") {
    rows.sort((a, b) => (b.passRate ?? -1) - (a.passRate ?? -1) || a.name.localeCompare(b.name));
  } else {
    rows.sort((a, b) => a.name.localeCompare(b.name));
  }
  return rows;
}

export function AdwSubtitle() {
  const list = listState.value;
  const det = detailState.value;
  const total = list.items?.length ?? 0;
  const liveVer = det.item?.version ?? 0;
  const changes = countGraphChanges(det.publishedGraph, det.graph, Boolean(det.draft));
  if (changes > 0) {
    return h("span", { class: "adw-head-sub-draft" }, draftSummaryText(liveVer, changes));
  }
  return `${total} ADWs · live v${liveVer}`;
}

export class AdwQueue extends Component {
  state = { newName: "", creatingBusy: false };

  commitListHooks() {
    if (!this.base) return;
    const listEl = this.base.querySelector('[data-list="adw-list"]');
    if (!listEl) return;
    listEl.uiCreate = () => {
      uiState.value = { ...uiState.peek(), creating: true };
      setTimeout(() => this.base?.querySelector(".adw-create-form input")?.focus(), 0);
    };
    listEl.uiDismiss = () => {
      if (!uiState.peek().creating) return false;
      uiState.value = { ...uiState.peek(), creating: false };
      return true;
    };
    listEl.uiContext = (itemId) => {
      const items = listState.peek().items ?? [];
      const row = items.find((i) => i.name === itemId) ?? items.find((i) => i.name === detailState.peek().name);
      return {
        remove: row ? () => this.deleteAdw(row) : null,
      };
    };
    syncList(listEl);
  }

  componentDidMount() { this.commitListHooks(); }
  componentDidUpdate() { this.commitListHooks(); }

  deleteAdw = async (item) => {
    if (!item?.name) return;
    try {
      const { undo } = await deleteConfigWithUndo("adw", item.name, { version: item.version ?? 0 }, {
        why: "removed in UI",
        label: `Removed ADW ${item.name}`,
        onRestored: async () => {
          await fetchAdwList();
          if (globalThis.location) globalThis.location.hash = adwsMeta().hash(item.name);
        },
      });
      pushUndo(undo);
      succeeded(`Removed ADW ${item.name}`, true);
      const remaining = (listState.peek().items ?? []).filter((r) => r.name !== item.name);
      listState.value = { ...listState.peek(), items: remaining };
      if (detailState.peek().name === item.name && remaining[0] && globalThis.location) {
        globalThis.location.hash = adwsMeta().hash(remaining[0].name);
      }
      await fetchAdwList();
    } catch (error) {
      failed(error);
    }
  };

  createNewAdw = async (event) => {
    event?.preventDefault?.();
    const raw = this.state.newName.trim().toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^-|-$/g, "");
    if (!raw || this.state.creatingBusy) return;
    this.setState({ creatingBusy: true });
    const starter = {
      schema: 1,
      name: raw,
      nodes: [
        { id: "t_manual", kind: "trigger", triggerKind: "manual", ref: "manual", label: "manual", x: 0, y: 0, params: {} },
        { id: "plan", kind: "step", step: "plan", label: "Plan", x: 160, y: 0, model: "plan", prompt: "plan.md", inputs: {} },
        { id: "done", kind: "finish", finish: "done", label: "Done", x: 320, y: 0 },
      ],
      edges: [
        { id: "t_manual_done_plan", from: "t_manual", fromPort: "done", to: "plan", toPort: "in", kind: "pass", label: "" },
        { id: "plan_pass_done", from: "plan", fromPort: "pass", to: "done", toPort: "in", kind: "pass", label: "" },
      ],
    };
    try {
      await saveAndCheckDraft({ adwName: raw, body: serializeAdwGraph(starter), baseVersion: 0, why: `created ADW ${raw}` });
      uiState.value = { ...uiState.peek(), creating: false };
      this.setState({ newName: "", creatingBusy: false });
      succeeded(`Created draft ADW ${raw}`, false);
      await fetchAdwList();
      if (globalThis.location) globalThis.location.hash = adwsMeta().hash(raw);
    } catch (error) {
      this.setState({ creatingBusy: false });
      failed(error);
    }
  };

  render({ route, retry }) {
    const list = listState.value;
    const st = uiState.value;
    const openName = parseAdwRoute(route).name || detailState.value.name;
    const allItems = list.items ?? [];
    const rows = filteredAdwRows(allItems, openName);

    const triggerCounts = new Map();
    for (const item of allItems) {
      const seen = new Set();
      for (const tr of item.triggers?.length ? item.triggers : [{ kind: "manual" }]) {
        const key = triggerKindKey(tr);
        if (!seen.has(key)) {
          seen.add(key);
          triggerCounts.set(key, (triggerCounts.get(key) ?? 0) + 1);
        }
      }
    }
    const triggerKeys = [...triggerCounts.keys()].sort();
    const toggleFilter = (key) => {
      const cur = st.triggerFilter;
      const next = cur.includes(key) ? cur.filter((k) => k !== key) : [...cur, key];
      uiState.value = { ...uiState.peek(), triggerFilter: next };
    };

    const choice = (label, checked, onClick, count) => h("button", {
      type: "button",
      role: "menuitemcheckbox",
      "aria-checked": checked,
      onClick,
    }, h("span", null, `${checked ? "✓" : "　"} ${label}`), count != null ? h("b", null, count) : null);

    return h(Gate, { pending: !list.settled, fault: list.items ? null : list.error, what: "ADWs", retry },
      h("div", { class: "adw-list", "data-list": "adw-list" },
        h("div", { class: "ui-list-header" },
          h(Menu, { label: "Filter", title: "Filter by trigger kind" }, () => triggerKeys.map((key) =>
            choice(`${triggerGlyph(key)} ${key}`, st.triggerFilter.includes(key), () => toggleFilter(key), triggerCounts.get(key)))),
          st.triggerFilter.length ? h("div", { class: "ui-list-chips" }, st.triggerFilter.map((key) =>
            h("button", { key, type: "button", class: "ui-list-chip", onClick: () => toggleFilter(key) },
              h("span", null, `${triggerGlyph(key)} ${key}`), h("span", { "aria-hidden": true }, "×")))) : null,
          h("input", {
            type: "search",
            "data-search": "",
            "aria-label": "Search ADWs",
            placeholder: "/ search",
            value: st.query,
            spellcheck: false,
            autoComplete: "off",
            onInput: (event) => { uiState.value = { ...uiState.peek(), query: event.currentTarget.value }; },
          }),
          h("span", { class: "ui-list-count", title: longCount(rows.length, allItems.length) }, shortCount(rows.length, allItems.length)),
          h(Menu, { label: "⇅", title: `Sort: ${st.sort === "pass" ? "Pass rate" : "Name"}` }, (close) => [
            choice("Name", st.sort === "name", () => { uiState.value = { ...uiState.peek(), sort: "name" }; close(); }),
            choice("Pass rate", st.sort === "pass", () => { uiState.value = { ...uiState.peek(), sort: "pass" }; close(); }),
          ]),
          h("button", {
            type: "button",
            "data-primary-candidate": "",
            onClick: () => { uiState.value = { ...uiState.peek(), creating: true }; },
          }, "[c] New")),

        st.creating ? h("form", { class: "adw-create-form ops-form", onSubmit: this.createNewAdw },
          h("input", {
            type: "text",
            placeholder: "New ADW name",
            value: this.state.newName,
            spellcheck: false,
            autoComplete: "off",
            onInput: (event) => this.setState({ newName: event.currentTarget.value }),
            onKeyDown: (event) => {
              if (event.key === "Escape") {
                event.preventDefault();
                uiState.value = { ...uiState.peek(), creating: false };
              }
            },
          }),
          h("button", { type: "submit", class: "adw-btn primary", disabled: this.state.creatingBusy || !this.state.newName.trim() }, "Create")) : null,

        h("div", { class: "adw-list-scroll" },
          rows.length
            ? rows.map((item) => {
              const selected = item.name === openName;
              const passText = item.passRate != null && Number.isFinite(item.passRate)
                ? `${item.passRate <= 1 && item.passRate > 0 ? Math.round(item.passRate * 100) : Math.round(item.passRate)}%`
                : "—";
              return h("a", {
                key: item.name,
                class: `adw-list-row${selected ? " selected" : ""}`,
                "data-row": "",
                "data-item": item.name,
                href: adwsMeta().hash(item.name),
                "aria-current": selected ? "page" : undefined,
                title: `${item.name} · v${item.version ?? 0}`,
              },
              h("span", { class: "adw-row-ver" }, `v${item.version ?? 0}`),
              h("span", { class: "adw-row-name" }, item.name),
              h("span", { class: "adw-row-trig" }, triggerSummary(item.triggers)),
              h("span", { class: "adw-row-pass" }, passText));
            })
            : h(Empty, { what: "No ADWs match." }))));
  }
}

function neighborNodes(graph, nodeId, dir) {
  const nodes = graph?.nodes ?? [];
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const cur = byId.get(nodeId);
  if (!cur) return [];
  const out = [];
  for (const edge of graph?.edges ?? []) {
    if (edge.kind === "data") continue;
    if (dir > 0 && edge.from === nodeId && edge.to !== nodeId) {
      const target = byId.get(edge.to);
      if (target && (target.x ?? 0) >= (cur.x ?? 0) && !out.includes(edge.to)) out.push(edge.to);
    } else if (dir < 0 && edge.to === nodeId && edge.from !== nodeId) {
      const source = byId.get(edge.from);
      if (source && (source.x ?? 0) <= (cur.x ?? 0) && !out.includes(edge.from)) out.push(edge.from);
    }
  }
  return out;
}

function siblingNode(graph, nodeId, delta) {
  const nodes = graph?.nodes ?? [];
  const cur = nodes.find((n) => n.id === nodeId);
  if (!cur) return null;
  const col = nodes
    .filter((n) => Math.round(n.x ?? 0) === Math.round(cur.x ?? 0))
    .sort((a, b) => (a.y ?? 0) - (b.y ?? 0) || a.id.localeCompare(b.id));
  const idx = col.findIndex((n) => n.id === nodeId);
  return col[idx + delta] ?? null;
}

export class AdwFocus extends Component {
  unbindWheel = null;
  currentLayout = null;
  editor = null;

  getEditorInstance() {
    if (!this.editor) this.editor = getEditor();
    return this.editor;
  }

  activeNodeId(graph, sel) {
    if (sel.node && graph?.nodes?.some((n) => n.id === sel.node)) return sel.node;
    const remembered = uiState.peek().focusNode;
    if (remembered && graph?.nodes?.some((n) => n.id === remembered)) return remembered;
    return graph?.nodes?.find((n) => n.kind === "step")?.id ?? graph?.nodes?.[0]?.id ?? "";
  }

  paintCanvas() {
    const vp = this.base?.querySelector(".adwvp");
    const layer = vp?.querySelector(".adwlayer");
    const mini = vp?.querySelector(".adwmini");
    const det = detailState.peek();
    const graph = det.graph;
    const lib = libraryState.peek().data;
    if (!vp || !layer || !graph) return;

    const sel = parseAdwRoute(this.props.route);
    const selectedNode = sel.node || (sel.wire ? "" : uiState.peek().focusNode);
    const aux = auxDataState.peek();
    const snapRuns = this.props.snapshot?.runs ?? [];
    const mergedRuns = [...snapRuns, ...(aux.runs ?? []).filter((r) => !snapRuns.some((s) => s.id === r.id))];
    const marks = buildLiveMarks({
      graph,
      adwName: det.name,
      stats: det.stats,
      runs: mergedRuns,
      asks: this.props.snapshot?.questions?.data?.asks ?? [],
      checkFindings: det.checkFindings,
    });

    const layout = computeGraphLayout(graph, lib, marks, globalThis.innerWidth ?? 1600);
    this.currentLayout = layout;

    const svg = document.createElementNS(SVG_NS, "svg");
    svg.setAttribute("class", "adwf");
    svg.setAttribute("width", String(layout.W));
    svg.setAttribute("height", String(layout.H));
    svg.setAttribute("viewBox", `0 0 ${layout.W} ${layout.H}`);
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", `ADW ${det.name} graph`);

    const { wiresGroup, hitsGroup, labelsGroup, wireMids } = renderWiresLayer(graph, layout, lib, {
      selectedNode,
      selectedWire: sel.wire,
    });
    const { element: nodesGroup, geo } = renderNodesLayer(graph, layout, lib, {
      selectedNode,
      selectedPin: sel.pin,
      marks,
    });

    svg.appendChild(wiresGroup);
    svg.appendChild(hitsGroup);
    svg.appendChild(labelsGroup);
    svg.appendChild(nodesGroup);
    layer.replaceChildren(svg);

    if (mini) {
      renderMinimap(mini, graph, layout, { selectedNode, marks });
    }

    canvasView.sync(vp, { ...geo, id: det.name, wires: wireMids }, sel, selectedNode);
  }

  onPointerDown = (event) => {
    const vp = this.base?.querySelector(".adwvp");
    if (!vp || !vp.contains(event.target) || event.button !== 0) return;
    this.getEditorInstance().clearWrong();
    activatePane("focus");

    const mapEl = event.target.closest?.(".adwmini");
    if (mapEl && this.currentLayout) {
      startMinimapDrag(event, mapEl, canvasView, this.currentLayout);
      return;
    }
    const pinEl = event.target.closest?.("[data-pin]");
    if (pinEl && this.currentLayout) {
      this.getEditorInstance().startWireDrag(event, vp, pinEl, canvasView, this.currentLayout);
      return;
    }
    if (event.target.closest?.(".adwzoom")) return;
    canvasView.startPan(event);
  };

  onCanvasClick = (event) => {
    if (canvasView.moved) return;
    const det = detailState.peek();
    if (!det.name) return;
    const target = event.target.closest?.("[data-act]");
    if (!target || !this.base?.contains(target)) return;
    const act = target.dataset.act;

    if (act === "adwfit") {
      canvasView.fit();
      return;
    }
    if (act === "adwpin") {
      const [node, port, dir] = String(target.dataset.pin ?? "").split(":");
      if (node && port) {
        uiState.value = {
          ...uiState.peek(),
          focusNode: node,
          pinDirs: { ...uiState.peek().pinDirs, [`${node}:${port}`]: dir || "" },
        };
        location.hash = adwsMeta().hash(det.name, node, "pin", port);
      }
      return;
    }
    if (act === "adwwire") {
      const wire = target.dataset.wire;
      if (wire) location.hash = adwsMeta().hash(det.name, "wire", wire);
      return;
    }
    if (act === "adwnode") {
      const node = target.dataset.node;
      if (node) {
        uiState.value = { ...uiState.peek(), focusNode: node };
        location.hash = adwsMeta().hash(det.name, node);
      }
      return;
    }
    if (act === "adwclear") {
      uiState.value = { ...uiState.peek(), focusNode: "" };
      location.hash = adwsMeta().hash(det.name);
    }
  };

  attachCanvasHooks() {
    const host = this.base;
    if (!host) return;
    const vp = host.querySelector(".adwvp");
    this.unbindWheel?.();
    this.unbindWheel = vp ? canvasView.bind(vp) : null;

    host.uiStep = (delta) => {
      const det = detailState.peek();
      const graph = det.graph;
      if (!graph?.nodes?.length) return false;
      const sel = parseAdwRoute(this.props.route);
      const cur = this.activeNodeId(graph, sel);
      const next = neighborNodes(graph, cur, delta)[0];
      if (next) {
        uiState.value = { ...uiState.peek(), focusNode: next };
        if (sel.node || sel.wire) location.hash = adwsMeta().hash(det.name, next);
        else this.paintCanvas();
        return true;
      }
      if (delta < 0) return false;
      notice.value = "Nothing downstream of this node";
      return true;
    };

    host.uiMove = (index, relative) => {
      if (!relative) return false;
      const det = detailState.peek();
      const graph = det.graph;
      if (!graph?.nodes?.length) return false;
      const sel = parseAdwRoute(this.props.route);
      const cur = this.activeNodeId(graph, sel);
      const sib = siblingNode(graph, cur, index);
      if (sib) {
        uiState.value = { ...uiState.peek(), focusNode: sib.id };
        if (sel.node || sel.wire) location.hash = adwsMeta().hash(det.name, sib.id);
        else this.paintCanvas();
        return true;
      }
      notice.value = `No node ${index > 0 ? "below" : "above"} in this column`;
      return true;
    };

    host.uiCreate = () => {
      const sel = parseAdwRoute(this.props.route);
      const det = detailState.peek();
      const ed = this.getEditorInstance();
      if (sel.pin) {
        const dir = sel.pin.dir || "in";
        ed.openWirePinPicker(`${sel.pin.node}:${sel.pin.port}:${dir}`);
        return;
      }
      ed.openAddStep(this.activeNodeId(det.graph, sel));
    };

    host.uiContext = () => {
      const det = detailState.peek();
      const sel = parseAdwRoute(this.props.route);
      const graph = det.graph;
      const curId = this.activeNodeId(graph, sel);
      const curNode = graph?.nodes?.find((n) => n.id === curId) ?? null;
      const changes = countGraphChanges(det.publishedGraph, det.graph, Boolean(det.draft));
      return {
        fit: () => canvasView.fit(),
        center: () => { if (curId) canvasView.centerNode(curId); },
        open: () => {
          if (!det.name) return;
          if (!sel.node && curId) {
            location.hash = adwsMeta().hash(det.name, curId);
          } else {
            const firstInput = document.querySelector(".adwside input, .adwside textarea");
            firstInput?.focus();
          }
        },
        insert: () => {
          const firstInput = document.querySelector(".adwside input, .adwside textarea");
          if (firstInput) { firstInput.focus(); return true; }
          if (det.name && !sel.node && curId) {
            location.hash = adwsMeta().hash(det.name, curId);
            setTimeout(() => document.querySelector(".adwside input, .adwside textarea")?.focus(), 20);
            return true;
          }
          return false;
        },
        up: () => {
          if (!det.name) return;
          if (sel.pin) location.hash = adwsMeta().hash(det.name, sel.pin.node);
          else if (sel.node || sel.wire) {
            uiState.value = { ...uiState.peek(), focusNode: "" };
            location.hash = adwsMeta().hash(det.name);
          }
        },
        remove: () => {
          const ed = this.getEditorInstance();
          if (sel.wire) ed.removeWire(sel.wire);
          else if (sel.pin) notice.value = "A pin is selected. Press - to select its node, then dd";
          else if (curId) ed.removeNode(curId);
        },
        openLink: () => {
          const promptPath = curNode?.prompt || stepEntryOf(libraryState.peek().data, curNode?.step)?.prompt || "";
          if (!promptPath) {
            notice.value = "This node has no prompt";
            return;
          }
          openNodePrompt(promptPath);
        },
        submit: changes > 0 ? () => handlePublish() : null,
        hints: [
          ...(changes > 0 ? [[["Cmd Enter"], "publish"]] : []),
          [["h", "l"], "wires"], [["j", "k"], "column"], [["="], "fit"], [["zz"], "center"],
          [["c"], "add step"], [["dd"], "remove"], [["i"], "edit"], [["gx"], "prompt"],
        ],
      };
    };
  }

  componentDidMount() {
    this.base?.addEventListener("pointerdown", this.onPointerDown);
    this.base?.addEventListener("click", this.onCanvasClick);
    this.attachCanvasHooks();
    this.paintCanvas();
  }

  componentDidUpdate() {
    this.attachCanvasHooks();
    this.paintCanvas();
  }

  componentWillUnmount() {
    this.unbindWheel?.();
    this.base?.removeEventListener("pointerdown", this.onPointerDown);
    this.base?.removeEventListener("click", this.onCanvasClick);
  }

  render({ route, retry }) {
    const det = detailState.value;
    const ui = uiState.value;
    const graph = det.graph;
    const sel = parseAdwRoute(route);

    if (det.error && !graph) {
      return h(Fault, { what: "ADW", fault: det.error, retry });
    }
    if (!graph) {
      return h(Loading, { what: "ADW graph" });
    }

    const triggers = graph.nodes.filter((n) => n.kind === "trigger");
    const liveVer = det.item?.version ?? 0;
    const changes = countGraphChanges(det.publishedGraph, graph, Boolean(det.draft));
    const selNode = sel.node ? graph.nodes.find((n) => n.id === sel.node) : null;
    const selWire = sel.wire ? graph.edges.find((e) => e.id === sel.wire) : null;
    const crumbSub = sel.pin
      ? `${selNode?.label ?? sel.node} · ${sel.pin.port}`
      : selNode ? selNode.label : selWire ? `${selWire.from} to ${selWire.to}` : "";

    return h("div", { class: "adwmain", "data-list": "adw-canvas" },
      h("div", { class: "adwhead" },
        h("div", { class: "adw-meta" },
          changes > 0
            ? h(DraftHeadBadge, {
              liveVersion: liveVer,
              changeCount: changes,
              busy: ui.busy,
              onPublish: handlePublish,
              onDiscard: handleDiscard,
            })
            : h("span", null, `ADW live v${liveVer} · ${graph.nodes.length} nodes · ${triggers.length} ${triggers.length === 1 ? "trigger" : "triggers"}`),
          changes > 0 ? h("span", null, `${graph.nodes.length} nodes · ${triggers.length} ${triggers.length === 1 ? "trigger" : "triggers"}`) : null,
          (sel.node || sel.wire) ? h("a", { class: "adw-link", href: adwsMeta().hash(det.name) }, "back to ADW") : null),
        h("h2", { class: "adw-title" }, det.name, crumbSub ? h("span", { class: "muted" }, ` / ${crumbSub}`) : null),
        det.item?.description ? h("p", { class: "adw-desc" }, det.item.description) : null),
      h("div", { class: "adwc adwvp", "data-act": "adwclear", "data-view": "" },
        h("div", { class: "adwlayer" }),
        h("button", { type: "button", class: "adwzoom", "data-act": "adwfit", title: "Fit the graph (=)" }, "100%"),
        h("div", { class: "adwmini", "aria-label": "Minimap of the whole graph" })),
      h(CanvasLegend));
  }
}

export function AdwAuxiliary({ route, snapshot }) {
  const det = detailState.value;
  const aux = auxDataState.value;
  const lib = libraryState.value.data;
  const ui = uiState.value;
  if (!det.graph) return null;

  const sel = parseAdwRoute(route);
  const ed = getEditor();
  const snapRuns = snapshot?.runs ?? [];
  const mergedRuns = [...snapRuns, ...(aux.runs ?? []).filter((r) => !snapRuns.some((s) => s.id === r.id))];
  const marks = buildLiveMarks({
    graph: det.graph,
    adwName: det.name,
    stats: det.stats,
    runs: mergedRuns,
    asks: snapshot?.questions?.data?.asks ?? [],
    checkFindings: det.checkFindings,
  });

  const handleCommitField = async (edit) => {
    const applied = applyFieldEditToGraph(det.graph, edit);
    if (!applied) return;
    await ed.commitMutation(applied.graph, { why: applied.why, label: applied.why });
  };

  const handlePickPrompt = (nodeId) => {
    const node = det.graph.nodes.find((n) => n.id === nodeId);
    if (!node) return;
    const ownPrompts = det.graph.nodes.map((n) => n.prompt).filter(Boolean);
    openPromptPicker({
      prompts: aux.prompts,
      adwName: det.name,
      current: node.prompt || "",
      currentAdwPrompts: ownPrompts,
      onPick: async (pickedPath) => {
        const next = structuredClone(det.graph);
        const target = next.nodes.find((n) => n.id === nodeId);
        if (!target) return;
        target.prompt = pickedPath || "";
        target.inputs = { ...(target.inputs ?? {}) };
        if (pickedPath) target.inputs.prompt = pickedPath;
        else delete target.inputs.prompt;
        await ed.commitMutation(next, { why: `${nodeId} prompt set to ${pickedPath || "none"}`, label: `Updated ${nodeId} prompt` });
        if (pickedPath) loadPromptPreview(pickedPath);
      },
    });
  };

  const handlePickModel = (nodeId) => {
    const node = det.graph.nodes.find((n) => n.id === nodeId);
    if (!node) return;
    const stepLib = stepEntryOf(lib, node.step);
    const defaultRole = stepLib?.role || node.step || "";
    const defaultEntry = aux.roles.find((r) => r.role === defaultRole);
    openModelPicker({
      roles: aux.roles,
      current: node.model || "",
      defaultRole,
      defaultModel: defaultEntry?.model || "",
      onPick: async (pickedRole) => {
        const next = structuredClone(det.graph);
        const target = next.nodes.find((n) => n.id === nodeId);
        if (!target) return;
        target.model = pickedRole || "";
        await ed.commitMutation(next, { why: `${nodeId} model set to ${pickedRole || "default"}`, label: `Updated ${nodeId} model` });
      },
    });
  };

  const handleAsk = async (instruction) => {
    const res = await askAdwChange({
      adwName: det.name,
      instruction,
      baseVersion: det.item?.version ?? 0,
    });
    if (res.ok) {
      const curLog = ui.chatByAdw[det.name] ?? [];
      const nowStr = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
      const nextLog = [
        ...curLog,
        { who: "you", at: nowStr, text: instruction },
        { who: "agent", at: nowStr, text: res.run?.id ? `Drafting proposal (${res.run.id})…` : "Drafting proposal…" },
      ];
      uiState.value = { ...uiState.peek(), chatByAdw: { ...uiState.peek().chatByAdw, [det.name]: nextLog } };
    }
    return res;
  };

  const handleAcceptProposal = async () => {
    if (!det.proposal) return;
    await acceptAdwProposal({
      adwName: det.name,
      proposal: det.proposal,
      currentGraph: det.graph,
      baseVersion: det.item?.version ?? 0,
      parseGraph: (text, name) => parseAdwGraph(text, name, lib),
      serializeGraph: (g) => serializeAdwGraph(g),
      onAccepted: async ({ graph, draft, report }) => {
        const checkFindings = report && !report.ok ? extractCheckFindings(report) : null;
        detailState.value = { ...detailState.peek(), graph, draft, proposal: null, checkFindings };
        registerAdwPaletteCommands();
      },
    });
  };

  const handleDeclineProposal = async () => {
    if (!det.proposal) return;
    await declineAdwProposal({
      proposal: det.proposal,
      onDeclined: async () => {
        detailState.value = { ...detailState.peek(), proposal: null };
      },
    });
  };

  return h(AdwPropertiesPanel, {
    adw: det.item,
    graph: det.graph,
    library: lib,
    selection: sel,
    versions: det.versions,
    stats: det.stats,
    marks,
    prompts: aux.prompts,
    promptPreviews: aux.promptPreviews,
    roles: aux.roles,
    chat: ui.chatByAdw[det.name] ?? [],
    proposal: det.proposal,
    onSelectAdw: () => { location.hash = adwsMeta().hash(det.name); },
    onSelectNode: (id) => {
      uiState.value = { ...uiState.peek(), focusNode: id };
      location.hash = adwsMeta().hash(det.name, id);
    },
    onSelectPin: (pid) => {
      const [node, port, dir] = String(pid).split(":");
      if (node && port) {
        uiState.value = { ...uiState.peek(), focusNode: node, pinDirs: { ...uiState.peek().pinDirs, [`${node}:${port}`]: dir || "" } };
        location.hash = adwsMeta().hash(det.name, node, "pin", port);
      }
    },
    onSelectWire: (wid) => { location.hash = adwsMeta().hash(det.name, "wire", wid); },
    onPickPrompt: handlePickPrompt,
    onPickModel: handlePickModel,
    onOpenPrompt: (p) => openNodePrompt(p),
    onAddTrigger: () => ed.openAddTrigger(),
    onRemoveNode: (id) => ed.removeNode(id),
    onRemoveWire: (id) => ed.removeWire(id),
    onCommitField: handleCommitField,
    onAsk: handleAsk,
    onAcceptProposal: handleAcceptProposal,
    onDeclineProposal: handleDeclineProposal,
  });
}

export { formatCheckNotice, saveAndCheckDraft, triggerEntryOf };
