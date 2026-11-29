import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";

function makeRng(seed = 0x5f3759df) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function makeMemoryStorage() {
  const store = new Map();
  return {
    getItem(k) { return store.has(String(k)) ? store.get(String(k)) : null; },
    setItem(k, v) { store.set(String(k), String(v)); },
    removeItem(k) { store.delete(String(k)); },
    clear() { store.clear(); },
    _raw: store,
  };
}

function makeFakeElement(tag, ns = "") {
  const attrs = new Map();
  const children = [];
  const classSet = new Set();
  const el = {
    tagName: String(tag).toUpperCase(),
    namespaceURI: ns,
    attrs,
    children,
    style: {},
    dataset: {},
    value: "",
    textContent: "",
    hidden: false,
    disabled: false,
    checked: false,
    clientWidth: 800,
    clientHeight: 600,
    classList: {
      add(...names) { for (const n of names) classSet.add(n); },
      remove(...names) { for (const n of names) classSet.delete(n); },
      contains(n) { return classSet.has(n); },
    },
    setAttribute(k, v) { attrs.set(String(k), String(v)); },
    getAttribute(k) { return attrs.get(String(k)) ?? null; },
    appendChild(child) { children.push(child); return child; },
    append(...kids) { children.push(...kids); },
    replaceChildren(...kids) { children.length = 0; children.push(...kids); },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    addEventListener() {},
    removeEventListener() {},
    closest() { return null; },
    focus() {},
    getBoundingClientRect() { return { left: 0, top: 0, width: 800, height: 600 }; },
  };
  return el;
}

const memLocal = makeMemoryStorage();
const memSession = makeMemoryStorage();
globalThis.localStorage = memLocal;
globalThis.sessionStorage = memSession;
globalThis.location = { origin: "http://dashboard.test", pathname: "/", host: "dashboard.test", protocol: "http:", hash: "#floor" };
globalThis.matchMedia = () => ({ matches: false });
globalThis.window = Object.assign(new EventTarget(), { isSecureContext: true });
globalThis.document = Object.assign(new EventTarget(), {
  hidden: false,
  documentElement: { dataset: {}, style: {} },
  createElement: (tag) => makeFakeElement(tag),
  createElementNS: (ns, tag) => makeFakeElement(tag, ns),
  createTextNode: (text) => ({ nodeType: 3, textContent: String(text) }),
  querySelector: () => null,
  querySelectorAll: () => [],
  getElementById: () => null,
});
if (!globalThis.navigator) {
  Object.defineProperty(globalThis, "navigator", { value: {}, configurable: true });
}
globalThis.EventSource = class {
  static CLOSED = 2;
  constructor() { this.readyState = 0; }
  addEventListener() {}
  close() { this.readyState = 2; }
};
globalThis.indexedDB = {
  open() {
    const req = {};
    return req;
  },
};

const safeMod = await import("../arete/web/ui-safe.js");
const opsMod = await import("../arete/web/ui-operations.js");
const routerMod = await import("../arete/web/ui-router.js");
const fuzzyMod = await import("../arete/web/ui-fuzzy.js");
const diffMod = await import("../arete/web/ui-diff.js");
const canvasMod = await import("../arete/web/ui-canvas.js");
const nodesMod = await import("../arete/web/ui-canvas-nodes.js");
const wiresMod = await import("../arete/web/ui-canvas-wires.js");
const chartsMod = await import("../arete/web/ui-charts.js");
const ticksMod = await import("../arete/web/ui-ticks.js");
const eventsMod = await import("../arete/web/ui-events.js");
const snapMod = await import("../arete/web/ui-snapshot.js");
const listMod = await import("../arete/web/ui-list.js");
const consoleMod = await import("../arete/web/ui-console.js");
const asksMod = await import("../arete/web/ui-asks.js");
const writeMod = await import("../arete/web/ui-write.js");
const frameMod = await import("../arete/web/ui-settings-frame.js");
const tablesMod = await import("../arete/web/ui-settings-tables.js");
const rulesMod = await import("../arete/web/ui-settings-rules.js");
const credsMod = await import("../arete/web/ui-settings-credentials.js");
const adwsMod = await import("../arete/web/ui-adws.js");
const adwsPanelMod = await import("../arete/web/ui-adws-panel.js");
const adwsPickersMod = await import("../arete/web/ui-adws-pickers.js");
const canvasEditMod = await import("../arete/web/ui-canvas-edit.js");
const triageMod = await import("../arete/web/ui-triage.js");
const triageKindsMod = await import("../arete/web/ui-triage-kinds.js");
const inboxMod = await import("../arete/web/ui-inbox.js");
const settingsMod = await import("../arete/web/ui-settings.js");
const workMod = await import("../arete/web/ui-work.js");
const outboxDetailMod = await import("../arete/web/ui-outbox-detail.js");
const runMod = await import("../arete/web/ui-run.js");
const waterfallMod = await import("../arete/web/ui-run-waterfall.js");
const sandboxMod = await import("../arete/web/ui-run-sandbox.js");
const sessionsMod = await import("../arete/web/ui-sessions.js");
const topbarMod = await import("../arete/web/ui-topbar.js");
const floorMod = await import("../arete/web/ui-floor.js");
const floorChartMod = await import("../arete/web/ui-floor-chart.js");
const floorTimelineMod = await import("../arete/web/ui-floor-timeline.js");
const boardProjectsMod = await import("../arete/web/ui-board-projects.js");
const promptEditorMod = await import("../arete/web/ui-prompt-editor.js");

function assertNotPolluted(context) {
  assert.equal(({}).polluted, undefined, `Object.prototype polluted during ${context}`);
  assert.equal(Object.prototype.polluted, undefined, `Object.prototype.polluted set during ${context}`);
  assert.equal(([]).polluted, undefined, `Array.prototype polluted during ${context}`);
}

function collectVNodes(node, pred, out = [], depth = 0) {
  if (depth > 20 || !node || typeof node !== "object") return out;
  if (Array.isArray(node)) {
    for (const child of node) collectVNodes(child, pred, out, depth + 1);
    return out;
  }
  if (pred(node)) out.push(node);
  if (typeof node.type === "function" && !node.type.prototype?.render) {
    try {
      collectVNodes(node.type(node.props), pred, out, depth + 1);
    } catch {
      // ignore components requiring DOM hooks
    }
  }
  if (node.props?.children) collectVNodes(node.props.children, pred, out, depth + 1);
  return out;
}

function assertSafeAnchors(tree, label) {
  const anchors = collectVNodes(tree, (n) => n.type === "a");
  for (const a of anchors) {
    const href = a.props?.href;
    if (href != null) {
      assert.equal(typeof href, "string", `${label}: anchor href must be string`);
      const lower = href.trim().toLowerCase();
      assert.ok(
        lower.startsWith("#") || lower.startsWith("https://") || lower.startsWith("http://") || (lower.startsWith("/") && !lower.startsWith("//")),
        `${label}: unsafe anchor href ${href}`,
      );
      assert.ok(!/^(?:javascript|data|vbscript|file|blob):/i.test(lower), `${label}: dangerous scheme in ${href}`);
    }
    if (a.props?.target === "_blank") {
      const rel = String(a.props?.rel || "").split(/\s+/);
      assert.ok(rel.includes("noopener") && rel.includes("noreferrer"), `${label}: missing noopener noreferrer on _blank`);
    }
  }
}

// 1. URL / XSS / Open Redirect / Tabnabbing Fuzzing
const BAD_URLS = [
  "javascript:alert(1)",
  "JaVaScRiPt:alert(1)",
  " \t\njavascript:alert(1)",
  "\u0001javascript:alert(1)",
  "\u00a0javascript:alert(1)",
  "\u2028javascript:alert(1)",
  "java\u0000script:alert(1)",
  "&#106;avascript:alert(1)",
  "data:text/html,<script>alert(1)</script>",
  "DATA:text/plain;base64,SGk=",
  "vbscript:msgbox(1)",
  "file:///etc/passwd",
  "blob:https://evil.test/123",
  "about:blank",
  "//evil.com",
  "//evil.com/path",
  "\\\\evil.com\\share",
  "/\\evil.com",
  "https://user:pass@evil.com/x",
  "http://tok@evil.com/",
  "https://evil.test/\nfoo",
  "https://evil.test/\r\nbar",
  "https://evil.test/ a",
  "https://",
  "http://",
  "",
  null,
  undefined,
  42,
  {},
];

for (const bad of BAD_URLS) {
  assert.equal(safeMod.safeExternalUrl(bad), undefined, `safeExternalUrl must reject ${String(bad)}`);
  assert.equal(opsMod.safeLink(bad), undefined, `safeLink must reject ${String(bad)}`);
  assert.equal(safeMod.safeHttpsUrl(bad), null, `safeHttpsUrl must reject ${String(bad)}`);
  assert.equal(safeMod.safeHashPath(bad), undefined, `safeHashPath must reject ${String(bad)}`);
}

assert.equal(safeMod.safeHttpsUrl("http://example.test/a"), null);
assert.equal(safeMod.safeHttpsUrl("https://example.test/a"), "https://example.test/a");
assert.equal(safeMod.safeExternalUrl("https://github.com/org/repo/pull/1"), "https://github.com/org/repo/pull/1");
assert.equal(safeMod.safeExternalUrl("http://127.0.0.1:8080/ok"), "http://127.0.0.1:8080/ok");
assert.equal(safeMod.safeHashPath("#triage/TR-1"), "#triage/TR-1");
assert.equal(safeMod.safeHashPath("/#settings/health"), "#settings/health");
assert.equal(safeMod.safeHashPath("#//evil.com"), undefined);
assert.equal(safeMod.safeHashPath("#foo\nbar"), undefined);
assert.equal(safeMod.safeHref("/pair", { allowSameOriginPath: true }), "/pair");
assert.equal(safeMod.safeHref("//evil.com", { allowSameOriginPath: true }), undefined);
assert.equal(safeMod.safeHref("/\\evil.com", { allowSameOriginPath: true }), undefined);

for (const bad of BAD_URLS) {
  assertSafeAnchors(opsMod.DetailLink({ href: bad, children: "link" }), `DetailLink(${String(bad)})`);
  assertSafeAnchors(opsMod.Rows({ id: "t", rows: [{ id: "1", href: bad, title: "x", context: "", state: "" }], open: "", empty: "" }), "Rows");
  assertSafeAnchors(outboxDetailMod.OutboxDestinationBlock({ item: { id: "OB-1", target: "github", sent_at: "2026-11-28T00:00:00Z", sent_url: bad } }), "OutboxDestinationBlock");
  assertSafeAnchors(workMod.TaskFocus({ route: { screen: "task", path: ["T-1"] }, resource: { data: { id: "T-1", url: bad, runs: [] } }, retry: () => {} }), "TaskFocus");
  const ContinueCls = triageMod.rendererFor({ kind: "continue", subject: "secret:global/API_KEY" });
  if (ContinueCls) {
    let openedHash = null;
    const item = {
      id: "TR-1",
      kind: "continue",
      subject: "secret:global/API_KEY",
      title: "Need key",
      verbs: ["continue"],
      detail: {
        name: "API_KEY",
        scope: "global",
        fix: { route: bad, label: "Fix" },
        waiting: [{ kind: "run", id: "r-1" }],
      },
    };
    const inst = new ContinueCls({
      item,
      busy: false,
      helpers: { openHash: (h) => { openedHash = h; }, formatStamp: () => "" },
      registerItemKeys: () => {},
    });
    const tree = inst.render({
      item,
      busy: false,
      helpers: { openHash: (h) => { openedHash = h; }, formatStamp: () => "" },
      registerItemKeys: () => {},
    });
    assertSafeAnchors(tree, `ContinueRenderer(${String(bad)})`);
    void openedHash;
  }
}

// Check InboxQueue has no classic links
assertSafeAnchors(inboxMod.InboxQueue({ snapshot: { asks: {}, questions: {}, errors: {} }, route: { screen: "triage", path: [] }, retry: () => {} }), "InboxQueue");

// Check ConsoleDock, RunFocus, TicketProgress reject unsafe links
consoleMod.consoleOpen.value = true;
consoleMod.consoleState.value = {
  ...consoleMod.consoleState.peek(),
  openChat: 1,
  chats: [{ id: 1, title: "t", created: "2026-11-28T00:00:00Z" }],
  chat: {
    id: 1,
    messages: [
      { id: 1, sender: "arete", text: "Visit https://github.com/a/b and javascript:alert(1)" },
      { id: 2, sender: "session", text: JSON.stringify({ id: "s1", status: "done", pr_url: "javascript:alert(1)" }) },
      { id: 3, sender: "session", text: JSON.stringify({ id: "s2", status: "done", pr_url: "https://github.com/a/b/pull/2" }) },
    ],
    sessions: { sessions: [{ id: "s1", status: "done" }] },
  },
};
assertSafeAnchors(new consoleMod.ConsoleDock().render(), "ConsoleDock");
consoleMod.consoleOpen.value = false;

assertSafeAnchors(workMod.TicketProgress({
  progress: {
    activity: "running",
    prerequisites: [{ key: "PR-1", state: "open", url: "javascript:alert(1)" }, { key: "PR-2", state: "open", url: "https://github.com/a/b/pull/2" }],
    follow_up: { prs: ["javascript:alert(1)", "//evil.com", "https://github.com/a/b/pull/3"] },
  },
}), "TicketProgress");

assertSafeAnchors(new runMod.RunFocus({
  view: {
    id: "r1",
    detail: { run: { id: "r1", status: "done", pr_url: "javascript:alert(1) //evil.com https://github.com/a/b/pull/4", models: [] }, models: [] },
    events: [],
    turns: [],
  },
  now: Date.now(),
  retry: () => {},
}).render({
  view: {
    id: "r1",
    detail: { run: { id: "r1", status: "done", pr_url: "javascript:alert(1) //evil.com https://github.com/a/b/pull/4", models: [] }, models: [] },
    events: [],
    turns: [],
  },
  now: Date.now(),
  retry: () => {},
}, { tab: "steps", open: new Set(), summary: null, sandbox: {} }), "RunFocus");

assertSafeAnchors(new settingsMod.SettingsFocus({ route: { screen: "settings", path: ["unknown-section"] }, now: Date.now(), retry: () => {} })
  .render({ route: { screen: "settings", path: ["unknown-section"] }, now: Date.now(), retry: () => {} }), "SettingsFocus(stub)");
assertSafeAnchors(workMod.HealthFocus({
  resource: {
    data: {
      state: "ok",
      serve: { alive: true },
      checks: { rows: {}, checks: [] },
      alerts: { alerts: [] },
      incidents: { rows: [{ id: 9, waiting: "a", signature: "javascript:alert(1)" }] },
      devices: [],
      workspaces: { rows: [{ name: "w1", why: "held", run: "r-1" }] },
    },
  },
  retry: () => {},
}), "HealthFocus");

// Check Service Worker notification target fuzzing
{
  const listeners = {};
  const opened = [];
  const posted = [];
  let openWindows = [];
  const swSelf = {
    addEventListener(type, fn) { listeners[type] = fn; },
    skipWaiting() {},
    clients: {
      claim() {},
      async matchAll() { return openWindows; },
      async openWindow(url) { opened.push(url); },
    },
  };
  runInNewContext(readFileSync("./arete/web/sw.js", "utf8"), {
    self: swSelf,
    encodeURIComponent,
    String,
    Array,
    Set,
    Map,
    Promise,
    Error,
  });
  for (const evil of ["tr-../../evil", "tr-//evil.com", "tr-javascript:alert(1)", "javascript:alert(1)", "//evil.com", ""]) {
    let pending;
    listeners.notificationclick({
      notification: { tag: evil, data: { item: evil }, close() {} },
      waitUntil(p) { pending = p; },
    });
    await pending;
    const out = opened.at(-1);
    assert.ok(out === "/" || out.startsWith("/#triage/TR-"), `sw.js openWindow must stay local, got ${out}`);
    assert.ok(!out.includes("//evil") && !out.toLowerCase().includes("javascript:"), `sw.js leaked unsafe target ${out}`);
  }
  openWindows = [{ postMessage(msg) { posted.push({ ...msg }); }, focus() {} }];
  let pending;
  listeners.notificationclick({
    notification: { tag: "tr-99", data: {}, close() {} },
    waitUntil(p) { pending = p; },
  });
  await pending;
  assert.deepEqual(posted, [{ triage: "#triage/TR-99" }]);
}

// 2. Prototype Pollution Fuzzing
const PROTO_PAYLOADS_TOML = [
  "[__proto__]\npolluted = \"yes\"\n",
  "[constructor.prototype]\npolluted = \"yes\"\n",
  "[prototype]\npolluted = \"yes\"\n",
  "[[__proto__.items]]\npolluted = true\n",
  "[[constructor.prototype.items]]\npolluted = true\n",
  "inline = { __proto__ = { polluted = true }, constructor = { prototype = { polluted = true } } }\n",
  '{"__proto__":{"polluted":true},"constructor":{"prototype":{"polluted":true}}}',
  "__proto__ = \"bad\"\nconstructor = \"bad\"\nprototype = \"bad\"\n",
];

for (const payload of PROTO_PAYLOADS_TOML) {
  const parsedCfg = tablesMod.parseToml(payload);
  assertNotPolluted(`parseToml(${payload.slice(0, 24)})`);
  assert.equal(Object.hasOwn(parsedCfg, "__proto__"), false);
  const parsedAdw = adwsMod.parseAdwToml(payload);
  assertNotPolluted(`parseAdwToml(${payload.slice(0, 24)})`);
  assert.equal(Object.hasOwn(parsedAdw, "__proto__"), false);
}

const protoJson = JSON.parse('{"__proto__":{"polluted":true},"constructor":{"prototype":{"polluted":true}},"toString":"x"}');
tablesMod.cloneRoleOverrides({ models: protoJson, steps: { __proto__: { runner: "bad" }, toString: { runner: "bad" }, ok: { runner: "claude" } } });
assertNotPolluted("cloneRoleOverrides");

adwsPanelMod.applyFieldEditToGraph({ nodes: [{ id: "n1", kind: "step", inputs: {}, params: {} }], edges: [] }, {
  kind: "fixed", targetId: "n1", field: "__proto__", rawValue: "bad",
});
adwsPanelMod.applyFieldEditToGraph({ nodes: [{ id: "n1", kind: "trigger", inputs: {}, params: {} }], edges: [] }, {
  kind: "param", targetId: "n1", field: "constructor", rawValue: "bad",
});
assertNotPolluted("applyFieldEditToGraph");

{
  const list = listMod.createList({ rows: [{ id: "1", title: "a", priority: "toString" }], group: "priority", selected: protoJson });
  list.pick("__proto__", "x");
  list.pick("constructor", "y");
  list.stale("__proto__", { polluted: true });
  list.setQuery(null);
  list.groups();
  list.rows();
  assertNotPolluted("createList");
}

{
  const tbl = frameMod.createSettingsTable({ rows: [{ id: "1", name: "x" }], selected: protoJson });
  tbl.pick("__proto__", "x");
  tbl.markStale("__proto__", { message: "bad" });
  tbl.clearStale("__proto__");
  assertNotPolluted("createSettingsTable");
}

{
  let state = { andon: { count: 0, high: 0, med: 0, low: 0, standing: 0, limit: 10, aim: 5, zone: "ROBUST", why: "" }, lines: [{ id: "l1", name: "l1" }], inbox: {}, liveRuns: {} };
  let fstate = { lines: [{ id: "l1", name: "l1" }], runs: [], live: [], sources: [], devices: [], inbox: {}, stepsByRun: {}, andon: { count: 0, high: 0, med: 0, low: 0, standing: 0, limit: 10, aim: 5, zone: "ROBUST", why: "" } };
  for (const badId of ["__proto__", "constructor", "prototype", "toString", "valueOf"]) {
    state = topbarMod.applyTopbarEvent(state, { kind: "inbox.raised", data: { id: badId, priority: 1, state: "open" } });
    state = topbarMod.applyTopbarEvent(state, { kind: "line.changed", data: { id: "l1", fields: protoJson } });
    state = topbarMod.applyTopbarEvent(state, { kind: "run.started", data: { id: badId, status: "running" } });
    assertNotPolluted(`applyTopbarEvent(${badId})`);
    fstate = floorMod.applyFloorEvent(fstate, { kind: "inbox.raised", data: { id: badId, priority: 1, state: "open" } });
    fstate = floorMod.applyFloorEvent(fstate, { kind: "line.changed", data: { id: "l1", fields: protoJson } });
    assertNotPolluted(`applyFloorEvent(${badId})`);
  }
}

{
  let wf = { apiSteps: [], liveTurns: {}, eta: null, etaPartial: false };
  for (const badKey of ["__proto__", "constructor", "toString", "valueOf"]) {
    wf = waterfallMod.applyWaterfallEvent(wf, { kind: "turn.appended", data: { run: "r1", step: badKey } }, "r1");
    assertNotPolluted(`applyWaterfallEvent(${badKey})`);
  }
}

{
  memLocal.setItem("arete.console.unsent", '{"__proto__":{"polluted":true},"1":"hello"}');
  consoleMod.startConsole();
  assertNotPolluted("consoleMod.startConsole");
  memLocal.clear();
}

// 3. Deterministic Fuzzing of Parsers, Diffs, Charts, Canvas, Router, Validators
const rng = makeRng(20261128);
const ADVERSARIAL = [
  null,
  undefined,
  NaN,
  Infinity,
  -Infinity,
  0,
  -0,
  1e12,
  -1e12,
  "",
  "__proto__",
  "constructor",
  "toString",
  "%E0%A4%A",
  "javascript:alert(1)",
  "//evil.com",
  "{\n[bad",
  "[[__proto__]]",
];

function pick(arr) {
  return arr[Math.floor(rng() * arr.length)];
}

for (let i = 0; i < 200; i += 1) {
  const s1 = pick(ADVERSARIAL);
  const s2 = pick(ADVERSARIAL);
  const num = pick([NaN, Infinity, -Infinity, -100, 0, 1, 42, 1e9, null, undefined, "abc"]);

  // Fuzzy
  fuzzyMod.fuzzy(i % 3 === 0 ? null : [{ title: s1, group: s2 }, null, { title: 123 }], s2);

  // Router
  const parsedRoute = routerMod.parse(s1);
  assert.ok(parsedRoute.hash.startsWith("#"), `router.parse must always produce # hash, got ${parsedRoute.hash}`);

  // Snapshot cursor
  assert.equal(snapMod.cursor(1.2), null);
  snapMod.cursor(s1);
  snapMod.newer(s1, s2);
  snapMod.sequences(i % 2 === 0 ? { a: [1, s1], seq: "1.2" } : s1);

  // Ticks
  ticksMod.WipTicks({ running: num, waiting: num, limit: num });
  ticksMod.BudgetTicks({ spent: num, budget: num, cells: num });
  ticksMod.normalizeBand([num, num]);
  ticksMod.normalizeSparkSeries([num, num], [s1, s2], num);
  ticksMod.Spark14d({ counts: [num, 1, 2], dates: [s1, "2026-11-28"], band: [num, num], width: num, height: num });

  // Timeline
  const lh = floorTimelineMod.laneHeight(num);
  assert.ok(Number.isFinite(lh) && lh >= 30, `laneHeight must stay finite >= 30, got ${lh}`);
  floorTimelineMod.TimelineAxis({ now: num, width: num, height: num });
  floorTimelineMod.TimelineLaneSvg({
    line: { id: String(s1 ?? "l1"), name: s1 },
    timeline: { items: [{ id: "r1", shortId: "r1", startMs: num, endMs: num, state: "running", lane: 0 }], lanes: num },
    now: num,
    width: num,
  });

  // Charts
  chartsMod.niceMax(num);
  chartsMod.dayLabel(s1);
  chartsMod.formatDollars(num);
  chartsMod.formatTokens(num);
  chartsMod.drawThroughput({ dates: ["2026-11-28"], lines: { a: { counts: [num], band: { p10: num, p90: num } } } }, num, num);
  chartsMod.drawShipped({ by_day: [null, { day: "2026-11-28", shipped: num, failed: num }] }, num, num);
  chartsMod.drawCycle({ dates: ["2026-11-28"], median: [num], p90: [num], band: { p10: num, p90: num } }, num, num);
  chartsMod.drawFlow({ statuses: [null, { status: "done", runs: num }] }, num, num);
  chartsMod.drawFaults({ dates: ["2026-11-28"], counts: [num] }, num, num);
  chartsMod.drawStepGrid({ adw: s1, steps: ["toString", "plan"], runs: [{ run: "r1", cells: { plan: "ok" } }] }, num, num);
  chartsMod.drawModelMix({ dates: ["2026-11-28"], models: [null, { model: s1, tokens_in: num, tokens_out: num, days: [{ tokens_in: num, tokens_out: num }] }] }, num, num);
  chartsMod.drawCost({ dates: ["2026-11-28"], values: [num], budgetPerDay: num }, num, num);
  chartsMod.drawNeedsYou({ dates: ["2026-11-28"], raisedPerDay: [num], standingEndOfDay: [num], budgetPerDay: num, standingLimit: num, standingAim: num }, num, num);

  // Canvas view & layout
  const cv = canvasMod.createCanvasView();
  cv.centerOn(num, num, num, num);
  cv.zoomAt(num, num, num);
  assert.ok(Number.isFinite(cv.state.k) && Number.isFinite(cv.state.x) && Number.isFinite(cv.state.y), "canvas state must stay finite");

  const graph = {
    nodes: [
      null,
      { id: "__proto__", kind: "step", step: "plan", label: s1, x: num, y: num },
      { id: "n2", kind: "trigger", label: s2, x: num, y: num },
    ],
    edges: [{ id: "__proto__", from: "__proto__", fromPort: "pass", to: "n2", toPort: "in", kind: "pass" }],
  };
  const layout = nodesMod.computeGraphLayout(graph, null, { __proto__: { fault: "x" } }, num);
  nodesMod.renderNodesLayer(graph, layout, null, { marks: {} });
  wiresMod.renderWiresLayer(graph, layout, null);
  assertNotPolluted(`canvas-fuzz-${i}`);

  // Board filter, sandbox diff, prompt diff, TOML parsers
  boardProjectsMod.evaluateViewFilter(s1, { id: "T-1", state: s2 });
  sandboxMod.parseUnifiedDiff(s1);
  promptEditorMod.computeLineDiff(s1, s2);
  const gParsed = adwsMod.parseAdwGraph(typeof s1 === "string" ? s1 : "", "fuzz");
  adwsMod.serializeAdwGraph(gParsed);
  adwsPickersMod.stepPickerRows({ steps: [{ id: s1, kind: "agent" }] });
  adwsPickersMod.triggerPickerRows({ triggers: [{ id: s1, kind: "manual" }] });
  credsMod.validateCredentialInput(s1, s2, s1);
  rulesMod.validateOutboxRuleInput({ name: s1, target: s2, kinds: s1 });
  sessionsMod.validateSessionDraft({ prompt: s1, budget: num });
}

// 4. Bounded Diff Performance (ReDoS / OOM Regression Guard)
{
  const bigA = Array.from({ length: 2500 }, (_, i) => `word${i}`).join(" ");
  const bigB = Array.from({ length: 2500 }, (_, i) => `alt${i}`).join(" ");
  const t0 = performance.now();
  const d1 = diffMod.computeWordDiff(bigA, bigB);
  const d2 = triageKindsMod.computeWordDiff(bigA, bigB);
  const elapsed = performance.now() - t0;
  assert.ok(d1.beforeRuns.length > 0 && d2.removed.length > 0);
  assert.ok(elapsed < 500, `bounded word diff took ${elapsed.toFixed(1)}ms`);
}

// 5. Mutating Fetch Header (X-Arete: 1) & Secret Clearing Checks
{
  const seenFetches = [];
  globalThis.fetch = async (url, options) => {
    seenFetches.push({ url, method: options?.method, headers: new Headers(options?.headers) });
    return Response.json({ ok: true });
  };
  await writeMod.sendWrite(writeMod.prepareWrite("/api/v1/test", { a: 1 }));
  await writeMod.postBody("/api/v1/test", "{}", "application/json");
  assert.equal(seenFetches.length, 2);
  for (const f of seenFetches) {
    assert.equal(f.headers.get("X-Arete"), "1", `missing X-Arete header on ${f.method} ${f.url}`);
    assert.equal(f.headers.get("X-Arete-Client"), "web/1.1");
  }

  // AskForm renders password inputs with autocomplete="off" and clears them on submit
  const askTree = new asksMod.AskForm({
    ask: { id: "a-1", repo: "r", run: "run-1", questions: [{ kind: "secret", name: "API_KEY", header: "Secret" }] },
    disabled: false,
    retry: async () => {},
  }).render({
    ask: { id: "a-1", repo: "r", run: "run-1", questions: [{ kind: "secret", name: "API_KEY", header: "Secret" }] },
    disabled: false,
  }, { busy: false, error: "", stopping: false });
  const pwInputs = collectVNodes(askTree, (n) => n.type === "input" && n.props?.type === "password");
  assert.equal(pwInputs.length, 1);
  assert.equal(pwInputs[0].props.autocomplete, "off");

  // Credentials form spec clears values.value before submitting
  let savedSecretSeen = "";
  const spec = credsMod.createCredentialFormSpec(async () => {});
  const vals = { scope: "global", name: "FUZZ_SECRET", value: "top-secret-123" };
  await spec.submit(vals);
  savedSecretSeen = vals.value;
  assert.equal(savedSecretSeen, "", "credential form submit must clear values.value immediately");
  assert.equal(memLocal._raw.size, 0, "secrets must not be written to localStorage");
  assert.equal(memSession._raw.size, 0, "secrets must not be written to sessionStorage");
}

// 6. EventSource / BroadcastChannel Malformed Input Fuzzing
{
  const ev = eventsMod.openEvents(() => {});
  ev.select(null);
  ev.select(123);
  ev.select("__proto__");
  ev.baseline(null);
  ev.baseline(1.2);
  ev.close();
}

console.log("fuzz_web_ui: all checks passed");
