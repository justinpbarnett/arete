import { h, render } from "./vendor-preact.js";
import { signal, effect, batch } from "./vendor-signals.js";
import { safeHashPath } from "./ui-safe.js";
import { Shell } from "./ui-shell.js";
import { current, listen, resolveAskHash } from "./ui-router.js";
import { visit } from "./ui-data.js";
import { live, connectivity, onStreamEvent, readFault, runView, screenReads } from "./ui-live.js";
import { applyQueue } from "./ui-run.js";
import { observePromptSignals, retryPrompts, syncPrompts } from "./ui-prompts.js";
import { observeAdwSignals, retryAdws, syncAdws } from "./ui-adws.js";
import { startKeys, marks, screenKeys, pending, sheet, mode, connection, readRetry, activatePane } from "./ui-keys.js";
import { configurePalette, globalCommands } from "./ui-palette.js";
import { actions, dispatch } from "./ui-actions.js";
import { dismissMenu } from "./ui-menu.js";
import { startHooks } from "./ui-hooks.js";
import { feedbackCommand, startFeedback } from "./ui-feedback.js";
import { openSessionBox, sessionCommand } from "./ui-sessions.js";
import { consoleCommand, consoleOpen, openConsole, startConsole } from "./ui-console.js";
import { normalizePrimary } from "./ui-list.js";
import { pairedBrowser } from "./browser-auth.js";
import { browserPaired, checkServedCode, newCodeReady, setPageCode } from "./ui-notice.js";
import { initSettingsPrefs } from "./ui-settings.js";
import { triageAndonCount } from "./ui-triage.js";
import "./ui-triage-kinds.js";
import "./ui-incidents.js";
import { observeBoardSignals } from "./ui-board.js";
import { observeTaskSignals } from "./ui-task.js";
import { observeActivitySignals } from "./ui-task-activity.js";
import { observeTaskTabsSignals } from "./ui-task-tabs.js";
import { observeIntakeSignals } from "./ui-intake.js";
import { observeOutboxSignals, startOutboxSidebarSync } from "./ui-outbox.js";
import "./ui-settings-credentials.js";
import "./ui-settings-tables.js";
import "./ui-settings-rules.js";

setPageCode(document.querySelector('meta[name="arete-code"]')?.content || "");
onStreamEvent((event) => {
  if (event?.kind === "serve.beat" && event.code) checkServedCode(event.code);
});

initSettingsPrefs();
startOutboxSidebarSync();

const route = signal(current());
function applyLegacyAction(selected) {
  if (selected.legacyAction === "launch") openSessionBox();
  else if (selected.legacyAction === "chat") openConsole({ focus: true });
  else if (selected.legacyAction === "ask" && selected.askId) {
    resolveAskHash(selected.askId).then((target) => {
      if (target && location.hash !== target) location.hash = target;
    }).catch(() => {});
  }
}
const connect = ({ screen, path }) => live(screen, ...path.slice(0, 2));
let feed = connect(route.value);
const snapshot = feed.snapshot;
const now = signal(Date.now());
const tab = [...crypto.getRandomValues(new Uint8Array(8))].map((byte) => byte.toString(16).padStart(2, "0")).join("");
const phone = matchMedia("(pointer: coarse) and (max-width: 1040px)");
let stint = null;
let via = "hash";

function start(source) {
  if (!document.hidden && !stint) stint = { view: `ui-${route.value.screen}`, via: source, at: performance.now() };
}

function finish() {
  if (!stint) return;
  const outgoing = stint;
  stint = null;
  visit({ tab, device: phone.matches ? "phone" : "desktop", view: outgoing.view, via: outgoing.via,
    ms: Math.max(0, Math.min(86400000, Math.round(performance.now() - outgoing.at))) });
}

const retry = () => {
  feed.retry();
  if (route.value.screen === "prompts") retryPrompts();
  if (route.value.screen === "adws") retryAdws();
};

effect(() => applyQueue(runView.value));
effect(() => syncPrompts(route.value));
effect(() => syncAdws(route.value));

effect(() => {
  const selected = route.value;
  const latest = snapshot.value;
  const runs = runView.value;
  triageAndonCount.value;
  observeBoardSignals();
  observeTaskSignals();
  observeActivitySignals();
  observeTaskTabsSignals();
  observeIntakeSignals();
  observeOutboxSignals();
  const prompts = observePromptSignals();
  const adws = observeAdwSignals();
  consoleOpen.value;
  newCodeReady.value;
  const runFault = selected.screen === "run" && (runs.queueError || runs.detailError);
  const promptFault = selected.screen === "prompts" && Boolean(prompts.listError || prompts.detailError);
  const adwFault = selected.screen === "adws" && Boolean(adws.list.error || adws.detail.error);
  connection.value = connectivity(latest, now.value);
  readRetry.value = readFault(selected.screen, latest) || runFault || promptFault || adwFault ? retry : null;
  render(h(Shell, { route: selected, snapshot: latest, resources: screenReads.value, now: now.value, retry, runs, prompts }), document.getElementById("app"));
  marks();
  normalizePrimary();
  document.title = `arete · ${selected.screen === "board" && selected.active === "my-work" ? "My work" : selected.screen}`;
});

listen((selected) => {
  applyLegacyAction(selected);
  if (selected.hash === route.value.hash) return;
  finish();
  batch(() => {
    feed = connect(selected);
    route.value = selected;
  });
  const opensItem = ["task", "triage", "outbox"].includes(selected.screen) && selected.path[0];
  const grid = document.querySelector(".pane-grid");
  if (grid && selected.screen !== "run") grid.scrollTop = 0;
  if (opensItem) {
    const focus = document.getElementById("pane-focus");
    if (focus) { focus.scrollTop = 0; focus.focus({ preventScroll: true }); }
  } else if (selected.screen === "settings" && document.querySelector("#pane-focus [data-list]")) {
    activatePane("focus");
  } else if (selected.screen !== "run") activatePane("queue");
  start(via);
  via = "hash";
});

document.addEventListener("click", (event) => {
  const link = event.target.closest?.(".side-nav a");
  if (link && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey && event.button === 0
    && link.hash !== location.hash) via = "sidebar";
});
document.addEventListener("visibilitychange", () => document.hidden ? finish() : start("return"));
window.addEventListener("pagehide", finish);
window.addEventListener("pageshow", () => {
  start("return");
  if (location.protocol === "https:") pairedBrowser().then(paired => {
    browserPaired.value = paired;
  }).catch(() => {});
});

setInterval(() => { now.value = Date.now(); }, 1000);
start("open");
const destinations = [
  ["▦", "lines, timeline, health"], ["!", "needs you"], ["○", "open local tasks"], ["▤", "open work by state"],
  ["▷", "running work"], ["↓", "incoming items"], ["↑", "drafts and sends"], ["≡", "prompt files"],
  ["◇", "workflows"], ["▥", "charts"], ["⚙", "bridges, devices, rules"],
];
configurePalette(screenKeys.map(([key, id, title, href], index) => ({ key, id, title, href,
  glyph: destinations[index][0], description: destinations[index][1] })), () => {
  pending.value = "";
  sheet.value = false;
  dismissMenu();
}, () => { mode.value = "NORMAL"; }, [feedbackCommand, consoleCommand]);
startFeedback();
startConsole();
startKeys();
globalCommands([{ id: "run-checks", title: "Run checks now", run: () => dispatch(actions.checks) }, sessionCommand]);
startHooks();
applyLegacyAction(route.value);
if ("serviceWorker" in navigator && window.isSecureContext) {
  navigator.serviceWorker.register("/sw.js").catch(() => {});
}
navigator.serviceWorker?.addEventListener("message", (event) => {
  const triage = safeHashPath(event.data?.triage);
  if (triage && triage.startsWith("#triage")) location.hash = triage;
  else if (typeof event.data?.ask === "string" && event.data.ask) location.hash = `#ask/${encodeURIComponent(event.data.ask)}`;
});
