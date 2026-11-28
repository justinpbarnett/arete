import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import * as data from "./ui-data.js";
import { screenKeys, activatePane } from "./ui-keys.js";
import { KeyBar, KeySheet } from "./ui-keybar.js";
import { List } from "./ui-list.js";
import { Fault, Gate } from "./ui-states.js";
import { RunQuestions } from "./ui-inbox.js";
import { OutboxFocus, OutboxQueue, OutboxSubtitle, outboxCount } from "./ui-outbox.js";
import { TriageAndon, TriageFocus, TriageQueue, TriageSubtitle, triageAndonCount } from "./ui-triage.js";
import { FloorFocus, FloorQueue, floorSubtitle } from "./ui-floor.js";
import { TaskFocus as TaskScreenFocus, TaskQueue as TaskScreenQueue } from "./ui-task.js";
import { IntakeFocus, IntakeQueue, IntakeSubtitle, intakeNewCount } from "./ui-intake.js";
import { BoardFocus, BoardHead, BoardQueue } from "./ui-board.js";
import { SidebarGroups, activateMyWork, allBoardState, isHumanOwner, isMyWorkSelected, isOpenTask } from "./ui-board-projects.js";
import { SettingsFocus, SettingsQueue } from "./ui-settings.js";
import { InsightsFocus, InsightsQueue, InsightsRangeControl, insightsSubtitle } from "./ui-insights.js";
import { Palette, openPalette } from "./ui-palette.js";
import { ReasonBox, fixture, fixtureRevision, replayLast } from "./ui-actions.js";
import { SessionBox } from "./ui-sessions.js";
import { RunFocus, RunQueue, RunSubtitle } from "./ui-run.js";
import { TopBar } from "./ui-topbar.js";
import { PromptAuxiliary, PromptCrumbs, PromptFocus, PromptQueue, PromptSubtitle } from "./ui-prompts.js";
import { AdwAuxiliary, AdwFocus, AdwQueue, AdwSubtitle } from "./ui-adws.js";
import { browserPaired, clientNotice, staleWrite } from "./ui-notice.js";
import { ConsoleDock, consoleOpen } from "./ui-console.js";

const html = htm.bind(h);
const glyphs = { floor: "▦", triage: "!", "my-work": "○", board: "▤", runs: "▷", intake: "↓", outbox: "↑", prompts: "≡", adws: "◇", insights: "▥", settings: "⚙" };
const navigation = screenKeys.map(([key, id, label, href]) => [id, label, key, glyphs[id], href]);

function duration(seconds) {
  if (!Number.isFinite(seconds)) return "";
  const value = Math.max(0, Math.floor(seconds));
  return value >= 3600 ? `${Math.floor(value / 3600)}h ${Math.floor(value % 3600 / 60)}m`
    : value >= 60 ? `${Math.floor(value / 60)}m ${value % 60}s` : `${value}s`;
}

const classic = {};

function NotPorted({ screen }) {
  const link = classic[screen];
  return html`<div class="ops-detail"><h3>Not yet in the new dashboard</h3>
    ${link ? html`<a href=${link[0]}>${link[1]}</a>` : html`<p>Edit ADWs in your checkout. Loop operations are available in classic.</p>`}
    ${screen === "adws" ? html`<a href="/#loops">Open loops in classic</a>` : null}</div>`;
}

export function Sidebar({ route, snapshot, now }) {
  const serve = snapshot.serve;
  const started = serve?.started ? Date.parse(serve.started) : NaN;
  const uptime = Number.isFinite(started) ? duration((now - started) / 1000) : "";
  const age = Number.isFinite(serve?.age_seconds)
    ? duration(serve.age_seconds + Math.max(0, now - snapshot.received) / 1000) : "";
  const questions = snapshot.questions;
  const fallbackNeeds = snapshot.needsYou != null && questions?.data && !questions.error ? snapshot.needsYou + questions.data.asks.length : null;
  const needs = triageAndonCount.value ?? fallbackNeeds;
  const boardTasks = allBoardState.value.tasks;
  const openTotal = boardTasks.filter(isOpenTask).length;
  const myWorkCount = boardTasks.filter((t) => isOpenTask(t) && isHumanOwner(t.owner)).length;
  const myWorkOn = isMyWorkSelected(route);
  const boardRootSelected = route.screen === "board" && !route.path?.[0] && !myWorkOn;
  return html`<aside class="sidebar frame" data-pane="sidebar" aria-label="Sidebar">
    <div class="side-top"><span class="mark">A</span><span class="wordmark">arete</span><span class="version" aria-label="Server version"></span></div>
    <button type="button" class="search" data-act="palette" aria-label="Search (Cmd K)" title="Search (Cmd K)" onClick=${() => openPalette()}><kbd>:</kbd><span>Search</span><kbd>Cmd K</kbd></button>
    <nav class="side-nav" aria-label="Screens" data-list="screens">${navigation.map(([id, label, key, glyph, href]) => {
      const count = id === "triage" ? needs
        : id === "runs" ? snapshot.running
          : id === "board" ? (openTotal || null)
            : id === "my-work" ? (myWorkCount || null)
              : id === "intake" ? (intakeNewCount.value ? `${intakeNewCount.value} new` : null)
                : id === "outbox" ? (outboxCount.value || null)
                  : null;
      const selected = id === "my-work" ? myWorkOn
        : id === "board" ? (boardRootSelected || route.screen === "task")
          : route.active === id;
      return html`<a key=${id} data-row data-item=${id} data-act=${`go-${id}`} class=${`nav-row${selected ? " selected" : ""}`} href=${href}
        onClick=${id === "my-work" ? () => activateMyWork() : undefined}
        aria-label=${label} title=${`${label} (${key})`} aria-current=${selected ? "page" : undefined}>
        <kbd class="key-slot">${key}</kbd><span class="glyph" aria-hidden="true">${glyph}</span>
        <span class="nav-label">${label}</span><span class=${`count${id === "triage" && count > 0 ? " accent" : ""}`}>${count || null}</span>
      </a>`;
    })}<${SidebarGroups} route=${route} /></nav>
    <footer class="side-foot">
      <p><span class=${serve?.alive ? "serve-up" : "muted"}>serve ${!serve ? "unknown" : serve.alive ? "up" : "down"}</span> <span>${uptime}</span></p>
      ${serve?.alive && Object.keys(serve.failing || {}).length ? html`<p class="serve-fails">tick fails at ${Object.entries(serve.failing).map(([key, f]) => `${key}: ${f.error}`).join("; ")}</p>` : null}
      ${age ? html`<p>serve beat <span>${age}</span></p>` : null}
      <p class="host">${location.host}</p>
      <p class="health">${snapshot.health}</p>
    </footer>
  </aside>`;
}

function Pane({ name, label, children }) {
  return html`<section id=${`pane-${name}`} class=${`pane frame ${name}`} data-pane=${name} aria-label=${label} tabindex="-1">
    <h2 class="pane-label">${label}</h2>${children}
  </section>`;
}

function runQueueBody({ view, route, retry }) {
  const cached = view.queue != null;
  return html`${view.queueError && cached ? html`<${Fault} what="Runs" fault=${view.queueError} retry=${retry} />` : null}
    <${Gate} pending=${!view.settled} fault=${cached ? null : view.queueError} what="Runs" retry=${retry}>
    <${RunQueue} shown=${route.path[0]} more=${view.more} /><//>`;
}

const runPage = () => ({ title: "Runs", subtitle: html`<${RunSubtitle} />`, queue: "Runs", focus: "Run" });
const triagePage = () => ({ title: "Triage", subtitle: html`<${TriageSubtitle} />`, queue: "Queue", focus: "Focus" });
const intakePage = (now) => ({ title: "Intake", subtitle: html`<${IntakeSubtitle} now=${now} />`, queue: "Intake", focus: "Focus" });
const outboxPage = () => ({ ...data.outbox(), subtitle: html`<${OutboxSubtitle} />` });
const promptsPage = (view) => ({ ...data.prompts(), subtitle: html`<${PromptSubtitle} view=${view} />` });
const adwsPage = () => ({ ...data.adws(), subtitle: html`<${AdwSubtitle} />` });

function panels({ route, snapshot, resources, now, retry, runs, prompts }) {
  switch (route.screen) {
    case "floor": return [html`<${FloorQueue} snapshot=${snapshot} now=${now} retry=${retry} />`,
      html`<${FloorFocus} snapshot=${snapshot} now=${now} retry=${retry} />`];
    case "triage": return [html`<${TriageQueue} route=${route} now=${now} retry=${retry} />`,
      html`<${TriageFocus} route=${route} now=${now} retry=${retry} />`];
    case "outbox": return [html`<${OutboxQueue} route=${route} now=${now} retry=${retry} />`,
      html`<${OutboxFocus} route=${route} now=${now} retry=${retry} />`];
    case "board": return [html`<${BoardQueue} route=${route} now=${now} retry=${retry} />`,
      html`<${BoardFocus} route=${route} now=${now} />`];
    case "task": return [html`<${TaskScreenQueue} route=${route} now=${now} retry=${retry} />`,
      html`<${TaskScreenFocus} route=${route} now=${now} retry=${retry} />`];
    case "intake": return [html`<${IntakeQueue} route=${route} now=${now} retry=${retry} />`,
      html`<${IntakeFocus} route=${route} now=${now} retry=${retry} />`];
    case "run": return [runQueueBody({ view: runs, route, retry }), html`
      ${runs.detail?.run?.status === "needs-info" ? html`<${RunQuestions} resource=${snapshot.questions} run=${runs.id} retry=${retry} />` : null}
      <${RunFocus} key=${runs.id} view=${runs} now=${now} retry=${retry} />`];
    case "prompts": {
      const hasAux = Boolean(prompts?.detail && prompts.selectedKind === "prompt" && (!prompts.detail.kind || prompts.detail.kind === "prompt"));
      return [
        html`<${PromptQueue} route=${route} view=${prompts} retry=${retry} />`,
        html`<${PromptFocus} route=${route} view=${prompts} retry=${retry} />`,
        hasAux ? html`<${PromptAuxiliary} route=${route} view=${prompts} />` : null,
      ];
    }
    case "adws": return [
      html`<${AdwQueue} route=${route} retry=${retry} />`,
      html`<${AdwFocus} route=${route} snapshot=${snapshot} retry=${retry} />`,
      html`<${AdwAuxiliary} route=${route} snapshot=${snapshot} />`,
    ];
    case "insights": return [html`<${InsightsQueue} route=${route} />`, html`<${InsightsFocus} route=${route} />`];
    case "settings": return [html`<${SettingsQueue} route=${route} />`, html`<${SettingsFocus} route=${route} resources=${resources} now=${now} retry=${retry} />`];
    default: return [html`<${NotPorted} screen=${route.screen} />`, null];
  }
}

export function Shell({ route, snapshot, resources, now, retry, runs, prompts }) {
  fixtureRevision.value;
  const actionList = fixture.value;
  const counts = actionList?.counts();
  const page = route.screen === "run" ? runPage()
    : route.screen === "floor" ? { ...data.floor(route), subtitle: floorSubtitle(now) }
      : route.screen === "triage" ? triagePage()
        : route.screen === "intake" ? intakePage(now)
          : route.screen === "outbox" ? outboxPage()
            : route.screen === "prompts" ? promptsPage(prompts)
            : route.screen === "adws" ? adwsPage()
              : route.screen === "insights" ? { ...data.insights(route), subtitle: insightsSubtitle() }
                : data[route.screen](route);
  const [queue, focus, auxiliary] = panels({ route, snapshot, resources, now, retry, runs, prompts });
  const parent = route.screen === "triage" && route.path[0]
    ? ["#triage", "Back to triage"]
    : route.screen === "outbox" && route.path[0]
      ? ["#outbox", "Back to Outbox"]
      : route.screen === "task" && route.path[0] ? ["#board", "Back to Board"] : null;
  return html`<div class="ui-app" data-screen=${route.screen} data-detail=${parent ? "" : undefined} data-console=${consoleOpen.value ? "" : undefined}>
    <${Sidebar} route=${route} snapshot=${snapshot} now=${now} />
    <main class="main">
      <${TopBar} route=${route} snapshot=${snapshot} now=${now} runs=${runs} page=${page} />
      ${route.screen === "task" ? null : html`<header class="page-head">
        ${route.screen === "prompts" ? html`<${PromptCrumbs} route=${route} view=${prompts} />` : null}
        ${route.screen === "board"
          ? html`<div class="head-row"><${BoardHead} route=${route} /><div class="head-tools"><factory-switch></factory-switch>
              ${browserPaired.value ? html`<a class="ops-back" href="/pair">Pair</a>` : null}
            </div></div>`
          : html`<div class="head-row"><h1>${page.title}</h1><div class="head-tools">
              ${route.screen === "triage" ? html`<${TriageAndon} />` : null}
              ${route.screen === "insights" ? html`<${InsightsRangeControl} />` : null}
              <factory-switch></factory-switch>
              ${browserPaired.value ? html`<a class="ops-back" href="/pair">Pair</a>` : null}
              ${parent ? html`<a class="ops-back" href=${parent[0]}>← ${parent[1]}</a>` : null}
              ${route.screen === "run" ? html`<button type="button" class="run-back" aria-controls="pane-queue" onClick=${() => activatePane("queue")}>← Back to runs</button>` : null}
            </div></div>
            <p class="subtitle">${page.subtitle}</p>`}
        ${counts ? html`<p class="subtitle">${counts.total} open · ${counts.needsYou} need you · ${counts.high} high · ${counts.med} med</p>` : null}
      </header>`}
      ${clientNotice.value ? html`<p class="ui-state" role="status">${clientNotice.value}</p>` : null}
      ${staleWrite.value ? html`<p class="ui-state" data-state="stale" role="status">${staleWrite.value}</p>` : null}
      <div class=${`pane-grid${focus ? "" : " single"}`}>
        <${Pane} name="queue" label=${page.queue}>${actionList ? html`<${List} id="action-fixture" controller=${actionList} queue=${true} />` : queue}<//>
        ${focus ? html`<${Pane} name="focus" label=${page.focus}>${focus}<//>` : null}
        ${auxiliary ? html`<${Pane} name="auxiliary" label=${page.extra || "Details"}>${auxiliary}<//>` : null}
      </div>
      <${KeyBar} />
      ${actionList ? html`<button class="fixture-replay" type="button" onClick=${replayLast}>Replay last request</button>` : null}
      <${ReasonBox} />
      <${SessionBox} />
    </main>
    ${consoleOpen.value ? html`<${ConsoleDock} />` : null}
    <${KeySheet} />
    <${Palette} />
  </div>`;
}
