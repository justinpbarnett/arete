import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { webFetch } from "./ui-request.js";
import { runHash, taskHash } from "./ui-data.js";
import { bandWord } from "./ui-run-waterfall.js";

const html = htm.bind(h);

export const RUNS_API_PATH = "/api/v1/runs";
export const FLOOR_HOURS_MS = 24 * 3600 * 1000;
export const FUTURE_PAD_MS = 15 * 60 * 1000;

export function runStepsUrl(runId) {
  return `${RUNS_API_PATH}/${encodeURIComponent(runId)}/steps`;
}

export function shortRunId(id) {
  const text = String(id ?? "");
  if (!text) return "";
  const parts = text.split("-");
  const tail = parts.length > 2 ? parts.at(-1) : text;
  return tail.length > 6 ? tail.slice(-6) : tail;
}

export function pad2(n) {
  return String(Math.max(0, Math.floor(Number(n) || 0))).padStart(2, "0");
}

export function formatHM(value) {
  const ms = typeof value === "number" ? value : Date.parse(value);
  if (!Number.isFinite(ms)) return "";
  const d = new Date(ms);
  return `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
}

export function formatSpanMinutes(ms) {
  const mins = Math.max(1, Math.round(Math.max(0, Number(ms) || 0) / 60000));
  if (mins >= 60) return `${Math.floor(mins / 60)}h ${mins % 60}m`;
  return `${mins}m`;
}

export function timelineWindow(now = Date.now()) {
  const current = Number.isFinite(now) ? now : Date.now();
  const start = current - FLOOR_HOURS_MS;
  const end = current + FUTURE_PAD_MS;
  return { start, end, span: end - start, now: current };
}

export function timelineTicks(now = Date.now(), stepMin = 240) {
  const win = timelineWindow(now);
  const d = new Date(win.now);
  const nowMin = d.getHours() * 60 + d.getMinutes();
  const out = [];
  for (let m = (stepMin - (nowMin % stepMin)) % stepMin; m < 24 * 60; m += stepMin) {
    const clock = (nowMin + m) % 1440;
    out.push({
      t: win.start + m * 60000,
      lbl: `${pad2(Math.floor(clock / 60))}:${pad2(clock % 60)}`,
    });
  }
  return out;
}

export function runMatchesLine(run, line) {
  if (!run || !line) return false;
  const lineId = String(line.id ?? "");
  if (run.line) return String(run.line) === lineId;
  const repo = String(line.repo ?? "");
  return Boolean(repo && run.repo && String(run.repo) === repo);
}

export function runChartState(run, steps = [], inboxItems = []) {
  const status = String(run?.status ?? "").toLowerCase();
  const rid = String(run?.id ?? "");
  const hasOpenInbox = Array.isArray(inboxItems) && inboxItems.some((item) => {
    if (!item || item.state !== "open") return false;
    if (item.run_id && String(item.run_id) === rid) return true;
    const subj = String(item.subject ?? "");
    return subj === `run:${rid}` || subj.startsWith(`step:${rid}/`);
  });
  const stepList = Array.isArray(steps) ? steps : [];
  if (status === "failed" || status === "interrupted" || stepList.some((s) => s.status === "fault")) return "fault";
  if (hasOpenInbox || status === "waiting" || status === "needs-info"
      || stepList.some((s) => s.status === "waiting" || Number(s.needs_you) > 0)) return "waiting";
  if (status === "running" || status === "queued") return "running";
  return "done";
}

const STATE_GLYPH = { fault: "▲", waiting: "◆", running: "●", done: "✓" };
const STATE_WORD = { fault: "▲ fault", waiting: "◆ waited on you", running: "● running", done: "✓ done" };
const STATE_BAR_CLS = { fault: "mf", waiting: "mny", running: "m-run", done: "m2" };

export function buildLineTimeline(runs, line, stepsByRun = {}, inboxItems = [], now = Date.now()) {
  const win = timelineWindow(now);
  const matching = (Array.isArray(runs) ? runs : []).filter((run) => {
    if (!runMatchesLine(run, line)) return false;
    const s = Date.parse(run.started ?? "");
    if (!Number.isFinite(s)) return false;
    const e = run.finished ? Date.parse(run.finished) : win.now;
    const endMs = Number.isFinite(e) ? e : win.now;
    return endMs >= win.start && s <= win.now + 60000;
  });

  const items = matching.map((run) => {
    const rid = String(run.id ?? "");
    const steps = stepsByRun?.[rid] ?? [];
    const state = runChartState(run, steps, inboxItems);
    const rawStart = Date.parse(run.started ?? "");
    const startMs = Math.max(win.start, Number.isFinite(rawStart) ? rawStart : win.start);
    const finishedMs = run.finished ? Date.parse(run.finished) : NaN;
    const isActive = state === "running" || (state === "waiting" && !Number.isFinite(finishedMs));
    const endMs = isActive
      ? Math.max(startMs + 60000, win.now)
      : Math.max(startMs + 60000, Number.isFinite(finishedMs) ? finishedMs : win.now);
    const waitStep = steps.find((st) => st.status === "waiting" || st.waiting_since || Number(st.needs_you) > 0);
    const faultStep = steps.find((st) => st.status === "fault");
    const spanMs = waitStep?.waiting_since && Number.isFinite(Date.parse(waitStep.waiting_since))
      ? Math.max(60000, endMs - Date.parse(waitStep.waiting_since))
      : faultStep && Number(faultStep.seconds) > 0
        ? Math.max(60000, Number(faultStep.seconds) * 1000)
        : Math.max(60000, endMs - startMs);
    return {
      id: rid,
      shortId: shortRunId(rid),
      started: run.started ?? "",
      finished: run.finished ?? "",
      startMs,
      endMs,
      spanMs,
      state,
      isActive,
      lane: 0,
    };
  }).sort((a, b) => a.startMs - b.startMs || a.id.localeCompare(b.id));

  const laneEnds = [];
  for (const item of items) {
    let idx = laneEnds.findIndex((end) => end <= item.startMs);
    if (idx < 0) {
      idx = laneEnds.length;
      laneEnds.push(0);
    }
    laneEnds[idx] = item.endMs;
    item.lane = idx;
  }

  return { items, lanes: Math.max(1, laneEnds.length) };
}

export function buildLiveMachines(liveRuns, allRuns, line, stepsByRun = {}, inboxItems = [], now = Date.now()) {
  const activeMap = new Map();
  for (const run of Array.isArray(liveRuns) ? liveRuns : []) {
    if (run?.id && runMatchesLine(run, line)) activeMap.set(run.id, run);
  }
  for (const run of Array.isArray(allRuns) ? allRuns : []) {
    if (!run?.id || !runMatchesLine(run, line)) continue;
    if (["running", "waiting", "needs-info", "queued"].includes(String(run.status ?? ""))) {
      activeMap.set(run.id, { ...(activeMap.get(run.id) ?? {}), ...run });
    }
  }
  const stationNames = Array.isArray(line?.stations) ? line.stations.map((s) => s.name).filter(Boolean) : [];
  const list = [];
  for (const run of activeMap.values()) {
    const rid = String(run.id);
    const steps = Array.isArray(stepsByRun?.[rid]) ? stepsByRun[rid] : [];
    const state = runChartState(run, steps, inboxItems);
    const activeStep = [...steps].reverse().find((s) => ["running", "waiting", "fault"].includes(s.status))
      ?? steps.at(-1)
      ?? null;
    const nodeName = activeStep?.node || activeStep?.name || run.node || run.step || stationNames[0] || run.kind || "run";
    const totalSteps = Math.max(stationNames.length, steps.length, 1);
    const stationPos = stationNames.indexOf(nodeName);
    const stepIndex = stationPos >= 0 ? stationPos + 1 : Math.max(1, Math.min(totalSteps, steps.length || 1));
    const startedMs = Date.parse(run.started ?? "");
    const elapsedSec = Number.isFinite(startedMs) ? Math.max(0, (now - startedMs) / 1000) : 0;
    const stepQueuedMs = Date.parse(activeStep?.queued_at ?? activeStep?.ts ?? "");
    const stepSec = activeStep && Number(activeStep.seconds) > 0
      ? Number(activeStep.seconds)
      : Number.isFinite(stepQueuedMs)
        ? Math.max(0, (now - stepQueuedMs) / 1000)
        : elapsedSec;
    const stepBand = activeStep?.band ?? line?.band?.[nodeName] ?? null;
    const word = bandWord(stepSec, stepBand, activeStep?.status ?? state) || (stepBand ? "NORMAL" : "");
    const taskLabel = run.task || run.issue_key || (run.issue ? `${run.repo || ""}#${run.issue}` : "") || run.adw || run.kind || rid;
    list.push({
      id: rid,
      shortId: shortRunId(rid),
      state: state === "waiting" ? "waiting" : "running",
      task: String(taskLabel),
      step: String(nodeName),
      stepIndex,
      stepCount: totalSteps,
      elapsedMin: Math.max(0, Math.round(elapsedSec / 60)),
      stepMin: Math.max(0, Math.round(stepSec / 60)),
      bandWord: word,
      eta: run.eta ?? null,
    });
  }
  return list.sort((a, b) => (a.state === "waiting" ? 0 : 1) - (b.state === "waiting" ? 0 : 1) || a.id.localeCompare(b.id));
}

export async function fetchFloorRuns(signal) {
  try {
    const response = await webFetch(RUNS_API_PATH, { cache: "no-store", signal });
    if (!response.ok) return null;
    const body = await response.json().catch(() => null);
    return Array.isArray(body?.runs) ? body.runs : null;
  } catch {
    return null;
  }
}

export async function fetchRunSteps(runId, signal) {
  if (!runId) return null;
  try {
    const response = await webFetch(runStepsUrl(runId), { cache: "no-store", signal });
    if (!response.ok) return null;
    const body = await response.json().catch(() => null);
    return Array.isArray(body?.steps) ? body.steps : null;
  } catch {
    return null;
  }
}

export class LineRunChart extends Component {
  state = { width: 0 };

  componentDidMount() {
    this.measure();
    if (typeof ResizeObserver === "function" && this.wrap) {
      this.observer = new ResizeObserver(() => this.measure());
      this.observer.observe(this.wrap);
    }
  }

  componentWillUnmount() {
    this.observer?.disconnect();
  }

  measure() {
    const measured = Math.floor(this.wrap?.getBoundingClientRect?.().width || 0);
    if (measured > 0 && measured !== this.state.width) this.setState({ width: measured });
  }

  render({ line, items = [], now = Date.now(), width = 0 }) {
    const w = Math.max(240, Number(width) || this.state.width || 400);
    const list = Array.isArray(items) ? items : [];
    const countOf = (st) => list.filter((it) => it.state === st).length;
    const nRun = countOf("running");
    const nDone = countOf("done");
    const nWait = countOf("waiting");
    const nFault = countOf("fault");

    const win = timelineWindow(now);
    const G = 96;
    const P = 10;
    const top = 24;
    const RH = list.length <= 20 ? 18 : 14;
    const base = top + Math.max(1, list.length) * RH + 4;
    const hgt = base + 26;
    const pw = Math.max(80, w - G - P);
    const xOf = (t) => G + ((t - win.start) / win.span) * pw;
    const nx = xOf(win.now);
    const step = pw < 300 ? 360 : 240;
    const ticks = timelineTicks(win.now, step);

    return html`<div class="floor-chart-block">
      <div class="tlkey">
        <span>● ${nRun} running</span>
        <span class="tlkey-sep">·</span>
        <span>✓ ${nDone} done</span>
        <span class="tlkey-sep">·</span>
        <span class=${nWait ? "ny" : ""}>◆ ${nWait} waited on you</span>
        <span class="tlkey-sep">·</span>
        <span class=${nFault ? "fl" : ""}>▲ ${nFault} fault</span>
      </div>
      <div class="btl" ref=${(el) => { this.wrap = el; }}>
        <svg class="ui-chart-svg floor-run-chart" width=${w} height=${hgt} viewBox=${`0 0 ${w} ${hgt}`} role="img"
          aria-label=${`Runs on ${line?.name || line?.id || "line"} in the last 24 hours, one row per run`}>
          ${ticks.map((tk, i) => {
            const xx = xOf(tk.t);
            const inPlot = xx - G > 14 && w - P - xx > 14;
            return html`<g key=${i}>
              <line class="grid" x1=${xx.toFixed(1)} x2=${xx.toFixed(1)} y1=${top - 4} y2=${base} />
              ${inPlot && (xx < nx - 84 || xx > nx + 14) ? html`<text class="ax" x=${xx.toFixed(1)} y=${top - 9} text-anchor="middle">${tk.lbl}</text>` : null}
              ${inPlot && Math.abs(xx - nx) > 30 ? html`<text class="ax" x=${xx.toFixed(1)} y=${base + 16} text-anchor="middle">${tk.lbl}</text>` : null}
            </g>`;
          })}
          <line class="grid" x1=${G} x2=${w - P} y1=${(base + 0.5).toFixed(1)} y2=${(base + 0.5).toFixed(1)} />
          <line class="grid" x1=${G} x2=${w - P} y1=${(top - 3.5).toFixed(1)} y2=${(top - 3.5).toFixed(1)} />
          ${list.length ? list.map((item, i) => {
            const x0 = Math.max(G, Math.min(xOf(item.startMs), nx - 6));
            const rawX1 = item.isActive ? nx : xOf(item.endMs) - 1;
            const x1 = Math.max(x0 + 6, Math.min(w - P, rawX1));
            const y0 = top + i * RH;
            const cls = STATE_BAR_CLS[item.state] || "m2";
            const ridCls = item.state === "fault" ? "rid f" : item.state === "waiting" ? "rid y" : "rid";
            const glyph = STATE_GLYPH[item.state] || "✓";
            const startHM = formatHM(item.startMs);
            const endHM = item.isActive ? "now" : formatHM(item.endMs);
            const spanTxt = item.state === "fault"
              ? `▲ fault ${formatSpanMinutes(item.spanMs)}`
              : item.state === "waiting"
                ? `◆ waited ${formatSpanMinutes(item.spanMs)}`
                : "";
            const tw = spanTxt.length * 6.2;
            const placeRight = x1 + 6 + tw < w - P;
            const titleText = `run ${item.shortId} · ${startHM} to ${endHM} · ${STATE_WORD[item.state] || item.state}`;
            return html`<g key=${item.id} class="floor-run-row" data-run=${item.id} onClick=${() => { location.hash = runHash(item.id); }}>
              <rect class="hit" x=${P} y=${y0} width=${Math.max(1, w - P * 2)} height=${RH} />
              <text class=${ridCls} x=${P} y=${y0 + (RH > 15 ? 12 : 10)}>${`${glyph} ${item.shortId} ${startHM}`}</text>
              <rect class=${cls} x=${x0.toFixed(1)} y=${(y0 + (RH - 10) / 2).toFixed(1)} width=${(x1 - x0).toFixed(1)} height="10" />
              ${spanTxt ? html`<text class="ax" x=${(placeRight ? x1 + 6 : x0 - 6).toFixed(1)} y=${(y0 + RH - 3.5).toFixed(1)} text-anchor=${placeRight ? "start" : "end"}>${spanTxt}</text>` : null}
              <title>${titleText}</title>
            </g>`;
          }) : html`<text class="empty-msg" x=${G + 8} y=${top + 14}>No runs in the last 24 hours</text>`}
          <line class="ref floor-now-line" x1=${nx.toFixed(1)} x2=${nx.toFixed(1)} y1=${top - 4} y2=${base} />
          <text class="nowlbl" x=${(nx - 4).toFixed(1)} y="11" text-anchor="end">${`now ${formatHM(win.now)}`}</text>
        </svg>
      </div>
    </div>`;
  }
}

export function LiveMachines({ machines = [] }) {
  const list = Array.isArray(machines) ? machines : [];
  return html`<section class="floor-sec">
    <div class="floor-lbl">Live now, with step and band</div>
    <div class="floor-panel">
      ${list.length ? list.map((mc) => html`<a key=${mc.id} class="floor-mc-row" data-item=${mc.id} data-run=${mc.id} href=${runHash(mc.id)}>
        <span class="floor-mc-r1">
          <span class=${`floor-mc-state ${mc.state === "waiting" ? "st-ny" : "st-run"}`}>
            ${mc.state === "waiting" ? "◆ YOU" : "● RUN"}
          </span>
          <span class="mono floor-mc-task">${mc.task}</span>
          <span class="mono muted floor-mc-rid">${`run ${mc.shortId}`}</span>
          <span class="floor-sp"></span>
          ${mc.bandWord ? html`<span class=${`floor-mc-band ${mc.bandWord === "NORMAL" ? "st-ok" : "st-stale"}`}>
            ${mc.bandWord === "NORMAL" ? "✓ NORMAL" : `◌ ${mc.bandWord}`}
          </span>` : null}
        </span>
        <span class="floor-mc-r2 mono muted">
          ${`${mc.step} ${mc.stepIndex} of ${mc.stepCount} · ${mc.elapsedMin}m · step ${mc.stepMin}m`}
        </span>
      </a>`) : html`<div class="floor-gitem muted">No runs on this line now.</div>`}
    </div>
  </section>`;
}

function activityHref(entry) {
  if (entry?.task && /^(?:T-\d+|t-[a-f0-9]+)$/i.test(String(entry.task))) return taskHash(entry.task);
  if (entry?.run) return runHash(entry.run);
  if (entry?.task) return taskHash(entry.task);
  return "#floor";
}

export function RecentActivityDetail({ line, activities = [] }) {
  const all = Array.isArray(activities) ? activities : [];
  const lineId = String(line?.id ?? "");
  const repo = String(line?.repo ?? "");
  const forLine = all.filter((entry) => entry.line === lineId || (!entry.line && repo && entry.repo === repo));
  const shown = (forLine.length ? forLine : all).slice(0, 3);
  const heading = forLine.length
    ? `Recent activity · ${line?.name || lineId}`
    : `Recent activity · all lines, none on ${line?.name || lineId}`;
  return html`<section class="floor-sec">
    <div class="floor-lbl">${heading}</div>
    <div class="floor-panel">
      ${shown.length ? shown.map((entry, idx) => html`<a key=${entry.id || idx} class="floor-gitem floor-act-item" data-item=${entry.task || entry.run || idx} href=${activityHref(entry)}>
        <span class="mono muted floor-act-at">${formatHM(entry.at)}</span>
        <span class="mono floor-act-ref">${entry.task || shortRunId(entry.run)}</span>
        <span class="floor-act-who">${entry.who}</span>
        <span class="floor-act-txt">${entry.text}</span>
      </a>`) : html`<div class="floor-gitem muted">No recent activity.</div>`}
    </div>
  </section>`;
}

export function RecentActivityList({ activities = [] }) {
  const shown = (Array.isArray(activities) ? activities : []).slice(0, 14);
  return html`<section class="floor-activity-left">
    <div class="floor-grp">
      <span class="floor-lbl">Recent activity</span>
      <span class="floor-n">${shown.length}</span>
    </div>
    <div class="floor-ev-list">
      ${shown.length ? shown.map((entry, idx) => html`<div key=${entry.id || idx} class="floor-ev">
        <span class="floor-ev-at mono muted">${formatHM(entry.at)}</span>
        <a class="mono floor-link floor-ev-ref" href=${activityHref(entry)}>${entry.task || shortRunId(entry.run)}</a>
        <span class="floor-ev-who">${entry.who}</span>
        <span class="floor-ev-txt">${entry.text}</span>
      </div>`) : html`<div class="floor-gitem muted">No recent activity.</div>`}
    </div>
  </section>`;
}
