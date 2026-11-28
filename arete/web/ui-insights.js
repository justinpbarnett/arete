import { Component, h } from "./vendor-preact.js";
import { signal } from "./vendor-signals.js";
import htm from "./vendor-htm.js";
import { snapshotRead } from "./ui-data.js";
import { onStreamEvent } from "./ui-live.js";
import { ListHeader, createList } from "./ui-list.js";
import { mode, pane, sheet, syncList, selectItem } from "./ui-keys.js";
import { Fault, Loading } from "./ui-states.js";
import {
  CHART_DRAWERS,
  dayLabel,
  formatDollars,
  formatTokens,
  observeChart,
} from "./ui-charts.js";

const html = htm.bind(h);

export const INSIGHTS_RANGES = [7, 14, 30];
export const INSIGHTS_API_PREFIX = "/api/v1/insights/";
export const INSIGHTS_SCREEN_PATH = "/api/v1/screens/insights";
export const INSIGHTS_GROUPS = ["Flow", "Quality", "Cost", "Attention"];

export const INSIGHTS_CHARTS = [
  { id: "throughput", group: "Flow", title: "Throughput by line", question: "Done a day for each line, same scale", overviewHeight: 300, detailHeight: 400 },
  { id: "shipped", group: "Flow", title: "Shipped a day", question: "Tasks done a day, normal band shaded", overviewHeight: 260, detailHeight: 420 },
  { id: "cycle", group: "Flow", title: "Cycle time", question: "Hours from ready to done, median and p90", overviewHeight: 260, detailHeight: 420 },
  { id: "flow", group: "Flow", title: "Flow, 14 days", question: "Intake to merged", overviewHeight: 260, detailHeight: 260 },
  { id: "faults", group: "Quality", title: "Faults", question: "Faults a day", overviewHeight: 260, detailHeight: 420 },
  { id: "steps", group: "Quality", title: "Step grid", question: "Each run's steps, last 12 runs", overviewHeight: null, detailHeight: 380 },
  { id: "models", group: "Cost", title: "Model mix", question: "Tokens a day by model", overviewHeight: 260, detailHeight: 400 },
  { id: "cost", group: "Cost", title: "Cost a day", question: "Spend against the daily budget", overviewHeight: 260, detailHeight: 420 },
  { id: "needs-you", group: "Attention", title: "Needs you load", question: "Raised a day against the budget", overviewHeight: 330, detailHeight: 380 },
];

export const OVERVIEW_ORDER = ["throughput", "shipped", "cycle", "cost", "faults", "models", "flow", "needs-you"];

export const insightsRange = signal(30);
export const insightsAdw = signal("");
export const insightsState = signal({
  loaded: false,
  loading: false,
  error: null,
  staleToday: false,
  screen: null,
  charts: {},
  range: 30,
  adw: "",
});
export const listRevision = signal(0);

const listController = createList({
  rows: INSIGHTS_CHARTS.map((c) => ({
    id: c.id,
    title: c.title,
    group: c.group,
    state: c.group,
    repo: "",
    priority: "",
    number: "",
  })),
  facets: [{ key: "group", label: "Group", values: INSIGHTS_GROUPS }],
  sorts: [
    { id: "group", label: "Group order" },
    { id: "name", label: "Name", key: "title" },
  ],
  sort: "group",
  total: INSIGHTS_CHARTS.length,
});

listController.subscribe((before) => {
  if (!before) listRevision.value += 1;
});

const CHART_BY_ID = new Map(INSIGHTS_CHARTS.map((c) => [c.id, c]));

let fetchController = null;
let staleTimer = null;
let pollTimer = null;
let mountCount = 0;
let unsubStream = null;
let fetchSeq = 0;

export function setInsightsRange(days) {
  if (!INSIGHTS_RANGES.includes(days) || insightsRange.value === days) return;
  insightsRange.value = days;
  loadInsights({ force: true });
}

export function setInsightsAdw(adwName) {
  const clean = String(adwName || "");
  if (insightsAdw.value === clean) return;
  insightsAdw.value = clean;
  loadInsights({ force: true });
}

function chartEndpoints(days, adwName) {
  const qs = `days=${encodeURIComponent(days)}`;
  return {
    throughput: `${INSIGHTS_API_PREFIX}shipped?by=line&${qs}`,
    shipped: `${INSIGHTS_API_PREFIX}shipped?${qs}`,
    cycle: `${INSIGHTS_API_PREFIX}cycle?${qs}`,
    flow: `${INSIGHTS_API_PREFIX}flow?${qs}`,
    faults: `${INSIGHTS_API_PREFIX}faults?${qs}`,
    steps: `${INSIGHTS_API_PREFIX}grid?adw=${encodeURIComponent(adwName)}&${qs}`,
    models: `${INSIGHTS_API_PREFIX}cost?by=model&${qs}`,
    cost: `${INSIGHTS_API_PREFIX}cost?by=day&${qs}`,
    "needs-you": `${INSIGHTS_API_PREFIX}needs-you?${qs}`,
  };
}

export async function loadInsights({ force = false } = {}) {
  const days = insightsRange.value;
  const currentAdw = insightsAdw.value;
  const prev = insightsState.peek();
  if (!force && prev.loaded && prev.range === days && prev.adw === currentAdw && !prev.staleToday) return;

  fetchController?.abort();
  const controller = new AbortController();
  fetchController = controller;
  const token = ++fetchSeq;
  insightsState.value = { ...prev, loading: true };

  const screenUrl = `${INSIGHTS_SCREEN_PATH}?days=${encodeURIComponent(days)}`;
  const screenRes = await snapshotRead(screenUrl, controller.signal).catch(() => ({
    error: { status: null, message: "Network error" },
  }));
  if (controller.signal.aborted || token !== fetchSeq) return;

  const screenData = screenRes.data ?? prev.screen;
  const resolvedAdw = currentAdw || screenData?.defaultAdw || "feature";
  const endpoints = chartEndpoints(days, resolvedAdw);
  const entries = Object.entries(endpoints);
  const results = await Promise.all(
    entries.map(async ([key, url]) => {
      const res = await snapshotRead(url, controller.signal).catch(() => ({
        error: { status: null, message: "Network error" },
      }));
      return [key, res];
    }),
  );
  if (controller.signal.aborted || token !== fetchSeq) return;

  const nextCharts = { ...prev.charts };
  let firstError = screenRes.error ?? null;
  for (const [key, res] of results) {
    if (res.data?.series) {
      nextCharts[key] = res.data.series;
    } else if (res.error && !firstError) {
      firstError = res.error;
    }
  }

  insightsState.value = {
    loaded: true,
    loading: false,
    error: Object.keys(nextCharts).length ? null : firstError,
    staleToday: false,
    screen: screenData,
    charts: nextCharts,
    range: days,
    adw: currentAdw,
  };
}

export function markInsightsStale() {
  const prev = insightsState.peek();
  insightsState.value = { ...prev, staleToday: true };
  clearTimeout(staleTimer);
  staleTimer = setTimeout(() => {
    staleTimer = null;
    if (mountCount > 0) loadInsights({ force: true });
  }, 150);
}

function attachInsightsLifecycle() {
  mountCount += 1;
  if (mountCount === 1) {
    unsubStream = onStreamEvent((event) => {
      if (event?.kind === "run.ended" || event?.kind === "step.ended" || event?.kind === "task.changed" || event?.kind === "reset") {
        markInsightsStale();
      }
    });
    pollTimer = setInterval(() => {
      if (mountCount > 0 && typeof document !== "undefined" && !document.hidden) {
        loadInsights({ force: true });
      }
    }, 4000);
    loadInsights({ force: true });
  }
}

function detachInsightsLifecycle() {
  mountCount = Math.max(0, mountCount - 1);
  if (mountCount === 0) {
    unsubStream?.();
    unsubStream = null;
    clearTimeout(staleTimer);
    staleTimer = null;
    clearInterval(pollTimer);
    pollTimer = null;
    fetchController?.abort();
    fetchController = null;
  }
}

function datesOf(state) {
  const s = state.screen;
  if (Array.isArray(s?.dates) && s.dates.length) return s.dates;
  const thr = state.charts.throughput;
  if (Array.isArray(thr?.dates) && thr.dates.length) return thr.dates;
  const shp = state.charts.shipped;
  if (Array.isArray(shp?.by_day) && shp.by_day.length) return shp.by_day.map((d) => d.day);
  return [];
}

function buildCostChartSeries(state) {
  const cost = state.charts.cost;
  const dates = datesOf(state);
  const byDay = new Map();
  if (Array.isArray(cost?.groups)) {
    for (const g of cost.groups) {
      byDay.set(String(g.name || ""), Number(g.cost_usd) || 0);
    }
  }
  const values = dates.map((d) => Number((byDay.get(d) || 0).toFixed(2)));
  return {
    dates,
    values,
    budgetPerDay: typeof state.screen?.budgetDailyUsd === "number" ? state.screen.budgetDailyUsd : 120,
  };
}

function buildNeedsYouSeries(state) {
  const ny = state.screen?.needsYou;
  const dates = Array.isArray(ny?.dates) && ny.dates.length ? ny.dates : datesOf(state);
  return {
    dates,
    raisedPerDay: Array.isArray(ny?.raisedPerDay) ? ny.raisedPerDay : dates.map(() => 0),
    standingEndOfDay: Array.isArray(ny?.standingEndOfDay) ? ny.standingEndOfDay : dates.map(() => 0),
    budgetPerDay: Number(ny?.budgetPerDay) || 6,
    standingLimit: Number(ny?.standingLimit) || 10,
    standingAim: Number(ny?.standingAim) || 5,
  };
}

function buildFlowSeries(state) {
  if (Array.isArray(state.screen?.flow) && state.screen.flow.length) {
    return { flow: state.screen.flow };
  }
  return state.charts.flow ?? { statuses: [] };
}

export function chartSeriesFor(id, state) {
  if (id === "cost") return buildCostChartSeries(state);
  if (id === "needs-you") return buildNeedsYouSeries(state);
  if (id === "flow") return buildFlowSeries(state);
  return state.charts[id] ?? null;
}

export function chartHeadlineValue(id, state) {
  if (id === "throughput") {
    const lines = Object.values(state.charts.throughput?.lines ?? {});
    const today = lines.reduce((sum, item) => {
      const counts = item?.counts;
      return sum + (Array.isArray(counts) && counts.length ? Number(counts[counts.length - 1]) || 0 : 0);
    }, 0);
    return `${today} today`;
  }
  if (id === "shipped") {
    const byDay = state.charts.shipped?.by_day;
    const last = Array.isArray(byDay) && byDay.length ? Number(byDay[byDay.length - 1]?.shipped) || 0 : 0;
    return `${last} today`;
  }
  if (id === "cycle") {
    const med = state.charts.cycle?.median;
    if (Array.isArray(med)) {
      for (let i = med.length - 1; i >= 0; i -= 1) {
        if (typeof med[i] === "number" && Number.isFinite(med[i])) {
          return `${Number(med[i].toFixed(1))}h median`;
        }
      }
    }
    return "—";
  }
  if (id === "flow") {
    const stages = state.screen?.flow;
    if (Array.isArray(stages) && stages.length) {
      return `${Number(stages[stages.length - 1]?.count) || 0} merged`;
    }
    return "0 merged";
  }
  if (id === "faults") {
    const counts = state.charts.faults?.counts;
    const last = Array.isArray(counts) && counts.length ? Number(counts[counts.length - 1]) || 0 : 0;
    return `▲ ${last} today`;
  }
  if (id === "steps") {
    return String(state.charts.steps?.adw || insightsAdw.value || state.screen?.defaultAdw || "feature");
  }
  if (id === "models") {
    const models = state.charts.models?.models;
    let todayTok = 0;
    if (Array.isArray(models)) {
      for (const m of models) {
        const days = m?.days;
        if (Array.isArray(days) && days.length) {
          const last = days[days.length - 1];
          todayTok += (Number(last?.tokens_in) || 0) + (Number(last?.tokens_out) || 0);
        }
      }
    }
    return `${formatTokens(todayTok)} tok`;
  }
  if (id === "cost") {
    const s = buildCostChartSeries(state);
    const last = s.values.length ? s.values[s.values.length - 1] : 0;
    return formatDollars(last);
  }
  if (id === "needs-you") {
    const raised = Number(state.screen?.needsYou?.raisedToday) || 0;
    return `${raised} raised today`;
  }
  return "";
}

function valueClass(id) {
  if (id === "faults") return "ins-val-fault";
  if (id === "needs-you") return "ins-val-ny";
  return "";
}

export function insightsFootnote(state) {
  const mtd = formatDollars(state.screen?.monthToDateUsd ?? 0);
  const budget = formatDollars(state.screen?.budgetMonthUsd ?? 2400);
  const pct = state.screen?.handledWithoutYouPct;
  const pctText = typeof pct === "number" && Number.isFinite(pct) ? `${pct}% handled without you today` : "handled without you today unavailable";
  return `Month to date ${mtd} of ${budget} · ${pctText}`;
}

export function insightsSubtitle() {
  const state = insightsState.value;
  const dates = datesOf(state);
  if (dates.length >= 2) {
    return `${dayLabel(dates[0])} to ${dayLabel(dates[dates.length - 1])}`;
  }
  return `Last ${insightsRange.value} days`;
}

export function InsightsRangeControl() {
  const active = insightsRange.value;
  return html`<span class="ins-range" role="group" aria-label="Insights range">${INSIGHTS_RANGES.map((days) => html`
    <button
      key=${days}
      type="button"
      class=${active === days ? "ins-range-on" : ""}
      aria-pressed=${active === days}
      onClick=${() => setInsightsRange(days)}
    >${days} days</button>
  `)}</span>`;
}

class ChartCanvas extends Component {
  width = 0;

  componentDidMount() {
    this.unobserve = observeChart(this.box, (w) => {
      if (w > 0 && w !== this.width) {
        this.width = w;
        this.paint();
      }
    });
    this.paint();
  }

  componentDidUpdate() {
    this.paint();
  }

  componentWillUnmount() {
    this.unobserve?.();
    this.unobserve = null;
  }

  paint() {
    if (!this.box) return;
    const { chartId, series, height } = this.props;
    const drawer = CHART_DRAWERS[chartId];
    if (!drawer) return;
    const measured = this.width || Math.floor(this.box.getBoundingClientRect?.().width || 0) || 440;
    const svg = drawer(series, measured, height);
    this.box.replaceChildren(svg);
  }

  render({ heightClass }) {
    return html`<div class=${`ins-chart-box ${heightClass || ""}`} ref=${(el) => { this.box = el; }}></div>`;
  }
}

function visibleCharts() {
  listRevision.value;
  return listController.rows().map((row) => CHART_BY_ID.get(row.id)).filter(Boolean);
}

function stepDetailChart(currentId, delta) {
  const list = visibleCharts();
  if (!list.length) return;
  const idx = list.findIndex((c) => c.id === currentId);
  const nextIdx = idx < 0 ? 0 : Math.max(0, Math.min(list.length - 1, idx + delta));
  const next = list[nextIdx];
  if (next && next.id !== currentId) {
    location.hash = `#insights/${next.id}`;
    selectItem("insights", next.id, "queue");
  }
}

export class InsightsQueue extends Component {
  componentDidMount() {
    attachInsightsLifecycle();
    this.commit();
  }

  componentDidUpdate() {
    this.commit();
  }

  componentWillUnmount() {
    detachInsightsLifecycle();
  }

  commit() {
    if (!this.root) return;
    const selected = this.props.route?.path?.[0] || "";
    this.root.uiDismiss = () => {
      if (selected) {
        location.hash = "#insights";
        return true;
      }
      return false;
    };
    syncList(this.root);
  }

  render({ route }) {
    listRevision.value;
    const state = insightsState.value;
    const selected = route?.path?.[0] || "";
    const shown = visibleCharts();
    const sortByGroup = listController.state.sort !== "name";
    let lastGroup = "";
    return html`<div class="ui-list ins-list-pane" data-list="insights" ref=${(el) => { this.root = el; }}>
      <${ListHeader} controller=${listController} queue=${true} id="insights" />
      <div class="ui-list-scroll">
        <a
          class="ins-row"
          href="#insights"
          data-row=""
          data-item="all"
          aria-current=${!selected ? "page" : undefined}
        >
          <span class="ins-row-title">All charts</span>
          <span class="ins-row-val">${shown.length}</span>
        </a>
        ${shown.map((chart) => {
          const showHead = sortByGroup && chart.group !== lastGroup;
          lastGroup = chart.group;
          const val = chartHeadlineValue(chart.id, state);
          const vcls = valueClass(chart.id);
          return html`<div key=${chart.id}>
            ${showHead ? html`<div class="ui-list-group">${chart.group}</div>` : null}
            <a
              class="ins-row"
              href=${`#insights/${chart.id}`}
              data-row=""
              data-item=${chart.id}
              title=${chart.question}
              aria-current=${selected === chart.id ? "page" : undefined}
            >
              <span class="ins-row-title">${chart.title}</span>
              <span class=${`ins-row-val ${vcls}`}>${val}</span>
            </a>
          </div>`;
        })}
      </div>
    </div>`;
  }
}

export class InsightsFocus extends Component {
  onKeyDown = (event) => {
    const selected = this.props.route?.path?.[0] || "";
    if (!selected) return;
    if (event.metaKey || event.ctrlKey || event.altKey || event.isComposing) return;
    if (mode.value !== "NORMAL" || sheet.value || pane.value === "sidebar") return;
    if (document.querySelector(".ui-palette, .ui-menu-pop, dialog[open]")) return;
    if (event.target?.closest?.("dialog, input, textarea, [contenteditable]")) return;
    if (event.key === "j") {
      event.preventDefault();
      event.stopPropagation();
      stepDetailChart(selected, 1);
    } else if (event.key === "k") {
      event.preventDefault();
      event.stopPropagation();
      stepDetailChart(selected, -1);
    } else if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      location.hash = "#insights";
    }
  };

  componentDidMount() {
    document.addEventListener("keydown", this.onKeyDown, true);
  }

  componentWillUnmount() {
    document.removeEventListener("keydown", this.onKeyDown, true);
  }

  render({ route }) {
    listRevision.value;
    const state = insightsState.value;
    const selectedId = route?.path?.[0] || "";
    const selectedChart = selectedId ? CHART_BY_ID.get(selectedId) ?? null : null;
    const retry = () => loadInsights({ force: true });

    if (!state.loaded && state.loading) {
      return html`<div class="ins-wrap"><${Loading} what="Insights" /></div>`;
    }
    if (state.error && !Object.keys(state.charts).length) {
      return html`<div class="ins-wrap"><${Fault} what="Insights" fault=${state.error} retry=${retry} /></div>`;
    }

    const foot = insightsFootnote(state);

    if (selectedChart) {
      const series = chartSeriesFor(selectedChart.id, state);
      const val = chartHeadlineValue(selectedChart.id, state);
      const vcls = valueClass(selectedChart.id);
      const adws = Array.isArray(series?.adws) ? series.adws : (state.screen?.adws ?? []);
      const activeAdw = String(series?.adw || insightsAdw.value || state.screen?.defaultAdw || "feature");
      return html`<div class="ins-wrap" data-up="#insights">
        <article class="ins-card ins-card-one">
          <div class="ins-card-head">
            <h3>${selectedChart.title}</h3>
            <span class="ins-card-q">${selectedChart.question}</span>
            <span class=${`ins-card-val ${vcls}`}>${val}</span>
          </div>
          ${selectedChart.id === "steps" && adws.length > 1 ? html`<div class="ins-adw-bar" role="group" aria-label="Select ADW">
            ${adws.map((name) => html`<button
              key=${name}
              type="button"
              class=${`ins-adw-btn${activeAdw === name ? " ins-adw-on" : ""}`}
              aria-pressed=${activeAdw === name}
              onClick=${() => setInsightsAdw(name)}
            >${name}</button>`)}
          </div>` : null}
          <${ChartCanvas}
            key=${`${selectedChart.id}:${state.range}:${activeAdw}`}
            chartId=${selectedChart.id}
            series=${series}
            height=${selectedChart.detailHeight}
            heightClass=${`ins-h-${selectedChart.detailHeight}`}
          />
        </article>
        <p class="ins-foot">
          <a class="ins-back-link" href="#insights">All charts</a>
          ${` · j and k step through the list · ${foot}`}
          ${state.staleToday ? html`<span class="ins-stale-tag">updating…</span>` : null}
        </p>
      </div>`;
    }

    const shownIds = new Set(visibleCharts().map((c) => c.id));
    const cards = OVERVIEW_ORDER.filter((id) => shownIds.has(id)).map((id) => CHART_BY_ID.get(id)).filter(Boolean);

    return html`<div class="ins-wrap">
      <div class="ins-grid">
        ${cards.map((chart) => {
          const series = chartSeriesFor(chart.id, state);
          const val = chartHeadlineValue(chart.id, state);
          const vcls = valueClass(chart.id);
          return html`<a
            key=${chart.id}
            class="ins-card"
            href=${`#insights/${chart.id}`}
            title=${`Open ${chart.title} large`}
          >
            <div class="ins-card-head">
              <h3>${chart.title}</h3>
              <span class="ins-card-q">${chart.question}</span>
              <span class=${`ins-card-val ${vcls}`}>${val}</span>
            </div>
            <${ChartCanvas}
              key=${`${chart.id}:${state.range}`}
              chartId=${chart.id}
              series=${series}
              height=${chart.overviewHeight}
              heightClass=${`ins-h-${chart.overviewHeight}`}
            />
          </a>`;
        })}
      </div>
      <p class="ins-foot">
        ${foot}
        ${state.staleToday ? html`<span class="ins-stale-tag">updating…</span>` : null}
      </p>
    </div>`;
  }
}
