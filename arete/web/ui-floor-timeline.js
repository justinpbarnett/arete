import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import {
  buildLineTimeline,
  formatHM,
  timelineTicks,
  timelineWindow,
} from "./ui-floor-chart.js";
import { clampFiniteInt, finiteNumber } from "./ui-safe.js";

const html = htm.bind(h);

const LANE_BAR_CLS = { fault: "mf", waiting: "mny", running: "m-run", done: "m2" };
const LANE_WORD = { fault: "▲ fault", waiting: "◆ waited on you", running: "● running", done: "✓ done" };

export function laneHeight(lanes = 1) {
  return Math.max(30, clampFiniteInt(lanes, 1, 1, 100) * 6 + 12);
}

export function FloorDisplaySwitch({ layout = "list", onChange }) {
  return html`<span class="floor-display-ctrl">
    <span class="floor-lbl">Display</span>
    <span class="seg floorsw" role="tablist" aria-label="Floor display">
      <button type="button" role="tab" aria-selected=${layout === "list" ? "true" : "false"}
        class=${layout === "list" ? "on" : ""} data-act="layout" data-val="list"
        onClick=${() => onChange?.("list")}>▤ List</button>
      <button type="button" role="tab" aria-selected=${layout === "timeline" ? "true" : "false"}
        class=${layout === "timeline" ? "on" : ""} data-act="layout" data-val="timeline"
        onClick=${() => onChange?.("timeline")}>▭ Timeline</button>
    </span>
    <kbd class="floor-kbd mono muted">gt</kbd>
  </span>`;
}

export function TimelineAxis({ now = Date.now(), width = 520, height = 26 }) {
  const w = Math.max(160, Math.min(4096, finiteNumber(width, 520)));
  const hgt = Math.max(20, Math.min(512, finiteNumber(height, 26)));
  const win = timelineWindow(now);
  const xOf = (t) => ((t - win.start) / win.span) * w;
  const ticks = timelineTicks(win.now, w < 300 ? 360 : 240);
  const nx = xOf(win.now);
  return html`<svg class="ui-chart-svg floor-tl-axis" width=${w} height=${hgt} viewBox=${`0 0 ${w} ${hgt}`} role="img" aria-label="24 hour timeline axis">
    ${ticks.filter((tk) => xOf(tk.t) > 24 && xOf(tk.t) < w - 28).map((tk, i) =>
      html`<text key=${i} class="ax" x=${xOf(tk.t).toFixed(1)} y=${hgt - 9} text-anchor="middle">${tk.lbl}</text>`
    )}
    <text class="reflbl" x=${(nx - 4).toFixed(1)} y=${hgt - 9} text-anchor="end">now</text>
  </svg>`;
}

export function TimelineLaneSvg({ line, timeline, now = Date.now(), width = 520 }) {
  const w = Math.max(160, Math.min(4096, finiteNumber(width, 520)));
  const items = Array.isArray(timeline?.items) ? timeline.items : [];
  const lanes = clampFiniteInt(timeline?.lanes, 1, 1, 100);
  const hgt = laneHeight(lanes);
  const y0 = Math.max(4, Math.floor((hgt - lanes * 6) / 2));
  const win = timelineWindow(now);
  const xOf = (t) => ((t - win.start) / win.span) * w;
  const nx = xOf(win.now);
  const ticks = timelineTicks(win.now, w < 300 ? 360 : 240);
  const ordered = [...items].sort((a, b) => (a.state === "fault" ? 1 : 0) - (b.state === "fault" ? 1 : 0));

  return html`<svg class="ui-chart-svg floor-tl-lane" width=${w} height=${hgt} viewBox=${`0 0 ${w} ${hgt}`} role="img"
    aria-label=${`${line?.name || line?.id || "line"} 24 hour timeline`}>
    ${ticks.map((tk, i) => {
      const xx = xOf(tk.t).toFixed(1);
      return html`<line key=${i} class="grid" x1=${xx} x2=${xx} y1="0" y2=${hgt} />`;
    })}
    ${ordered.map((item) => {
      const x0 = Math.max(0, Math.min(xOf(item.startMs), nx - 6));
      const x1 = item.isActive ? nx : xOf(item.endMs) - 1;
      const barW = Math.max(6, Math.min(w - x0, x1 - x0));
      const cls = LANE_BAR_CLS[item.state] || "m2";
      const titleText = `${line?.name || line?.id || ""} · ${formatHM(item.startMs)} to ${item.isActive ? "now" : formatHM(item.endMs)} · ${LANE_WORD[item.state] || item.state} · run ${item.shortId}`;
      return html`<g key=${item.id} data-run=${item.id}>
        <rect class=${cls} x=${x0.toFixed(1)} y=${y0 + item.lane * 6} width=${barW.toFixed(1)} height="4" />
        <title>${titleText}</title>
      </g>`;
    })}
    <line class="ref floor-now-line" x1=${nx.toFixed(1)} x2=${nx.toFixed(1)} y1="0" y2=${hgt} />
  </svg>`;
}

export class FloorTimeline extends Component {
  state = { trackWidth: 0 };

  componentDidMount() {
    this.measure();
    if (typeof ResizeObserver === "function" && this.axisHost) {
      this.observer = new ResizeObserver(() => this.measure());
      this.observer.observe(this.axisHost);
    }
  }

  componentWillUnmount() {
    this.observer?.disconnect();
  }

  measure() {
    const measured = Math.floor(this.axisHost?.getBoundingClientRect?.().width || 0);
    if (measured > 0 && measured !== this.state.trackWidth) this.setState({ trackWidth: measured });
  }

  render({ lines = [], selectedId = "", runs = [], stepsByRun = {}, inboxItems = [], now = Date.now(), onSelect, renderStatus }) {
    const trackW = Math.max(200, this.state.trackWidth || 520);
    return html`<div class="floor-timeline" data-display="timeline">
      <div class="tlhead">
        <span class="floor-lbl">Status</span>
        <span class="floor-lbl">Line</span>
        <span class="tlhead-axis" ref=${(el) => { this.axisHost = el; }}>
          <${TimelineAxis} now=${now} width=${trackW} height=${26} />
        </span>
      </div>
      ${lines.map((entry) => {
        const line = entry.line;
        const timeline = buildLineTimeline(runs, line, stepsByRun, inboxItems, now);
        const sel = line.id === selectedId;
        const qPrefix = entry.status === "fault" ? "▲" : "◆";
        return html`<div key=${line.id} class=${`tlane${sel ? " sel" : ""}${entry.status === "needs-you" ? " is-ny" : ""}`}
          data-row="" data-item=${line.id} data-status=${entry.status}
          aria-selected=${sel ? "true" : "false"}
          onClick=${() => onSelect?.(line.id)}>
          <span class="tlane-st">${renderStatus(entry)}</span>
          <span class="nm" title=${entry.question || line.name || line.id}>
            <span class="mono">${line.name || line.id}</span>
            ${entry.question ? html`<span class="muted tlane-q">${`${qPrefix} ${entry.question}`}</span>` : null}
          </span>
          <span class="tlane-track">
            <${TimelineLaneSvg} line=${line} timeline=${timeline} now=${now} width=${trackW} />
          </span>
        </div>`;
      })}
    </div>`;
  }
}
