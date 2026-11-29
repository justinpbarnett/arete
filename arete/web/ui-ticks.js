import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { dayLabel } from "./ui-charts.js";
import { clampFiniteInt, finiteNumber } from "./ui-safe.js";

const html = htm.bind(h);

export function stationTickClass(state) {
  if (state === "running" || state === "run") return "run";
  if (state === "waiting" || state === "needs-you") return "ny";
  if (state === "fault") return "fault";
  if (state === "done") return "ok";
  return "";
}

export function WipTicks({ running = 0, waiting = 0, limit = 1 }) {
  const runCount = clampFiniteInt(running, 0, 0, 200);
  const waitCount = clampFiniteInt(waiting, 0, 0, 200);
  const cap = clampFiniteInt(limit, 1, 1, 200);
  const total = Math.min(200, Math.max(cap, runCount + waitCount));
  const cells = [];
  for (let i = 0; i < total; i++) {
    const cls = i < runCount ? "run" : i < runCount + waitCount ? "ny" : "";
    cells.push(html`<i key=${i} class=${cls}></i>`);
  }
  const title = `${runCount} running, ${waitCount} waiting, limit ${cap}`;
  return html`<span class="ticks" title=${title} aria-label=${title}>${cells}</span>`;
}

export function StationTicks({ stations = [] }) {
  const list = Array.isArray(stations) ? stations : [];
  if (!list.length) return html`<span class="ticks sm" aria-label="No stations"></span>`;
  return html`<span class="ticks sm">${list.map((station, index) => {
    const name = String(station?.name ?? `station-${index + 1}`);
    const state = String(station?.state ?? "idle");
    const cls = stationTickClass(state);
    return html`<i key=${`${name}-${index}`} class=${cls} title=${`${name}: ${state}`}></i>`;
  })}</span>`;
}

export function BudgetTicks({ spent = 0, budget = 120, cells = 10 }) {
  const total = clampFiniteInt(cells, 10, 1, 100);
  const rawBudget = finiteNumber(budget, 120);
  const cap = rawBudget > 0 ? rawBudget : 120;
  const amount = Math.max(0, finiteNumber(spent, 0));
  const filled = Math.max(0, Math.min(total, Math.round((amount / cap) * total)));
  const perCell = Math.round(cap / total);
  const title = `One cell per $${perCell} of the day's budget`;
  return html`<span class="ticks ten" title=${title}>${Array.from({ length: total }, (_, i) =>
    html`<i key=${i} class=${i < filled ? "on" : ""}></i>`
  )}</span>`;
}

export function normalizeBand(band) {
  if (Array.isArray(band) && band.length >= 2) {
    const lo = Math.max(0, finiteNumber(band[0], 0));
    const hi = Math.max(lo, finiteNumber(band[1], 0));
    return [lo, hi];
  }
  if (band && typeof band === "object") {
    const lo = Math.max(0, finiteNumber(band.p10 ?? band.lo ?? band.min ?? 0, 0));
    const hi = Math.max(lo, finiteNumber(band.p90 ?? band.hi ?? band.max ?? lo, lo));
    return [lo, hi];
  }
  return [0, 0];
}

export function normalizeSparkSeries(counts = [], dates = [], length = 14) {
  const len = clampFiniteInt(length, 14, 1, 365);
  const raw = Array.isArray(counts) ? counts.map((v) => Math.max(0, finiteNumber(v, 0))) : [];
  const rawDates = Array.isArray(dates) ? dates.map((d) => String(d ?? "")) : [];
  const vals = raw.length >= len ? raw.slice(-len) : [...Array(len - raw.length).fill(0), ...raw];
  const days = rawDates.length >= len ? rawDates.slice(-len) : [...Array(len - rawDates.length).fill(""), ...rawDates];
  return { vals, days };
}

export function Spark14d({ counts = [], dates = [], band = null, width = 64, height = 22, label = "14 day throughput" }) {
  const w = Math.max(24, Math.min(2048, finiteNumber(width, 64)));
  const hgt = Math.max(12, Math.min(512, finiteNumber(height, 22)));
  const { vals, days } = normalizeSparkSeries(counts, dates, 14);
  const [low, high] = normalizeBand(band);
  const max = Math.max(1, ...vals, high);
  const bw = w / vals.length;
  const yOf = (v) => hgt - 1 - (v / max) * (hgt - 2);
  const bandY = yOf(high);
  const bandH = Math.max(0, yOf(low) - bandY);
  return html`<svg class="ui-chart-svg floor-spark" width=${w} height=${hgt} viewBox=${`0 0 ${w} ${hgt}`} role="img" aria-label=${label}>
    ${high > 0 || low > 0 ? html`<rect class="band" x="0" y=${bandY.toFixed(1)} width=${w} height=${Math.max(1, bandH).toFixed(1)}>
      <title>${`normal ${low} to ${high} a day`}</title>
    </rect>` : null}
    <line class="grid" x1="0" x2=${w} y1=${(hgt - 0.5).toFixed(1)} y2=${(hgt - 0.5).toFixed(1)} />
    ${vals.map((value, index) => {
      const barY = yOf(value);
      const barH = Math.max(0, hgt - 1 - barY);
      const dayText = days[index] ? dayLabel(days[index]) : `Day ${index + 1}`;
      return html`<g key=${index}>
        <rect class="hit" x=${(index * bw).toFixed(1)} y="0" width=${bw.toFixed(1)} height=${hgt} />
        <rect class="m" x=${(index * bw + 0.5).toFixed(1)} y=${barY.toFixed(1)} width=${Math.max(1, bw - 1).toFixed(1)} height=${barH.toFixed(1)} />
        <title>${`${dayText}: ${value} done, normal ${low} to ${high}`}</title>
      </g>`;
    })}
  </svg>`;
}
