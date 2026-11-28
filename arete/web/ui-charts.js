import { finiteNumber } from "./ui-safe.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export const INSIGHTS_API_PREFIX = "/api/v1/insights/";

let patternSeq = 0;

function svgEl(tag, attrs = {}, text = null) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v != null) el.setAttribute(k, String(v));
  }
  if (text != null) el.textContent = String(text);
  return el;
}

function makeSvg(w, h, label) {
  const width = Math.max(160, Math.min(4096, Math.floor(finiteNumber(w, 320))));
  const height = Math.max(80, Math.min(4096, Math.floor(finiteNumber(h, 220))));
  return svgEl("svg", {
    class: "ui-chart-svg",
    width,
    height,
    viewBox: `0 0 ${width} ${height}`,
    role: "img",
    "aria-label": label,
  });
}

export function niceMax(v) {
  if (!Number.isFinite(v) || v <= 0) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  const n = v / p;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p;
}

export function dayLabel(day) {
  if (typeof day !== "string" || day.length < 10) return String(day ?? "");
  const m = Number.parseInt(day.slice(5, 7), 10);
  const d = Number.parseInt(day.slice(8, 10), 10);
  if (!Number.isFinite(m) || !Number.isFinite(d) || m < 1 || m > 12) return day;
  return `${MONTHS[m - 1]} ${d}`;
}

export function formatDollars(v) {
  const num = Number(v);
  if (!Number.isFinite(num)) return "$0.00";
  return `$${num.toFixed(2)}`;
}

export function formatTokens(tokens) {
  const num = Number(tokens) || 0;
  if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(num >= 10_000_000 ? 1 : 2)}M`;
  if (num >= 1_000) return `${(num / 1_000).toFixed(num >= 100_000 ? 0 : 1)}k`;
  return String(Math.round(num));
}

function formatNum(v) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "0";
  return Number.isInteger(n) ? String(n) : String(Number(n.toFixed(1)));
}

function shortRun(id) {
  if (typeof id !== "string" || !id) return "";
  const parts = id.split("-");
  return parts.length > 1 ? parts[parts.length - 1].slice(0, 6) : id.slice(-6);
}

export function axisX(parent, days, left, bw, y, right) {
  if (!Array.isArray(days) || !days.length) return;
  const last = days.length - 1;
  const span = right - left;
  const indices = span < 260 || days.length < 3 ? [0, null, last] : [0, Math.floor(last / 2), last];
  const anchors = ["start", "middle", "end"];
  indices.forEach((idx, k) => {
    if (idx == null) return;
    if (k === 2 && last === 0) return;
    const xPos = k === 0 ? left : k === 2 ? right : (bw > 0 ? left + idx * bw + bw / 2 : (left + right) / 2);
    parent.appendChild(svgEl("text", {
      class: "ax",
      x: xPos.toFixed(1),
      y: y.toFixed(1),
      "text-anchor": anchors[k],
    }, dayLabel(days[idx])));
  });
}

function computeBand(values) {
  const nums = values.filter((v) => typeof v === "number" && Number.isFinite(v)).sort((a, b) => a - b);
  if (!nums.length) return null;
  const pct = (p) => {
    if (nums.length === 1) return nums[0];
    const pos = (nums.length - 1) * p;
    const lo = Math.floor(pos);
    const hi = Math.min(lo + 1, nums.length - 1);
    return nums[lo] + (nums[hi] - nums[lo]) * (pos - lo);
  };
  return [pct(0.1), pct(0.9)];
}

function appendBarPlot(parent, o) {
  const { ox = 0, oy = 0, w, h, days } = o;
  const values = (Array.isArray(o.values) ? o.values : []).map((v) => Math.max(0, finiteNumber(v, 0)));
  const band = Array.isArray(o.band) && Number.isFinite(o.band[0]) && Number.isFinite(o.band[1]) ? o.band : null;
  const ref = o.ref != null && Number.isFinite(Number(o.ref)) ? Number(o.ref) : null;
  const left = o.left ?? 36;
  const refWidth = ref != null && o.refLabel ? Math.ceil(String(o.refLabel).length * 6.2) + 12 : 8;
  const right = o.right ?? refWidth;
  const top = o.top ?? 10;
  const bottom = days?.length ? 18 : 6;
  const pw = Math.max(20, w - left - right);
  const ph = Math.max(20, h - top - bottom);
  const n = Math.max(1, values.length);
  const peak = Math.max(0, ...values, ref || 0, band ? band[1] : 0);
  const max = Number.isFinite(o.max) && o.max > 0 ? o.max : niceMax(peak);
  const yOf = (v) => oy + top + ph - (Math.max(0, finiteNumber(v, 0)) / max) * ph;
  const bw = pw / n;
  const gap = bw > 6 ? 2 : 1;
  const fmt = o.fmt || formatNum;

  if (band && band[1] > band[0]) {
    const bandTop = yOf(band[1]);
    const bandBot = yOf(band[0]);
    const rect = svgEl("rect", {
      class: "band",
      x: (ox + left).toFixed(1),
      y: bandTop.toFixed(1),
      width: pw.toFixed(1),
      height: Math.max(1, bandBot - bandTop).toFixed(1),
    });
    rect.appendChild(svgEl("title", {}, `normal ${fmt(band[0])} to ${fmt(band[1])}`));
    parent.appendChild(rect);
  }

  const ticks = o.ticks || [0, max / 2, max];
  for (const t of ticks) {
    const ty = yOf(t);
    parent.appendChild(svgEl("line", {
      class: "grid",
      x1: (ox + left).toFixed(1),
      x2: (ox + left + pw).toFixed(1),
      y1: ty.toFixed(1),
      y2: ty.toFixed(1),
    }));
    parent.appendChild(svgEl("text", {
      class: "ax",
      x: (ox + left - 4).toFixed(1),
      y: (ty + 3.5).toFixed(1),
      "text-anchor": "end",
    }, fmt(t)));
  }

  const barW = o.slot ? Math.max(1, bw * o.slot) : Math.max(1, bw - gap);
  values.forEach((v, i) => {
    const g = svgEl("g");
    const bx = ox + left + i * bw + (bw - barW) / 2;
    const bh = (Math.max(0, v) / max) * ph;
    g.appendChild(svgEl("rect", {
      class: "hit",
      x: (ox + left + i * bw).toFixed(1),
      y: (oy + top).toFixed(1),
      width: bw.toFixed(1),
      height: ph.toFixed(1),
    }));
    g.appendChild(svgEl("rect", {
      class: o.cls ? o.cls(v, i) : "m",
      x: bx.toFixed(1),
      y: (oy + top + ph - bh).toFixed(1),
      width: barW.toFixed(1),
      height: Math.max(0, bh).toFixed(1),
    }));
    if (o.tip) g.appendChild(svgEl("title", {}, o.tip(v, i)));
    parent.appendChild(g);
  });

  if (ref != null && ref > 0) {
    const ry = yOf(ref);
    parent.appendChild(svgEl("line", {
      class: "ref",
      x1: (ox + left).toFixed(1),
      x2: (ox + left + pw).toFixed(1),
      y1: ry.toFixed(1),
      y2: ry.toFixed(1),
    }));
    if (o.refLabel) {
      parent.appendChild(svgEl("text", {
        class: "reflbl",
        x: (ox + left + pw + 4).toFixed(1),
        y: (ry + 3.5).toFixed(1),
      }, o.refLabel));
    }
  }

  if (days?.length) {
    axisX(parent, days, ox + left, bw, oy + h - 4, ox + left + pw);
  }
}

function appendLinePlot(parent, o) {
  const { ox = 0, oy = 0, w, h, days, lines } = o;
  const left = o.left ?? 36;
  const right = o.right ?? 82;
  const top = o.top ?? 10;
  const bottom = 18;
  const pw = Math.max(20, w - left - right);
  const ph = Math.max(20, h - top - bottom);
  const n = Math.max(1, days.length);
  const band = Array.isArray(o.band) && Number.isFinite(o.band[0]) && Number.isFinite(o.band[1]) ? o.band : null;
  const allVals = lines.flatMap((se) => (Array.isArray(se.values) ? se.values : []).filter((v) => typeof v === "number" && Number.isFinite(v)));
  const refVals = (o.refs || []).map((r) => r.v).filter((v) => typeof v === "number" && Number.isFinite(v));
  const peak = Math.max(0, ...allVals, ...refVals, band ? band[1] : 0);
  const max = Number.isFinite(o.max) && o.max > 0 ? o.max : niceMax(peak);
  const yOf = (v) => oy + top + ph - (Math.max(0, finiteNumber(v, 0)) / max) * ph;
  const xOf = (i) => ox + left + (n === 1 ? pw / 2 : (i / (n - 1)) * pw);
  const fmt = o.fmt || formatNum;

  if (band && band[1] > band[0]) {
    const bandTop = yOf(band[1]);
    const bandBot = yOf(band[0]);
    parent.appendChild(svgEl("rect", {
      class: "band",
      x: (ox + left).toFixed(1),
      y: bandTop.toFixed(1),
      width: pw.toFixed(1),
      height: Math.max(1, bandBot - bandTop).toFixed(1),
    }));
  }

  for (const t of [0, max / 2, max]) {
    const ty = yOf(t);
    parent.appendChild(svgEl("line", {
      class: "grid",
      x1: (ox + left).toFixed(1),
      x2: (ox + left + pw).toFixed(1),
      y1: ty.toFixed(1),
      y2: ty.toFixed(1),
    }));
    parent.appendChild(svgEl("text", {
      class: "ax",
      x: (ox + left - 4).toFixed(1),
      y: (ty + 3.5).toFixed(1),
      "text-anchor": "end",
    }, fmt(t)));
  }

  for (const r of o.refs || []) {
    const ry = yOf(r.v);
    parent.appendChild(svgEl("line", {
      class: "ref",
      x1: (ox + left).toFixed(1),
      x2: (ox + left + pw).toFixed(1),
      y1: ry.toFixed(1),
      y2: ry.toFixed(1),
    }));
    parent.appendChild(svgEl("text", {
      class: "reflbl",
      x: (ox + left + pw + 4).toFixed(1),
      y: (ry + 3.5).toFixed(1),
    }, r.label));
  }

  for (const se of lines) {
    let seg = [];
    const flush = () => {
      if (seg.length >= 2) {
        const d = seg.map(([px, py], k) => `${k ? "L" : "M"}${px.toFixed(1)} ${py.toFixed(1)}`).join("");
        parent.appendChild(svgEl("path", { class: se.cls, d }));
      } else if (seg.length === 1) {
        parent.appendChild(svgEl("circle", {
          class: se.cls === "ln2" ? "ln2-pt" : "ln-pt",
          cx: seg[0][0].toFixed(1),
          cy: seg[0][1].toFixed(1),
          r: 2.5,
        }));
      }
      seg = [];
    };
    let lastVal = null;
    se.values.forEach((v, i) => {
      if (typeof v === "number" && Number.isFinite(v)) {
        seg.push([xOf(i), yOf(v)]);
        lastVal = v;
      } else {
        flush();
      }
    });
    flush();

    if (se.dots) {
      se.values.forEach((v, i) => {
        if (typeof v === "number" && Number.isFinite(v) && se.dots(v, i)) {
          parent.appendChild(svgEl("circle", {
            class: "dot",
            cx: xOf(i).toFixed(1),
            cy: yOf(v).toFixed(1),
            r: 4,
          }));
        }
      });
    }

    if (lastVal != null) {
      const labelText = se.label ? `${se.label} ${fmt(lastVal)}` : fmt(lastVal);
      parent.appendChild(svgEl("text", {
        class: "dl",
        x: (ox + left + pw + 4).toFixed(1),
        y: (yOf(lastVal) + 3.5).toFixed(1),
      }, labelText));
    }
  }

  const bw = pw / Math.max(1, n - 1);
  days.forEach((d, i) => {
    const g = svgEl("g");
    g.appendChild(svgEl("rect", {
      class: "hit",
      x: (xOf(i) - bw / 2).toFixed(1),
      y: (oy + top).toFixed(1),
      width: bw.toFixed(1),
      height: ph.toFixed(1),
    }));
    const tipParts = lines
      .filter((se) => typeof se.values[i] === "number" && Number.isFinite(se.values[i]))
      .map((se) => `${se.label ? `${se.label} ` : ""}${fmt(se.values[i])}`);
    g.appendChild(svgEl("title", {}, `${dayLabel(d)}: ${tipParts.length ? tipParts.join(", ") : "no data"}`));
    parent.appendChild(g);
  });

  axisX(parent, days, ox + left, 0, oy + h - 4, ox + left + pw);
}

export function drawThroughput(series, width, height = 280) {
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const lineEntries = Object.entries(series?.lines ?? {});
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  if (!lineEntries.length || !dates.length) {
    const svg = makeSvg(w, height, "Throughput by line");
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No lines with throughput data yet."));
    return svg;
  }
  const cols = lineEntries.length === 1 ? 1 : (w > 700 && lineEntries.length >= 4 ? 4 : 2);
  const rows = Math.ceil(lineEntries.length / cols);
  const colGap = 12;
  const rowGap = 10;
  const headerH = 16;
  const noteH = 18;
  const cellW = Math.max(80, Math.floor((w - (cols - 1) * colGap) / cols));
  const cellH = Math.max(76, Math.floor((Math.max(finiteNumber(height, 280), rows * 92 + noteH) - noteH - (rows - 1) * rowGap) / rows));
  const totalH = rows * cellH + (rows - 1) * rowGap + noteH;
  const max = niceMax(
    Math.max(
      0,
      ...lineEntries.flatMap(([, item]) => [
        ...(Array.isArray(item?.counts) ? item.counts.map((v) => Math.max(0, finiteNumber(v, 0))) : []),
        Math.max(0, finiteNumber(item?.band?.p90, 0)),
      ]),
    ),
  );
  const svg = makeSvg(w, totalH, "Throughput by line");
  lineEntries.forEach(([lineId, item], idx) => {
    const col = idx % cols;
    const row = Math.floor(idx / cols);
    const ox = col * (cellW + colGap);
    const oy = row * (cellH + rowGap);
    const counts = Array.isArray(item?.counts) ? item.counts : dates.map(() => 0);
    const todayVal = counts.length ? counts[counts.length - 1] : 0;
    const band = item?.band && item.band.p90 > item.band.p10 ? [item.band.p10, item.band.p90] : null;
    svg.appendChild(svgEl("text", { class: "sub-title", x: ox, y: oy + 11 }, lineId));
    svg.appendChild(svgEl("text", {
      class: "sub-val",
      x: ox + cellW,
      y: oy + 11,
      "text-anchor": "end",
    }, `${todayVal} today`));
    appendBarPlot(svg, {
      ox,
      oy: oy + headerH,
      w: cellW,
      h: cellH - headerH,
      values: counts,
      days: dates,
      band,
      max,
      left: 24,
      right: 4,
      ticks: [0, max],
      tip: (v, i) => `${lineId} · ${dayLabel(dates[i])}: ${v} done`,
    });
  });
  svg.appendChild(svgEl("text", {
    class: "ax",
    x: 0,
    y: totalH - 4,
  }, `Same scale on every line, 0 to ${formatNum(max)} a day, ${dayLabel(dates[0])} to ${dayLabel(dates[dates.length - 1])}.`));
  return svg;
}

export function drawShipped(series, width, height = 240) {
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  const byDay = (Array.isArray(series?.by_day) ? series.by_day : []).filter((d) => d && typeof d === "object");
  const dates = byDay.length ? byDay.map((d) => d.day) : (Array.isArray(series?.dates) ? series.dates : []);
  const values = byDay.length ? byDay.map((d) => Math.max(0, finiteNumber(d.shipped, 0))) : (Array.isArray(series?.counts) ? series.counts.map((v) => Math.max(0, finiteNumber(v, 0))) : []);
  const failed = byDay.length ? byDay.map((d) => Math.max(0, finiteNumber(d.failed, 0))) : [];
  const svg = makeSvg(w, height, "Shipped a day");
  if (!dates.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No shipped runs in range."));
    return svg;
  }
  const band = Array.isArray(series?.band) ? series.band : computeBand(values);
  appendBarPlot(svg, {
    w,
    h: height,
    values,
    days: dates,
    band,
    tip: (v, i) => `${dayLabel(dates[i])}: ${v} shipped${failed.length ? `, ${failed[i]} failed` : ""}`,
  });
  return svg;
}

export function drawCycle(series, width, height = 240) {
  const w = Math.max(200, Math.floor(Number(width) || 400));
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const median = Array.isArray(series?.median) ? series.median : [];
  const p90 = Array.isArray(series?.p90) ? series.p90 : [];
  const svg = makeSvg(w, height, "Cycle time");
  if (!dates.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No completed tasks in range."));
    return svg;
  }
  const rawBand = series?.band;
  const band = rawBand && typeof rawBand.p10 === "number" && typeof rawBand.p90 === "number"
    ? [rawBand.p10, rawBand.p90]
    : computeBand(median);
  appendLinePlot(svg, {
    w,
    h: height,
    days: dates,
    band,
    fmt: (v) => `${formatNum(v)}h`,
    lines: [
      { values: p90, cls: "ln2", label: "p90" },
      { values: median, cls: "ln", label: "median" },
    ],
  });
  return svg;
}

export function drawFlow(series, width, height = 180) {
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  let stages = (Array.isArray(series?.flow) ? series.flow : (Array.isArray(series?.stages) ? series.stages : [])).filter((s) => s && typeof s === "object");
  if (!stages.length && Array.isArray(series?.statuses)) {
    const validStatuses = series.statuses.filter((s) => s && typeof s === "object");
    const byStatus = new Map(validStatuses.map((s) => [s.status, Math.max(0, finiteNumber(s.runs, 0))]));
    const totalRuns = validStatuses.reduce((acc, s) => acc + Math.max(0, finiteNumber(s.runs, 0)), 0);
    const pr = (byStatus.get("pr") || 0) + (byStatus.get("merged") || 0) + (byStatus.get("done") || 0);
    const merged = (byStatus.get("merged") || 0) + (byStatus.get("done") || 0);
    stages = [
      { stage: "run", count: totalRuns },
      { stage: "PR", count: pr },
      { stage: "merged", count: merged },
    ];
  }
  const rowH = 26;
  const top = 8;
  const noteH = 20;
  const h = Math.max(height, top + Math.max(1, stages.length) * rowH + noteH);
  const svg = makeSvg(w, h, "Flow, 14 days");
  if (!stages.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No flow data in range."));
    return svg;
  }
  const left = 68;
  const right = 88;
  const barArea = Math.max(40, w - left - right);
  const maxCount = Math.max(1, ...stages.map((s) => Math.max(0, finiteNumber(s.count, 0))));

  stages.forEach((stage, i) => {
    const count = Math.max(0, finiteNumber(stage.count, 0));
    const prev = i > 0 ? Math.max(0, finiteNumber(stages[i - 1].count, 0)) : 0;
    const y = top + i * rowH;
    const bw = Math.max(count > 0 ? 2 : 0, (count / maxCount) * barArea);
    const g = svgEl("g");
    g.appendChild(svgEl("text", { class: "funnel-lbl", x: 0, y: y + 15 }, String(stage.stage || "")));
    g.appendChild(svgEl("rect", {
      class: "funnel-bar",
      x: left,
      y: y + 5,
      width: bw.toFixed(1),
      height: 12,
    }));
    g.appendChild(svgEl("text", {
      class: "funnel-val",
      x: left + barArea + 8,
      y: y + 15,
    }, String(count)));
    if (i > 0 && prev > 0) {
      g.appendChild(svgEl("text", {
        class: "funnel-pct",
        x: w - 2,
        y: y + 15,
        "text-anchor": "end",
      }, `${Math.round((count / prev) * 100)}%`));
    }
    g.appendChild(svgEl("title", {}, `${stage.stage}: ${count}`));
    svg.appendChild(g);
  });

  svg.appendChild(svgEl("text", {
    class: "ax",
    x: 0,
    y: h - 4,
  }, "Last 14 days, each step as a share of the one before."));
  return svg;
}

export function drawFaults(series, width, height = 240) {
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const counts = Array.isArray(series?.counts) ? series.counts.map((v) => Math.max(0, finiteNumber(v, 0))) : [];
  const svg = makeSvg(w, height, "Faults");
  if (!dates.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No fault steps in range."));
    return svg;
  }
  const max = Math.max(4, niceMax(Math.max(0, ...counts)));
  appendBarPlot(svg, {
    w,
    h: height,
    values: counts,
    days: dates,
    max,
    ticks: [0, max / 2, max],
    slot: 0.6,
    cls: () => "mf",
    tip: (v, i) => `${dayLabel(dates[i])}: ${v} faults`,
  });
  return svg;
}

export function drawStepGrid(series, width, height = 340) {
  const w = Math.max(220, Math.floor(Number(width) || 480));
  const adwName = String(series?.adw || "feature");
  const steps = Array.isArray(series?.steps) ? series.steps : [];
  const allRuns = Array.isArray(series?.runs) ? series.runs : [];
  const runs = allRuns.slice(-12);
  const labelW = 60;
  const headH = 66;
  const noteH = 22;
  const cellH = 22;
  const cellW = steps.length ? Math.max(20, Math.min(34, Math.floor((w - labelW - 8) / steps.length))) : 28;
  const gridRows = Math.max(12, runs.length);
  const h = Math.max(height, headH + gridRows * cellH + noteH + 8);
  const svg = makeSvg(w, h, `Step grid for ${adwName}`);

  if (!steps.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, `No runs recorded for ADW ${adwName}.`));
    return svg;
  }

  steps.forEach((stepName, c) => {
    const cx = labelW + c * cellW + cellW / 2;
    const text = svgEl("text", {
      class: "sg-head",
      x: cx.toFixed(1),
      y: (headH - 6).toFixed(1),
      transform: `rotate(-90 ${cx.toFixed(1)} ${(headH - 6).toFixed(1)})`,
    }, stepName);
    text.appendChild(svgEl("title", {}, stepName));
    svg.appendChild(text);
  });

  const glyphMap = {
    ok: ["sg-cell-ok", "sg-glyph-ok", "✓"],
    fault: ["sg-cell-fault", "sg-glyph-fault", "▲"],
    "needs-you": ["sg-cell-ny", "sg-glyph-ny", "◆"],
    skipped: ["sg-cell-skip", "sg-glyph-skip", "○"],
  };

  for (let r = 0; r < 12; r += 1) {
    const run = runs[r];
    const ry = headH + r * cellH;
    svg.appendChild(svgEl("text", {
      class: "sg-run",
      x: labelW - 6,
      y: ry + 15,
      "text-anchor": "end",
    }, run ? shortRun(run.run) : "—"));
    steps.forEach((stepName, c) => {
      const cx = labelW + c * cellW;
      const cells = run?.cells;
      const rawStatus = cells && typeof cells === "object" && Object.hasOwn(cells, stepName) ? cells[stepName] : "";
      const status = run ? (rawStatus || "skipped") : "skipped";
      const [cellCls, glyphCls, glyph] = Object.hasOwn(glyphMap, status) ? glyphMap[status] : glyphMap.skipped;
      const g = svgEl("g");
      g.appendChild(svgEl("rect", {
        class: cellCls,
        x: cx,
        y: ry,
        width: cellW - 2,
        height: cellH - 2,
      }));
      g.appendChild(svgEl("text", {
        class: glyphCls,
        x: cx + (cellW - 2) / 2,
        y: ry + 14,
        "text-anchor": "middle",
      }, run ? glyph : "·"));
      g.appendChild(svgEl("title", {}, run ? `${run.run} · ${stepName}: ${status}` : `${stepName}: empty slot`));
      svg.appendChild(g);
    });
  }

  svg.appendChild(svgEl("text", {
    class: "ax",
    x: 0,
    y: headH + 12 * cellH + 16,
  }, `ADW ${adwName}, ${runs.length} of 12 run slots. ✓ ok · ▲ fault · ◆ needed you · ○ skipped.`));
  return svg;
}

function addFillPatterns(defs, prefix, count) {
  const ids = [];
  for (let i = 0; i < count; i += 1) {
    const id = `${prefix}-${i}`;
    ids.push(id);
    const kind = i % 6;
    const pat = svgEl("pattern", { id, width: 8, height: 8, patternUnits: "userSpaceOnUse" });
    if (kind === 0) {
      pat.appendChild(svgEl("rect", { class: "pat-solid", x: 0, y: 0, width: 8, height: 8 }));
    } else if (kind === 1) {
      pat.appendChild(svgEl("rect", { class: "pat-bg", x: 0, y: 0, width: 8, height: 8 }));
      pat.appendChild(svgEl("path", { class: "pat-stroke", d: "M-2 2 L2 -2 M0 8 L8 0 M6 10 L10 6" }));
    } else if (kind === 2) {
      pat.appendChild(svgEl("rect", { class: "pat-bg", x: 0, y: 0, width: 8, height: 8 }));
      pat.appendChild(svgEl("path", { class: "pat-stroke", d: "M-2 6 L2 10 M0 0 L8 8 M6 -2 L10 2" }));
    } else if (kind === 3) {
      pat.appendChild(svgEl("rect", { class: "pat-bg", x: 0, y: 0, width: 8, height: 8 }));
      pat.appendChild(svgEl("line", { class: "pat-stroke", x1: 2, y1: 0, x2: 2, y2: 8 }));
      pat.appendChild(svgEl("line", { class: "pat-stroke", x1: 6, y1: 0, x2: 6, y2: 8 }));
    } else if (kind === 4) {
      pat.appendChild(svgEl("rect", { class: "pat-bg", x: 0, y: 0, width: 8, height: 8 }));
      pat.appendChild(svgEl("circle", { class: "pat-dot", cx: 2, cy: 2, r: 1.3 }));
      pat.appendChild(svgEl("circle", { class: "pat-dot", cx: 6, cy: 6, r: 1.3 }));
    } else {
      pat.appendChild(svgEl("rect", { class: "pat-bg", x: 0, y: 0, width: 8, height: 8 }));
      pat.appendChild(svgEl("path", { class: "pat-stroke-thin", d: "M0 0 L8 8 M8 0 L0 8" }));
    }
    defs.appendChild(pat);
  }
  return ids;
}

export function drawModelMix(series, width, height = 260) {
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const models = (Array.isArray(series?.models) ? series.models : []).filter((m) => m && typeof m === "object");
  const svg = makeSvg(w, height, "Model mix");
  if (!dates.length || !models.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No model token usage in range."));
    return svg;
  }

  patternSeq += 1;
  const defs = svgEl("defs");
  const patIds = addFillPatterns(defs, `mm-${patternSeq}`, models.length);
  svg.appendChild(defs);

  const legendItems = models.map((m, idx) => ({
    name: String(m.model || "unknown"),
    total: Math.max(0, finiteNumber(m.tokens_in, 0)) + Math.max(0, finiteNumber(m.tokens_out, 0)),
    patId: patIds[idx],
    perDay: dates.map((_, dIdx) => {
      const cell = m.days?.[dIdx];
      return Math.max(0, finiteNumber(cell?.tokens_in, 0)) + Math.max(0, finiteNumber(cell?.tokens_out, 0));
    }),
  }));

  let lx = 0;
  let ly = 11;
  for (const item of legendItems) {
    const label = `${item.name} ${formatTokens(item.total)}`;
    const estW = Math.ceil(label.length * 6.4) + 22;
    if (lx > 0 && lx + estW > w) {
      lx = 0;
      ly += 16;
    }
    svg.appendChild(svgEl("rect", {
      class: "pat-swatch",
      x: lx,
      y: ly - 9,
      width: 10,
      height: 10,
      fill: `url(#${item.patId})`,
    }));
    svg.appendChild(svgEl("text", { class: "ax", x: lx + 14, y: ly }, label));
    lx += estW;
  }

  const top = ly + 12;
  const left = 42;
  const right = 8;
  const bottom = 18;
  const pw = Math.max(20, w - left - right);
  const ph = Math.max(40, height - top - bottom);
  const totals = dates.map((_, i) => legendItems.reduce((acc, m) => acc + m.perDay[i], 0));
  const max = niceMax(Math.max(0, ...totals));
  const yOf = (v) => top + ph - (Math.max(0, v) / max) * ph;
  const band = computeBand(totals);

  if (band && band[1] > band[0]) {
    svg.appendChild(svgEl("rect", {
      class: "band",
      x: left,
      y: yOf(band[1]).toFixed(1),
      width: pw.toFixed(1),
      height: Math.max(1, yOf(band[0]) - yOf(band[1])).toFixed(1),
    }));
  }

  for (const t of [0, max / 2, max]) {
    const ty = yOf(t);
    svg.appendChild(svgEl("line", { class: "grid", x1: left, x2: left + pw, y1: ty.toFixed(1), y2: ty.toFixed(1) }));
    svg.appendChild(svgEl("text", {
      class: "ax",
      x: left - 4,
      y: (ty + 3.5).toFixed(1),
      "text-anchor": "end",
    }, formatTokens(t)));
  }

  const bw = pw / Math.max(1, dates.length);
  const gap = bw > 6 ? 2 : 1;
  const barW = Math.max(1, bw - gap);

  dates.forEach((d, i) => {
    const g = svgEl("g");
    const bx = left + i * bw + (bw - barW) / 2;
    g.appendChild(svgEl("rect", {
      class: "hit",
      x: (left + i * bw).toFixed(1),
      y: top,
      width: bw.toFixed(1),
      height: ph.toFixed(1),
    }));
    let acc = 0;
    const tipLines = [];
    for (const item of legendItems) {
      const val = item.perDay[i];
      if (val <= 0) continue;
      const y1 = yOf(acc + val);
      const y0 = yOf(acc);
      g.appendChild(svgEl("rect", {
        class: "pat-bar",
        x: bx.toFixed(1),
        y: y1.toFixed(1),
        width: barW.toFixed(1),
        height: Math.max(1, y0 - y1).toFixed(1),
        fill: `url(#${item.patId})`,
      }));
      tipLines.push(`${item.name}: ${formatTokens(val)}`);
      acc += val;
    }
    g.appendChild(svgEl("title", {}, `${dayLabel(d)}: ${tipLines.length ? tipLines.join(", ") : "0 tokens"}`));
    svg.appendChild(g);
  });

  axisX(svg, dates, left, bw, height - 4, left + pw);
  return svg;
}

export function drawCost(series, width, height = 240) {
  const w = Math.max(200, Math.floor(Number(width) || 400));
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const values = Array.isArray(series?.values) ? series.values : [];
  const budget = typeof series?.budgetPerDay === "number" && series.budgetPerDay > 0 ? series.budgetPerDay : null;
  const svg = makeSvg(w, height, "Cost a day");
  if (!dates.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No cost recorded in range."));
    return svg;
  }
  const band = computeBand(values);
  appendBarPlot(svg, {
    w,
    h: height,
    values,
    days: dates,
    band,
    ref: budget,
    refLabel: budget != null ? `budget $${formatNum(budget)}` : null,
    fmt: (v) => `$${formatNum(v)}`,
    cls: (v) => (budget != null && v > budget ? "mf" : "m"),
    tip: (v, i) => `${dayLabel(dates[i])}: ${formatDollars(v)}${budget != null ? ` of ${formatDollars(budget)}` : ""}`,
  });
  return svg;
}

export function drawNeedsYou(series, width, height = 310) {
  const w = Math.max(200, Math.min(4096, Math.floor(finiteNumber(width, 400))));
  const dates = Array.isArray(series?.dates) ? series.dates : [];
  const raised = Array.isArray(series?.raisedPerDay) ? series.raisedPerDay.map((v) => Math.max(0, finiteNumber(v, 0))) : [];
  const standing = Array.isArray(series?.standingEndOfDay) ? series.standingEndOfDay : [];
  const rawBudget = finiteNumber(series?.budgetPerDay, 6);
  const budget = rawBudget > 0 ? rawBudget : 6;
  const rawLimit = finiteNumber(series?.standingLimit, 10);
  const limit = rawLimit > 0 ? rawLimit : 10;
  const rawAim = finiteNumber(series?.standingAim, 5);
  const aim = rawAim > 0 ? rawAim : 5;
  const h = Math.max(220, Math.min(4096, Math.floor(finiteNumber(height, 310))));
  const svg = makeSvg(w, h, "Needs you load");
  if (!dates.length) {
    svg.appendChild(svgEl("text", { class: "empty-msg", x: 12, y: 28 }, "No attention events in range."));
    return svg;
  }
  const headH = 14;
  const gap = 12;
  const half = Math.max(84, Math.floor((h - headH * 2 - gap) / 2));

  svg.appendChild(svgEl("text", { class: "sub-head", x: 0, y: 10 }, `Raised · budget ${budget}`));
  appendBarPlot(svg, {
    ox: 0,
    oy: headH,
    w,
    h: half,
    values: raised,
    days: dates,
    band: computeBand(raised),
    ref: budget,
    refLabel: `budget ${budget}`,
    cls: (v) => (v > budget ? "mny" : "m"),
    tip: (v, i) => `${dayLabel(dates[i])}: ${v} raised${v > budget ? ", over budget" : ""}`,
  });

  const secondY = headH + half + gap;
  svg.appendChild(svgEl("text", { class: "sub-head", x: 0, y: secondY + 10 }, `Standing · limit ${limit}`));
  appendLinePlot(svg, {
    ox: 0,
    oy: secondY + headH,
    w,
    h: half,
    days: dates,
    refs: [
      { v: limit, label: "limit" },
      { v: aim, label: "aim" },
    ],
    lines: [
      { values: standing, cls: "ln", label: "", dots: (v) => v > limit },
    ],
  });
  return svg;
}

export const CHART_DRAWERS = {
  throughput: drawThroughput,
  shipped: drawShipped,
  cycle: drawCycle,
  flow: drawFlow,
  faults: drawFaults,
  steps: drawStepGrid,
  models: drawModelMix,
  cost: drawCost,
  "needs-you": drawNeedsYou,
};

const resizeCallbacks = new WeakMap();
let sharedResizeObserver = null;

function ensureResizeObserver() {
  if (sharedResizeObserver || typeof ResizeObserver !== "function") return sharedResizeObserver;
  sharedResizeObserver = new ResizeObserver((entries) => {
    for (const entry of entries) {
      const cb = resizeCallbacks.get(entry.target);
      if (cb) cb(Math.floor(entry.contentRect.width));
    }
  });
  return sharedResizeObserver;
}

export function observeChart(element, onWidth) {
  if (!element) return () => {};
  const observer = ensureResizeObserver();
  resizeCallbacks.set(element, onWidth);
  observer?.observe(element);
  return () => {
    resizeCallbacks.delete(element);
    observer?.unobserve(element);
  };
}
