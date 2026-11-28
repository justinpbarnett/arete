import { h } from "./vendor-preact.js";
import { SVG_NS, pinY, portTypeOf } from "./ui-canvas-nodes.js";

export const WIRE_STYLES = Object.freeze({
  pass: { dash: "", stroke: "var(--muted)", width: 2.4, cap: "butt" },
  fail: { dash: "10 6", stroke: "var(--muted)", width: 2.4, cap: "butt" },
  retry: { dash: "0.1 6", stroke: "var(--muted)", width: 3, cap: "round" },
  data: { dash: "", stroke: "var(--faint)", width: 1.2, cap: "butt" },
});

function el(tag, attrs = {}, text = null) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v != null && v !== "") node.setAttribute(k, String(v));
  }
  if (text != null) node.textContent = String(text);
  return node;
}

function fmt(n) {
  return Number(n).toFixed(1);
}

export function wireGeometry(edge, layout) {
  const { K, pos, ports, route } = layout;
  const a = pos[edge.from];
  const b = pos[edge.to];
  const r = route[edge.id];
  if (!a || !b || !r) return null;
  const oi = Math.max(0, (ports[edge.from]?.outs ?? []).indexOf(edge.fromPort));
  const ii = Math.max(0, (ports[edge.to]?.ins ?? []).indexOf(edge.toPort));
  const x1 = a.x + K.NW;
  const y1 = pinY(layout, edge.from, oi);
  const x2 = b.x;
  const y2 = pinY(layout, edge.to, ii);

  if (r.mode === "S") {
    const dx = Math.min(150, Math.max(36, (x2 - x1) * 0.5));
    const c = [[x1, y1], [x1 + dx, y1], [x2 - dx, y2], [x2, y2]];
    const at = (t) => {
      const u = 1 - t;
      return {
        x: u * u * u * c[0][0] + 3 * u * u * t * c[1][0] + 3 * u * t * t * c[2][0] + t * t * t * c[3][0],
        y: u * u * u * c[0][1] + 3 * u * u * t * c[1][1] + 3 * u * t * t * c[2][1] + t * t * t * c[3][1],
      };
    };
    return {
      d: `M${fmt(x1)} ${fmt(y1)} C${fmt(x1 + dx)} ${fmt(y1)} ${fmt(x2 - dx)} ${fmt(y2)} ${fmt(x2)} ${fmt(y2)}`,
      at,
      lane: false,
      mid: [(x1 + x2) / 2, (y1 + y2) / 2],
    };
  }

  const ly = r.ly;
  const ln = r.lane || 0;
  const ox = 30 + ln * 7;
  if (r.mode === "under") {
    const xa = x1 + 44 + ln * 6;
    const xb = x2 - 44 - ln * 6;
    return {
      d: `M${fmt(x1)} ${fmt(y1)} C${fmt(x1 + ox)} ${fmt(y1)} ${fmt(x1 + ox)} ${fmt(ly)} ${fmt(xa)} ${fmt(ly)} L${fmt(xb)} ${fmt(ly)} C${fmt(x2 - ox)} ${fmt(ly)} ${fmt(x2 - ox)} ${fmt(y2)} ${fmt(x2)} ${fmt(y2)}`,
      lane: true,
      lo: Math.min(xa, xb),
      hi: Math.max(xa, xb),
      ly,
      mid: [(xa + xb) / 2, ly],
    };
  }

  return {
    d: `M${fmt(x1)} ${fmt(y1)} C${fmt(x1 + 20)} ${fmt(y1)} ${fmt(x1 + 20)} ${fmt(ly)} ${fmt(x1)} ${fmt(ly)} L${fmt(x2)} ${fmt(ly)} C${fmt(x2 - 20)} ${fmt(ly)} ${fmt(x2 - 20)} ${fmt(y2)} ${fmt(x2)} ${fmt(y2)}`,
    lane: true,
    back: true,
    lo: Math.min(x1, x2),
    hi: Math.max(x1, x2),
    ly,
    mid: [(x1 + x2) / 2, ly],
  };
}

export function retryLabelText(edge) {
  if (edge.label) return edge.label;
  if (typeof edge.triesCount === "number" && edge.triesCount >= 1) {
    return `up to ${edge.triesCount} ${edge.triesCount === 1 ? "try" : "tries"}`;
  }
  return "up to 3 tries";
}

function wireLabelText(edge, layout, library, touched) {
  if (edge.kind === "fail") {
    return edge.label ? `✕ fail · ${edge.label}` : "✕ fail";
  }
  if (edge.kind === "retry") {
    const suffix = retryLabelText(edge);
    return suffix.includes("retry") ? suffix : `↺ retry · ${suffix}`;
  }
  if (edge.kind === "pass") {
    return edge.label || "";
  }
  if (edge.kind === "data") {
    const tp = layout.ports[edge.from]?.tOut?.[edge.fromPort] ?? edge.fromPort;
    const pt = portTypeOf(library, tp);
    const label = pt ? `${pt.glyph} ${pt.word}` : `· ${edge.fromPort}`;
    if (touched || layout.route[edge.id]?.mode !== "S") return label;
    return pt ? pt.glyph : label;
  }
  return "";
}

function wrapText(text, maxCols) {
  const words = String(text).split(/\s+/).filter(Boolean);
  const lines = [];
  let cur = "";
  for (const word of words) {
    if (cur && `${cur} ${word}`.length > maxCols) {
      lines.push(cur);
      cur = word;
    } else {
      cur = cur ? `${cur} ${word}` : word;
    }
  }
  if (cur) lines.push(cur);
  return lines.length ? lines : [text];
}

function collides(rect, list) {
  return list.some((o) => Math.abs(o.x - rect.x) < (o.w + rect.w) / 2 + 2
    && Math.abs(o.y - rect.y) < (o.h + rect.h) / 2 + 2);
}

export function renderWiresLayer(graph, layout, library, { selectedNode = "", selectedWire = "" } = {}) {
  const { K, pos, route } = layout;
  const wiresGroup = el("g", { class: "adw-wires-layer" });
  const hitsGroup = el("g", { class: "adw-hits-layer" });
  const labelsGroup = el("g", { class: "adw-labels-layer" });
  const edges = (Array.isArray(graph?.edges) ? graph.edges : []).filter(Boolean);
  const ordered = [
    ...edges.filter((e) => e.kind === "data"),
    ...edges.filter((e) => e.kind === "pass"),
    ...edges.filter((e) => e.kind !== "data" && e.kind !== "pass"),
  ].filter((e) => route[e.id]);

  const nodeBoxes = (graph?.nodes ?? [])
    .filter((n) => n && pos[n.id])
    .map((n) => {
      const p = pos[n.id];
      return { x: p.x + K.NW / 2, y: p.y + p.h / 2, w: K.NW + 12, h: p.h + 6 };
    });

  const wireMids = Object.create(null);
  const records = [];
  const CW = 6.6;
  const TH = 13;

  for (const edge of ordered) {
    const geom = wireGeometry(edge, layout);
    if (!geom) continue;
    wireMids[edge.id] = geom.mid;
    const style = WIRE_STYLES[edge.kind] ?? WIRE_STYLES.pass;
    const touched = Boolean(selectedNode && (edge.from === selectedNode || edge.to === selectedNode));
    const chosen = selectedWire === edge.id;
    const width = chosen ? style.width + 2.2 : touched ? style.width + 0.8 : style.width;

    const path = el("path", {
      "data-w": edge.id,
      "data-kind": edge.kind,
      d: geom.d,
      fill: "none",
      stroke: touched || chosen ? "var(--ink)" : style.stroke,
      "stroke-width": width,
      "stroke-linecap": style.cap,
      "stroke-dasharray": style.dash || null,
    });
    path.appendChild(el("title", {}, `${edge.kind} wire ${edge.from}.${edge.fromPort} to ${edge.to}.${edge.toPort}`));
    wiresGroup.appendChild(path);

    hitsGroup.appendChild(el("path", {
      class: "adwwire",
      d: geom.d,
      fill: "none",
      stroke: "transparent",
      "stroke-width": "14",
      "data-act": "adwwire",
      "data-wire": edge.id,
    }));

    const text = wireLabelText(edge, layout, library, touched || chosen);
    if (!text) continue;
    const lines = geom.lane ? [text] : wrapText(text, Math.max(8, Math.floor((K.GAPX - 18) / CW)));
    const tw = Math.max(...lines.map((line) => line.length)) * CW + 10;
    const th = lines.length * TH + 4;
    records.push({ edge, geom, lines, tw, th, active: touched || chosen, pick: null });
  }

  const placed = [];
  const laneRecords = records.filter((r) => r.geom.lane).sort((a, b) => a.geom.ly - b.geom.ly);
  for (const r of laneRecords) {
    r.pick = { x: (r.geom.lo + r.geom.hi) / 2, y: r.geom.ly };
    for (let step = 0; step < 8; step += 1) {
      if (!collides({ ...r.pick, w: r.tw, h: r.th }, placed) && !collides({ ...r.pick, w: r.tw, h: r.th }, nodeBoxes)) {
        break;
      }
      r.pick = { x: r.pick.x, y: r.pick.y + 14 };
    }
    placed.push({ x: r.pick.x, y: r.pick.y, w: r.tw, h: r.th });
  }

  for (const r of records.filter((rec) => !rec.geom.lane)) {
    const cands = [0.5, 0.4, 0.6, 0.3, 0.7, 0.22, 0.78].map((t) => r.geom.at(t));
    let pick = cands.find((c) => !collides({ ...c, w: r.tw, h: r.th }, placed) && !collides({ ...c, w: r.tw, h: r.th }, nodeBoxes));
    if (!pick) pick = cands.find((c) => !collides({ ...c, w: r.tw, h: r.th }, placed)) ?? cands[0];
    for (let step = 1; collides({ ...pick, w: r.tw, h: r.th }, placed) && step < 8; step += 1) {
      pick = { x: cands[0].x, y: cands[0].y + (step % 2 ? 1 : -1) * Math.ceil(step / 2) * (r.th + 3) };
    }
    r.pick = pick;
    placed.push({ x: pick.x, y: pick.y, w: r.tw, h: r.th });
  }

  for (const r of records) {
    const { pick, tw, th, lines, active, edge } = r;
    const chip = el("g", {
      class: "adwlbl",
      "data-act": "adwwire",
      "data-wire": edge.id,
    });
    chip.appendChild(el("rect", {
      x: fmt(pick.x - tw / 2),
      y: fmt(pick.y - th / 2),
      width: fmt(tw),
      height: fmt(th),
      fill: "var(--panel)",
      stroke: active ? "var(--ink)" : "var(--rule-strong)",
    }));
    lines.forEach((line, idx) => {
      chip.appendChild(el("text", {
        x: fmt(pick.x),
        y: fmt(pick.y - th / 2 + 12 + idx * TH),
        "text-anchor": "middle",
        class: active ? "adw-wire-lbl-text on" : "adw-wire-lbl-text",
      }, line));
    });
    labelsGroup.appendChild(chip);
  }

  return { wiresGroup, hitsGroup, labelsGroup, wireMids };
}

function legendLine(kind) {
  const s = WIRE_STYLES[kind];
  return h("svg", { width: "36", height: "8", "aria-hidden": "true" },
    h("line", {
      x1: "2",
      y1: "4",
      x2: "34",
      y2: "4",
      stroke: s.stroke,
      "stroke-width": String(s.width),
      "stroke-linecap": s.cap,
      "stroke-dasharray": s.dash || undefined,
    }));
}

export function CanvasLegend() {
  return h("div", { class: "adwleg", "aria-label": "Canvas legend" },
    h("span", null, legendLine("pass"), "pass"),
    h("span", null, legendLine("fail"), "fail"),
    h("span", null, legendLine("retry"), "retry"),
    h("span", null, legendLine("data"), "data"),
    h("span", { class: "lgx" },
      h("svg", { width: "12", height: "12", "aria-hidden": "true" },
        h("path", { d: "M1 1L11 6L1 11Z", fill: "none", stroke: "var(--ink-2)", "stroke-width": "1.4" })),
      "flow pin"),
    h("span", { class: "lgx" },
      h("svg", { width: "12", height: "12", "aria-hidden": "true" },
        h("circle", { cx: "6", cy: "6", r: "4.5", fill: "none", stroke: "var(--ink-2)", "stroke-width": "1.4" })),
      "data pin"),
    h("span", { class: "adw-leg-needs" }, "◆ needs you"),
    h("span", { class: "adw-leg-fault" }, "▲ fault"),
    h("span", { class: "lgx" }, "● running"),
    h("span", { class: "lgx" }, "▭ selected"));
}
