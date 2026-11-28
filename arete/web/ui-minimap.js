import { SVG_NS } from "./ui-canvas-nodes.js";

function svgEl(tag, attrs = {}) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v != null && v !== "") node.setAttribute(k, String(v));
  }
  return node;
}

export function renderMinimap(container, graph, layout, { selectedNode = "", marks = {} } = {}) {
  if (!container) return null;
  container.replaceChildren();
  const { K, pos, W, H } = layout;
  const svg = svgEl("svg", {
    viewBox: `0 0 ${W} ${H}`,
    preserveAspectRatio: "xMidYMid meet",
    role: "img",
    "aria-label": "Minimap of the whole graph",
  });

  for (const edge of graph?.edges ?? []) {
    if (edge.kind === "data") continue;
    const a = pos[edge.from];
    const b = pos[edge.to];
    if (!a || !b) continue;
    svg.appendChild(svgEl("line", {
      x1: a.x + K.NW,
      y1: a.y + 18,
      x2: b.x,
      y2: b.y + 18,
      stroke: "var(--faint)",
      "stroke-width": "1",
      "vector-effect": "non-scaling-stroke",
    }));
  }

  for (const node of graph?.nodes ?? []) {
    const p = pos[node.id];
    if (!p) continue;
    const mark = marks[node.id] ?? {};
    const focused = selectedNode === node.id;
    const fill = mark.fault ? "var(--fault)" : mark.needsYou ? "var(--accent)" : focused ? "var(--ink)" : "var(--rule-strong)";
    svg.appendChild(svgEl("rect", {
      "data-mini-node": node.id,
      x: p.x,
      y: p.y,
      width: K.NW,
      height: p.h,
      fill,
      stroke: focused ? "var(--ink)" : "var(--muted)",
      "stroke-width": "1",
      "vector-effect": "non-scaling-stroke",
    }));
  }

  const vf = svgEl("rect", {
    class: "adwvf",
    x: "0",
    y: "0",
    width: W,
    height: H,
    fill: "var(--ink)",
    "fill-opacity": "0.12",
    stroke: "var(--ink)",
    "stroke-width": "2",
    "vector-effect": "non-scaling-stroke",
  });
  svg.appendChild(vf);
  container.appendChild(svg);
  return svg;
}

export function pointInMinimap(svg, clientX, clientY, layout) {
  if (!svg) return null;
  const ctm = typeof svg.getScreenCTM === "function" ? svg.getScreenCTM() : null;
  if (ctm && typeof DOMPoint === "function") {
    try {
      const pt = new DOMPoint(clientX, clientY).matrixTransform(ctm.inverse());
      return { x: pt.x, y: pt.y };
    } catch {
      // Fallback to bounding-rect calculation below.
    }
  }
  const rect = svg.getBoundingClientRect();
  if (!rect.width || !rect.height) return null;
  const scale = Math.min(rect.width / layout.W, rect.height / layout.H);
  const drawW = layout.W * scale;
  const drawH = layout.H * scale;
  const ox = rect.left + (rect.width - drawW) / 2;
  const oy = rect.top + (rect.height - drawH) / 2;
  return {
    x: (clientX - ox) / scale,
    y: (clientY - oy) / scale,
  };
}

export function startMinimapDrag(event, mapEl, canvasView, layout) {
  const svg = mapEl?.querySelector("svg");
  const vp = canvasView?.viewport;
  if (!svg || !vp || event.button !== 0) return false;
  const start = pointInMinimap(svg, event.clientX, event.clientY, layout);
  if (!start) return false;
  const state = canvasView.state;
  const onRect = Boolean(event.target?.closest?.(".adwvf"));
  const cw = vp.clientWidth || 800;
  const ch = vp.clientHeight || 600;
  const centerX = (cw / 2 - state.x) / state.k;
  const centerY = (ch / 2 - state.y) / state.k;
  const offset = onRect ? { x: start.x - centerX, y: start.y - centerY } : { x: 0, y: 0 };

  canvasView.setMoved(true);
  if (!onRect) canvasView.centerOn(start.x, start.y, state.k, 0.25);

  const onMove = (ev) => {
    const pt = pointInMinimap(svg, ev.clientX, ev.clientY, layout);
    if (pt) canvasView.centerOn(pt.x - offset.x, pt.y - offset.y, state.k, 0.25);
  };
  const onUp = () => {
    window.removeEventListener("pointermove", onMove);
    window.removeEventListener("pointerup", onUp);
    setTimeout(() => canvasView.setMoved(false), 0);
  };
  window.addEventListener("pointermove", onMove);
  window.addEventListener("pointerup", onUp);
  return true;
}
