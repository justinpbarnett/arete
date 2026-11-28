export const SVG_NS = "http://www.w3.org/2000/svg";

export const FLOW_LABELS = Object.freeze({
  in: "▶ in",
  done: "▶ done",
  pass: "✓ pass",
  fail: "✕ fail",
  feedback: "↩ feedback",
});

const TRIGGER_GLYPHS = Object.freeze({
  manual: "◆",
  schedule: "◷",
  source: "↓",
  event: "◆",
  github: "◈",
  jira: "▤",
  log: "≡",
  command: "▸",
  webhook: "↯",
  feedback: "↩",
  interrupted: "▲",
});

export function svgEl(tag, attrs = {}, text = null) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value != null && value !== "") el.setAttribute(key, String(value));
  }
  if (text != null) el.textContent = String(text);
  return el;
}

export function canvasDims(width = globalThis.innerWidth ?? 1600) {
  const narrow = width < 1440;
  return {
    NW: narrow ? 190 : 224,
    HDR: 28,
    FLAG: 16,
    PH: 19,
    PADX: 40,
    PADY: 40,
    GAPX: narrow ? 112 : 124,
    LANE: 20,
  };
}

export function triggerGlyph(refOrKind) {
  return TRIGGER_GLYPHS[refOrKind] ?? "◆";
}

export function portTypeOf(library, typeId) {
  const list = library?.portTypes ?? [];
  return list.find((pt) => pt.id === typeId) ?? null;
}

export function stepEntryOf(library, stepId) {
  const list = library?.steps ?? [];
  return list.find((s) => s.id === stepId) ?? null;
}

export function triggerEntryOf(library, trig) {
  const list = library?.triggers ?? [];
  if (!trig) return null;
  if (trig.ref) {
    const byRef = list.find((t) => t.id === trig.ref);
    if (byRef) return byRef;
  }
  if (trig.source) {
    const bySrc = list.find((t) => t.id === trig.source);
    if (bySrc) return bySrc;
  }
  if (typeof trig.event === "string") {
    const byEv = list.find((t) => t.id === trig.event);
    if (byEv) return byEv;
  }
  const byKind = list.find((t) => t.id === trig.kind || t.kind === trig.kind);
  return byKind ?? null;
}

export function nodePorts(node, graph, library) {
  const ins = [];
  const outs = [];
  const tIn = Object.create(null);
  const tOut = Object.create(null);
  const flow = Object.create(null);

  if (node.kind === "trigger") {
    const lib = triggerEntryOf(library, node);
    outs.push("done");
    flow.done = true;
    for (const p of lib?.out ?? []) {
      const name = p.pin ?? p.name;
      if (name && !outs.includes(name)) {
        outs.push(name);
        tOut[name] = p.type;
      }
    }
    if (!lib?.out?.length && node.triggerKind === "source") {
      outs.push("task");
      tOut.task = "task";
    }
  } else if (node.kind === "finish") {
    ins.push("in");
    flow.in = true;
    if (node.when) {
      outs.push("pass");
      flow.pass = true;
    }
  } else {
    const lib = stepEntryOf(library, node.step);
    ins.push("in");
    flow.in = true;
    for (const outcome of lib?.outcomes ?? ["pass", "fail"]) {
      if (!outs.includes(outcome)) {
        outs.push(outcome);
        flow[outcome] = true;
      }
    }
    for (const p of lib?.in ?? []) {
      const name = p.pin ?? p.name;
      if (name && !ins.includes(name)) {
        ins.push(name);
        tIn[name] = p.type;
      }
    }
    for (const p of lib?.out ?? []) {
      const name = p.pin ?? p.name;
      if (name && !outs.includes(name)) {
        outs.push(name);
        tOut[name] = p.type;
      }
    }
  }

  for (const edge of graph?.edges ?? []) {
    if (edge.to === node.id && !ins.includes(edge.toPort)) {
      ins.push(edge.toPort);
      if (edge.kind !== "data") flow[edge.toPort] = true;
    }
    if (edge.from === node.id && !outs.includes(edge.fromPort)) {
      outs.push(edge.fromPort);
      if (edge.kind !== "data") flow[edge.fromPort] = true;
    }
  }

  return { ins, outs, tIn, tOut, flow };
}

export function pinText(name, typeId, isFlow, library, wired = true) {
  if (isFlow) return FLOW_LABELS[name] ?? `▶ ${name}`;
  const pt = portTypeOf(library, typeId || name);
  const dot = wired ? "●" : "○";
  if (pt) return `${dot} ${pt.glyph} ${pt.word}`;
  return `${dot} ${name}`;
}

export function pinTypeInfo(node, graph, library, port, dir) {
  const ports = nodePorts(node, graph, library);
  const isFlow = Boolean(ports.flow[port]);
  const tp = dir === "in" ? ports.tIn[port] : ports.tOut[port];
  const pt = isFlow ? { id: "flow", glyph: "▶", word: "flow" } : portTypeOf(library, tp) ?? { id: tp || "any", glyph: "·", word: tp || "value" };
  return { ports, flow: isFlow, tp: tp || (isFlow ? "flow" : ""), ty: pt };
}

export function nodeBoxPath(x, y, w, h, isTrigger) {
  if (!isTrigger) return `M${x} ${y}H${x + w}V${y + h}H${x}Z`;
  const r = 14;
  return `M${x} ${y}H${x + w - r}Q${x + w} ${y} ${x + w} ${y + r}V${y + h - r}Q${x + w} ${y + h} ${x + w - r} ${y + h}H${x}Z`;
}

export function computeGraphLayout(graph, library, marks = {}, width = globalThis.innerWidth ?? 1600) {
  const K = canvasDims(width);
  const nodes = (Array.isArray(graph?.nodes) ? graph.nodes : []).filter((n) => n && typeof n.id === "string" && n.id);
  const edges = (Array.isArray(graph?.edges) ? graph.edges : []).filter((e) => e && typeof e.id === "string" && e.id);
  const ports = Object.create(null);
  const pos = Object.create(null);
  if (!nodes.length) {
    return { K, ports, pos, route: Object.create(null), rowTop: [], rowH: [], ys: [], W: 400, H: 240 };
  }

  for (const n of nodes) {
    ports[n.id] = nodePorts(n, graph, library);
  }

  const rawX = (n) => Number.isFinite(n.x) ? n.x : 0;
  const rawY = (n) => Number.isFinite(n.y) ? n.y : 0;
  const xs = [...new Set(nodes.map(rawX))].sort((a, b) => a - b);
  let minGap = Infinity;
  for (let i = 1; i < xs.length; i += 1) {
    const d = xs[i] - xs[i - 1];
    if (d > 0) minGap = Math.min(minGap, d);
  }
  const minX = xs[0] ?? 0;
  const sx = Math.max(1, (K.NW + K.GAPX) / (Number.isFinite(minGap) ? minGap : 160));
  const ys = [...new Set(nodes.map(rawY))].sort((a, b) => a - b);

  for (const n of nodes) {
    const p = ports[n.id];
    const rows = Math.max(1, p.ins.length, p.outs.length);
    const m = marks && Object.hasOwn(marks, n.id) ? marks[n.id] : null;
    const hasFlag = Boolean(m?.fault || m?.needsYou || m?.running);
    const flag = hasFlag ? K.FLAG : 0;
    pos[n.id] = {
      x: K.PADX + (rawX(n) - minX) * sx,
      ri: ys.indexOf(rawY(n)),
      flag,
      h: K.HDR + flag + rows * K.PH + 8,
      y: 0,
    };
  }

  const rowH = ys.map((_, idx) => {
    const inRow = nodes.filter((n) => pos[n.id].ri === idx);
    return inRow.length ? Math.max(...inRow.map((n) => pos[n.id].h)) : 80;
  });

  const route = Object.create(null);
  const perRow = ys.map(() => []);
  for (const edge of edges) {
    const a = pos[edge.from];
    const b = pos[edge.to];
    if (!a || !b) continue;
    const x1 = a.x + K.NW;
    const x2 = b.x;
    const lo = Math.min(a.ri, b.ri);
    const hi = Math.max(a.ri, b.ri);
    let mode = "S";
    if (edge.kind === "retry" || x2 <= x1 + 16) {
      mode = "back";
    } else if (nodes.some((c) => c.id !== edge.from && c.id !== edge.to
      && pos[c.id].x >= x1 - 1 && pos[c.id].x + K.NW <= x2 + 1
      && pos[c.id].ri >= lo && pos[c.id].ri <= hi)) {
      mode = "under";
    }
    const row = Math.max(a.ri, b.ri);
    route[edge.id] = { mode, row, span: Math.abs(x2 - x1), lane: 0, ly: 0 };
    if (mode !== "S") perRow[row].push(edge.id);
  }

  const gapAfter = [];
  for (let i = 0; i < perRow.length; i += 1) {
    const list = perRow[i];
    list.sort((a, b) => route[a].span - route[b].span);
    list.forEach((eid, idx) => { route[eid].lane = idx; });
    gapAfter[i] = list.length ? 40 + list.length * K.LANE : 44;
  }

  const rowTop = [];
  let acc = K.PADY;
  for (let i = 0; i < ys.length; i += 1) {
    rowTop[i] = acc;
    acc += rowH[i] + gapAfter[i];
  }
  for (const n of nodes) pos[n.id].y = rowTop[pos[n.id].ri];
  for (const edge of edges) {
    const r = route[edge.id];
    if (r && r.mode !== "S") {
      r.ly = rowTop[r.row] + rowH[r.row] + 24 + r.lane * K.LANE;
    }
  }

  const maxRight = Math.max(...nodes.map((n) => pos[n.id].x)) + K.NW + K.PADX;
  return { K, ports, pos, route, rowTop, rowH, ys, W: Math.max(400, Math.round(maxRight)), H: Math.max(240, Math.round(acc)) };
}

export function pinY(layout, nodeId, index) {
  const { K, pos } = layout;
  const p = pos[nodeId];
  return p.y + K.HDR + p.flag + index * K.PH + K.PH / 2;
}

export function renderNodesLayer(graph, layout, library, { selectedNode = "", selectedPin = null, marks = {} } = {}) {
  const { K, ports, pos } = layout;
  const group = svgEl("g", { class: "adw-nodes-layer" });
  const wired = new Set();
  for (const edge of graph?.edges ?? []) {
    if (!edge) continue;
    wired.add(`i:${edge.to}:${edge.toPort}`);
    wired.add(`o:${edge.from}:${edge.fromPort}`);
  }

  const geoNodes = Object.create(null);
  let left = Infinity;
  let top = Infinity;
  let bottom = 0;

  for (const node of graph?.nodes ?? []) {
    if (!node || typeof node.id !== "string") continue;
    const p = pos[node.id];
    const P = ports[node.id];
    if (!p || !P) continue;
    geoNodes[node.id] = [p.x, p.y, K.NW, p.h];
    left = Math.min(left, p.x);
    top = Math.min(top, p.y);
    bottom = Math.max(bottom, p.y + p.h);

    const isTrigger = node.kind === "trigger";
    const isFinish = node.kind === "finish";
    const lib = isTrigger ? triggerEntryOf(library, node) : stepEntryOf(library, node.step);
    const mark = marks && Object.hasOwn(marks, node.id) ? marks[node.id] : {};
    const focused = selectedNode === node.id;

    const nodeEl = svgEl("g", {
      class: "adwn",
      "data-act": "adwnode",
      "data-node": node.id,
    });
    const kw = isTrigger ? "" : isFinish ? "end" : (lib?.kind ?? "step");
    nodeEl.appendChild(svgEl("title", {}, `${node.label} · ${isTrigger ? "trigger" : isFinish ? "end" : `step ${kw}`}`));

    if (focused) {
      nodeEl.appendChild(svgEl("path", {
        d: nodeBoxPath(p.x - 5, p.y - 5, K.NW + 10, p.h + 10, isTrigger),
        fill: "none",
        stroke: "var(--ink)",
        "stroke-width": "2.4",
      }));
    }

    const boxD = nodeBoxPath(p.x, p.y, K.NW, p.h, isTrigger);
    nodeEl.appendChild(svgEl("path", { d: boxD, fill: "var(--panel)" }));

    if (isTrigger) {
      nodeEl.appendChild(svgEl("path", {
        d: `M${p.x} ${p.y}H${p.x + K.NW - 14}Q${p.x + K.NW} ${p.y} ${p.x + K.NW} ${p.y + 14}V${p.y + K.HDR}H${p.x}Z`,
        fill: "var(--selected)",
      }));
      nodeEl.appendChild(svgEl("rect", {
        x: p.x,
        y: p.y,
        width: 5,
        height: K.HDR,
        fill: "var(--ink)",
      }));
    } else {
      nodeEl.appendChild(svgEl("rect", {
        x: p.x,
        y: p.y,
        width: K.NW,
        height: K.HDR,
        fill: "var(--raised)",
      }));
    }

    const stroke = mark.fault ? "var(--fault)" : mark.needsYou ? "var(--accent)" : "var(--rule-strong)";
    nodeEl.appendChild(svgEl("path", {
      d: boxD,
      fill: "none",
      stroke,
      "stroke-width": mark.fault || mark.needsYou ? "2" : "1.2",
    }));
    nodeEl.appendChild(svgEl("line", {
      x1: p.x,
      x2: p.x + K.NW,
      y1: p.y + K.HDR,
      y2: p.y + K.HDR,
      stroke: "var(--rule-strong)",
    }));

    const titleRaw = isTrigger ? `◆ ON ${String(node.label ?? node.id ?? "")}` : String(node.label ?? node.id ?? "");
    const maxChars = Math.max(8, Math.floor((K.NW - 28 - kw.length * 6.8) / (isTrigger ? 6.6 : 7.4)));
    const title = titleRaw.length > maxChars ? `${titleRaw.slice(0, maxChars - 1)}…` : titleRaw;
    nodeEl.appendChild(svgEl("text", {
      x: p.x + (isTrigger ? 14 : 12),
      y: p.y + 18,
      class: isTrigger ? "adw-node-title-trig" : "adw-node-title",
    }, title));

    if (kw) {
      nodeEl.appendChild(svgEl("text", {
        x: p.x + K.NW - (mark.running ? 20 : 10),
        y: p.y + 18,
        "text-anchor": "end",
        class: "adw-node-kind",
      }, kw));
    }

    if (mark.running) {
      nodeEl.appendChild(svgEl("circle", {
        class: "adw-run-dot",
        cx: p.x + K.NW - 10,
        cy: p.y + 14,
        r: 4,
        fill: "var(--ink)",
      }));
    }

    if (mark.fault) {
      const label = typeof mark.fault === "string" && mark.fault !== "fault" ? `▲ fault · ${mark.fault}` : "▲ fault";
      nodeEl.appendChild(svgEl("text", {
        x: p.x + 12,
        y: p.y + K.HDR + 12,
        class: "adw-flag-fault",
      }, label));
    } else if (mark.needsYou) {
      const label = typeof mark.needsYou === "string" ? `◆ needs you · ${mark.needsYou}` : "◆ needs you";
      nodeEl.appendChild(svgEl("text", {
        x: p.x + 12,
        y: p.y + K.HDR + 12,
        class: "adw-flag-needs",
      }, label));
    } else if (mark.running) {
      const label = typeof mark.running === "string" ? `● running · ${mark.running}` : "● running";
      nodeEl.appendChild(svgEl("text", {
        x: p.x + 12,
        y: p.y + K.HDR + 12,
        class: "adw-flag-run",
      }, label));
    }

    const fixedInputs = node.inputs ?? {};
    const buildPin = (side, portName, idx) => {
      const isLeft = side === "in";
      const isFlow = Boolean(P.flow[portName]);
      const tp = isLeft ? P.tIn[portName] : P.tOut[portName];
      const isWired = wired.has(`${isLeft ? "i" : "o"}:${node.id}:${portName}`);
      const px = isLeft ? p.x : p.x + K.NW;
      const py = pinY(layout, node.id, idx);
      const pid = `${node.id}:${portName}:${side}`;
      const chosen = Boolean(selectedPin && selectedPin.node === node.id && selectedPin.port === portName && (!selectedPin.dir || selectedPin.dir === side));

      const pinEl = svgEl("g", {
        class: "adwpin",
        "data-act": "adwpin",
        "data-pin": pid,
        "data-px": px,
        "data-py": py,
        "data-wired": isWired ? "1" : "0",
      });

      const labelText = pinText(portName, tp, isFlow, library, isWired);
      const fixedVal = isLeft && !isFlow && Object.hasOwn(fixedInputs, portName) && portName !== "prompt" && portName !== "tries"
        ? fixedInputs[portName] : null;
      const fixedStr = fixedVal != null && fixedVal !== "" ? String(fixedVal) : "";
      const hitW = Math.min(K.NW - 20, 24 + labelText.length * 7.2 + (fixedStr ? fixedStr.length * 6.6 + 16 : 0));

      pinEl.appendChild(svgEl("rect", {
        x: isLeft ? p.x - 8 : p.x + K.NW - hitW + 8,
        y: py - K.PH / 2,
        width: hitW,
        height: K.PH,
        fill: "transparent",
      }));

      if (chosen) {
        pinEl.appendChild(svgEl("circle", {
          cx: px,
          cy: py,
          r: 9,
          fill: "none",
          stroke: "var(--ink)",
          "stroke-width": "2",
        }));
      }

      if (isFlow) {
        pinEl.appendChild(svgEl("path", {
          d: `M${px - 5} ${py - 5}L${px + 5} ${py}L${px - 5} ${py + 5}Z`,
          fill: isWired ? "var(--ink-2)" : "var(--panel)",
          stroke: "var(--ink-2)",
          "stroke-width": "1.4",
        }));
      } else {
        pinEl.appendChild(svgEl("circle", {
          cx: px,
          cy: py,
          r: 4.5,
          fill: isWired ? "var(--ink-2)" : "var(--panel)",
          stroke: "var(--ink-2)",
          "stroke-width": "1.4",
        }));
      }

      pinEl.appendChild(svgEl("text", {
        x: isLeft ? p.x + 12 : p.x + K.NW - 12,
        y: py + 4,
        "text-anchor": isLeft ? "start" : "end",
        class: "adw-pin-text",
      }, labelText));

      if (fixedStr) {
        const chipW = Math.min(84, fixedStr.length * 6.6 + 10);
        const chipX = Math.min(p.x + K.NW - chipW - 8, p.x + 14 + labelText.length * 6.8 + 6);
        const shown = fixedStr.length > 11 ? `${fixedStr.slice(0, 10)}…` : fixedStr;
        pinEl.appendChild(svgEl("rect", {
          x: chipX.toFixed(1),
          y: py - 7,
          width: chipW.toFixed(1),
          height: 14,
          fill: "var(--raised)",
          stroke: "var(--rule-strong)",
        }));
        pinEl.appendChild(svgEl("text", {
          x: (chipX + chipW / 2).toFixed(1),
          y: py + 4,
          "text-anchor": "middle",
          class: "adw-pin-chip-text",
        }, shown));
      }

      pinEl.appendChild(svgEl("title", {}, `${portName} · ${isLeft ? "input" : "output"}${tp ? ` · ${tp}` : ""}`));
      return pinEl;
    };

    P.ins.forEach((name, idx) => nodeEl.appendChild(buildPin("in", name, idx)));
    P.outs.forEach((name, idx) => nodeEl.appendChild(buildPin("out", name, idx)));
    group.appendChild(nodeEl);
  }

  return {
    element: group,
    geo: {
      W: layout.W,
      H: layout.H,
      nodes: geoNodes,
      left: Number.isFinite(left) ? left : 0,
      top: Number.isFinite(top) ? top : 0,
      bottom,
    },
  };
}
