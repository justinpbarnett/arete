import { SVG_NS, nodePorts, pinTypeInfo, stepEntryOf, triggerEntryOf } from "./ui-canvas-nodes.js";
import { openPinPicker, openStepPicker, openTriggerPicker } from "./ui-adws-pickers.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";

const DRAFT_SUFFIX = "/draft";
const CHECK_SUFFIX = "/check";

function svgNode(tag, attrs = {}) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v != null && v !== "") el.setAttribute(k, String(v));
  }
  return el;
}

export function edgeIdOf(from, fromPort, to, toPort, existing = new Set()) {
  const base = toPort === "in" ? `${from}_${fromPort}_${to}` : `${from}_${fromPort}_${to}_${toPort}`;
  if (!existing.has(base)) return base;
  let k = 2;
  while (existing.has(`${base}_${k}`)) k += 1;
  return `${base}_${k}`;
}

export function pinSide(graph, library, pinId) {
  const parts = String(pinId ?? "").split(":");
  if (parts.length < 3) return null;
  const [nid, port, dir] = parts;
  const node = (graph?.nodes ?? []).find((n) => n.id === nid);
  if (!node) return null;
  const info = pinTypeInfo(node, graph, library, port, dir);
  return { nid, port, dir, node, flow: info.flow, tp: info.tp, ty: info.ty, pid: `${nid}:${port}:${dir}` };
}

export function pinsCompatible(a, b) {
  if (!a || !b) return false;
  if (a.dir === b.dir || a.nid === b.nid) return false;
  if (a.flow !== b.flow) return false;
  if (a.flow) return true;
  if (!a.tp || !b.tp) return false;
  return a.tp === b.tp || a.tp === "any" || b.tp === "any";
}

export function whyIncompatible(src, dst) {
  if (!src || !dst) return "Cannot wire these pins";
  if (dst.dir === src.dir) return src.dir === "out" ? "An output wires to an input" : "An input wires to an output";
  if (dst.nid === src.nid) return "A step does not wire to itself";
  const word = src.flow ? "flow" : `a ${src.ty.word}`;
  return `${dst.flow ? `flow ${dst.port}` : dst.port} does not take ${word}`;
}

export function compatiblePinCandidates(graph, library, selectedPin) {
  const me = pinSide(graph, library, selectedPin);
  if (!me) return [];
  const want = me.dir === "out" ? "in" : "out";
  const out = [];
  for (const node of graph?.nodes ?? []) {
    if (node.id === me.nid) continue;
    const ports = nodePorts(node, graph, library);
    for (const port of want === "in" ? ports.ins : ports.outs) {
      const other = pinSide(graph, library, `${node.id}:${port}:${want}`);
      if (!other || !pinsCompatible(me, other)) continue;
      const from = me.dir === "out" ? me : other;
      const to = me.dir === "out" ? other : me;
      const exists = (graph?.edges ?? []).some(
        (e) => e.from === from.nid && e.fromPort === from.port && e.to === to.nid && e.toPort === to.port,
      );
      if (exists) continue;
      out.push({
        id: other.pid,
        nodeId: node.id,
        nodeLabel: node.label,
        port,
        dir: want,
        label: `${node.id}.${port}`,
        glyph: other.ty.glyph || "○",
        typeWord: other.ty.word,
        from,
        to,
      });
    }
  }
  return out;
}

export function extractCheckFindings(report) {
  const findings = [];
  const pinIds = [];
  const nodeIds = new Set();
  for (const stage of report?.stages ?? []) {
    for (const item of stage?.findings ?? []) {
      findings.push(item);
      if (item?.node) {
        nodeIds.add(item.node);
        pinIds.push(item.pin ? `${item.node}.${item.pin}` : item.node);
      }
    }
    if (!stage?.ok && Array.isArray(stage?.problems) && !stage?.findings?.length) {
      for (const msg of stage.problems) findings.push({ message: msg });
    }
  }
  return {
    ok: Boolean(report?.ok),
    findings,
    pinIds: [...new Set(pinIds)],
    nodeIds: [...nodeIds],
    summary: findings.map((f) => f.message).filter(Boolean).join("; "),
  };
}

export function formatCheckNotice(report) {
  const parsed = extractCheckFindings(report);
  if (parsed.ok) return "";
  if (parsed.pinIds.length) {
    return `Check flagged pins: ${parsed.pinIds.join(", ")}`;
  }
  return parsed.summary || "Graph check failed";
}

export async function saveAndCheckDraft({ adwName, body, baseVersion, why = "" }) {
  const base = `/api/v1/config/adw/${encodeURIComponent(adwName)}`;
  const draftReq = prepareWrite(`${base}${DRAFT_SUFFIX}`, { body, why }, { version: baseVersion }, { method: "PUT" });
  const draftRes = await sendWrite(draftReq);
  const draft = draftRes?.draft ?? null;
  let report = draftRes?.report ?? null;
  try {
    const checkPayload = draft?.id ? { draft: draft.id } : { body };
    const checkReq = prepareWrite(`${base}${CHECK_SUFFIX}`, checkPayload, null, { method: "POST" });
    const checkRes = await sendWrite(checkReq);
    if (checkRes?.report) report = checkRes.report;
  } catch {
    // Keep draft report if recheck fails transiently.
  }
  return { draft, report };
}

export function findFreeSpot(graph, anchorNode = null) {
  const nodes = graph?.nodes ?? [];
  const stepX = 160;
  const stepY = 120;
  const baseX = anchorNode ? Math.round((anchorNode.x ?? 0) + stepX) : Math.round((nodes.reduce((m, n) => Math.max(m, n.x ?? 0), 0)) + stepX);
  let x = baseX;
  let y = anchorNode ? Math.round(anchorNode.y ?? 0) : 0;
  const occupied = (cx, cy) => nodes.some((n) => Math.abs((n.x ?? 0) - cx) < 120 && Math.abs((n.y ?? 0) - cy) < 80);
  for (let attempt = 0; attempt < 40; attempt += 1) {
    if (!occupied(x, y)) return { x, y };
    y += stepY;
    if (attempt % 4 === 3) {
      x += stepX;
      y = anchorNode ? Math.round(anchorNode.y ?? 0) : 0;
    }
  }
  return { x, y };
}

export function dropSpotToGraphCoords(graph, layout, gx, gy) {
  const nodes = graph?.nodes ?? [];
  const K = layout.K;
  if (!nodes.length) return { x: 160, y: 0 };
  const cols = [];
  for (const n of nodes) {
    const px = layout.pos[n.id]?.x ?? 0;
    if (!cols.some((c) => c.x === n.x)) cols.push({ x: Math.round(n.x ?? 0), px });
  }
  cols.sort((a, b) => a.px - b.px);
  let col = cols.reduce((best, cur) => Math.abs(cur.px + K.NW / 2 - gx) < Math.abs(best.px + K.NW / 2 - gx) ? cur : best, cols[0]);
  const last = cols[cols.length - 1];
  if (gx > last.px + K.NW + K.GAPX / 2) {
    col = { x: last.x + 160, px: last.px + K.NW + K.GAPX };
  }
  let y = 0;
  if (layout.rowTop.length) {
    const lastIdx = layout.rowTop.length - 1;
    const bottom = layout.rowTop[lastIdx] + layout.rowH[lastIdx];
    if (gy > bottom + 10) {
      y = Math.round(Math.max(...layout.ys) + 120);
    } else {
      let ri = 0;
      layout.rowTop.forEach((top, i) => { if (gy >= top - 20) ri = i; });
      y = Math.round(layout.ys[ri] ?? 0);
    }
  }
  while (nodes.some((n) => Math.round(n.x ?? 0) === col.x && Math.round(n.y ?? 0) === y)) {
    y += 120;
  }
  return { x: col.x, y };
}

function uniqueId(base, existingSet) {
  const clean = String(base || "node").replace(/[^A-Za-z0-9_-]/g, "_") || "node";
  if (!existingSet.has(clean)) return clean;
  let k = 2;
  while (existingSet.has(`${clean}_${k}`)) k += 1;
  return `${clean}_${k}`;
}

export function createGraphEditor(ctx) {
  let wrongState = null;

  function clearWrong() {
    if (!wrongState) return;
    const cur = wrongState;
    wrongState = null;
    for (const r of cur.rings) r.remove();
    cur.banner?.remove();
    cur.svg?.classList.remove("wiring");
    cur.svg?.querySelectorAll(".ok, .dim").forEach((el) => el.classList.remove("ok", "dim"));
  }

  async function commitMutation(nextGraph, { why, label, selectHash = "", prevGraph = null, prevHash = "" }) {
    const adwName = ctx.adwName();
    const baseVersion = ctx.baseVersion();
    const before = prevGraph ?? ctx.cloneGraph();
    const beforeHash = prevHash || globalThis.location?.hash || "";
    const body = ctx.serialize(nextGraph);
    try {
      const { draft, report } = await saveAndCheckDraft({ adwName, body, baseVersion, why });
      staleWrite.value = "";
      ctx.applyDraftResult({ graph: nextGraph, draft, report });
      const checkMsg = report && !report.ok ? formatCheckNotice(report) : "";
      if (selectHash && globalThis.location) globalThis.location.hash = selectHash;
      pushUndo({
        label,
        inverse: async () => {
          const restoredBody = ctx.serialize(before);
          const restored = await saveAndCheckDraft({
            adwName,
            body: restoredBody,
            baseVersion: ctx.baseVersion(),
            why: `undo ${why}`,
          });
          ctx.applyDraftResult({ graph: before, draft: restored.draft, report: restored.report });
          if (beforeHash && globalThis.location) globalThis.location.hash = beforeHash;
        },
      });
      if (checkMsg) {
        notice.value = `${label} · ${checkMsg}`;
      } else {
        succeeded(label, true);
      }
      return { ok: true, draft, report };
    } catch (error) {
      if (error?.conflict) {
        const latest = error.current?.version;
        staleWrite.value = latest != null
          ? `This ADW moved to v${latest}. Review the latest version before editing.`
          : "This ADW changed on the server. Review the latest version before editing.";
        notice.value = staleWrite.value;
        return { ok: false, conflict: true, error };
      }
      failed(error);
      return { ok: false, error };
    }
  }

  async function addWire(outSide, inSide, liftedEdge = null) {
    const graph = ctx.cloneGraph();
    const duplicate = graph.edges.some(
      (e) => e.from === outSide.nid && e.fromPort === outSide.port
        && e.to === inSide.nid && e.toPort === inSide.port
        && (!liftedEdge || e.id !== liftedEdge.id),
    );
    if (duplicate) {
      notice.value = "Already wired";
      return { ok: false, duplicate: true };
    }
    const kind = outSide.flow ? (outSide.port === "fail" || outSide.port === "feedback" ? "fail" : "pass") : "data";
    const dropIds = new Set();
    if (kind === "data") {
      for (const e of graph.edges) {
        if (e.kind === "data" && e.to === inSide.nid && e.toPort === inSide.port) dropIds.add(e.id);
      }
    }
    if (liftedEdge) dropIds.add(liftedEdge.id);
    graph.edges = graph.edges.filter((e) => !dropIds.has(e.id));
    const existingIds = new Set(graph.edges.map((e) => e.id));
    const id = edgeIdOf(outSide.nid, outSide.port, inSide.nid, inSide.port, existingIds);
    graph.edges.push({
      id,
      from: outSide.nid,
      fromPort: outSide.port,
      to: inSide.nid,
      toPort: inSide.port,
      kind,
      label: "",
    });
    const label = `Wired ${outSide.nid}.${outSide.port} to ${inSide.nid}.${inSide.port}`;
    return commitMutation(graph, {
      why: label,
      label,
      selectHash: `#adws/${encodeURIComponent(ctx.adwName())}/wire/${encodeURIComponent(id)}`,
    });
  }

  async function removeWire(edgeId) {
    const graph = ctx.cloneGraph();
    const edge = graph.edges.find((e) => e.id === edgeId);
    if (!edge) return { ok: false };
    graph.edges = graph.edges.filter((e) => e.id !== edgeId);
    const label = `Removed wire ${edge.from}.${edge.fromPort} to ${edge.to}.${edge.toPort}`;
    return commitMutation(graph, {
      why: label,
      label,
      selectHash: `#adws/${encodeURIComponent(ctx.adwName())}`,
    });
  }

  async function removeNode(nodeId) {
    const graph = ctx.cloneGraph();
    const node = graph.nodes.find((n) => n.id === nodeId);
    if (!node) return { ok: false };
    if (node.kind !== "trigger" && graph.nodes.filter((n) => n.kind !== "trigger").length <= 1) {
      notice.value = "The last step stays";
      return { ok: false };
    }
    graph.nodes = graph.nodes.filter((n) => n.id !== nodeId);
    graph.edges = graph.edges.filter((e) => e.from !== nodeId && e.to !== nodeId);
    const noun = node.kind === "trigger" ? "trigger" : "node";
    const label = `Removed ${noun} ${node.label}`;
    return commitMutation(graph, {
      why: label,
      label,
      selectHash: `#adws/${encodeURIComponent(ctx.adwName())}`,
    });
  }

  async function addStep(stepEntry, { anchorId = "", dropCoords = null, wireFrom = null } = {}) {
    const graph = ctx.cloneGraph();
    const lib = ctx.library();
    const step = typeof stepEntry === "string" ? stepEntryOf(lib, stepEntry) : stepEntry;
    if (!step) return { ok: false };
    const taken = new Set(graph.nodes.map((n) => n.id));
    const nid = uniqueId(step.id, taken);
    const anchor = graph.nodes.find((n) => n.id === anchorId) ?? null;
    const spot = dropCoords ?? findFreeSpot(graph, anchor);
    const stepId = String(step.id || "step");
    const title = step.name || (stepId[0].toUpperCase() + stepId.slice(1).replace(/_/g, " "));
    graph.nodes.push({
      id: nid,
      kind: "step",
      step: step.id,
      label: title,
      x: Math.round(spot.x),
      y: Math.round(spot.y),
      model: step.role || "",
      prompt: step.prompt || "",
      timeout: null,
      when: "",
      inputs: {},
    });
    if (wireFrom) {
      const targetPort = wireFrom.flow
        ? "in"
        : ((step.in ?? []).find((p) => p.type === wireFrom.tp || p.type === "any")?.pin ?? "in");
      const kind = wireFrom.flow ? (wireFrom.port === "fail" ? "fail" : "pass") : "data";
      const eid = edgeIdOf(wireFrom.nid, wireFrom.port, nid, targetPort, new Set(graph.edges.map((e) => e.id)));
      graph.edges.push({
        id: eid,
        from: wireFrom.nid,
        fromPort: wireFrom.port,
        to: nid,
        toPort: targetPort,
        kind,
        label: "",
      });
    }
    const label = wireFrom
      ? `Added step ${title}, wired from ${wireFrom.nid}.${wireFrom.port}`
      : `Added step ${title}`;
    return commitMutation(graph, {
      why: label,
      label,
      selectHash: `#adws/${encodeURIComponent(ctx.adwName())}/${encodeURIComponent(nid)}`,
    });
  }

  async function addTrigger(triggerEntry) {
    const graph = ctx.cloneGraph();
    const lib = ctx.library();
    const trig = typeof triggerEntry === "string" ? triggerEntryOf(lib, { ref: triggerEntry }) : triggerEntry;
    if (!trig) return { ok: false };
    const taken = new Set(graph.nodes.map((n) => n.id));
    const nid = uniqueId(`t_${trig.id.replace(/-/g, "_")}`, taken);
    const existingTrigs = graph.nodes.filter((n) => n.kind === "trigger");
    const minX = graph.nodes.reduce((m, n) => Math.min(m, n.x ?? 0), 0);
    const maxTrigY = existingTrigs.reduce((m, n) => Math.max(m, n.y ?? 0), -120);
    const title = trig.name || trig.id;
    graph.nodes.unshift({
      id: nid,
      kind: "trigger",
      triggerKind: trig.kind || "event",
      ref: trig.id,
      source: trig.kind === "source" ? trig.id : "",
      label: title,
      x: existingTrigs.length ? Math.round(existingTrigs[0].x ?? 0) : Math.round(minX - 160),
      y: existingTrigs.length ? Math.round(maxTrigY + 120) : 0,
      params: {},
    });
    const firstStep = graph.nodes.find((n) => n.kind === "step");
    if (firstStep) {
      const eid = edgeIdOf(nid, "done", firstStep.id, "in", new Set(graph.edges.map((e) => e.id)));
      graph.edges.push({ id: eid, from: nid, fromPort: "done", to: firstStep.id, toPort: "in", kind: "pass", label: "" });
    }
    const label = `Added trigger ${title}`;
    return commitMutation(graph, {
      why: label,
      label,
      selectHash: `#adws/${encodeURIComponent(ctx.adwName())}/${encodeURIComponent(nid)}`,
    });
  }

  function openAddStep(anchorId = "") {
    const lib = ctx.library();
    openStepPicker({
      steps: lib?.steps ?? [],
      mode: "steps",
      onPick: (step) => addStep(step, { anchorId }),
    });
  }

  function openAddTrigger() {
    const lib = ctx.library();
    openTriggerPicker({
      triggers: lib?.triggers ?? [],
      onPick: (trig) => addTrigger(trig),
    });
  }

  function openWirePinPicker(selectedPinId) {
    const graph = ctx.graph();
    const lib = ctx.library();
    const candidates = compatiblePinCandidates(graph, lib, selectedPinId);
    openPinPicker({
      pins: candidates,
      onPick: (cand) => {
        if (cand?.from && cand?.to) addWire(cand.from, cand.to, null);
      },
    });
  }

  function startWireDrag(event, vp, pinEl, canvasView, layout) {
    clearWrong();
    const graph = ctx.graph();
    const lib = ctx.library();
    const side = pinSide(graph, lib, pinEl.dataset.pin);
    if (!side) return false;

    let src = side;
    let lifted = null;
    if (side.dir === "in") {
      const wiredIn = (graph?.edges ?? []).filter((e) => e.to === side.nid && e.toPort === side.port);
      if (!wiredIn.length) return false;
      lifted = wiredIn[wiredIn.length - 1];
      src = pinSide(graph, lib, `${lifted.from}:${lifted.fromPort}:out`);
      if (!src) return false;
    }

    const svg = vp.querySelector("svg.adwf");
    const originEl = svg?.querySelector(`[data-pin="${CSS.escape(src.pid)}"]`);
    if (!svg || !originEl) return false;

    const ox = Number(originEl.dataset.px);
    const oy = Number(originEl.dataset.py);
    const startPt = { x: event.clientX, y: event.clientY };
    let live = false;
    let tempPath = null;
    const hidden = [];
    const rings = [];

    const markAccepting = () => {
      svg.querySelectorAll("[data-pin]").forEach((el) => {
        const other = pinSide(graph, lib, el.dataset.pin);
        if (!other || other.pid === src.pid) return;
        if (pinsCompatible(src, other)) {
          el.classList.add("ok");
          const ring = svgNode("circle", {
            class: "adwring",
            cx: el.dataset.px,
            cy: el.dataset.py,
            r: 10,
            fill: "none",
            stroke: "var(--ink)",
            "stroke-width": "2.4",
          });
          el.appendChild(ring);
          rings.push(ring);
        } else {
          el.classList.add("dim");
        }
      });
    };

    const begin = () => {
      live = true;
      canvasView.setMoved(true);
      svg.classList.add("wiring");
      vp.classList.add("wiring");
      markAccepting();
      if (lifted) {
        svg.querySelectorAll(`[data-wire="${CSS.escape(lifted.id)}"], path[data-w="${CSS.escape(lifted.id)}"]`).forEach((el) => {
          el.classList.add("adw-hidden");
          hidden.push(el);
        });
      }
      tempPath = svgNode("path", {
        class: "adwtemp",
        fill: "none",
        stroke: "var(--ink)",
        "stroke-width": "2",
      });
      svg.appendChild(tempPath);
    };

    const onMove = (ev) => {
      if (!live) {
        if (Math.hypot(ev.clientX - startPt.x, ev.clientY - startPt.y) < 4) return;
        begin();
      }
      const [px, py] = canvasView.layerPoint(ev.clientX, ev.clientY);
      const dx = Math.max(40, Math.abs(px - ox) / 2);
      tempPath.setAttribute("d", `M${ox} ${oy} C${ox + dx} ${oy} ${px - dx} ${py} ${px} ${py}`);
    };

    const onUp = (ev) => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      setTimeout(() => canvasView.setMoved(false), 0);
      if (!live) return;

      tempPath?.remove();
      for (const r of rings) r.remove();
      rings.length = 0;
      svg.classList.remove("wiring");
      vp.classList.remove("wiring");
      svg.querySelectorAll(".ok, .dim").forEach((el) => el.classList.remove("ok", "dim"));
      for (const el of hidden) el.classList.remove("adw-hidden");

      const hitEl = document.elementFromPoint(ev.clientX, ev.clientY);
      const targetPin = hitEl?.closest?.("[data-pin]");
      if (targetPin && vp.contains(targetPin)) {
        const dst = pinSide(graph, lib, targetPin.dataset.pin);
        if (!dst || dst.pid === side.pid || dst.pid === src.pid) return;
        if (pinsCompatible(src, dst)) {
          addWire(src, dst, lifted);
          return;
        }
        const why = whyIncompatible(src, dst);
        notice.value = why;
        svg.classList.add("wiring");
        markAccepting();
        const banner = document.createElement("div");
        banner.className = "adwnote";
        banner.textContent = `■ ${why}. Pins that take it are ringed`;
        const host = vp.closest(".adwmain") ?? vp;
        host.appendChild(banner);
        wrongState = { svg, rings: [...rings], banner };
        return;
      }

      if (!hitEl || !hitEl.closest?.(".adwvp") || hitEl.closest(".adwmini, .adwzoom, [data-node]")) {
        return;
      }
      if (lifted) {
        removeWire(lifted.id);
        return;
      }
      const [gx, gy] = canvasView.layerPoint(ev.clientX, ev.clientY);
      const coords = dropSpotToGraphCoords(graph, layout, gx, gy);
      openStepPicker({
        steps: lib?.steps ?? [],
        mode: "drop",
        typeFilter: { flow: src.flow, type: src.tp },
        onPick: (step) => addStep(step, { dropCoords: coords, wireFrom: src }),
      });
    };

    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    return true;
  }

  return {
    clearWrong,
    commitMutation,
    addWire,
    removeWire,
    removeNode,
    addStep,
    addTrigger,
    openAddStep,
    openAddTrigger,
    openWirePinPicker,
    startWireDrag,
  };
}
