import { finiteNumber } from "./ui-safe.js";

export const ZOOM_MIN = 0.4;
export const ZOOM_MAX = 1.5;
export const FIT_MIN = 0.25;
export const OPEN_MIN = 0.5;
export const OPEN_MAX = 1.0;
export const CLAMP_MARGIN = 80;
export const VIEW_ATTR = "data-view";

export function createCanvasView() {
  const state = {
    id: "",
    focus: "",
    x: 0,
    y: 0,
    k: 1,
    moved: false,
  };
  let viewport = null;
  let geo = { id: "", W: 0, H: 0, left: 0, top: 0, bottom: 0, nodes: {}, wires: {} };

  function clamp(vp) {
    if (!vp || !geo.W || !geo.H) return;
    const cw = vp.clientWidth || 800;
    const ch = vp.clientHeight || 600;
    state.k = Math.min(ZOOM_MAX, Math.max(FIT_MIN, finiteNumber(state.k, 1)));
    state.x = Math.min(cw - CLAMP_MARGIN, Math.max(CLAMP_MARGIN - geo.W * state.k, finiteNumber(state.x, 0)));
    state.y = Math.min(ch - CLAMP_MARGIN, Math.max(CLAMP_MARGIN - geo.H * state.k, finiteNumber(state.y, 0)));
  }

  function apply() {
    const vp = viewport;
    if (!vp) return;
    clamp(vp);
    const layer = vp.querySelector(".adwlayer");
    if (layer) {
      layer.style.transform = `translate(${state.x.toFixed(1)}px, ${state.y.toFixed(1)}px) scale(${state.k})`;
    }
    const summary = [Math.round(state.x), Math.round(state.y), Math.round(state.k * 100)].join(",");
    vp.setAttribute("data-view", summary);
    const zoomBtn = vp.querySelector(".adwzoom");
    if (zoomBtn) zoomBtn.textContent = `${Math.round(state.k * 100)}%`;
    const vf = vp.querySelector(".adwvf");
    if (vf && state.k > 0) {
      const cw = vp.clientWidth || 800;
      const ch = vp.clientHeight || 600;
      vf.setAttribute("x", (-state.x / state.k).toFixed(1));
      vf.setAttribute("y", (-state.y / state.k).toFixed(1));
      vf.setAttribute("width", (cw / state.k).toFixed(1));
      vf.setAttribute("height", (ch / state.k).toFixed(1));
    }
  }

  function centerOn(gx, gy, k = state.k, floor = ZOOM_MIN) {
    const vp = viewport;
    if (!vp) return;
    const cw = vp.clientWidth || 800;
    const ch = vp.clientHeight || 600;
    const safeK = finiteNumber(k == null ? state.k : k, state.k);
    const safeFloor = finiteNumber(floor, ZOOM_MIN);
    state.k = Math.min(ZOOM_MAX, Math.max(safeFloor, safeK));
    state.x = cw / 2 - finiteNumber(gx, 0) * state.k;
    state.y = ch / 2 - finiteNumber(gy, 0) * state.k;
    apply();
  }

  function fit() {
    const vp = viewport;
    if (!vp || !geo.W || !geo.H) return;
    const cw = vp.clientWidth || 800;
    const ch = vp.clientHeight || 600;
    const x0 = Number.isFinite(geo.left) ? geo.left : 0;
    const x1 = Math.max(x0 + 1, geo.W - 40);
    const y0 = Number.isFinite(geo.top) ? geo.top - 12 : 0;
    const y1 = Math.max(y0 + 1, geo.H - 24);
    const fk = Math.min(OPEN_MAX, (cw - 48) / (x1 - x0), (ch - 24) / (y1 - y0));
    if (fk >= FIT_MIN) {
      centerOn((x0 + x1) / 2, (y0 + y1) / 2, fk, FIT_MIN);
      return;
    }
    state.k = FIT_MIN;
    state.x = 24 - x0 * state.k;
    state.y = ch / 2 - ((y0 + y1) / 2) * state.k;
    apply();
  }

  function centerNode(nodeId) {
    const box = geo.nodes?.[nodeId];
    if (!box) return false;
    centerOn(box[0] + box[2] / 2, box[1] + box[3] / 2, 1, FIT_MIN);
    return true;
  }

  function zoomAt(px, py, nextK) {
    const curK = state.k > 0 && Number.isFinite(state.k) ? state.k : 1;
    const nk = Math.min(ZOOM_MAX, Math.max(ZOOM_MIN, finiteNumber(nextK, curK)));
    const sx = finiteNumber(px, 0);
    const sy = finiteNumber(py, 0);
    const gx = (sx - state.x) / curK;
    const gy = (sy - state.y) / curK;
    state.k = nk;
    state.x = sx - gx * nk;
    state.y = sy - gy * nk;
    apply();
  }

  function showNode(nodeId) {
    const vp = viewport;
    const box = geo.nodes?.[nodeId];
    if (!vp || !box) return;
    const cw = vp.clientWidth || 800;
    const ch = vp.clientHeight || 600;
    const margin = 24;
    const x0 = state.x + box[0] * state.k;
    const x1 = x0 + box[2] * state.k;
    const y0 = state.y + box[1] * state.k;
    const y1 = y0 + box[3] * state.k;
    if (x1 > cw - margin) state.x -= x1 - (cw - margin);
    if (x0 < margin) state.x += margin - x0;
    if (y1 > ch - margin) state.y -= y1 - (ch - margin);
    if (y0 < margin) state.y += margin - y0;
    apply();
  }

  function openingView(selection = {}) {
    const vp = viewport;
    if (!vp || !geo.W) return;
    const cw = vp.clientWidth || 800;
    const ch = vp.clientHeight || 600;
    if (selection.node && geo.nodes[selection.node]) {
      centerNode(selection.node);
      return;
    }
    if (selection.wire && geo.wires[selection.wire]) {
      const [wx, wy] = geo.wires[selection.wire];
      centerOn(wx, wy, 1, FIT_MIN);
      return;
    }
    const boxes = Object.values(geo.nodes);
    if (!boxes.length) {
      state.x = 16;
      state.y = 16;
      state.k = 1;
      apply();
      return;
    }
    const xs = [...new Set(boxes.map((b) => Math.round(b[0])))].sort((a, b) => a - b);
    const colIndex = Math.min(2, xs.length - 1);
    const third = boxes
      .filter((b) => Math.round(b[0]) === xs[colIndex])
      .reduce((maxRight, b) => Math.max(maxRight, b[0] + b[2]), xs[0] + 224);
    const span = Math.max(1, third - geo.left);
    state.k = Math.min(OPEN_MAX, Math.max(OPEN_MIN, (cw - 40) / span));
    state.x = 16 - geo.left * state.k;
    state.y = ch / 2 - ((geo.top + geo.bottom) / 2) * state.k;
    apply();
  }

  function sync(vp, nextGeo, selection = {}, focusNode = "") {
    viewport = vp;
    geo = nextGeo ?? geo;
    if (!vp) {
      state.id = "";
      return;
    }
    if (state.id !== geo.id) {
      state.id = geo.id;
      state.focus = focusNode;
      openingView(selection);
      return;
    }
    if (focusNode && focusNode !== state.focus) {
      state.focus = focusNode;
      showNode(focusNode);
      return;
    }
    state.focus = focusNode;
    apply();
  }

  function resetGraph() {
    state.id = "";
  }

  function layerPoint(clientX, clientY) {
    const vp = viewport;
    if (!vp) return [0, 0];
    const rect = vp.getBoundingClientRect();
    return [(clientX - rect.left - state.x) / state.k, (clientY - rect.top - state.y) / state.k];
  }

  function onWheel(event) {
    const vp = viewport;
    if (!vp || !vp.contains(event.target)) return;
    event.preventDefault();
    const dx = finiteNumber(event.deltaX, 0);
    const dy = finiteNumber(event.deltaY, 0);
    if (event.ctrlKey) {
      const rect = vp.getBoundingClientRect();
      zoomAt(event.clientX - rect.left, event.clientY - rect.top, state.k * Math.exp(-dy * 0.01));
      return;
    }
    state.x -= dx + (event.shiftKey ? dy : 0);
    state.y -= event.shiftKey ? 0 : dy;
    apply();
  }

  function startPan(event) {
    const vp = viewport;
    if (!vp || event.button !== 0) return false;
    state.moved = false;
    const origin = { x: event.clientX, y: event.clientY, vx: state.x, vy: state.y };
    const onMove = (ev) => {
      const dx = ev.clientX - origin.x;
      const dy = ev.clientY - origin.y;
      if (!state.moved && Math.hypot(dx, dy) < 4) return;
      state.moved = true;
      vp.classList.add("dragging");
      state.x = origin.vx + dx;
      state.y = origin.vy + dy;
      apply();
    };
    const onUp = () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      vp.classList.remove("dragging");
      setTimeout(() => { state.moved = false; }, 0);
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    return true;
  }

  function bind(vp) {
    viewport = vp;
    if (!vp) return () => {};
    vp.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      vp.removeEventListener("wheel", onWheel);
    };
  }

  return {
    state,
    get geo() { return geo; },
    get viewport() { return viewport; },
    get moved() { return state.moved; },
    setMoved(value) { state.moved = Boolean(value); },
    bind,
    sync,
    apply,
    fit,
    centerOn,
    centerNode,
    zoomAt,
    showNode,
    openingView,
    resetGraph,
    layerPoint,
    startPan,
  };
}
