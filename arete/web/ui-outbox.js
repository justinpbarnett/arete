import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { batch, signal } from "./vendor-signals.js";
import { outbox as outboxRoutes, outboxHash, taskHash, triageHash } from "./ui-data.js";
import { webFetch } from "./ui-request.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { onStreamEvent } from "./ui-live.js";
import { Menu } from "./ui-menu.js";
import { actions, openReason } from "./ui-actions.js";
import { pushUndo, undo as globalUndo } from "./ui-undo.js";
import { mode, refreshKeybar, selectItem, syncList } from "./ui-keys.js";
import { Empty, Fault, Loading } from "./ui-states.js";
import { inboxState } from "./ui-board-projects.js";
import { registerTaskOutboxApprover } from "./ui-task.js";
import { WordDiff } from "./ui-diff.js";
import {
  OutboxDestinationBlock,
  OutboxErrorBlock,
  OutboxRedactionsBlock,
  OutboxRevisionsBlock,
  formatCountdown,
  formatOutboxStamp,
  isWarnAudience,
  retryOutboxItem,
  systemLabel,
  systemOfItem,
} from "./ui-outbox-detail.js";

const html = htm.bind(h);

export const OUTBOX_API_PATH = "/api/v1/outbox";
export const NEW_DRAFT_NOTICE = "New drafts need the outbox create route";

const STATE_GROUPS = [
  ["draft", "◆ Draft", "ny"],
  ["edited", "◆ Edited", "ny"],
  ["approved", "● Approved", "run"],
  ["sent", "✓ Sent", "ok"],
  ["failed", "▲ Failed", "fault"],
];
const ACTIVE_SIDEBAR_STATES = new Set(["draft", "edited", "approved", "held", "sending", "failed"]);
const REVIEW_STATES = new Set(["draft", "edited"]);
const EDITABLE_STATES = new Set(["draft", "edited"]);
const TERMINAL_HIDDEN_STATES = new Set(["rejected", "discarded"]);

function initialOutboxState() {
  return {
    items: [],
    details: {},
    draftBuffers: {},
    selectedId: "",
    selectedRev: null,
    groupBy: "state",
    filters: [],
    sort: "recent",
    query: "",
    targets: [],
    rules: [],
    configLoaded: false,
    busy: {},
    lastSelfApproved: "",
    loaded: false,
    loading: false,
    error: null,
  };
}

export const outboxState = signal(initialOutboxState());
export const outboxCount = signal(0);

let streamSubscribed = false;
let sidebarSyncStarted = false;
let listAbort = null;
let detailAbort = null;
let reloadTimer = null;
const savingEdits = new Set();

export function observeOutboxSignals() {
  outboxState.value;
  outboxCount.value;
}

function patchOutbox(change) {
  outboxState.value = { ...outboxState.peek(), ...change };
}

function updateCountFrom(items) {
  const list = Array.isArray(items) ? items : [];
  outboxCount.value = list.filter((item) => ACTIVE_SIDEBAR_STATES.has(String(item?.state || ""))).length;
}

export function resetOutboxState() {
  clearTimeout(reloadTimer);
  reloadTimer = null;
  listAbort?.abort();
  detailAbort?.abort();
  listAbort = null;
  detailAbort = null;
  savingEdits.clear();
  batch(() => {
    outboxState.value = initialOutboxState();
    outboxCount.value = 0;
  });
}

export function needsReview(item) {
  return REVIEW_STATES.has(String(item?.state || ""));
}

export function groupKeyOfState(state) {
  const st = String(state || "").toLowerCase();
  if (st === "held" || st === "sending") return "approved";
  return st;
}

export function canUndoOutbox(item, nowMs = Date.now()) {
  if (!item) return false;
  if (item.state === "held") return true;
  if (item.state === "approved" && item.audience !== "self" && item.send_at) {
    const ts = Date.parse(item.send_at);
    return Number.isFinite(ts) && ts > nowMs;
  }
  return false;
}

export function canEditOutbox(item) {
  return Boolean(item && EDITABLE_STATES.has(String(item.state || "")));
}

function capitalize(text) {
  const s = String(text ?? "").trim();
  return s ? s[0].toUpperCase() + s.slice(1) : "Draft";
}

export function draftTitle(item) {
  if (!item) return "Draft";
  const kind = capitalize(item.kind || "draft");
  if (item.object) return `${kind} to ${item.object}`;
  return item.plain_summary || item.summary || `${kind} ${item.id || ""}`.trim();
}

export function formatOutboxAge(iso, nowMs = Date.now()) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return "";
  const mins = Math.max(0, Math.floor((nowMs - ts) / 60000));
  if (mins < 1) return "now";
  if (mins < 60) return `${mins}m`;
  if (mins < 1440) return `${Math.floor(mins / 60)}h`;
  return `${Math.floor(mins / 1440)}d`;
}

export function revBodies(detail, item) {
  const revs = Array.isArray(detail?.revisions) ? detail.revisions : [];
  const sorted = [...revs].sort((a, b) => Number(a?.rev ?? 0) - Number(b?.rev ?? 0));
  const rev1 = sorted.find((r) => Number(r?.rev) === 1) ?? sorted[0] ?? null;
  const latest = sorted.at(-1) ?? null;
  const aiBody = rev1?.body ?? item?.summary ?? "";
  const latestBody = latest?.body ?? item?.summary ?? "";
  return { sorted, rev1, latest, aiBody, latestBody };
}

export function isDraftEdited(detail, item, bufferText = null) {
  const { sorted, aiBody, latestBody } = revBodies(detail, item);
  if (sorted.length > 1 || Number(item?.rev ?? 1) > 1 || item?.state === "edited") return true;
  if (bufferText != null && bufferText !== aiBody) return true;
  return latestBody !== aiBody;
}

export function renderOutboxStateBadge(item) {
  const st = String(item?.state || "draft").toLowerCase();
  if (st === "draft") return html`<span class="ob-chip ny">◆ DRAFT</span>`;
  if (st === "edited") return html`<span class="ob-chip ny">◆ EDITED</span>`;
  if (st === "approved") return html`<span class="ob-st run">● APPROVED</span>`;
  if (st === "held") return html`<span class="ob-st-group"><span class="ob-st run">● APPROVED</span> <span class="ob-chip plain">held</span></span>`;
  if (st === "sending") return html`<span class="ob-st-group"><span class="ob-st run">● SENDING</span></span>`;
  if (st === "sent") return html`<span class="ob-st ok">✓ SENT</span>`;
  if (st === "failed") return html`<span class="ob-chip fault">▲ FAILED</span>`;
  if (st === "rejected") return html`<span class="ob-chip plain">× REJECTED</span>`;
  if (st === "discarded") return html`<span class="ob-chip plain">○ DISCARDED</span>`;
  return html`<span class="ob-chip plain">${st.toUpperCase()}</span>`;
}

async function readJson(url, signal) {
  const res = await webFetch(url, { cache: "no-store", signal });
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    return { error: { status: res.status, message: body?.detail ?? body?.error ?? `HTTP ${res.status}` } };
  }
  return { data: body };
}

function upsertItem(updated) {
  if (!updated?.id) return;
  const st = outboxState.peek();
  const exists = st.items.some((x) => x.id === updated.id);
  const nextItems = exists
    ? st.items.map((x) => (x.id === updated.id ? { ...x, ...updated } : x))
    : [...st.items, updated];
  const prevDetail = st.details[updated.id];
  const nextDetails = prevDetail
    ? { ...st.details, [updated.id]: { ...prevDetail, item: { ...(prevDetail.item ?? {}), ...updated } } }
    : st.details;
  batch(() => {
    patchOutbox({ items: nextItems, details: nextDetails });
    updateCountFrom(nextItems);
  });
}

export async function loadOutboxList({ silent = false } = {}) {
  listAbort?.abort();
  const controller = listAbort = new AbortController();
  const routes = outboxRoutes();
  if (!silent && !outboxState.peek().loaded) {
    patchOutbox({ loading: true, error: null });
  }
  try {
    const res = await readJson(routes.list, controller.signal);
    if (controller.signal.aborted) return null;
    if (res.error) {
      patchOutbox({ loading: false, loaded: true, error: res.error });
      return null;
    }
    const items = Array.isArray(res.data?.items) ? res.data.items : [];
    batch(() => {
      patchOutbox({ items, loading: false, loaded: true, error: null });
      updateCountFrom(items);
    });
    return items;
  } catch (error) {
    if (!controller.signal.aborted) {
      patchOutbox({ loading: false, loaded: true, error: { status: null, message: error?.message || "Network error" } });
    }
    return null;
  }
}

export async function loadOutboxConfig() {
  if (outboxState.peek().configLoaded) return;
  const routes = outboxRoutes();
  const [targetsRes, rulesRes] = await Promise.all([
    readJson(routes.targets).catch(() => null),
    readJson(routes.rules).catch(() => null),
  ]);
  const targets = Array.isArray(targetsRes?.data?.items) ? targetsRes.data.items : [];
  const rules = Array.isArray(rulesRes?.data?.items) ? rulesRes.data.items : [];
  patchOutbox({ targets, rules, configLoaded: true });
}

export async function loadOutboxDetail(id, { silent = false, markOpened = false } = {}) {
  const cleanId = String(id ?? "").trim();
  if (!cleanId) return null;
  const routes = outboxRoutes(cleanId);
  const existing = outboxState.peek().details[cleanId];
  if (!silent && !existing) {
    patchOutbox({
      details: { ...outboxState.peek().details, [cleanId]: { loading: true, error: null } },
    });
  }
  try {
    const [detailRes, previewRes] = await Promise.all([
      readJson(routes.item(cleanId)),
      readJson(routes.preview(cleanId)).catch(() => null),
    ]);
    if (detailRes.error) {
      patchOutbox({
        details: {
          ...outboxState.peek().details,
          [cleanId]: { ...(existing ?? {}), loading: false, error: detailRes.error },
        },
      });
      return null;
    }
    let item = detailRes.data?.item ?? null;
    const detail = {
      item,
      revisions: Array.isArray(detailRes.data?.revisions) ? detailRes.data.revisions : [],
      redactions: Array.isArray(detailRes.data?.redactions) ? detailRes.data.redactions : [],
      attempts: Array.isArray(detailRes.data?.attempts) ? detailRes.data.attempts : [],
      sending_since: detailRes.data?.sending_since ?? null,
      preview: previewRes?.data ?? null,
      loading: false,
      error: null,
    };
    const st = outboxState.peek();
    const nextItems = item && st.items.some((x) => x.id === item.id)
      ? st.items.map((x) => (x.id === item.id ? { ...x, ...item } : x))
      : st.items;
    batch(() => {
      patchOutbox({
        items: nextItems,
        details: { ...st.details, [cleanId]: detail },
      });
      updateCountFrom(nextItems);
    });
    if (markOpened && item && REVIEW_STATES.has(item.state) && !item.opened_at && item.audience !== "self") {
      openOutboxItem(item).catch(() => {});
    }
    return detail;
  } catch (error) {
    patchOutbox({
      details: {
        ...outboxState.peek().details,
        [cleanId]: { ...(existing ?? {}), loading: false, error: { status: null, message: error?.message || "Network error" } },
      },
    });
    return null;
  }
}

export async function openOutboxItem(item) {
  if (!item?.id || item.opened_at) return item;
  const routes = outboxRoutes(item.id);
  try {
    const res = await sendWrite(prepareWrite(routes.open(item.id), {}, { version: item.version }));
    if (res?.item) {
      upsertItem(res.item);
      return res.item;
    }
  } catch (error) {
    if (error?.status === 409) {
      await loadOutboxDetail(item.id, { silent: true });
      return outboxState.peek().details[item.id]?.item ?? item;
    }
  }
  return item;
}

export function setDraftBuffer(id, text) {
  if (!id) return;
  const cur = outboxState.peek();
  patchOutbox({ draftBuffers: { ...cur.draftBuffers, [id]: String(text ?? "") } });
}

export function clearDraftBuffer(id) {
  if (!id) return;
  const cur = outboxState.peek();
  if (!(id in cur.draftBuffers)) return;
  const next = { ...cur.draftBuffers };
  delete next[id];
  patchOutbox({ draftBuffers: next });
}

function setBusy(id, value) {
  const cur = outboxState.peek();
  patchOutbox({ busy: { ...cur.busy, [id]: value } });
}

export async function saveOutboxEdit(item, { onUpdated = null, onReload = null } = {}) {
  if (!item?.id) return { ok: false, changed: false };
  const id = item.id;
  const st = outboxState.peek();
  if (!(id in st.draftBuffers)) return { ok: true, changed: false, item };
  const detail = st.details[id];
  const { latestBody } = revBodies(detail, item);
  const nextBody = st.draftBuffers[id];
  if (nextBody === latestBody) return { ok: true, changed: false, item };
  if (!canEditOutbox(item)) return { ok: false, changed: false, item };
  if (savingEdits.has(id)) return { ok: false, changed: false, item };
  savingEdits.add(id);
  setBusy(id, true);
  try {
    const routes = outboxRoutes(id);
    const res = await sendWrite(
      prepareWrite(
        routes.edit(id),
        { base_rev: Number(item.rev || 1), body: nextBody },
        { version: item.version },
        { method: "PATCH" },
      ),
    );
    const updated = res?.item ?? null;
    if (updated) {
      upsertItem(updated);
      clearDraftBuffer(id);
      await loadOutboxDetail(id, { silent: true });
      succeeded(`Saved edit to ${id} (rev ${updated.rev})`, false);
      onUpdated?.(updated);
      return { ok: true, changed: true, item: updated };
    }
    return { ok: true, changed: true, item };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${id} changed on the server. Your text is kept; review the latest revision.`;
      notice.value = error.message || `Version conflict on ${id}; your text was kept`;
      await loadOutboxDetail(id, { silent: true });
      onReload?.(id);
    } else {
      failed(error);
    }
    return { ok: false, changed: false, error };
  } finally {
    savingEdits.delete(id);
    setBusy(id, false);
  }
}

export function findNextReviewId(currentId, state = outboxState.peek()) {
  const view = computeOutboxView(state);
  const ordered = view.flatItems;
  const idx = ordered.findIndex((x) => x.id === currentId);
  const tail = idx >= 0 ? ordered.slice(idx + 1) : ordered;
  const head = idx >= 0 ? ordered.slice(0, idx) : [];
  const nextReview = tail.find((x) => x.id !== currentId && needsReview(x))
    ?? head.find((x) => x.id !== currentId && needsReview(x));
  return nextReview?.id ?? "";
}

function advanceAfterAction(currentId, advance) {
  if (!advance) return;
  const nextId = findNextReviewId(currentId, outboxState.peek());
  if (nextId) {
    patchOutbox({ selectedId: nextId, selectedRev: null });
    if (globalThis.location && String(location.hash || "").startsWith("#outbox")) {
      location.hash = outboxHash(nextId);
    }
  }
}

export async function approveOutboxItem(item, { advance = false, onAfter = null } = {}) {
  if (!item?.id) return { ok: false };
  const id = item.id;
  if (outboxState.peek().busy[id]) return { ok: false };

  if (item.state === "held") {
    return releaseOutboxItem(item, { advance, onAfter });
  }
  if (item.state === "approved") {
    const countdown = item.send_at ? formatCountdown(item.send_at) : "";
    notice.value = countdown
      ? `${id} is already approved and sends ${countdown} · u to undo`
      : `${id} is already approved and queued to send`;
    return { ok: true, item };
  }
  if (!REVIEW_STATES.has(item.state)) {
    notice.value = `${id} cannot be approved from ${item.state}`;
    return { ok: false };
  }

  let current = item;
  const editRes = await saveOutboxEdit(current);
  if (!editRes.ok) return { ok: false, error: editRes.error };
  if (editRes.item) current = editRes.item;

  setBusy(id, true);
  try {
    const routes = outboxRoutes(id);
    if (!current.opened_at && current.audience !== "self") {
      const openRes = await sendWrite(prepareWrite(routes.open(id), {}, { version: current.version }));
      if (openRes?.item) {
        current = openRes.item;
        upsertItem(current);
      }
    }
    const res = await sendWrite(
      prepareWrite(routes.approve(id), { rev: Number(current.rev || 1) }, { version: current.version }),
    );
    const updated = res?.item ?? null;
    if (updated) {
      upsertItem(updated);
      clearDraftBuffer(id);
      const isSelf = updated.audience === "self";
      if (isSelf) {
        patchOutbox({ lastSelfApproved: id });
        succeeded(`Approved ${id} (self — sends immediately)`, false);
      } else {
        patchOutbox({ lastSelfApproved: "" });
        const undoVersion = updated.version;
        pushUndo({
          label: `Approved ${id}`,
          inverse: async () => {
            const latest = outboxState.peek().items.find((x) => x.id === id)
              ?? outboxState.peek().details[id]?.item
              ?? updated;
            const undoRes = await sendWrite(
              prepareWrite(routes.undo(id), {}, { version: latest?.version ?? undoVersion }),
            );
            if (undoRes?.item) upsertItem(undoRes.item);
            await loadOutboxDetail(id, { silent: true });
            onAfter?.(undoRes?.item ?? null);
          },
          restore: () => {
            patchOutbox({ selectedId: id, selectedRev: null });
            if (globalThis.location && String(location.hash || "").startsWith("#outbox")) {
              location.hash = outboxHash(id);
            }
          },
        });
        succeeded(`Approved ${id} · sends in 60s`, true);
      }
      loadOutboxDetail(id, { silent: true });
      advanceAfterAction(id, advance);
      onAfter?.(updated);
      return { ok: true, item: updated };
    }
    return { ok: true };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${id} changed before approval. Reloaded latest state.`;
      notice.value = error.message || `${id} conflict (409); reloaded`;
      await loadOutboxDetail(id, { silent: true });
      await loadOutboxList({ silent: true });
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    setBusy(id, false);
  }
}

export async function holdOutboxItem(item, { advance = false, onAfter = null } = {}) {
  if (!item?.id) return { ok: false };
  const id = item.id;
  if (item.state === "held") return releaseOutboxItem(item, { advance: false, onAfter });
  if (item.state !== "approved") {
    notice.value = item.state === "draft" || item.state === "edited"
      ? `${id} is already waiting for your approval`
      : `${id} cannot be held from ${item.state}`;
    return { ok: false };
  }
  setBusy(id, true);
  try {
    const routes = outboxRoutes(id);
    const res = await sendWrite(prepareWrite(routes.hold(id), {}, { version: item.version }));
    const updated = res?.item ?? null;
    if (updated) {
      upsertItem(updated);
      succeeded(`Held ${id} · s to release or u to undo`, false);
      loadOutboxDetail(id, { silent: true });
      advanceAfterAction(id, advance);
      onAfter?.(updated);
    }
    return { ok: true, item: updated };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${id} changed before hold.`;
      notice.value = error.message || `${id} cannot be held`;
      await loadOutboxDetail(id, { silent: true });
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    setBusy(id, false);
  }
}

export async function releaseOutboxItem(item, { advance = false, onAfter = null } = {}) {
  if (!item?.id) return { ok: false };
  const id = item.id;
  if (item.state !== "held") return { ok: false };
  setBusy(id, true);
  try {
    const routes = outboxRoutes(id);
    const res = await sendWrite(prepareWrite(routes.release(id), {}, { version: item.version }));
    const updated = res?.item ?? null;
    if (updated) {
      upsertItem(updated);
      succeeded(`Released ${id} · sends in 60s`, true);
      loadOutboxDetail(id, { silent: true });
      advanceAfterAction(id, advance);
      onAfter?.(updated);
    }
    return { ok: true, item: updated };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${id} changed before release.`;
      notice.value = error.message || `${id} cannot be released`;
      await loadOutboxDetail(id, { silent: true });
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    setBusy(id, false);
  }
}

export async function undoOutboxItem(item, { onAfter = null } = {}) {
  const st = outboxState.peek();
  if (item?.audience === "self" && ["approved", "sending", "sent"].includes(item.state)) {
    notice.value = `${item.id} has audience self and sends immediately; nothing to undo`;
    return { ok: false, selfImmediate: true };
  }
  if (item && canUndoOutbox(item)) {
    const id = item.id;
    setBusy(id, true);
    try {
      const routes = outboxRoutes(id);
      const res = await sendWrite(prepareWrite(routes.undo(id), {}, { version: item.version }));
      const updated = res?.item ?? null;
      if (updated) {
        upsertItem(updated);
        notice.value = `Undid ${id} · returned to ${updated.state}`;
        await loadOutboxDetail(id, { silent: true });
        onAfter?.(updated);
      }
      return { ok: true, item: updated };
    } catch (error) {
      if (error?.status === 409) {
        staleWrite.value = error.message || `${id} can no longer be undone.`;
        notice.value = error.message || `${id} cannot be undone`;
        await loadOutboxDetail(id, { silent: true });
      } else {
        failed(error);
      }
      return { ok: false, error };
    } finally {
      setBusy(id, false);
    }
  }
  if (st.lastSelfApproved) {
    notice.value = `${st.lastSelfApproved} has audience self and sends immediately; nothing to undo`;
    return { ok: false, selfImmediate: true };
  }
  await globalUndo();
  return { ok: true };
}

export function discardOutboxContext(item, { advance = false, onAfter = null } = {}) {
  if (!item?.id) return null;
  const id = item.id;
  const routes = outboxRoutes(id);
  const useReject = item.state === "approved";
  return {
    item: { ...item, verb: useReject ? "reject" : "discard" },
    compatible: `outbox:${useReject ? "reject" : "discard"}`,
    request: (_action, reason) => (useReject
      ? { url: routes.reject(id), data: reason ? { reason } : {} }
      : { url: routes.discard(id), data: {} }),
    commit: (_action, result, reason) => {
      const updated = result?.item ?? null;
      if (updated) {
        upsertItem(updated);
        clearDraftBuffer(id);
        loadOutboxDetail(id, { silent: true });
      }
      advanceAfterAction(id, advance);
      onAfter?.(updated);
      const why = reason?.trim() ? ` (${reason.trim()})` : "";
      return { label: `${useReject ? "Rejected" : "Discarded"} ${id}${why}` };
    },
    stale: () => {
      loadOutboxDetail(id, { silent: true });
      loadOutboxList({ silent: true });
    },
  };
}

export function openDiscardOutbox(item, opts = {}) {
  if (!item?.id) return;
  if (!["draft", "edited", "approved", "held", "failed"].includes(item.state)) {
    notice.value = `${item.id} cannot be discarded from ${item.state}`;
    return;
  }
  const ctx = discardOutboxContext(item, opts);
  openReason(item.state === "approved" ? actions.reject : actions.discard, ctx);
}

export async function rejectOutboxItem(item, reason = "", { advance = false, onAfter = null } = {}) {
  if (!item?.id) return { ok: false };
  const id = item.id;
  setBusy(id, true);
  try {
    const routes = outboxRoutes(id);
    const res = await sendWrite(
      prepareWrite(routes.reject(id), reason ? { reason } : {}, { version: item.version }),
    );
    const updated = res?.item ?? null;
    if (updated) {
      upsertItem(updated);
      clearDraftBuffer(id);
      succeeded(`Rejected ${id}`, false);
      loadOutboxDetail(id, { silent: true });
      advanceAfterAction(id, advance);
      onAfter?.(updated);
    }
    return { ok: true, item: updated };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${id} changed before reject.`;
      await loadOutboxDetail(id, { silent: true });
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    setBusy(id, false);
  }
}

export function rememberInfoFor(item, rules = outboxState.peek().rules) {
  if (!item) return { allowed: false, ruleName: "", reason: "No draft selected" };
  if (!REVIEW_STATES.has(item.state)) {
    return { allowed: false, ruleName: "", reason: "Only reviewable drafts can be remembered" };
  }
  if (item.audience !== "self") {
    return { allowed: false, ruleName: "", reason: "Rules may only auto-approve self-audience drafts" };
  }
  const targetName = String(item.target || "").trim();
  const matched = (Array.isArray(rules) ? rules : []).find((r) => {
    const name = String(r?.name || "");
    return name === `${targetName}-own` || name.startsWith(`${targetName}-`);
  });
  const ruleName = matched?.name || (targetName ? `${targetName}-own` : "outbox-rule");
  return { allowed: true, ruleName, targetName, reason: "" };
}

export async function approveAndRememberOutbox(item, { advance = false, onAfter = null } = {}) {
  if (!item?.id) return { ok: false };
  const info = rememberInfoFor(item);
  if (!info.allowed) {
    notice.value = info.reason;
    return { ok: false };
  }
  const approveRes = await approveOutboxItem(item, { advance: false, onAfter });
  if (!approveRes.ok) return approveRes;

  const targetName = info.targetName || systemOfItem(item);
  const routes = outboxRoutes(item.id);
  try {
    const targetRes = await readJson(routes.target(targetName));
    const content = targetRes?.data?.item?.content;
    const body = typeof content === "string"
      ? content
      : [
          `connector = "${systemOfItem(item)}"`,
          `kinds = ["${item.kind || "comment"}"]`,
          `audience = "${item.audience || "self"}"`,
          `posts_as = "${item.posts_as || "arete"}"`,
          "send_window = 60",
        ].join("\n") + "\n";
    const baseVer = targetRes?.data?.item?.version;
    const payload = { body, why: `Remember approval rule ${info.ruleName} from ${item.id}` };
    if (baseVer != null) payload.base_version = baseVer;
    await sendWrite(prepareWrite(routes.targetDraft(targetName), payload, null, { method: "PUT" }));
    succeeded(`Approved ${item.id} and remembered rule ${info.ruleName}`, false);
    advanceAfterAction(item.id, advance);
    return { ok: true, ruleName: info.ruleName, item: approveRes.item };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

export function triggerNewDraftNotice() {
  notice.value = NEW_DRAFT_NOTICE;
}

export function setOutboxGroupBy(groupBy) {
  patchOutbox({ groupBy });
}

export function toggleOutboxFilter(filterId) {
  const prev = outboxState.peek().filters;
  const next = prev.includes(filterId) ? prev.filter((x) => x !== filterId) : [...prev, filterId];
  patchOutbox({ filters: next });
}

export function setOutboxSort(sort) {
  patchOutbox({ sort });
}

export function setOutboxQuery(query) {
  patchOutbox({ query: String(query ?? "") });
}

export function selectOutboxRevision(rev) {
  patchOutbox({ selectedRev: rev == null ? null : Number(rev) });
}

export function computeOutboxView(state = outboxState.peek()) {
  const items = Array.isArray(state.items) ? state.items : [];
  const queuePool = items.filter((item) => !TERMINAL_HIDDEN_STATES.has(String(item?.state || "")));

  const systemsMap = new Map();
  let reviewCount = 0;
  let failedCount = 0;
  for (const item of queuePool) {
    const sys = systemOfItem(item);
    systemsMap.set(sys, (systemsMap.get(sys) ?? 0) + 1);
    if (needsReview(item)) reviewCount += 1;
    if (item.state === "failed") failedCount += 1;
  }
  const systems = [...systemsMap.entries()].sort(([a], [b]) => a.localeCompare(b));

  const filters = Array.isArray(state.filters) ? state.filters : [];
  const stateFilters = filters.filter((f) => f.startsWith("st:"));
  const sysFilters = filters.filter((f) => f.startsWith("sys:"));
  const needle = String(state.query ?? "").trim().toLowerCase();

  const filtered = queuePool.filter((item) => {
    if (stateFilters.length) {
      const okReview = stateFilters.includes("st:review") && needsReview(item);
      const okFailed = stateFilters.includes("st:failed") && item.state === "failed";
      if (!okReview && !okFailed) return false;
    }
    if (sysFilters.length && !sysFilters.includes(`sys:${systemOfItem(item)}`)) return false;
    if (needle) {
      const hay = [item.id, item.kind, item.target, item.object, item.task_id, item.summary, item.plain_summary, item.drafted_by]
        .filter(Boolean).join(" ").toLowerCase();
      if (!hay.includes(needle)) return false;
    }
    return true;
  });

  const sorted = [...filtered].sort((a, b) => {
    if (state.sort === "system") {
      return systemOfItem(a).localeCompare(systemOfItem(b))
        || String(b.created ?? "").localeCompare(String(a.created ?? ""))
        || String(a.id).localeCompare(String(b.id));
    }
    return String(b.updated ?? b.created ?? "").localeCompare(String(a.updated ?? a.created ?? ""))
      || String(a.id).localeCompare(String(b.id));
  });

  let groups;
  if (state.groupBy === "system") {
    const bySys = new Map();
    for (const item of sorted) {
      const sys = systemOfItem(item);
      if (!bySys.has(sys)) bySys.set(sys, []);
      bySys.get(sys).push(item);
    }
    groups = [...bySys.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([sys, rows]) => ({ id: sys, label: systemLabel(sys), tone: "", items: rows }));
  } else if (state.groupBy === "none") {
    groups = sorted.length ? [{ id: "all", label: "", tone: "", items: sorted }] : [];
  } else {
    groups = STATE_GROUPS.map(([key, label, tone]) => ({
      id: key,
      label,
      tone,
      items: sorted.filter((item) => groupKeyOfState(item.state) === key),
    })).filter((g) => g.items.length > 0);
  }

  const flatItems = groups.flatMap((g) => g.items);
  return {
    total: queuePool.length,
    reviewCount,
    failedCount,
    systems,
    filtered: sorted,
    groups,
    flatItems,
  };
}

export function resolveSelectedOutboxId(route, state = outboxState.peek(), view = computeOutboxView(state)) {
  const slug = String(route?.path?.[0] ?? "").trim();
  if (slug) {
    const exact = state.items.find((x) => x.id.toLowerCase() === slug.toLowerCase());
    if (exact) return exact.id;
    if (/^OB-\d+$/i.test(slug)) return `OB-${slug.slice(3)}`;
    if (/^\d+$/.test(slug)) return `OB-${slug}`;
    return slug;
  }
  if (state.selectedId && view.flatItems.some((x) => x.id === state.selectedId)) {
    return state.selectedId;
  }
  const firstReview = view.flatItems.find((x) => needsReview(x));
  if (firstReview) return firstReview.id;
  return view.flatItems[0]?.id ?? state.items[0]?.id ?? "";
}

export function applyOutboxStreamEvent(event) {
  if (!event || typeof event !== "object") return false;
  const kind = String(event.kind || "");
  if (kind === "reset") {
    loadOutboxList({ silent: true });
    const sel = outboxState.peek().selectedId;
    if (sel) loadOutboxDetail(sel, { silent: true });
    return true;
  }
  if (!kind.startsWith("outbox.")) return false;
  const data = event.data && typeof event.data === "object" ? event.data : null;
  if (data?.id) {
    const st = outboxState.peek();
    const existing = st.items.find((x) => x.id === data.id);
    const merged = existing ? { ...existing, ...data } : data;
    if (kind === "outbox.sent" && !merged.state) merged.state = "sent";
    if (kind === "outbox.failed" && !merged.state) merged.state = "failed";
    upsertItem(merged);
  }
  clearTimeout(reloadTimer);
  reloadTimer = setTimeout(() => {
    reloadTimer = null;
    loadOutboxList({ silent: true });
    const sel = outboxState.peek().selectedId;
    if (sel && (!data?.id || data.id === sel)) {
      loadOutboxDetail(sel, { silent: true });
    }
  }, 120);
  return true;
}

function ensureStreamSubscription() {
  if (streamSubscribed) return;
  streamSubscribed = true;
  onStreamEvent((event) => {
    applyOutboxStreamEvent(event);
  });
}

export function startOutboxSidebarSync() {
  ensureStreamSubscription();
  if (sidebarSyncStarted) return;
  sidebarSyncStarted = true;
  if (!outboxState.peek().loaded && !outboxState.peek().loading) {
    loadOutboxList({ silent: true });
  }
}

export function OutboxSubtitle() {
  const st = outboxState.value;
  const review = st.items.filter((x) => needsReview(x)).length;
  return html`${review} to review · nothing leaves without your approval`;
}

export function OutboxDraftBlock({
  item,
  detail = null,
  now = Date.now(),
  compact = false,
  showDestination = false,
  selectedRev = null,
  onSelectRevision = null,
  busy = false,
  onApprove = null,
  onEditSave = null,
  onHold = null,
  onDiscard = null,
  onUndo = null,
  onRemember = null,
  onRetry = null,
  rememberInfo = null,
}) {
  if (!item) return null;
  const buffers = outboxState.value.draftBuffers;
  const { sorted, aiBody, latestBody } = revBodies(detail, item);
  const editable = canEditOutbox(item);
  const bufferText = item.id in buffers ? buffers[item.id] : latestBody;
  const edited = isDraftEdited(detail, item, bufferText);
  const readingRev = selectedRev != null ? sorted.find((r) => Number(r.rev) === Number(selectedRev)) : null;
  const previewBody = detail?.preview?.body;
  const showPreview = Boolean(previewBody && previewBody !== latestBody && previewBody !== bufferText);
  const canUndo = canUndoOutbox(item, now);
  const isApproved = item.state === "approved";
  const isHeld = item.state === "held";
  const isSent = item.state === "sent";
  const isFailed = item.state === "failed";
  const isTerminal = isSent || item.state === "rejected" || item.state === "discarded";
  const aud = String(item.audience || "self");

  const handleKeyDown = (event) => {
    if (event.key === "Escape" && editable) {
      onEditSave?.(item);
    }
  };
  const handleBlur = () => {
    if (editable && item.id in outboxState.peek().draftBuffers) {
      onEditSave?.(item);
    }
  };

  return html`<div class=${`ob-draft-block${compact ? " compact" : ""}`} data-outbox-block=${item.id}>
    ${showDestination ? html`<div class="ob-panel ob-pad ob-compact-dest">
      <dl class="ob-kv">
        <dt class="ob-lbl">To</dt>
        <dd class="ob-kv-val mono">${systemLabel(systemOfItem(item))} · ${item.object || item.target}</dd>
        <dt class="ob-lbl">Audience</dt>
        <dd class=${`ob-kv-val mono ${isWarnAudience(aud) ? "ob-aud-warn" : "ob-aud-self"}`}>${aud}</dd>
        <dt class="ob-lbl">Posts as</dt>
        <dd class="ob-kv-val mono">${item.posts_as || "—"}</dd>
        <dt class="ob-lbl">State</dt>
        <dd class="ob-kv-val">
          ${renderOutboxStateBadge(item)}
          ${" "}<a class="ob-link mono" href=${outboxHash(item.id)}>${item.id}</a>
          ${item.task_id ? html` · <a class="ob-link mono" href=${taskHash(item.task_id)}>${item.task_id}</a>` : null}
        </dd>
      </dl>
    </div>` : null}

    <section class="ob-sec" aria-label="Diff against AI draft">
      ${readingRev ? html`
        <div class="ob-sec-head">
          <div class="ob-lbl">Revision ${readingRev.rev} · by ${readingRev.by || "unknown"} · ${formatOutboxStamp(readingRev.at)}</div>
          <button type="button" class="ob-btn ghost ob-back-live" onClick=${() => onSelectRevision?.(null)}>Back to live</button>
        </div>
        ${Number(readingRev.rev) > 1
          ? html`<${WordDiff} before=${aiBody} after=${readingRev.body ?? ""} afterLabel=${`Rev ${readingRev.rev}`} />`
          : html`<div class="ob-wdiff-plain">${readingRev.body ?? ""}</div>`}
      ` : edited ? html`
        <div class="ob-lbl">Your edit against the AI draft</div>
        <${WordDiff} before=${aiBody} after=${bufferText} />
      ` : html`
        <div class="ob-lbl">AI draft, not edited yet</div>
        <div class="ob-wdiff-plain">${aiBody}</div>
      `}
    </section>

    <section class="ob-sec" aria-label="Text that will send">
      <div class="ob-lbl">${editable ? "Text that will send" : "Text"}</div>
      <textarea
        class="ob-ta"
        rows=${compact ? 4 : 5}
        data-outbox-draft=${item.id}
        aria-label=${editable ? "Text that will send" : "Draft text (read only)"}
        readOnly=${!editable}
        value=${bufferText}
        onInput=${(e) => { if (editable) setDraftBuffer(item.id, e.currentTarget.value); }}
        onKeyDown=${handleKeyDown}
        onBlur=${handleBlur}></textarea>
      ${showPreview ? html`<div class="ob-preview-box">
        <div class="ob-lbl">Remote preview</div>
        <pre class="ob-preview-text mono">${previewBody}</pre>
      </div>` : null}
      ${isSent ? html`<div class="ob-done-row mono muted">
        <span class="ob-chip plain">✓ Sent</span>
        ${item.sent_at ? html`<span>${formatOutboxStamp(item.sent_at)}</span>` : null}
        ${item.sent_ref ? html`<span>· ${item.sent_ref}</span>` : null}
      </div>` : isTerminal ? html`<div class="ob-done-row mono muted">
        ${renderOutboxStateBadge(item)}
        ${item.reject_reason ? html`<span>${item.reject_reason}</span>` : null}
      </div>` : html`<div class="ob-acts">
        ${!isFailed ? html`<button type="button" class="ob-btn primary" data-primary-candidate="" data-act="approve-outbox"
          disabled=${busy}
          onClick=${() => onApprove?.(item)}>
          ${isApproved || isHeld ? "Send now" : "Approve and send"} <kbd>⌘↵</kbd>
        </button>` : null}
        ${editable ? html`<button type="button" class="ob-btn" data-act="edit-outbox" disabled=${busy}
          onClick=${(e) => {
            const ta = e.currentTarget.closest("[data-outbox-block]")?.querySelector("textarea.ob-ta");
            ta?.focus();
          }}>Edit <kbd>i</kbd></button>` : null}
        ${isApproved || isHeld ? html`<button type="button" class="ob-btn" data-act="hold-outbox" disabled=${busy}
          onClick=${() => onHold?.(item)}>
          ${isHeld ? "Resume" : "Hold"} <kbd>s</kbd>
        </button>` : editable ? html`<button type="button" class="ob-btn" data-act="hold-outbox" disabled=${true}
          title="Approve first to hold during the send window">Hold</button>` : null}
        ${canUndo ? html`<button type="button" class="ob-btn" data-act="undo-outbox" disabled=${busy}
          onClick=${() => onUndo?.(item)}>Undo <kbd>u</kbd></button>` : null}
        ${isFailed && onRetry ? html`<button type="button" class="ob-btn primary" data-act="retry-outbox" disabled=${busy}
          onClick=${() => onRetry?.(item)}>Retry <kbd>⇧r</kbd></button>` : null}
        <button type="button" class="ob-btn" data-act="discard-outbox" disabled=${busy}
          onClick=${() => onDiscard?.(item)}>
          ${isApproved ? "Reject" : "Discard"} <kbd>dd</kbd>
        </button>
        ${editable && rememberInfo ? html`<button type="button" class="ob-btn" data-act="remember-outbox"
          disabled=${busy || !rememberInfo.allowed}
          title=${rememberInfo.allowed ? `Approve and draft target rule ${rememberInfo.ruleName}` : rememberInfo.reason}
          onClick=${() => onRemember?.(item)}>
          Remember <kbd>m</kbd>
        </button>` : null}
        ${isHeld ? html`<span class="ob-chip plain">held</span>` : null}
        ${isApproved && item.send_at && Date.parse(item.send_at) > now
          ? html`<span class="ob-window mono muted">sends ${formatCountdown(item.send_at, now)}</span>`
          : null}
      </div>`}
    </section>
  </div>`;
}

function menuChoice(label, checked, onClick, count) {
  return html`<button type="button" role="menuitemcheckbox" aria-checked=${checked} onClick=${onClick}>
    <span>${checked ? "✓" : "　"} ${label}</span>
    ${count == null ? null : html`<b>${count}</b>`}
  </button>`;
}

function findTriageIdForOutbox(outboxId) {
  const items = inboxState.value?.items ?? [];
  const hit = items.find((it) => it?.outbox_id === outboxId || it?.subject === `outbox:${String(outboxId || "").replace(/^OB-/i, "")}`);
  return hit?.id ?? "";
}

function buildOutboxHints(item) {
  const out = [[["j", "k"], "move"], [["Enter"], "open"]];
  if (canEditOutbox(item)) out.push([["i"], "edit"], [["Cmd Enter"], "approve"], [["dd"], "discard"]);
  else if (item?.state === "approved" || item?.state === "held") out.push([["Cmd Enter"], "send now"], [["s"], "hold"], [["u"], "undo"]);
  else if (item?.state === "failed") out.push([["⇧r"], "retry"], [["dd"], "discard"]);
  out.push([["c"], "new draft"], [["/"], "search"]);
  return out;
}

export class OutboxQueue extends Component {
  componentDidMount() {
    ensureStreamSubscription();
    loadOutboxList();
    loadOutboxConfig();
    this.syncSelection();
  }

  componentDidUpdate() {
    this.syncSelection();
  }

  syncSelection() {
    const host = this.base;
    if (!host) return;
    const st = outboxState.peek();
    const view = computeOutboxView(st);
    const selectedId = resolveSelectedOutboxId(this.props.route, st, view);
    const currentItem = st.items.find((x) => x.id === selectedId) ?? st.details[selectedId]?.item ?? null;

    host.uiCreate = () => triggerNewDraftNotice();
    host.uiSelect = (id) => {
      if (id && id !== outboxState.peek().selectedId) {
        patchOutbox({ selectedId: id, selectedRev: null });
        if (globalThis.location && location.hash !== outboxHash(id)) {
          location.hash = outboxHash(id);
        }
      }
    };
    host.uiContext = (rowId) => {
      const targetId = rowId || selectedId;
      const target = st.items.find((x) => x.id === targetId) ?? currentItem;
      return {
        outbox: true,
        item: target,
        hints: buildOutboxHints(target),
        open: () => {
          if (target?.id && globalThis.location) location.hash = outboxHash(target.id);
        },
        insert: () => {
          if (!canEditOutbox(target)) return false;
          const ta = document.querySelector("#pane-focus textarea.ob-ta");
          if (ta && !ta.readOnly) { ta.focus(); return true; }
          return false;
        },
        submit: () => { if (target) approveOutboxItem(target, { advance: true }); },
        remove: () => { if (target) openDiscardOutbox(target, { advance: true }); },
        undo: () => undoOutboxItem(target),
        remember: () => { if (target) approveAndRememberOutbox(target, { advance: true }); },
        setAside: target && (target.state === "approved" || target.state === "held")
          ? { name: "hold", label: "Hold", run: () => holdOutboxItem(target, { advance: true }) }
          : null,
        triage: true,
        snooze: () => { if (target) holdOutboxItem(target, { advance: true }); },
        retry: () => {
          if (target?.state === "failed") {
            retryOutboxItem(target, {
              onUpdated: (u) => { upsertItem(u); loadOutboxDetail(u.id, { silent: true }); },
              onReload: (id) => { loadOutboxDetail(id, { silent: true }); loadOutboxList({ silent: true }); },
            });
          }
        },
        destructive: () => { if (target) openDiscardOutbox(target, { advance: true }); },
      };
    };
    syncList(host);
    if (selectedId) selectItem("outbox-queue", selectedId, "queue");
  }

  render({ route, now, retry }) {
    const st = outboxState.value;
    if (st.loading && !st.loaded) {
      return html`<div class="ob-queue-shell"><${Loading} what="outbox" /></div>`;
    }
    if (st.error && !st.items.length) {
      return html`<div class="ob-queue-shell"><${Fault} what="Outbox" fault=${st.error} retry=${() => { loadOutboxList(); retry?.(); }} /></div>`;
    }
    const view = computeOutboxView(st);
    const selectedId = resolveSelectedOutboxId(route, st, view);

    const activeChips = st.filters.map((id) => {
      if (id === "st:review") return [id, "To review"];
      if (id === "st:failed") return [id, "Failed"];
      if (id.startsWith("sys:")) return [id, systemLabel(id.slice(4))];
      return [id, id];
    });

    return html`<div class="ob-queue-shell" data-list="outbox-queue">
      <div class="ui-list-header ob-list-header">
        <${Menu} label="Group" title="Group drafts">${(close) => [
          menuChoice("State", st.groupBy === "state", () => { setOutboxGroupBy("state"); close(); }),
          menuChoice("System", st.groupBy === "system", () => { setOutboxGroupBy("system"); close(); }),
          menuChoice("None", st.groupBy === "none", () => { setOutboxGroupBy("none"); close(); }),
        ]}<//>
        <${Menu} label="Filter" title="Filter drafts">${() => [
          menuChoice("To review", st.filters.includes("st:review"), () => toggleOutboxFilter("st:review"), view.reviewCount),
          menuChoice("Failed", st.filters.includes("st:failed"), () => toggleOutboxFilter("st:failed"), view.failedCount),
          ...(view.systems.length ? [html`<div key="sep" class="ui-menu-label">System</div>`] : []),
          ...view.systems.map(([sys, cnt]) => menuChoice(
            systemLabel(sys),
            st.filters.includes(`sys:${sys}`),
            () => toggleOutboxFilter(`sys:${sys}`),
            cnt,
          )),
        ]}<//>
        ${activeChips.length ? html`<div class="ui-list-chips">${activeChips.map(([id, label]) => html`
          <button key=${id} type="button" class="ui-list-chip" title=${`Remove ${label}`} onClick=${() => toggleOutboxFilter(id)}>
            <span>${label}</span><span aria-hidden="true">×</span>
          </button>`)}</div>` : null}
        <input type="search" data-search="" aria-label="Search outbox drafts" placeholder="/ search"
          value=${st.query} spellcheck="false" autoComplete="off"
          onInput=${(e) => setOutboxQuery(e.currentTarget.value)} />
        <span class="ui-list-count" title=${`${view.filtered.length} drafts`}>${view.filtered.length}</span>
        <${Menu} label="⇅" title=${`Sort: ${st.sort === "system" ? "System" : "Recent"}`}>${(close) => [
          menuChoice("Recent", st.sort === "recent", () => { setOutboxSort("recent"); close(); }),
          menuChoice("System", st.sort === "system", () => { setOutboxSort("system"); close(); }),
        ]}<//>
        <button type="button" class="ob-new-btn" data-act="new-draft" title="New draft (c)" onClick=${triggerNewDraftNotice}>
          <kbd>c</kbd> New draft
        </button>
      </div>
      <div class="ob-list-scroll">
        ${view.groups.length ? view.groups.map((grp) => html`<section key=${grp.id} class="ob-grp-sec">
          ${grp.label ? html`<div class="ob-grp-h">
            <span class=${`ob-grp-lbl${grp.tone ? ` ${grp.tone}` : ""}`}>${grp.label}</span>
            <span class="ob-grp-n mono muted">${grp.items.length}</span>
          </div>` : null}
          ${grp.items.map((item) => {
            const sel = item.id === selectedId;
            const sys = systemOfItem(item);
            return html`<a key=${item.id}
              class=${`ob-row${sel ? " sel" : ""}`}
              data-row="" data-item=${item.id}
              href=${outboxHash(item.id)}
              aria-current=${sel ? "page" : undefined}
              title=${`${item.id} · ${item.kind} · ${item.object || item.target}`}>
              <span class="ob-rk mono">${sys}</span>
              <span class="ob-rkind mono muted">${item.kind}</span>
              <span class="ob-rt">${item.object || item.plain_summary || item.summary || item.id}</span>
              ${item.state === "held" ? html`<span class="ob-chip plain ob-row-chip">held</span>` : null}
              ${item.task_id ? html`<span class="ob-rtask mono muted">${item.task_id}</span>` : null}
              <span class="ob-ra mono muted">${formatOutboxAge(item.created, now)}</span>
            </a>`;
          })}
        </section>`) : html`<${Empty} what=${st.query || st.filters.length ? "No matching outbox drafts." : "No outbox drafts."} />`}
      </div>
    </div>`;
  }
}

export class OutboxFocus extends Component {
  componentDidMount() {
    ensureStreamSubscription();
    loadOutboxConfig();
    this.syncDetail();
  }

  componentDidUpdate(prevProps) {
    if (prevProps.route?.path?.[0] !== this.props.route?.path?.[0]) {
      patchOutbox({ selectedRev: null });
    }
    this.syncDetail();
  }

  syncDetail() {
    const st = outboxState.peek();
    const view = computeOutboxView(st);
    const id = resolveSelectedOutboxId(this.props.route, st, view);
    if (!id) return;
    if (st.selectedId !== id) {
      patchOutbox({ selectedId: id, selectedRev: null });
    }
    if (!st.details[id]) {
      loadOutboxDetail(id, { markOpened: true });
    }
    const host = this.base;
    if (!host) return;
    const item = st.details[id]?.item ?? st.items.find((x) => x.id === id) ?? null;
    host.uiCreate = () => triggerNewDraftNotice();
    host.uiContext = () => ({
      outbox: true,
      triage: true,
      item,
      hints: buildOutboxHints(item),
      insert: () => {
        if (!canEditOutbox(item)) return false;
        const ta = host.querySelector("textarea.ob-ta");
        if (ta && !ta.readOnly) { ta.focus(); return true; }
        return false;
      },
      submit: () => { if (item) approveOutboxItem(item, { advance: true }); },
      destructive: () => { if (item) openDiscardOutbox(item, { advance: true }); },
      snooze: () => { if (item) holdOutboxItem(item, { advance: true }); },
      undo: () => undoOutboxItem(item),
      remember: () => { if (item) approveAndRememberOutbox(item, { advance: true }); },
      retry: () => {
        if (item?.state === "failed") {
          retryOutboxItem(item, {
            onUpdated: (u) => { upsertItem(u); loadOutboxDetail(u.id, { silent: true }); },
            onReload: (itemId) => { loadOutboxDetail(itemId, { silent: true }); loadOutboxList({ silent: true }); },
          });
        }
      },
    });
    refreshKeybar();
  }

  render({ route, now, retry }) {
    const st = outboxState.value;
    const view = computeOutboxView(st);
    const id = resolveSelectedOutboxId(route, st, view);
    if (!id) {
      if (st.loading && !st.loaded) return html`<div class="ob-empty-focus"><${Loading} what="outbox draft" /></div>`;
      return html`<div class="ob-empty-focus"><${Empty} what="No outbox drafts waiting for review." /></div>`;
    }
    const detail = st.details[id] ?? null;
    const item = detail?.item ?? st.items.find((x) => x.id === id) ?? null;
    if (!item) {
      if (detail?.error) {
        return html`<div class="ob-empty-focus"><${Fault} what=${`Draft ${id}`} fault=${detail.error} retry=${() => { loadOutboxDetail(id); retry?.(); }} /></div>`;
      }
      return html`<div class="ob-empty-focus"><${Loading} what=${`draft ${id}`} /></div>`;
    }

    const triageId = findTriageIdForOutbox(item.id);
    const busy = Boolean(st.busy[item.id]);
    const rememberInfo = rememberInfoFor(item, st.rules);

    const handleRetry = () => retryOutboxItem(item, {
      onUpdated: (updated) => {
        upsertItem(updated);
        loadOutboxDetail(updated.id, { silent: true });
      },
      onReload: (itemId) => {
        loadOutboxDetail(itemId, { silent: true });
        loadOutboxList({ silent: true });
      },
    });

    return html`<div class="ob-focus-wrap" data-outbox-id=${item.id} data-list="outbox-focus">
      <div class="ob-focus-inner">
        <header class="ob-dhead">
          <div class="ob-dmeta">
            ${renderOutboxStateBadge(item)}
            <span class="mono">${item.id}</span>
            <span class="mono muted">${item.kind}</span>
            ${item.task_id ? html`<a class="ob-link mono" href=${taskHash(item.task_id)}>${item.task_id}</a>` : null}
            ${triageId ? html`<a class="ob-link mono" href=${triageHash(triageId)}>${triageId}</a>` : null}
            ${item.drafted_by ? html`<span class="muted">drafted by ${item.drafted_by}</span>` : null}
          </div>
          <h2 class="ob-dtitle">${draftTitle(item)}</h2>
        </header>

        <${OutboxErrorBlock}
          item=${item}
          attempts=${detail?.attempts ?? []}
          triageId=${triageId}
          busy=${busy}
          onRetry=${handleRetry} />

        <${OutboxDraftBlock}
          item=${item}
          detail=${detail}
          now=${now}
          selectedRev=${st.selectedRev}
          onSelectRevision=${selectOutboxRevision}
          busy=${busy}
          onApprove=${(target) => approveOutboxItem(target, { advance: true })}
          onEditSave=${(target) => saveOutboxEdit(target)}
          onHold=${(target) => holdOutboxItem(target, { advance: true })}
          onDiscard=${(target) => openDiscardOutbox(target, { advance: true })}
          onUndo=${(target) => undoOutboxItem(target)}
          onRemember=${(target) => approveAndRememberOutbox(target, { advance: true })}
          onRetry=${handleRetry}
          rememberInfo=${rememberInfo} />

        <${OutboxDestinationBlock} item=${item} now=${now} />
        <${OutboxRedactionsBlock} redactions=${detail?.redactions ?? []} currentRev=${item.rev} />
        <${OutboxRevisionsBlock}
          revisions=${detail?.revisions ?? []}
          selectedRev=${st.selectedRev}
          onSelectRevision=${selectOutboxRevision} />
      </div>
    </div>`;
  }
}

registerTaskOutboxApprover(async (draft, ctx) => {
  if (!draft?.id) return;
  const res = await approveOutboxItem(draft, {
    advance: false,
    onAfter: () => ctx?.refresh?.(),
  });
  if (res.ok) ctx?.refresh?.();
});
