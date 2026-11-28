import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { signal, effect } from "./vendor-signals.js";
import { taskActivity, runHash } from "./ui-data.js";
import { webFetch } from "./ui-request.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { onStreamEvent } from "./ui-live.js";
import { notice, failed } from "./ui-notice.js";
import { mode, syncList } from "./ui-keys.js";
import { Empty, Fault, Loading } from "./ui-states.js";
import { registerTaskTab, setTaskTab, taskScreenState } from "./ui-task.js";

const html = htm.bind(h);

export const TASK_COMMENTS_ROOT = "/api/v1/tasks";
export const SOURCE_REPLY_NOTICE = "Source replies are not built yet";

export const activityState = signal({
  id: "",
  comments: [],
  runs: [],
  events: [],
  optimistic: [],
  expanded: {},
  runTurns: {},
  drafts: {},
  posting: false,
  loaded: false,
  error: null,
});

let historyController = null;
let historySeq = 0;
let activityUnsub = null;
let refreshTimer = null;

function patchActivity(change) {
  activityState.value = { ...activityState.peek(), ...change };
}

export function observeActivitySignals() {
  activityState.value;
}

export function isAgentActor(actor) {
  const raw = String(actor ?? "").trim().toLowerCase();
  if (!raw) return false;
  return raw.startsWith("agent") || raw.startsWith("a:") || raw.includes("plan") || raw.includes("build") || raw.includes("triage");
}

export function isOwnerActor(actor) {
  const raw = String(actor ?? "").trim().toLowerCase();
  return raw === "owner" || raw.startsWith("u:") || raw === "hand" || raw === "you";
}

export function formatActor(actor) {
  const raw = String(actor ?? "").trim();
  if (!raw) return "arete";
  if (raw === "owner" || raw === "hand") return "owner";
  if (raw.startsWith("u:")) return raw.slice(2) || "owner";
  if (raw.startsWith("agent:")) return `agent ${raw.slice(6)}`;
  if (raw.startsWith("a:")) return `agent ${raw.slice(2)}`;
  return raw;
}

export function actorGlyph(actor) {
  if (isOwnerActor(actor)) return "●";
  if (isAgentActor(actor)) return "◇";
  return "○";
}

function formatStamp(iso) {
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return "";
  const d = new Date(ts);
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  return `${months[d.getMonth()]} ${d.getDate()} ${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
}

function money(value) {
  return Number.isFinite(value) && value > 0 ? `$${Number(value).toFixed(2)}` : "";
}

function describeEvent(ev) {
  const kind = String(ev?.kind || "");
  const data = ev?.data && typeof ev.data === "object" ? ev.data : {};
  if (typeof data.summary === "string" && data.summary.trim()) return data.summary.trim();
  if (typeof data.text === "string" && data.text.trim()) return data.text.trim();
  if (typeof data.message === "string" && data.message.trim()) return data.message.trim();
  if (typeof data.body === "string" && data.body.trim()) return data.body.trim();
  if (kind === "task.created") return `created task${data.title ? `: ${data.title}` : ""}`;
  if (kind === "task.changed") {
    if (data.state) return `moved task to ${data.state}`;
    if (data.priority != null) return `set priority to P${data.priority}`;
    return "updated task";
  }
  if (kind === "task_ref.changed") return `linked ${data.ref || data.key || "source"}`;
  if (kind === "outbox.drafted") return `Drafted ${data.id || "outbox item"}`;
  if (kind === "outbox.sent") return `Sent ${data.id || "outbox item"}`;
  if (kind === "outbox.changed") return `Updated ${data.id || "outbox item"}${data.state ? ` (${data.state})` : ""}`;
  return kind || "event";
}

function eventDetailText(ev) {
  const data = ev?.data && typeof ev.data === "object" ? ev.data : {};
  if (typeof data.detail === "string" && data.detail.trim()) return data.detail.trim();
  if (typeof data.plan === "string" && data.plan.trim()) return data.plan.trim();
  if (typeof data.body === "string" && data.body.trim()) return data.body.trim();
  const entries = Object.entries(data).filter(([k, v]) => v != null && String(v).trim() !== "" && !["id", "task_id", "version"].includes(k));
  if (entries.length) {
    return entries.map(([k, v]) => `${k}: ${typeof v === "object" ? JSON.stringify(v) : String(v)}`).join(" · ");
  }
  return "Agent event detail. Full turns live on the run page.";
}

function firstLine(text) {
  return String(text ?? "").split(/\r?\n/)[0].trim();
}

export function buildActivityRows({ comments = [], runs = [], events = [], outbox = [], optimistic = [] } = {}) {
  const rows = [];
  const confirmedBodies = new Set();
  const seenDraftIds = new Set();

  for (const c of Array.isArray(comments) ? comments : []) {
    const body = String(c?.body ?? "");
    confirmedBodies.add(body.trim());
    const actor = c?.author || "owner";
    const agent = isAgentActor(actor);
    const obMatch = /OB-\d+/.exec(body);
    const matchedDraft = obMatch ? (outbox ?? []).find((o) => o.id === obMatch[0]) : null;
    if (matchedDraft && /drafted/i.test(body)) {
      seenDraftIds.add(matchedDraft.id);
      rows.push({
        id: `comment:${c.id ?? c.ts}`,
        kind: "drafted",
        who: formatActor(actor),
        glyph: actorGlyph(actor),
        text: firstLine(body),
        draftPreview: matchedDraft.plain_summary || matchedDraft.summary || `${matchedDraft.kind} to ${matchedDraft.object}`,
        outboxId: matchedDraft.id,
        at: c.created || c.ts || "",
        isAgent: agent,
        expandable: false,
      });
      continue;
    }
    rows.push({
      id: `comment:${c.id ?? c.ts}`,
      kind: "comment",
      who: formatActor(actor),
      glyph: actorGlyph(actor),
      text: agent ? firstLine(body) : body,
      detail: agent ? body : "",
      at: c.created || c.ts || "",
      isAgent: agent,
      expandable: agent,
    });
  }

  for (const opt of Array.isArray(optimistic) ? optimistic : []) {
    const body = String(opt?.body ?? "").trim();
    if (!body || confirmedBodies.has(body)) continue;
    rows.push({
      id: opt.id,
      kind: "comment",
      who: formatActor(opt.author || "owner"),
      glyph: "●",
      text: body,
      detail: "",
      at: opt.at || "",
      isAgent: false,
      expandable: false,
      pending: true,
    });
  }

  const runStartEvents = new Set();
  for (const ev of Array.isArray(events) ? events : []) {
    const kind = String(ev?.kind || "");
    if (kind === "comment.changed") continue;
    const actor = ev?.actor_name || ev?.actor || "arete";
    const text = describeEvent(ev);
    const agent = isAgentActor(actor) || kind.includes("agent") || kind.includes("plan");
    const obMatch = /OB-\d+/.exec(text) || (ev?.data?.id && /^OB-\d+$/.test(String(ev.data.id)) ? [String(ev.data.id)] : null);
    if (obMatch && (kind === "outbox.drafted" || /drafted/i.test(text))) {
      const obId = obMatch[0];
      if (!seenDraftIds.has(obId)) {
        seenDraftIds.add(obId);
        const ob = (outbox ?? []).find((o) => o.id === obId);
        rows.push({
          id: `event:${ev.id ?? ev.seq}`,
          kind: "drafted",
          who: formatActor(actor),
          glyph: actorGlyph(actor),
          text: `Drafted ${obId}`,
          draftPreview: ob?.plain_summary || ob?.summary || (ob ? `${ob.kind} to ${ob.object}` : text),
          outboxId: obId,
          at: ev.at || "",
          isAgent: agent,
          expandable: false,
        });
        continue;
      }
    }
    const runMatch = kind === "run.started" ? (ev?.data?.id || ev?.data?.run) : null;
    if (runMatch) runStartEvents.add(String(runMatch));
    rows.push({
      id: `event:${ev.id ?? ev.seq}`,
      kind: runMatch ? "run-started" : "event",
      runId: runMatch ? String(runMatch) : "",
      who: formatActor(actor),
      glyph: actorGlyph(actor),
      text: firstLine(text),
      detail: agent ? eventDetailText(ev) : "",
      at: ev.at || "",
      isAgent: agent,
      expandable: Boolean(agent || runMatch),
    });
  }

  for (const r of Array.isArray(runs) ? runs : []) {
    if (!r?.id) continue;
    if (!runStartEvents.has(r.id)) {
      const target = [r.device, r.adw].filter(Boolean).join(" · ");
      rows.push({
        id: `run-start:${r.id}`,
        kind: "run-started",
        runId: r.id,
        run: r,
        who: "arete",
        glyph: "○",
        text: `started run ${r.id}${target ? ` on ${target}` : ""}`,
        at: r.started || r.created || "",
        isAgent: false,
        expandable: true,
      });
    }
    if (r.finished) {
      rows.push({
        id: `run-end:${r.id}`,
        kind: "run-ended",
        runId: r.id,
        who: "arete",
        glyph: "○",
        text: `run ${r.id} ended: ${r.status || "done"}`,
        at: r.finished,
        isAgent: false,
        expandable: false,
      });
    }
  }

  for (const ob of Array.isArray(outbox) ? outbox : []) {
    if (!ob?.id || seenDraftIds.has(ob.id)) continue;
    seenDraftIds.add(ob.id);
    const actor = ob.drafted_by || "agent";
    rows.push({
      id: `draft:${ob.id}`,
      kind: "drafted",
      outboxId: ob.id,
      who: formatActor(actor),
      glyph: actorGlyph(actor),
      text: `Drafted ${ob.id} ${ob.kind || "draft"}`,
      draftPreview: ob.plain_summary || ob.summary || `${ob.kind} to ${ob.object}`,
      at: ob.created || ob.updated || "",
      isAgent: isAgentActor(actor),
      expandable: false,
    });
  }

  rows.sort((a, b) => {
    const ta = Date.parse(a.at);
    const tb = Date.parse(b.at);
    const va = Number.isFinite(ta) ? ta : 0;
    const vb = Number.isFinite(tb) ? tb : 0;
    return vb - va || String(b.id).localeCompare(String(a.id));
  });

  return rows;
}

export async function loadTaskActivity(id, { silent = false } = {}) {
  const cleanId = String(id ?? "").trim();
  if (!cleanId) return;
  historyController?.abort();
  const controller = historyController = new AbortController();
  const seq = ++historySeq;
  const routes = taskActivity(cleanId);
  const prev = activityState.peek();
  if (!silent && prev.id !== cleanId) {
    patchActivity({
      id: cleanId,
      comments: [],
      runs: [],
      events: [],
      optimistic: [],
      expanded: {},
      loaded: false,
      error: null,
    });
  }
  try {
    const response = await webFetch(routes.history, { cache: "no-store", signal: controller.signal });
    const body = await response.json().catch(() => null);
    if (controller.signal.aborted || seq !== historySeq) return;
    if (!response.ok) {
      patchActivity({
        id: cleanId,
        loaded: true,
        error: { status: response.status, message: body?.detail ?? body?.error ?? `HTTP ${response.status}` },
      });
      return;
    }
    const comments = Array.isArray(body?.comments) ? body.comments : [];
    const runs = Array.isArray(body?.runs) ? body.runs : [];
    const events = Array.isArray(body?.events) ? body.events : [];
    const confirmedBodies = new Set(comments.map((c) => String(c?.body ?? "").trim()));
    const remainingOpt = activityState.peek().optimistic.filter((o) => !confirmedBodies.has(String(o.body || "").trim()));
    patchActivity({
      id: cleanId,
      comments,
      runs,
      events,
      optimistic: remainingOpt,
      loaded: true,
      error: null,
    });
  } catch (error) {
    if (!controller.signal.aborted && seq === historySeq) {
      patchActivity({
        id: cleanId,
        loaded: true,
        error: { status: null, message: error?.message || "Network error" },
      });
    }
  }
}

export async function loadRunTurnsForActivity(runId) {
  const id = String(runId ?? "").trim();
  if (!id) return;
  const existing = activityState.peek().runTurns[id];
  if (existing?.loading || existing?.loaded) return;
  const routes = taskActivity(activityState.peek().id || "");
  patchActivity({
    runTurns: { ...activityState.peek().runTurns, [id]: { loading: true, loaded: false, run: null, steps: [], turns: [], error: null } },
  });
  try {
    const res = await webFetch(routes.run(id), { cache: "no-store" });
    const body = await res.json().catch(() => null);
    if (!res.ok) {
      patchActivity({
        runTurns: { ...activityState.peek().runTurns, [id]: { loading: false, loaded: true, run: null, steps: [], turns: [], error: body?.detail ?? body?.error ?? `HTTP ${res.status}` } },
      });
      return;
    }
    const steps = Array.isArray(body?.steps) ? body.steps : [];
    const activeStep = steps.find((s) => s.status === "running" || s.status === "waiting" || s.status === "fault") ?? steps.at(-1) ?? null;
    let turns = [];
    if (activeStep?.node) {
      const turnsRes = await webFetch(routes.stepTurns(id, activeStep.node, activeStep.try || 1), { cache: "no-store" }).catch(() => null);
      if (turnsRes?.ok) {
        const turnsBody = await turnsRes.json().catch(() => null);
        if (Array.isArray(turnsBody?.turns)) turns = turnsBody.turns;
      }
    }
    patchActivity({
      runTurns: {
        ...activityState.peek().runTurns,
        [id]: { loading: false, loaded: true, run: body?.run ?? null, steps, activeStep, turns, error: null },
      },
    });
  } catch (error) {
    patchActivity({
      runTurns: {
        ...activityState.peek().runTurns,
        [id]: { loading: false, loaded: true, run: null, steps: [], turns: [], error: error?.message || "Failed to load run" },
      },
    });
  }
}

export function toggleActivityRow(row) {
  if (!row) return false;
  if (row.kind === "drafted") {
    setTaskTab("outbox");
    return true;
  }
  if (!row.expandable) return false;
  const prev = activityState.peek().expanded;
  const nextOpen = !prev[row.id];
  patchActivity({ expanded: { ...prev, [row.id]: nextOpen } });
  if (nextOpen && row.kind === "run-started" && row.runId) {
    loadRunTurnsForActivity(row.runId);
  }
  return nextOpen;
}

export function setActivityDraft(taskId, text) {
  if (!taskId) return;
  const drafts = { ...activityState.peek().drafts, [taskId]: String(text ?? "") };
  patchActivity({ drafts });
}

export async function postActivityNote(taskId, rawText) {
  const cleanId = String(taskId ?? "").trim();
  const body = String(rawText ?? "").trim();
  if (!cleanId || !body) return null;
  const prev = activityState.peek();
  if (prev.posting) return null;
  const routes = taskActivity(cleanId);
  const optId = `opt:${Date.now()}:${Math.random().toString(36).slice(2, 6)}`;
  const optEntry = { id: optId, author: "owner", body, at: new Date().toISOString(), audience: "self" };
  const nextDrafts = { ...prev.drafts, [cleanId]: "" };
  patchActivity({
    posting: true,
    drafts: nextDrafts,
    optimistic: [optEntry, ...prev.optimistic],
  });
  const request = prepareWrite(routes.comments, { body });
  try {
    const result = await sendWrite(request);
    notice.value = `Added a note to ${cleanId}`;
    patchActivity({ posting: false });
    await loadTaskActivity(cleanId, { silent: true });
    return result;
  } catch (error) {
    const cur = activityState.peek();
    patchActivity({
      posting: false,
      drafts: { ...cur.drafts, [cleanId]: body },
      optimistic: cur.optimistic.filter((o) => o.id !== optId),
    });
    failed(error);
    return null;
  }
}

function eventMatchesTask(event, taskId) {
  if (!taskId) return false;
  const sub = String(event?.subject || "");
  if (sub === `task:${taskId}`) return true;
  if (/^T-\d+$/i.test(taskId) && sub === `task:${taskId.slice(2)}`) return true;
  const d = event?.data ?? {};
  if (d.id === taskId || d.task === taskId || d.task_id === taskId) return true;
  if (/^T-\d+$/i.test(taskId) && String(d.task_id ?? "") === taskId.slice(2)) return true;
  return false;
}

function scheduleActivityRefresh(taskId) {
  if (!taskId) return;
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(() => {
    refreshTimer = null;
    if (activityState.peek().id === taskId) {
      loadTaskActivity(taskId, { silent: true });
    }
  }, 100);
}

function ensureActivityLive() {
  if (activityUnsub) return;
  activityUnsub = onStreamEvent((event) => {
    const curId = activityState.peek().id || taskScreenState.peek().id;
    if (!curId) return;
    if (event.kind === "reset") {
      loadTaskActivity(curId, { silent: true });
      return;
    }
    if (event.kind === "comment.changed" || event.kind.startsWith("task.") || event.kind.startsWith("outbox.") || event.kind.startsWith("run.")) {
      const runs = activityState.peek().runs;
      const runId = event.data?.id || event.data?.run || "";
      if (eventMatchesTask(event, curId) || event.kind === "comment.changed" || event.kind.startsWith("outbox.") || runs.some((r) => r.id === runId)) {
        scheduleActivityRefresh(curId);
      }
    }
  });
}

effect(() => {
  const screenId = taskScreenState.value.id;
  if (screenId && activityState.peek().id !== screenId) {
    ensureActivityLive();
    loadTaskActivity(screenId);
  }
});

function renderRunFoldBody(runId, runTurnsMap) {
  const entry = runTurnsMap[runId];
  if (!entry || entry.loading) {
    return html`<div class="task-act-fold-body muted">Loading run turns…</div>`;
  }
  if (entry.error) {
    return html`<div class="task-act-fold-body">
      <div class="muted">${entry.error}</div>
      <a class="task-link mono" href=${runHash(runId)}>Open the run, all turns</a>
    </div>`;
  }
  const turns = Array.isArray(entry.turns) ? entry.turns.slice(-5) : [];
  const steps = Array.isArray(entry.steps) ? entry.steps : [];
  const run = entry.run;
  const costText = run?.cost_usd != null ? money(run.cost_usd) : "";
  return html`<div class="task-act-fold-body">
    ${entry.activeStep ? html`<div class="task-act-run-meta mono muted">
      ${entry.activeStep.node}${run?.status ? ` · ${run.status}` : ""}${costText ? ` · ${costText}` : ""}
    </div>` : null}
    ${turns.length
      ? html`<div class="task-act-turns">${turns.map((tn, idx) => html`<div key=${tn.n ?? idx} class="task-act-turn">
          <span class="mono muted">#${tn.n ?? idx + 1}</span>
          <span class="task-ell">${tn.tool ? html`<span class="mono">${tn.tool}</span> ` : ""}${tn.summary || tn.text || tn.kind || ""}</span>
        </div>`)}</div>`
      : steps.length
        ? html`<div class="task-act-turns">${steps.map((s, idx) => html`<div key=${`${s.node}-${s.try}-${idx}`} class="task-act-turn">
            <span class="mono">${s.node}</span>
            <span class="mono muted">${s.status}</span>
            ${s.model ? html`<span class="mono muted">${s.model}</span>` : null}
          </div>`)}</div>`
        : html`<div class="muted">No turns recorded yet.</div>`}
    <a class="task-link mono task-act-run-link" href=${runHash(runId)}>Open the run, all turns</a>
  </div>`;
}

export class TaskActivityTab extends Component {
  componentDidMount() {
    ensureActivityLive();
    const id = this.props.ctx?.id;
    if (id && activityState.peek().id !== id) {
      loadTaskActivity(id);
    }
    this.syncListState();
  }

  componentDidUpdate(prevProps) {
    const id = this.props.ctx?.id;
    if (id && id !== prevProps.ctx?.id && activityState.peek().id !== id) {
      loadTaskActivity(id);
    }
    this.syncListState();
  }

  syncListState() {
    const listEl = this.base?.querySelector('[data-list="task-activity"]');
    if (!listEl) return;
    syncList(listEl);
  }

  onSubmit = async (event) => {
    event.preventDefault();
    const taskId = this.props.ctx?.id;
    const draft = activityState.peek().drafts[taskId] ?? "";
    if (!draft.trim()) return;
    const res = await postActivityNote(taskId, draft);
    if (res) {
      const ta = this.base?.querySelector(".task-composer textarea");
      ta?.blur();
      mode.value = "NORMAL";
    }
  };

  render({ ctx }) {
    const act = activityState.value;
    const taskId = ctx?.id || act.id || "";
    const outbox = ctx?.outbox ?? [];
    const comments = act.id === taskId && act.loaded ? act.comments : (ctx?.comments ?? []);
    const runs = act.id === taskId && act.loaded ? act.runs : (ctx?.runs ?? []);
    const events = act.id === taskId ? act.events : [];
    const rows = buildActivityRows({ comments, runs, events, outbox, optimistic: act.id === taskId ? act.optimistic : [] });
    const draft = act.drafts[taskId] ?? "";

    return html`<div class="task-activity-wrap">
      ${act.error && !rows.length
        ? html`<${Fault} what="Activity" fault=${act.error} retry=${() => loadTaskActivity(taskId)} />`
        : !act.loaded && !rows.length
          ? html`<${Loading} what="activity" />`
          : rows.length
            ? html`<div class="task-act-list" data-list="task-activity" aria-label="Task activity timeline">
                ${rows.map((row) => {
                  const isOpen = Boolean(act.expanded[row.id]);
                  if (row.kind === "drafted") {
                    return html`<div key=${row.id} class="task-act-ev task-act-draft" data-row="" data-item=${row.id}
                      onClick=${() => toggleActivityRow(row)}>
                      <span class="task-act-dot" aria-hidden="true">${row.glyph}</span>
                      <div class="task-act-draft-body">
                        <div class="task-act-line">
                          <span class="task-act-who">${row.who}</span>
                          <span class="task-act-txt">${row.text} · <span class="task-link">open in Outbox tab</span></span>
                          <span class="task-act-at mono">${formatStamp(row.at)}</span>
                        </div>
                        ${row.draftPreview ? html`<div class="task-act-draft-preview">${row.draftPreview}</div>` : null}
                      </div>
                    </div>`;
                  }
                  if (row.expandable) {
                    return html`<div key=${row.id} class="task-act-ev" data-row="" data-item=${row.id}
                      aria-expanded=${isOpen ? "true" : "false"}
                      onClick=${() => toggleActivityRow(row)}>
                      <span class="task-act-dot" aria-hidden="true">${row.glyph}</span>
                      <div class="task-act-fold">
                        <div class="task-act-fold-head">
                          <span class="mono" aria-hidden="true">${isOpen ? "▾" : "▸"}</span>
                          <span class="task-act-who">${row.who}</span>
                          <span class="task-act-txt task-ell">${row.text}</span>
                          <span class="task-act-at mono">${formatStamp(row.at)}</span>
                        </div>
                        ${isOpen
                          ? (row.kind === "run-started" && row.runId
                              ? renderRunFoldBody(row.runId, act.runTurns)
                              : html`<div class="task-act-fold-body">${row.detail || row.text}</div>`)
                          : null}
                      </div>
                    </div>`;
                  }
                  return html`<div key=${row.id} class=${`task-act-ev${row.pending ? " pending" : ""}`} data-row="" data-item=${row.id}>
                    <span class="task-act-dot" aria-hidden="true">${row.glyph}</span>
                    <span class="task-act-who">${row.who}</span>
                    <span class="task-act-txt">${row.text}</span>
                    <span class="task-act-at mono">${formatStamp(row.at)}</span>
                  </div>`;
                })}
              </div>`
            : html`<${Empty} what="No activity recorded for this task." />`}

      <form class="task-composer ops-form" onSubmit=${this.onSubmit} aria-label="Note or reply">
        <div class="task-sec-lbl">Note or reply</div>
        <textarea class="task-ta" rows="2"
          aria-label="Note or reply"
          placeholder="Leave an internal note (i to focus, Cmd+Enter to post, Esc to keep draft)"
          value=${draft}
          onInput=${(e) => setActivityDraft(taskId, e.currentTarget.value)}></textarea>
        <div class="task-composer-acts">
          <button type="submit" class="task-btn" data-primary-candidate="" disabled=${act.posting || !draft.trim()}>
            Internal note <kbd>⌘↵</kbd>
          </button>
          <button type="button" class="task-btn ghost" disabled title=${SOURCE_REPLY_NOTICE}>
            Reply to source
          </button>
          <span class="task-composer-hint muted">${SOURCE_REPLY_NOTICE}</span>
        </div>
      </form>
    </div>`;
  }
}

registerTaskTab("activity", {
  render: (ctx) => html`<${TaskActivityTab} ctx=${ctx} />`,
  count: (ctx) => {
    const act = activityState.value;
    const taskId = ctx?.id || "";
    const comments = act.id === taskId && act.loaded ? act.comments : (ctx?.comments ?? []);
    const runs = act.id === taskId && act.loaded ? act.runs : (ctx?.runs ?? []);
    const events = act.id === taskId ? act.events : [];
    const optimistic = act.id === taskId ? act.optimistic : [];
    return buildActivityRows({ comments, runs, events, outbox: ctx?.outbox ?? [], optimistic }).length;
  },
  onActivate: (ctx) => {
    if (ctx?.id) loadTaskActivity(ctx.id, { silent: activityState.peek().id === ctx.id });
  },
});
