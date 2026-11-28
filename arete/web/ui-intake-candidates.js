import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { intake as intakeRoutes, taskHash } from "./ui-data.js";
import { webFetch } from "./ui-request.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite } from "./ui-notice.js";
import { openReason, runAction } from "./ui-actions.js";
import { openPalette } from "./ui-palette.js";

const html = htm.bind(h);

export const ACCEPT_ROUTE_SUFFIX = "/accept";
export const DISMISS_ROUTE_SUFFIX = "/dismiss";
export const CONFIDENCE_CELLS = 10;
export const CONFIDENCE_ASK_THRESHOLD = 70;
export const INTAKE_TABS = ["source", "fields", "matches"];

const ignoreVerb = runAction("ignore", "Ignore", "dd");
const createdOverrides = new Set();
const linkedOverrides = new Set();

export function markCandidateCreated(itemId, n) {
  if (itemId && n != null) {
    const key = `${itemId}:${n}`;
    linkedOverrides.delete(key);
    createdOverrides.add(key);
  }
}

export function markCandidateLinked(itemId, n) {
  if (itemId && n != null) {
    const key = `${itemId}:${n}`;
    createdOverrides.delete(key);
    linkedOverrides.add(key);
  }
}

export function clearCandidateOverrides() {
  createdOverrides.clear();
  linkedOverrides.clear();
}

export function isCandidateCreated(itemId, cand) {
  if (!cand) return false;
  if (cand.state === "accepted") return true;
  if (cand.state === "linked") {
    const key = `${itemId}:${cand.n}`;
    if (linkedOverrides.has(key)) return false;
    if (createdOverrides.has(key)) return true;
    return cand.action === "create";
  }
  return false;
}

export function candidateStatus(itemId, cand) {
  if (!cand) return "proposed";
  if (cand.state === "proposed") return "proposed";
  if (cand.state === "dismissed") return "dismissed";
  if (isCandidateCreated(itemId, cand)) return "accepted";
  return "linked";
}

export function openCandidates(candidates) {
  return (Array.isArray(candidates) ? candidates : []).filter((c) => c && c.state === "proposed");
}

export function candidateMatch(cand) {
  if (!cand) return null;
  const task = cand.match?.task ?? cand.match_task ?? null;
  const rawConf = cand.match?.confidence ?? cand.match_confidence ?? null;
  if (!task && rawConf == null) return null;
  const num = Number(rawConf);
  const hasConf = rawConf != null && Number.isFinite(num);
  const percent = hasConf ? Math.max(0, Math.min(100, Math.round(num <= 1 ? num * 100 : num))) : null;
  const cells = percent != null ? Math.max(0, Math.min(CONFIDENCE_CELLS, Math.round(percent / 10))) : 0;
  return { task: task || null, confidence: hasConf ? (num <= 1 ? num : num / 100) : null, percent, cells };
}

export function candidateSummary(cand) {
  const match = candidateMatch(cand);
  if (cand?.action === "link" && match?.task) {
    return match.percent != null ? `link to ${match.task} · ${match.percent}% match` : `link to ${match.task}`;
  }
  if (match?.task && match.percent != null) {
    return `new task · ${match.percent}% match to ${match.task}`;
  }
  return "new task";
}

export function candidateQuote(cand, rawText) {
  if (!cand) return "";
  if (typeof cand.quote === "string" && cand.quote.length) return cand.quote;
  const text = String(rawText ?? "");
  const start = cand.quote_start;
  const end = cand.quote_end;
  if (Number.isInteger(start) && Number.isInteger(end) && start >= 0 && end > start && end <= text.length) {
    return text.slice(start, end);
  }
  return "";
}

export function highlightQuoteSegments(rawText, candidates) {
  const text = String(rawText ?? "");
  if (!text) return [];
  const ranges = [];
  for (const cand of Array.isArray(candidates) ? candidates : []) {
    if (!cand) continue;
    const start = cand.quote_start;
    const end = cand.quote_end;
    if (Number.isInteger(start) && Number.isInteger(end) && start >= 0 && end > start && end <= text.length) {
      ranges.push([start, end]);
    } else if (typeof cand.quote === "string" && cand.quote.length) {
      const idx = text.indexOf(cand.quote);
      if (idx >= 0) ranges.push([idx, idx + cand.quote.length]);
    }
  }
  if (!ranges.length) return [{ text, mark: false }];
  ranges.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const merged = [];
  for (const [start, end] of ranges) {
    const prev = merged.at(-1);
    if (prev && start <= prev[1]) prev[1] = Math.max(prev[1], end);
    else merged.push([start, end]);
  }
  const out = [];
  let cursor = 0;
  for (const [start, end] of merged) {
    if (start > cursor) out.push({ text: text.slice(cursor, start), mark: false });
    out.push({ text: text.slice(start, end), mark: true });
    cursor = end;
  }
  if (cursor < text.length) out.push({ text: text.slice(cursor), mark: false });
  return out;
}

export function fieldKeysFor(candidates) {
  const seen = new Set();
  const keys = [];
  for (const cand of Array.isArray(candidates) ? candidates : []) {
    const fields = cand?.fields;
    if (!fields || typeof fields !== "object") continue;
    for (const key of Object.keys(fields)) {
      if (!seen.has(key)) {
        seen.add(key);
        keys.push(key);
      }
    }
  }
  return keys;
}

export function formatFieldValue(value) {
  if (value == null) return "";
  if (Array.isArray(value)) return value.map((v) => String(v ?? "")).join(", ");
  if (typeof value === "object") {
    try { return JSON.stringify(value); } catch { return String(value); }
  }
  return String(value);
}

export function buildAcceptPayload(cand, { action = "create", task = "", role = "" } = {}) {
  const entry = { n: cand.n, action };
  if (action === "link") {
    const target = String(task || cand.match?.task || cand.match_task || "").trim();
    if (target) entry.task = target;
    entry.role = role || "related";
  } else if (role) {
    entry.role = role;
  }
  return { candidates: [entry] };
}

export function buildDismissPayload(cand, reason = "") {
  const cleanReason = String(reason ?? "").trim();
  const payload = {};
  if (cand != null) payload.candidates = [cand.n];
  if (cleanReason) payload.reason = cleanReason;
  return payload;
}

export async function acceptCandidate(item, cand, options = {}) {
  if (!item?.id || !cand) return { ok: false };
  const action = options.action === "link" ? "link" : "create";
  const routes = intakeRoutes(item.id);
  const url = `${routes.item(item.id)}${ACCEPT_ROUTE_SUFFIX}`;
  const payload = buildAcceptPayload(cand, { action, task: options.task, role: options.role });
  const request = prepareWrite(url, payload, item);
  options.onBusy?.(true);
  try {
    const result = await sendWrite(request);
    if (action === "create") markCandidateCreated(item.id, cand.n);
    else markCandidateLinked(item.id, cand.n);
    const createdId = result?.tasks?.[0]?.id ?? result?.candidates?.find((c) => c.n === cand.n)?.task_id ?? "";
    if (action === "create" && createdId) {
      notice.value = html`<a class="in-notice-link" href=${taskHash(createdId)}>${createdId}</a> created`;
    } else if (action === "link") {
      const linkedId = payload.candidates[0].task || createdId;
      notice.value = linkedId
        ? html`Linked to <a class="in-notice-link" href=${taskHash(linkedId)}>${linkedId}</a>`
        : `Linked ${item.id}-c${cand.n}`;
    } else {
      notice.value = `Accepted ${item.id}-c${cand.n}`;
    }
    options.onApplied?.(result, { action, n: cand.n, taskId: createdId });
    const remaining = openCandidates(result?.candidates);
    if (!remaining.length) options.onAdvance?.(item.id);
    return { ok: true, result };
  } catch (error) {
    if (error?.conflict) {
      staleWrite.value = "This item changed. Review the latest version before trying again.";
      notice.value = `Conflict on ${item.id} · reloaded latest version`;
      options.onConflict?.(item.id, error.current);
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    options.onBusy?.(false);
  }
}

export async function dismissCandidate(item, cand, reason = "", options = {}) {
  if (!item?.id) return { ok: false };
  const routes = intakeRoutes(item.id);
  const url = `${routes.item(item.id)}${DISMISS_ROUTE_SUFFIX}`;
  const payload = buildDismissPayload(cand, reason);
  const request = prepareWrite(url, payload, item);
  options.onBusy?.(true);
  try {
    const result = await sendWrite(request);
    notice.value = cand ? `Dismissed ${item.id}-c${cand.n}` : `Dismissed ${item.id}`;
    options.onApplied?.(result, { action: "dismiss", n: cand?.n ?? null });
    const remaining = openCandidates(result?.candidates);
    if (!cand || !remaining.length) options.onAdvance?.(item.id);
    return { ok: true, result };
  } catch (error) {
    if (error?.conflict) {
      staleWrite.value = "This item changed. Review the latest version before trying again.";
      notice.value = `Conflict on ${item.id} · reloaded latest version`;
      options.onConflict?.(item.id, error.current);
    } else {
      failed(error);
    }
    return { ok: false, error };
  } finally {
    options.onBusy?.(false);
  }
}

export function openIgnoreReason(item, cand, options = {}) {
  if (!item?.id) return;
  const routes = intakeRoutes(item.id);
  const url = `${routes.item(item.id)}${DISMISS_ROUTE_SUFFIX}`;
  const targetLabel = cand ? `${item.id}-c${cand.n}` : item.id;
  openReason(ignoreVerb, {
    item: { ...item, id: targetLabel },
    listId: "intake-queue",
    compatible: "intake:ignore",
    request: (_action, reason) => ({ url, data: buildDismissPayload(cand, reason) }),
    commit: (_action, result) => {
      options.onApplied?.(result, { action: "dismiss", n: cand?.n ?? null });
      const remaining = openCandidates(result?.candidates);
      if (!cand || !remaining.length) options.onAdvance?.(item.id);
      return { label: `Dismissed ${targetLabel}` };
    },
    stale: (current) => {
      options.onConflict?.(item.id, current);
    },
  });
}

export async function fetchPickerTasks(signal) {
  try {
    const response = await webFetch(intakeRoutes().tasks, { cache: "no-store", signal });
    if (!response.ok) return [];
    const body = await response.json().catch(() => null);
    return Array.isArray(body?.tasks) ? body.tasks : [];
  } catch {
    return [];
  }
}

export function buildTaskPickerRows(tasks, matchTask = "") {
  const list = Array.isArray(tasks) ? tasks : [];
  const rows = list.map((task) => {
    const isMatch = Boolean(matchTask && task.id === matchTask);
    const done = task.state === "done" || task.state === "cancelled";
    return {
      id: task.id,
      title: `${task.id} · ${task.title || "(untitled)"}`,
      description: [task.state, task.project || task.repo].filter(Boolean).join(" · "),
      glyph: isMatch ? "◆" : done ? "✓" : "○",
      group: isMatch ? "Suggested match" : done ? "Closed tasks" : "Open tasks",
      current: isMatch,
    };
  });
  if (matchTask && !rows.some((row) => row.id === matchTask)) {
    rows.unshift({
      id: matchTask,
      title: matchTask,
      description: "suggested match",
      glyph: "◆",
      group: "Suggested match",
      current: true,
    });
  }
  const order = { "Suggested match": 0, "Open tasks": 1, "Closed tasks": 2 };
  rows.sort((a, b) => (order[a.group] ?? 3) - (order[b.group] ?? 3) || a.id.localeCompare(b.id));
  return rows;
}

export async function openLinkTaskPicker(item, cand, options = {}) {
  if (!item?.id || !cand) return false;
  const tasks = Array.isArray(options.tasks) ? options.tasks : await fetchPickerTasks();
  const matchTask = cand.match?.task ?? cand.match_task ?? "";
  const rows = buildTaskPickerRows(tasks, matchTask);
  if (!rows.length) {
    notice.value = "No tasks available to link";
    return false;
  }
  return openPalette({
    mode: "task",
    rows,
    current: matchTask || undefined,
    onPick: (row) => {
      if (row?.id) {
        acceptCandidate(item, cand, { ...options, action: "link", task: row.id, role: "related" });
      }
    },
  });
}

function statusChip(status) {
  if (status === "proposed") return html`<span class="in-chip ny">◆ PROPOSED</span>`;
  return html`<span class="in-st ok">✓ ${status.toUpperCase()}</span>`;
}

export function ConfidenceBar({ percent, cells }) {
  const spans = [];
  for (let i = 0; i < CONFIDENCE_CELLS; i++) {
    spans.push(html`<span key=${i} class=${i < cells ? "in-conf-cell on" : "in-conf-cell"}></span>`);
  }
  return html`<span class="in-conf-bar" role="img" aria-label=${`${percent}% match`} title=${`${percent}% match`}>${spans}</span>`;
}

export function CandidateWaitBox({ item, candidates, busy, onAccept, onLink, onIgnore }) {
  const list = Array.isArray(candidates) ? candidates : [];
  const open = openCandidates(list);
  const first = open[0] ?? null;

  if (first) {
    const primaryLabel = first.action === "link" ? "Accept as new" : "Accept";
    const match = candidateMatch(first);
    const linkTitle = match?.task ? `Link to ${match.task} or choose a task` : "Choose a task to link";
    return html`<div class="in-waitbox" data-waitbox="proposed">
      <div class="in-wh">
        <span class="in-chip ny">◆ ${open.length} PROPOSED</span>
        <span class="in-wait-note mono muted">nothing becomes a task until you accept</span>
      </div>
      <div class="in-wi">
        <span class="mono in-wi-id">${item.id}-c${first.n}</span>
        <span class="in-ell in-wi-desc">${first.title} · ${candidateSummary(first)}</span>
        <div class="in-wi-acts">
          <button type="button" class="in-btn primary" data-primary-candidate="" data-act="accept"
            disabled=${busy} onClick=${() => onAccept(first)}>${primaryLabel} <kbd>⌘↵</kbd></button>
          <button type="button" class="in-btn" data-act="link" title=${linkTitle}
            disabled=${busy} onClick=${() => onLink(first)}>Link</button>
          <button type="button" class="in-btn" data-act="ignore"
            disabled=${busy} onClick=${() => onIgnore(first)}>Ignore <kbd>dd</kbd></button>
        </div>
      </div>
    </div>`;
  }

  if (list.length > 0) {
    const summary = list.map((c) => `c${c.n} ${candidateStatus(item.id, c)}`).join(" · ");
    return html`<div class="in-waitbox handled" data-waitbox="handled">
      <div class="in-wh">
        <span class="in-st ok">✓ ALL ITEMS HANDLED</span>
        <span class="mono muted in-wait-note">${summary}</span>
      </div>
    </div>`;
  }

  if (item.status === "dismissed" || item.status === "refused") {
    return html`<div class="in-waitbox handled" data-waitbox="closed">
      <div class="in-wh">
        <span class="in-st ok">✓ ${item.status.toUpperCase()}</span>
        ${item.refuse_reason ? html`<span class="mono muted in-wait-note">${item.refuse_reason}</span>` : null}
      </div>
    </div>`;
  }

  return html`<div class="in-waitbox handled" data-waitbox="empty">
    <div class="in-wh">
      <span class="in-st muted">○ NO CANDIDATES YET</span>
      <span class="mono muted in-wait-note">waiting for extraction · nothing becomes a task until you accept</span>
    </div>
  </div>`;
}

export function CandidateTabs({ item, candidates, rawText, sourceLabel, receivedLabel, tab, onTab }) {
  const list = Array.isArray(candidates) ? candidates : [];
  const fieldKeys = fieldKeysFor(list);
  const activeTab = INTAKE_TABS.includes(tab) ? tab : "source";

  const tabs = [
    ["source", "Source", null],
    ["fields", "Fields", fieldKeys.length],
    ["matches", "Matches", list.length],
  ];

  let panel = null;
  if (activeTab === "fields") {
    panel = html`<div class="in-tab-panel" data-tab-panel="fields">
      ${fieldKeys.length && list.length ? html`<div class="in-table-wrap in-panel">
        <table class="in-tbl">
          <thead>
            <tr>
              <th class="in-lbl">Field</th>
              ${list.map((c) => {
                const st = candidateStatus(item.id, c);
                return html`<th key=${c.n} class="in-lbl">c${c.n} · ${st === "proposed" ? "◆ proposed" : `✓ ${st}`}</th>`;
              })}
            </tr>
          </thead>
          <tbody>
            ${fieldKeys.map((key) => html`<tr key=${key}>
              <td class="mono muted">${key}</td>
              ${list.map((c) => html`<td key=${c.n}>${formatFieldValue(c.fields?.[key])}</td>`)}
            </tr>`)}
          </tbody>
        </table>
      </div>` : html`<div class="in-panel in-pad muted">No extracted fields for this item.</div>`}
      <p class="in-ctx">One column per extracted item. Fields come from the source text; edit them on the task after you accept.</p>
    </div>`;
  } else if (activeTab === "matches") {
    panel = html`<div class="in-tab-panel" data-tab-panel="matches">
      ${list.length ? html`<div class="in-panel">
        ${list.map((c) => {
          const st = candidateStatus(item.id, c);
          const match = candidateMatch(c);
          const linkedTask = c.task_id || c.task || null;
          return html`<div key=${c.n} class="in-match-row" data-candidate=${c.n}>
            <span class="mono in-match-n">c${c.n}</span>
            <span class="in-match-st">${statusChip(st)}</span>
            <span class="in-ell in-match-title">${c.title}</span>
            ${match?.task ? html`<span class="in-match-score">
              <${ConfidenceBar} percent=${match.percent ?? 0} cells=${match.cells} />
              <span class=${`mono in-match-pct${(match.percent ?? 0) < CONFIDENCE_ASK_THRESHOLD ? " low" : ""}`}>
                ${match.percent ?? 0}% to <a class="in-link" href=${taskHash(match.task)}>${match.task}</a>
              </span>
            </span>` : html`<span class="mono muted in-match-none">
              no match · new task${linkedTask ? html` <a class="in-link" href=${taskHash(linkedTask)}>${linkedTask}</a>` : null}
            </span>`}
          </div>`;
        })}
      </div>` : html`<div class="in-panel in-pad muted">No candidates to match yet.</div>`}
      <p class="in-ctx">A match links the item to an open task instead of making a new one. Below 70% Arete asks you first.</p>
    </div>`;
  } else {
    const segments = highlightQuoteSegments(rawText, list);
    const sorted = [...list].sort((a, b) => Number(a.state !== "proposed") - Number(b.state !== "proposed") || a.n - b.n);
    panel = html`<div class="in-tab-panel in-source-grid" data-tab-panel="source">
      <div class="in-source-col">
        <div class="in-lbl in-sec-lbl">Quoted source · ${sourceLabel}${receivedLabel ? ` · ${receivedLabel}` : ""}</div>
        <pre class="in-raw mono" data-raw-source="">${segments.length
          ? segments.map((seg, idx) => seg.mark
            ? html`<mark key=${idx} class="in-quote-mark">${seg.text}</mark>`
            : seg.text)
          : html`<span class="muted">(empty source text)</span>`}</pre>
      </div>
      <div class="in-cands-col">
        <div class="in-lbl in-sec-lbl">Extracted · ${list.length} item${list.length === 1 ? "" : "s"}</div>
        ${sorted.length ? sorted.map((c) => {
          const st = candidateStatus(item.id, c);
          const isOpen = st === "proposed";
          const taskId = c.task_id || c.task || null;
          const quote = candidateQuote(c, rawText);
          return html`<article key=${c.n} class=${`in-panel in-pad in-cand-card${isOpen ? " open" : ""}`} data-candidate=${c.n}>
            <div class="in-dmeta">
              ${statusChip(st)}
              <span>${item.id}-c${c.n}</span>
              <span>${candidateSummary(c)}</span>
              ${taskId ? html`<a class="in-link" href=${taskHash(taskId)}>${taskId}</a>` : null}
            </div>
            <div class="in-cand-title">${c.title}</div>
            ${quote ? html`<blockquote class="in-cand-quote">“${quote}”</blockquote>` : null}
          </article>`;
        }) : html`<div class="in-panel in-pad muted">No extracted candidates yet.</div>`}
      </div>
    </div>`;
  }

  return html`<div class="in-tabs-wrap">
    <div class="in-tabs" role="tablist" aria-label="Intake views">
      ${tabs.map(([id, label, count]) => html`<button key=${id} type="button" role="tab"
        class=${`in-tab${activeTab === id ? " sel" : ""}`}
        aria-selected=${activeTab === id ? "true" : "false"}
        data-tab=${id}
        onClick=${() => onTab(id)}>
        <span>${label}</span>
        ${count != null ? html`<span class="in-tab-n mono">${count}</span>` : null}
      </button>`)}
      <span class="in-tab-hint" aria-hidden="true"><kbd>gT</kbd><kbd>gt</kbd> tab</span>
    </div>
    <div class="in-body"><div class="in-body-inner">${panel}</div></div>
  </div>`;
}
