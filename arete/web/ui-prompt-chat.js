import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { signal } from "./vendor-signals.js";
import { runHash } from "./ui-data.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { openReason } from "./ui-actions.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";
import { CheckProblems, DiffView, clearUnsavedText, parseCheckProblems, parseUnifiedDiff } from "./ui-prompt-editor.js";

const html = htm.bind(h);
const askBuffers = new Map();
export const askRevision = signal(0);

const PENDING_PROPOSAL_STATES = new Set(["draft", "valid", "invalid"]);
const CONFIG_ASK_AUTHOR = /^run:[^/]+\/config_ask$/;

const DISCARD_ACTION = Object.freeze({
  name: "discard",
  label: "Discard",
  key: "dd",
  reason: true,
  explanation: "Discarding a draft cannot be undone",
});

const promptEndpoint = (name, suffix) => `/api/v1/config/prompt/${encodeURIComponent(name)}${suffix}`;
const draftDiscardEndpoint = (draftId) => `/api/v1/drafts/${encodeURIComponent(draftId)}/discard`;

export function isConfigAskDraft(draft) {
  return Boolean(
    draft &&
    draft.kind === "prompt" &&
    PENDING_PROPOSAL_STATES.has(draft.state) &&
    CONFIG_ASK_AUTHOR.test(String(draft.author || "")),
  );
}

export function findPendingProposals(drafts, promptName) {
  if (!promptName || !Array.isArray(drafts)) return [];
  return drafts.filter((draft) => isConfigAskDraft(draft) && draft.name === promptName);
}

export function extractTrySteps(usedByList, promptName) {
  const steps = [];
  for (const entry of Array.isArray(usedByList) ? usedByList : []) {
    const raw = String(entry ?? "").trim();
    if (!raw) continue;
    const step = raw.includes(" · ") ? raw.split(" · ").pop().trim() : raw;
    if (step && !steps.includes(step)) steps.push(step);
  }
  if (!steps.length && promptName) steps.push(promptName);
  return steps;
}

export function extractTrialRuns(evidence) {
  const found = [];
  const add = (value) => {
    const id = String(value ?? "").trim();
    if (id && !found.includes(id)) found.push(id);
  };
  if (Array.isArray(evidence)) {
    for (const item of evidence) {
      if (typeof item === "string") add(item);
      else if (item && typeof item === "object") add(item.run || item.run_id || item.id);
    }
  } else if (evidence && typeof evidence === "object") {
    if (Array.isArray(evidence.trial_runs)) {
      for (const item of evidence.trial_runs) add(item);
    }
    if (Array.isArray(evidence.runs)) {
      for (const item of evidence.runs) add(item);
    }
  }
  return found;
}

export function formatBaseVersion(value) {
  const raw = String(value ?? "").trim();
  if (!raw) return "";
  return /^\d+$/.test(raw) ? `v${raw}` : raw;
}

export function formatOutboxId(id) {
  const raw = String(id ?? "").trim();
  if (!raw) return "OB-?";
  return raw.startsWith("OB-") ? raw : `OB-${raw}`;
}

export function askDraftText(path) {
  return askBuffers.get(path) ?? "";
}

export function setAskDraftText(path, text) {
  if (!path) return;
  if (text) askBuffers.set(path, text);
  else askBuffers.delete(path);
  askRevision.value += 1;
}

export async function askPromptChange({ detail, title, instruction, onStarted }) {
  const clean = String(instruction ?? "").trim();
  if (!detail?.name || !clean) return { ok: false };
  const name = detail.name;
  const ver = Number.isFinite(detail.version) ? detail.version : 0;
  try {
    const req = prepareWrite(promptEndpoint(name, "/ask"), { instruction: clean }, { version: ver }, { method: "POST" });
    const result = await sendWrite(req);
    setAskDraftText(detail.path, "");
    notice.value = `Asked for a change to ${title}; nothing saves until you accept`;
    if (result?.run?.id) onStarted?.(result.run);
    return { ok: true, run: result?.run ?? null };
  } catch (error) {
    if (error?.conflict) return { ok: false, conflict: true, error };
    failed(error);
    return { ok: false, error };
  }
}

export async function acceptProposal({ detail, title, proposal, onAccepted }) {
  if (!detail?.name || !proposal?.id) return { ok: false };
  const name = detail.name;
  const ver = Number.isFinite(detail.version) ? detail.version : 0;
  const wasOverride = Boolean(detail.overrides || detail.override || (detail.level && detail.level !== "engine" && ver > 0));
  const previousTo = detail.content_version || ver;
  try {
    const req = prepareWrite(promptEndpoint(name, "/activate"), { draft: proposal.id }, { version: ver }, { method: "POST" });
    const activated = await sendWrite(req);
    clearUnsavedText(detail.path);
    staleWrite.value = "";
    let undoReq = null;
    pushUndo({
      label: `Accepted ${proposal.id} into ${title}`,
      inverse: async () => {
        if (!undoReq) {
          undoReq = wasOverride
            ? prepareWrite(promptEndpoint(name, "/rollback"), { to: previousTo }, { version: activated.version }, { method: "POST" })
            : prepareWrite(`/api/v1/config/prompt/${encodeURIComponent(name)}`, { why: "undo accept" }, { version: activated.version }, { method: "DELETE" });
        }
        await sendWrite(undoReq);
        await onAccepted?.();
      },
    });
    succeeded(`Accepted ${proposal.id} into ${title}`, true);
    await onAccepted?.(activated);
    return { ok: true, activated };
  } catch (error) {
    if (error?.conflict) return { ok: false, conflict: true, error };
    failed(error);
    return { ok: false, error };
  }
}

export async function tryProposal({ detail, proposal, usedBy, onTried }) {
  if (!detail?.name || !proposal?.id) return { ok: false };
  const name = detail.name;
  const steps = extractTrySteps(usedBy, name);
  try {
    const req = prepareWrite(promptEndpoint(name, "/try"), { draft: proposal.id, steps }, null, { method: "POST" });
    const result = await sendWrite(req);
    const runs = Array.isArray(result?.runs) ? result.runs : [];
    notice.value = runs.length
      ? `Started ${runs.length === 1 ? "trial run" : "trial runs"} ${runs.join(", ")} (delivers nothing)`
      : `Started trial for ${proposal.id}`;
    await onTried?.(result);
    return { ok: true, result };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

export function discardProposal({ proposal, onDiscarded }) {
  if (!proposal?.id) return;
  openReason(DISCARD_ACTION, {
    item: { id: proposal.id },
    requireReason: true,
    compatible: `prompt-discard:${proposal.id}`,
    request: (_action, reason) => {
      const clean = String(reason ?? "").trim();
      if (!clean) throw new Error("Reason is required");
      return {
        url: draftDiscardEndpoint(proposal.id),
        data: { reason: clean },
        options: { method: "POST" },
      };
    },
    commit: () => {
      onDiscarded?.();
      return { label: `Discarded ${proposal.id}` };
    },
  });
}

export async function promotePromptToDefault({ detail, title }) {
  if (!detail?.name) return { ok: false };
  const name = detail.name;
  try {
    const req = prepareWrite(promptEndpoint(name, "/promote"), {}, null, { method: "POST" });
    const result = await sendWrite(req);
    const obId = formatOutboxId(result?.item?.id);
    notice.value = html`Drafted ${obId} to make ${title} default · <a class="pr-notice-link" href="#outbox">Outbox</a>`;
    return { ok: true, item: result?.item ?? null, outboxId: obId };
  } catch (error) {
    if (error?.status === 501 || error?.code === "outbox_missing") {
      notice.value = "Outbox is not on yet; nothing changed.";
      return { ok: false, outboxMissing: true, error };
    }
    failed(error);
    return { ok: false, error };
  }
}

export function isVersionConflictRun(run) {
  if (!run || run.status !== "failed") return false;
  const text = `${run.code ?? ""} ${run.summary ?? ""} ${run.error ?? ""}`;
  return text.includes("version_conflict");
}

export function PromptChat({
  detail,
  title,
  proposal,
  askRun,
  busyAction,
  onAccept,
  onTry,
  onDiscard,
  onAsk,
}) {
  askRevision.value;
  const path = detail?.path || detail?.name || "";
  const askText = askDraftText(path);
  const checkReport = proposal?.check_report ?? null;
  const checkFailed = Boolean(proposal && (proposal.state === "invalid" || checkReport?.ok === false));
  const problems = checkFailed ? parseCheckProblems(checkReport, proposal.path || path) : [];
  const diffLines = proposal ? parseUnifiedDiff(proposal.diff) : [];
  const trialRuns = proposal ? extractTrialRuns(proposal.evidence) : [];
  const baseLabel = proposal ? formatBaseVersion(proposal.base_version) : "";
  const asking = busyAction === "ask";
  const accepting = busyAction === "accept";
  const trying = busyAction === "try";

  const onCardKeyDown = (event) => {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      if (!checkFailed && !accepting) onAccept?.(proposal);
    }
  };

  const onSubmitAsk = (event) => {
    event.preventDefault();
    if (!asking && askText.trim()) onAsk?.(askText);
  };

  return html`<section class="pr-side-sec" data-prompt-section="chat" aria-label="Ask an agent to change this">
    <div class="pr-side-head">Ask an agent to change this</div>
    <div class="pr-chat">
      ${askRun ? html`<div class="pr-ask-status" role="status">
        <span>Drafting proposal…</span>
        <a class="pr-run-link mono" href=${runHash(askRun.id)}>${askRun.id}</a>
      </div>` : null}
      ${proposal ? html`<article class="pr-proposal" data-proposal=${proposal.id} tabindex="0" onKeyDown=${onCardKeyDown}>
        <div class="pr-proposal-head">
          <span class="pr-chip pr-pending">◆ PENDING</span>
          <span class="mono">${proposal.id}</span>
          ${baseLabel ? html`<span class="mono muted">on ${baseLabel}</span>` : null}
        </div>
        ${proposal.instruction ? html`<blockquote class="pr-quote">“${proposal.instruction}”</blockquote>` : null}
        ${proposal.why ? html`<p class="pr-summary">${proposal.why}</p>` : null}
        ${diffLines.length ? html`<${DiffView} lines=${diffLines} />` : null}
        ${checkFailed
          ? html`<${CheckProblems} problems=${problems} />`
          : (checkReport?.ok ? html`<div class="pr-check-ok mono">Check passed${checkReport.gate ? ` · gate ${checkReport.gate}` : ""}</div>` : null)}
        ${trialRuns.length ? html`<div class="pr-trials">
          <span class="pr-trials-label">Trials (deliver nothing):</span>
          ${trialRuns.map((runId) => html`<a key=${runId} class="pr-run-link mono" href=${runHash(runId)}>${runId}</a>`)}
        </div>` : null}
        <div class="pr-actions">
          <button type="button" class="pr-btn pr-btn-primary" data-act="accept-proposal" disabled=${checkFailed || accepting} onClick=${() => onAccept?.(proposal)}>
            <span>${accepting ? "Accepting…" : "Accept"}</span>
            <kbd>Cmd Enter</kbd>
          </button>
          <button type="button" class="pr-btn" data-act="try-proposal" disabled=${trying || checkFailed} onClick=${() => onTry?.(proposal)}>
            ${trying ? "Trying…" : "Try it"}
          </button>
          <button type="button" class="pr-btn" data-act="discard-proposal" disabled=${accepting} onClick=${() => onDiscard?.(proposal)}>
            <span>Discard</span>
            <kbd>dd</kbd>
          </button>
        </div>
      </article>` : html`<p class="pr-side-empty">No pending change for ${title}.</p>`}
      <form class="ops-form pr-ask-form" onSubmit=${onSubmitAsk}>
        <textarea
          class="pr-ask-input"
          rows="3"
          placeholder=${`Say what should change in ${title}`}
          aria-label=${`Say what should change in ${title}`}
          value=${askText}
          disabled=${asking}
          onInput=${(event) => setAskDraftText(path, event.currentTarget.value)}
        />
        <div class="pr-actions">
          <button type="submit" class="pr-btn pr-btn-primary" data-act="ask-prompt" disabled=${asking || !askText.trim()}>
            <span>${asking ? "Asking…" : "Ask"}</span>
            <kbd>Cmd Enter</kbd>
          </button>
          <span class="pr-ask-role mono muted">drafts with config_ask</span>
        </div>
      </form>
    </div>
  </section>`;
}
