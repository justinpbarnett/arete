import { h } from "./vendor-preact.js";
import { onLiveEvent, onStreamEvent } from "./ui-live.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";
import { extractCheckFindings, formatCheckNotice, saveAndCheckDraft } from "./ui-canvas-edit.js";

const PENDING_STATES = new Set(["draft", "valid", "invalid"]);
const CONFIG_ASK_AUTHOR = /^run:[^/]+\/config_ask$/;

const adwEndpoint = (name, suffix) => `/api/v1/config/adw/${encodeURIComponent(name)}${suffix}`;
const discardEndpoint = (draftId) => `/api/v1/drafts/${encodeURIComponent(draftId)}/discard`;

export function isConfigAskAdwDraft(draft) {
  return Boolean(
    draft &&
    draft.kind === "adw" &&
    PENDING_STATES.has(draft.state) &&
    CONFIG_ASK_AUTHOR.test(String(draft.author || "")),
  );
}

export function isUserAdwDraft(draft) {
  return Boolean(
    draft &&
    draft.kind === "adw" &&
    PENDING_STATES.has(draft.state) &&
    !CONFIG_ASK_AUTHOR.test(String(draft.author || "")),
  );
}

export function findPendingAdwProposal(drafts, adwName) {
  if (!adwName || !Array.isArray(drafts)) return null;
  return drafts.find((d) => isConfigAskAdwDraft(d) && d.name === adwName) ?? null;
}

export function findActiveAdwDraft(drafts, adwName) {
  if (!adwName || !Array.isArray(drafts)) return null;
  return drafts.find((d) => isUserAdwDraft(d) && d.name === adwName) ?? null;
}

function stableObj(obj) {
  if (!obj || typeof obj !== "object") return {};
  return Object.fromEntries(Object.entries(obj).filter(([, v]) => v != null && v !== "").sort(([a], [b]) => a.localeCompare(b)));
}

export function countGraphChanges(publishedGraph, draftGraph, hasDraft = false) {
  if (!hasDraft || !draftGraph) return 0;
  if (!publishedGraph) return Math.max(1, (draftGraph.nodes?.length ?? 0) + (draftGraph.edges?.length ?? 0));
  let count = 0;

  const pubNodes = new Map((publishedGraph.nodes ?? []).map((n) => [n.id, n]));
  const drNodes = new Map((draftGraph.nodes ?? []).map((n) => [n.id, n]));
  for (const [id, dn] of drNodes) {
    const pn = pubNodes.get(id);
    if (!pn) {
      count += 1;
      continue;
    }
    for (const key of ["label", "step", "finish", "model", "prompt", "timeout", "when", "tries", "source", "every", "cron"]) {
      if (String(pn[key] ?? "") !== String(dn[key] ?? "")) count += 1;
    }
    const pIn = stableObj(pn.inputs);
    const dIn = stableObj(dn.inputs);
    for (const k of new Set([...Object.keys(pIn), ...Object.keys(dIn)])) {
      if (k === "prompt" || k === "tries") continue;
      if (String(pIn[k] ?? "") !== String(dIn[k] ?? "")) count += 1;
    }
    const pParams = stableObj(pn.params);
    const dParams = stableObj(dn.params);
    for (const k of new Set([...Object.keys(pParams), ...Object.keys(dParams)])) {
      if (String(pParams[k] ?? "") !== String(dParams[k] ?? "")) count += 1;
    }
  }
  for (const id of pubNodes.keys()) {
    if (!drNodes.has(id)) count += 1;
  }

  const wireKey = (e) => `${e.from}.${e.fromPort}->${e.to}.${e.toPort}:${e.kind}`;
  const pubWires = new Map((publishedGraph.edges ?? []).map((e) => [wireKey(e), e]));
  const drWires = new Map((draftGraph.edges ?? []).map((e) => [wireKey(e), e]));
  for (const [key, de] of drWires) {
    const pe = pubWires.get(key);
    if (!pe) {
      count += 1;
    } else if (String(pe.label ?? "") !== String(de.label ?? "") || String(pe.tries ?? "") !== String(de.tries ?? "")) {
      count += 1;
    }
  }
  for (const key of pubWires.keys()) {
    if (!drWires.has(key)) count += 1;
  }

  return Math.max(count, hasDraft ? 1 : 0);
}

export function draftSummaryText(liveVersion, changeCount) {
  const live = Number.isFinite(liveVersion) ? liveVersion : 0;
  const next = live + 1;
  return `ADW live v${live} · draft v${next} · ${changeCount} ${changeCount === 1 ? "change" : "changes"}`;
}

export function DraftHeadBadge({ liveVersion, changeCount, busy = false, onPublish, onDiscard }) {
  if (!changeCount) return null;
  const live = Number.isFinite(liveVersion) ? liveVersion : 0;
  const next = live + 1;
  return h("span", { class: "adw-meta" },
    h("span", { class: "adw-draft-tag" },
      `◆ ADW live v${live} · draft v${next} · ${changeCount} ${changeCount === 1 ? "change" : "changes"}`),
    h("button", {
      type: "button",
      class: "adw-btn primary",
      "data-act": "adwpublish",
      disabled: busy,
      onClick: () => onPublish?.(),
    }, "Publish ", h("kbd", null, "Cmd Enter")),
    h("button", {
      type: "button",
      class: "adw-btn ghost",
      "data-act": "adwdiscard",
      disabled: busy,
      onClick: () => onDiscard?.(),
    }, "Discard"));
}

export async function publishAdwDraft({
  adwName,
  draft,
  body,
  liveVersion,
  previousTo,
  onCheckFailed,
  onPublished,
}) {
  if (!adwName || (!draft?.id && !body)) {
    notice.value = "No draft to publish";
    return { ok: false };
  }
  const checkPayload = draft?.id ? { draft: draft.id } : { body };
  try {
    const checkReq = prepareWrite(adwEndpoint(adwName, "/check"), checkPayload, null, { method: "POST" });
    const checkRes = await sendWrite(checkReq);
    const report = checkRes?.report ?? null;
    if (report && !report.ok) {
      const parsed = extractCheckFindings(report);
      const msg = formatCheckNotice(report);
      notice.value = msg;
      onCheckFailed?.(report, parsed);
      return { ok: false, report, findings: parsed };
    }
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }

  try {
    const activateReq = prepareWrite(
      adwEndpoint(adwName, "/activate"),
      draft?.id ? { draft: draft.id } : {},
      { version: liveVersion },
      { method: "POST" },
    );
    const activated = await sendWrite(activateReq);
    staleWrite.value = "";
    const newVersion = activated?.version ?? (liveVersion + 1);
    const rollbackTo = previousTo ?? liveVersion;
    let rollbackReq = null;
    pushUndo({
      label: `Published ${adwName} v${newVersion}`,
      inverse: async () => {
        if (!rollbackReq) {
          rollbackReq = prepareWrite(
            adwEndpoint(adwName, "/rollback"),
            { to: rollbackTo },
            { version: newVersion },
            { method: "POST" },
          );
        }
        const rolled = await sendWrite(rollbackReq);
        await onPublished?.(rolled);
      },
    });
    succeeded(`Published ${adwName} v${newVersion}`, true);
    await onPublished?.(activated);
    return { ok: true, activated };
  } catch (error) {
    if (error?.conflict) {
      const latest = error.current?.version;
      staleWrite.value = latest != null
        ? `This ADW moved to v${latest}. Review the latest version before publishing.`
        : "This ADW changed on the server. Review the latest version before publishing.";
      notice.value = staleWrite.value;
      return { ok: false, conflict: true, error };
    }
    failed(error);
    return { ok: false, error };
  }
}

export async function discardAdwDraft({ adwName, draft, onDiscarded }) {
  if (!draft?.id) {
    notice.value = "No draft to discard";
    return { ok: false };
  }
  try {
    const req = prepareWrite(discardEndpoint(draft.id), { reason: "discarded in UI" }, null, { method: "POST" });
    await sendWrite(req);
    staleWrite.value = "";
    notice.value = `Discarded draft of ${adwName}`;
    await onDiscarded?.();
    return { ok: true };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

export async function acceptAdwProposal({
  adwName,
  proposal,
  currentGraph,
  baseVersion,
  parseGraph,
  serializeGraph,
  onAccepted,
}) {
  if (!adwName || !proposal) return { ok: false };
  try {
    let nextGraph = null;
    if (typeof proposal.body === "string" && proposal.body.trim()) {
      nextGraph = parseGraph(proposal.body, adwName);
    } else if (currentGraph) {
      nextGraph = structuredClone(currentGraph);
      for (const n of proposal.addNodes ?? []) {
        if (!nextGraph.nodes.some((x) => x.id === n.id)) nextGraph.nodes.push(n);
      }
      const removeIds = new Set(proposal.removeEdges ?? []);
      if (removeIds.size) nextGraph.edges = nextGraph.edges.filter((e) => !removeIds.has(e.id));
      for (const e of proposal.addEdges ?? []) {
        if (!nextGraph.edges.some((x) => x.id === e.id)) nextGraph.edges.push(e);
      }
    }
    if (!nextGraph) return { ok: false };
    const body = serializeGraph(nextGraph);
    const { draft, report } = await saveAndCheckDraft({
      adwName,
      body,
      baseVersion,
      why: proposal.why || `accepted proposal ${proposal.id || ""}`.trim(),
    });
    if (proposal.id) {
      const clearReq = prepareWrite(discardEndpoint(proposal.id), { reason: "accepted into draft" }, null, { method: "POST" });
      await sendWrite(clearReq).catch(() => null);
    }
    notice.value = `Accepted proposal ${proposal.id || ""} into draft`.trim();
    await onAccepted?.({ graph: nextGraph, draft, report });
    return { ok: true, graph: nextGraph, draft, report };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

export async function declineAdwProposal({ proposal, onDeclined }) {
  if (!proposal?.id) {
    await onDeclined?.();
    return { ok: true };
  }
  try {
    const req = prepareWrite(discardEndpoint(proposal.id), { reason: "declined" }, null, { method: "POST" });
    await sendWrite(req);
    notice.value = `Declined proposal ${proposal.id}`;
    await onDeclined?.();
    return { ok: true };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

function matchRunToAdw(run, adwName) {
  if (!run || !adwName) return false;
  const target = String(adwName).toLowerCase();
  const candidates = [run.adw, run.flow, run.loop, run.kind].filter(Boolean).map((v) => String(v).toLowerCase());
  return candidates.includes(target);
}

function matchStepToNode(stepName, node) {
  if (!stepName || !node) return false;
  const target = String(stepName).toLowerCase();
  return String(node.id).toLowerCase() === target || String(node.step ?? "").toLowerCase() === target;
}

export function buildLiveMarks({ graph, adwName, stats = null, runs = [], asks = [], checkFindings = null, extraMarks = {} } = {}) {
  const marks = {};
  const nodes = graph?.nodes ?? [];
  const nodeStats = stats?.nodes ?? {};

  const ensure = (id) => {
    if (!marks[id]) marks[id] = {};
    return marks[id];
  };

  for (const node of nodes) {
    const st = nodeStats[node.id] ?? nodeStats[node.step];
    if (st) {
      const entry = ensure(node.id);
      entry.runs = st.runs ?? 0;
      entry.passRate = st.passRate;
      entry.medianSeconds = st.medianSeconds;
    }
    if (extraMarks[node.id]) {
      Object.assign(ensure(node.id), extraMarks[node.id]);
    }
  }

  for (const finding of checkFindings?.findings ?? []) {
    if (finding?.node && nodes.some((n) => n.id === finding.node)) {
      const entry = ensure(finding.node);
      entry.fault = finding.code || finding.pin || "check";
    }
  }

  const relevantRuns = (Array.isArray(runs) ? runs : []).filter((r) => matchRunToAdw(r, adwName));
  for (const run of relevantRuns) {
    const stepName = run.step || run.current_step || run.failed_step || "";
    const matched = nodes.find((n) => matchStepToNode(stepName, n));
    if (!matched) continue;
    const status = String(run.status || "").toLowerCase();
    if (status === "running") {
      ensure(matched.id).running = run.id || true;
    } else if (status === "needs-info" || status === "needs_you" || status === "waiting" || status === "paused") {
      ensure(matched.id).needsYou = run.reason || "waiting";
    } else if (status === "failed" || status === "fault" || status === "error") {
      ensure(matched.id).fault = run.error_kind || run.status || "fault";
    }
  }

  for (const ask of Array.isArray(asks) ? asks : []) {
    const stepName = ask.step || ask.node || "";
    if (ask.adw && String(ask.adw).toLowerCase() !== String(adwName).toLowerCase()) continue;
    const matched = nodes.find((n) => matchStepToNode(stepName, n));
    if (matched) {
      ensure(matched.id).needsYou = ask.kind || "waiting";
    }
  }

  return marks;
}

export function subscribeAdwLiveEvents({ onStepOrRun, onConfigOrDraft, onReset }) {
  const unsubLive = onLiveEvent((event) => {
    const kind = String(event?.kind ?? "");
    if (kind === "reset") {
      onReset?.(event);
    } else if (kind.startsWith("run.") || kind.startsWith("step.") || kind.startsWith("inbox.")) {
      onStepOrRun?.(event);
    } else if (kind === "draft.changed" || kind === "config.adw.changed" || kind === "config.prompt.changed") {
      onConfigOrDraft?.(event);
    }
  });
  const unsubStream = onStreamEvent((event) => {
    const kind = String(event?.kind ?? "");
    if (kind === "config.adw.changed" || kind === "draft.changed") {
      onConfigOrDraft?.(event);
    } else if (kind.startsWith("step.") || kind.startsWith("run.")) {
      onStepOrRun?.(event);
    }
  });
  return () => {
    unsubLive();
    unsubStream();
  };
}
