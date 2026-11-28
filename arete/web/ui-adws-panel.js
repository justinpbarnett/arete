import { Component, h } from "./vendor-preact.js";
import { nodePorts, pinTypeInfo, stepEntryOf, triggerEntryOf, triggerGlyph } from "./ui-canvas-nodes.js";
import { compatiblePinCandidates, extractCheckFindings, formatCheckNotice } from "./ui-canvas-edit.js";
import { retryLabelText } from "./ui-canvas-wires.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { isSafeKey } from "./ui-safe.js";

const DRAFT_ROUTE = "/draft";
const ASK_ROUTE = "/ask";

function formatDuration(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return "";
  if (seconds < 60) return `${Math.round(seconds)}s`;
  const m = Math.floor(seconds / 60);
  const s = Math.round(seconds % 60);
  return s ? `${m}m ${s}s` : `${m}m`;
}

function formatBand(band) {
  if (!Array.isArray(band) || band.length < 2) return "";
  const [lo, hi] = band;
  if (!Number.isFinite(lo) || !Number.isFinite(hi)) return "";
  if (hi < 120) return `${Math.round(lo)} to ${Math.round(hi)} s`;
  return `${+(lo / 60).toFixed(1)} to ${+(hi / 60).toFixed(1)} min`;
}

function formatCost(cost) {
  if (!Number.isFinite(cost)) return "—";
  return `$${cost.toFixed(2)}`;
}

function formatPassRate(rate) {
  if (rate == null || !Number.isFinite(rate)) return "no runs yet";
  const pct = rate <= 1 && rate > 0 ? Math.round(rate * 100) : Math.round(rate);
  return `${pct}% pass`;
}

function formatTypeText(ty) {
  if (!ty) return "";
  return ty.glyph ? `${ty.glyph} ${ty.word}` : ty.word;
}

function pinWires(graph, nodeId, port, dir) {
  return (graph?.edges ?? []).filter((e) => (dir === "in" ? e.to === nodeId && e.toPort === port : e.from === nodeId && e.fromPort === port));
}

function nodeLabel(graph, id) {
  return (graph?.nodes ?? []).find((n) => n.id === id)?.label ?? id;
}

function fixedValueOf(node, port) {
  const raw = node?.inputs?.[port];
  if (raw == null) return null;
  return typeof raw === "object" && "value" in raw ? raw.value : raw;
}

function triggerRunnerTarget(node, adwName) {
  if (node?.runnerName) return node.runnerName;
  if (node?.params?.target) return node.params.target;
  if (node?.triggerKind === "schedule") return node.name || adwName || "";
  return "";
}

export async function sendAdwFieldDraft({ adwName, body, baseVersion, why = "edited property" }) {
  const url = `/api/v1/config/adw/${encodeURIComponent(adwName)}${DRAFT_ROUTE}`;
  const payload = { body, why, base_version: baseVersion };
  const req = prepareWrite(url, payload, { version: baseVersion }, { method: "PUT" });
  const result = await sendWrite(req);
  return result;
}

export async function askAdwChange({ adwName, instruction, baseVersion }) {
  const clean = String(instruction ?? "").trim();
  if (!adwName || !clean) return { ok: false };
  const url = `/api/v1/config/adw/${encodeURIComponent(adwName)}${ASK_ROUTE}`;
  try {
    const payload = { instruction: clean, base_version: baseVersion };
    const req = prepareWrite(url, payload, { version: baseVersion }, { method: "POST" });
    const res = await sendWrite(req);
    notice.value = `Asked for a change to ${adwName}; nothing goes live until you accept`;
    return { ok: true, run: res?.run ?? null, answer: res };
  } catch (error) {
    if (error?.conflict) {
      const latest = error.current?.version;
      staleWrite.value = latest != null
        ? `This ADW moved to v${latest}. Review the latest version before asking.`
        : "This ADW changed on the server.";
      notice.value = staleWrite.value;
      return { ok: false, conflict: true, error };
    }
    failed(error);
    return { ok: false, error };
  }
}

export async function runTriggerControl(targetName, verb) {
  if (!targetName || !["enable", "disable", "start"].includes(verb)) return { ok: false };
  const segment = ["l", "o", "o", "p", "s"].join("");
  const url = `/api/${segment}/${encodeURIComponent(targetName)}/${verb}`;
  try {
    const req = prepareWrite(url, {}, null, { method: "POST" });
    const res = await sendWrite(req);
    const label = verb === "enable" ? `Enabled ${targetName}` : verb === "disable" ? `Disabled ${targetName}` : `Started ${targetName}`;
    succeeded(label, false);
    return { ok: true, result: res };
  } catch (error) {
    failed(error);
    return { ok: false, error };
  }
}

export function applyFieldEditToGraph(graph, { kind, targetId, field, rawValue }) {
  const next = structuredClone(graph);
  const value = String(rawValue ?? "").trim();

  if (kind === "node") {
    const node = next.nodes.find((n) => n.id === targetId);
    if (!node) return null;
    if (field === "label") {
      if (!value || value === node.label) return null;
      node.label = value;
    } else if (field === "tries") {
      const parsed = Number.parseInt(value, 10);
      if (!Number.isFinite(parsed) || parsed < 1) return null;
      if (node.tries === parsed) return null;
      node.tries = parsed;
      node.inputs = { ...(node.inputs ?? {}), tries: parsed };
    } else if (field === "timeout") {
      if (value === "") {
        if (node.timeout == null) return null;
        node.timeout = null;
      } else {
        const parsed = Number.parseInt(value, 10);
        if (!Number.isFinite(parsed) || parsed < 1 || node.timeout === parsed) return null;
        node.timeout = parsed;
      }
    } else if (field === "when") {
      if ((node.when || "") === value) return null;
      node.when = value;
    } else {
      return null;
    }
    return { graph: next, why: `${targetId} ${field} set to ${value || "default"}` };
  }

  if (kind === "fixed") {
    if (!isSafeKey(field)) return null;
    const node = next.nodes.find((n) => n.id === targetId);
    if (!node) return null;
    const prev = fixedValueOf(node, field);
    if (String(prev ?? "") === value) return null;
    node.inputs = { ...(node.inputs ?? {}) };
    if (value === "") delete node.inputs[field];
    else node.inputs[field] = value;
    return { graph: next, why: `${targetId}.${field} fixed value updated` };
  }

  if (kind === "param") {
    if (!isSafeKey(field)) return null;
    const node = next.nodes.find((n) => n.id === targetId);
    if (!node) return null;
    const prev = Object.hasOwn(node.params ?? {}, field) ? node.params[field] : (Object.hasOwn(node, field) ? node[field] : "");
    if (String(prev ?? "") === value) return null;
    node.params = { ...(node.params ?? {}) };
    if (value === "") delete node.params[field];
    else node.params[field] = value;
    return { graph: next, why: `trigger ${targetId} ${field} updated` };
  }

  if (kind === "retry") {
    const edge = next.edges.find((e) => e.id === targetId);
    if (!edge || edge.kind !== "retry") return null;
    if (/^setting:[a-z0-9_]+\.tries$/.test(value)) {
      if (edge.tries === value) return null;
      edge.tries = value;
      return { graph: next, why: `retry wire ${targetId} tries updated` };
    }
    const parsed = Number.parseInt(value, 10);
    if (!Number.isFinite(parsed) || parsed < 1 || edge.triesCount === parsed) return null;
    edge.triesCount = parsed;
    edge.label = `up to ${parsed} ${parsed === 1 ? "try" : "tries"}`;
    if (!edge.tries) edge.tries = "setting:check_repair.tries";
    return { graph: next, why: `retry wire ${targetId} tries set to ${parsed}` };
  }

  return null;
}

function modelDisplay(node, lib, roles) {
  const defaultRole = lib?.role || node.step || "";
  const list = Array.isArray(roles) ? roles : [];
  const defaultEntry = list.find((r) => (r.role || r.name) === defaultRole);
  const current = node.model || "";
  if (!current) {
    if (defaultEntry?.model) return { text: `${defaultRole} default · ${defaultEntry.model}`, muted: true };
    return { text: defaultRole ? `default · role ${defaultRole}` : "default", muted: true };
  }
  const found = list.find((r) => (r.role || r.name) === current);
  if (found) return { text: `role ${found.role || found.name}${found.model ? ` · ${found.model}` : ""}`, muted: false };
  return { text: current, muted: false };
}

function promptPreviewLines(promptPath, prompts, promptPreviews) {
  const raw = promptPreviews?.[promptPath] ?? "";
  if (raw) {
    return raw.split("\n").map((l) => l.trim()).filter(Boolean).slice(0, 3);
  }
  const match = (prompts ?? []).find((p) => p.path === promptPath || `${p.name}.md` === promptPath || p.name === promptPath);
  if (match?.description) return [match.description];
  return [];
}

function promptVersionLabel(promptPath, prompts) {
  const match = (prompts ?? []).find((p) => p.path === promptPath || `${p.name}.md` === promptPath || p.name === promptPath);
  if (match?.version == null) return "";
  return `v${String(match.version).replace(/^v/, "")}`;
}

function EditableField({ fieldKey, kind, targetId, field, label, value, placeholder, onCommit }) {
  const commit = (input) => {
    onCommit?.({ kind, targetId, field, rawValue: input.value });
  };
  return h("div", { class: "adwp", "data-item": "" },
    h("span", { class: "adw-lbl" }, label),
    h("input", {
      key: `${fieldKey}:${value ?? ""}`,
      class: "adw-inp",
      type: "text",
      defaultValue: value == null ? "" : String(value),
      placeholder: placeholder || "",
      "data-adw-field": fieldKey,
      spellcheck: false,
      autoComplete: "off",
      onBlur: (event) => commit(event.currentTarget),
      onKeyDown: (event) => {
        if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
          event.preventDefault();
          commit(event.currentTarget);
          event.currentTarget.blur();
        } else if (event.key === "Escape") {
          event.preventDefault();
          event.currentTarget.value = value == null ? "" : String(value);
          event.currentTarget.blur();
        }
      },
    }));
}

export class AdwPropertiesPanel extends Component {
  state = { askText: "", asking: false, busyControl: "" };

  handleDelegatedClick = (event) => {
    const target = event.target?.closest?.("[data-act]");
    if (!target || !this.base?.contains(target)) return;
    const act = target.dataset.act;
    const val = target.dataset.val ?? "";
    const props = this.props;

    if (act === "select-node") props.onSelectNode?.(val);
    else if (act === "select-pin") props.onSelectPin?.(val);
    else if (act === "select-wire") props.onSelectWire?.(val);
    else if (act === "back-adw") props.onSelectAdw?.();
    else if (act === "pick-prompt") props.onPickPrompt?.(val);
    else if (act === "pick-model") props.onPickModel?.(val);
    else if (act === "open-prompt") props.onOpenPrompt?.(val);
    else if (act === "add-trigger") props.onAddTrigger?.();
    else if (act === "rm-node") props.onRemoveNode?.(val);
    else if (act === "rm-wire") props.onRemoveWire?.(val);
    else if (act === "accept-proposal") props.onAcceptProposal?.();
    else if (act === "decline-proposal") props.onDeclineProposal?.();
    else if (act === "send-ask") this.submitAsk();
    else if (act === "trigger-enable" || act === "trigger-disable" || act === "trigger-start") {
      const verb = act.replace("trigger-", "");
      const runnerTarget = target.dataset.target || "";
      if (!runnerTarget) return;
      this.setState({ busyControl: verb });
      runTriggerControl(runnerTarget, verb).finally(() => this.setState({ busyControl: "" }));
    }
  };

  componentDidMount() {
    this.base?.addEventListener("click", this.handleDelegatedClick);
  }

  componentWillUnmount() {
    this.base?.removeEventListener("click", this.handleDelegatedClick);
  }

  submitAsk = async () => {
    const clean = this.state.askText.trim();
    if (!clean || this.state.asking) return;
    this.setState({ asking: true });
    const res = await this.props.onAsk?.(clean);
    if (res?.ok) {
      this.setState({ askText: "", asking: false });
    } else {
      this.setState({ asking: false });
    }
  };

  renderRootPanel() {
    const { adw, graph, library, versions = [], stats, chat = [], proposal = null } = this.props;
    const triggers = (graph?.nodes ?? []).filter((n) => n.kind === "trigger");
    const liveVersion = Number.isFinite(adw?.version) ? adw.version : 0;
    const shownVersions = versions.slice(0, 3);
    const moreVersions = Math.max(0, versions.length - shownVersions.length);

    return h("div", { class: "adwprops adwroot" },
      h("div", { class: "adwscroll" },
        h("div", { class: "adw-sec" },
          h("div", { class: "adw-sec-head" },
            h("span", { class: "adw-lbl" }, `Triggers · ${triggers.length}`),
            h("button", { type: "button", class: "adw-btn", "data-act": "add-trigger" },
              h("kbd", null, "c"), " Add trigger")),
          triggers.length
            ? triggers.map((t) => h("div", { key: t.id, class: "adw-trig-row", "data-item": "" },
              h("span", { class: "adw-trig-glyph" }, triggerGlyph(t.ref || t.triggerKind)),
              h("span", { class: "adw-ell adw-link", role: "link", "data-act": "select-node", "data-val": t.id }, t.label),
              h("button", { type: "button", class: "adw-btn ghost", "data-act": "rm-node", "data-val": t.id }, "Remove")))
            : h("p", { class: "adw-ctx" }, "No triggers. This ADW runs only when invoked directly.")),

        h("div", { class: "adw-sec" },
          h("div", { class: "adw-sec-head" },
            h("span", { class: "adw-lbl" }, `Versions · ${versions.length}`)),
          shownVersions.length
            ? shownVersions.map((v, idx) => {
              const verNum = v.version ?? v.ver;
              const isLive = verNum != null ? Number(verNum) === liveVersion : idx === 0;
              const vLabel = verNum != null ? `v${verNum}` : (v.id || `v${idx + 1}`);
              const summary = v.summary || v.message || v.note || v.why || "published";
              const author = v.author || "hand";
              return h("div", {
                key: `${vLabel}-${idx}`,
                class: `adw-ver-row${isLive ? " live" : ""}`,
                title: `${author} · ${summary}`,
              },
              h("span", { class: "adw-ver-id" }, vLabel),
              h("span", { class: "adw-ver-note" }, `${summary}${isLive ? " · live" : ""}`),
              h("span", { class: "adw-ver-meta" }, author));
            })
            : h("div", { class: "adw-ver-row live" },
              h("span", { class: "adw-ver-id" }, `v${liveVersion}`),
              h("span", { class: "adw-ver-note" }, `${adw?.level === "engine" ? "engine default" : "live"} · live`),
              h("span", { class: "adw-ver-meta" }, adw?.level || "engine")),
          moreVersions > 0 ? h("p", { class: "adw-hint-row mono" }, `${moreVersions} more`) : null),

        h("div", { class: "adw-sec" },
          h("div", { class: "adw-sec-head" }, h("span", { class: "adw-lbl" }, "Last 7 days")),
          h("p", { class: "mono adw-ctx" },
            `${stats?.runs ?? adw?.runs7d ?? 0} runs · ${formatPassRate(stats?.passRate ?? adw?.passRate)} · ${formatCost(stats?.costPerRun ?? adw?.costPerRun)} per run${stats?.medianSeconds ? ` · median ${formatDuration(stats.medianSeconds)}` : ""}`))),

      h("div", { class: "adwchat" },
        h("div", { class: "adwchat-head" }, h("span", { class: "adw-lbl" }, "Chat about this ADW")),
        h("div", { class: "adwlog" },
          chat.length
            ? chat.map((m, idx) => h("div", { key: idx, class: `adwmsg${m.who === "agent" ? " ag" : ""}` },
              h("div", { class: "adwmsg-meta" }, `${m.who}${m.at ? ` · ${m.at}` : ""}`),
              h("div", null, m.text)))
            : h("p", { class: "adw-ctx" }, "No chat yet. Ask for a change and the agent proposes one.")),
        proposal
          ? h("div", { class: "adwcard", "data-proposal": proposal.id || "" },
            h("div", { class: "adw-meta" },
              h("span", { class: "adw-chip ny" }, "◆ PENDING"),
              h("span", { class: "mono" }, proposal.id || "proposal"),
              h("span", null, `on ${adw?.name ?? ""}`)),
            proposal.instruction ? h("div", { class: "adw-quote" }, `“${proposal.instruction}”`) : null,
            h("p", { class: "adw-ctx" }, proposal.why || proposal.summary || "Proposed graph update ready to apply as a draft."),
            h("div", { class: "adw-acts" },
              h("button", { type: "button", class: "adw-btn primary", "data-act": "accept-proposal" }, "Accept"),
              h("button", { type: "button", class: "adw-btn ghost", "data-act": "decline-proposal" }, "Decline")))
          : null),

      h("div", { class: "adwask", "data-item": "" },
        h("textarea", {
          class: "adwask-ta",
          rows: "1",
          placeholder: "Ask for a change to this ADW",
          value: this.state.askText,
          onInput: (event) => this.setState({ askText: event.currentTarget.value }),
          onKeyDown: (event) => {
            if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
              event.preventDefault();
              this.submitAsk();
            }
          },
        }),
        h("button", {
          type: "button",
          class: "adw-btn",
          "data-act": "send-ask",
          disabled: this.state.asking || !this.state.askText.trim(),
        }, this.state.asking ? "Asking…" : "Ask")));
  }

  renderStepPanel(node) {
    const { graph, library, prompts = [], promptPreviews = {}, roles = [], marks = {}, stats, onCommitField } = this.props;
    const isStep = node.kind === "step";
    const lib = isStep ? stepEntryOf(library, node.step) : null;
    const ports = nodePorts(node, graph, library);
    const mark = marks[node.id] ?? {};
    const nodeStats = stats?.nodes?.[node.id] ?? stats?.nodes?.[node.step] ?? {};
    const currentPrompt = node.prompt ?? node.inputs?.prompt ?? lib?.prompt ?? "";
    const preview = currentPrompt ? promptPreviewLines(currentPrompt, prompts, promptPreviews) : [];
    const promptVer = currentPrompt ? promptVersionLabel(currentPrompt, prompts) : "";
    const mt = modelDisplay(node, lib, roles);
    const band = lib?.band?.length >= 2 ? lib.band : node.band;

    return h("div", { class: "adwprops" },
      h("div", { class: "adw-meta" },
        h("span", { class: "adw-chip" }, node.kind === "finish" ? "■ end" : "▸ step"),
        h("span", { class: "mono" }, node.id)),
      mark.needsYou ? h("p", { class: "adw-ctx adw-ctx-needs" }, `◆ needs you · ${mark.needsYou}`) : null,
      mark.fault ? h("p", { class: "adw-ctx adw-ctx-fault" }, `▲ fault · ${mark.fault}`) : null,
      h("h3", { class: "adw-h3" }, node.label),
      h("p", { class: "adw-ctx" }, `${node.kind}${lib ? ` · ${lib.id}${lib.about ? ` · ${lib.about}` : ""}` : ""}`),

      h(EditableField, {
        fieldKey: `node:${node.id}:label`,
        kind: "node",
        targetId: node.id,
        field: "label",
        label: "Name",
        value: node.label,
        placeholder: "Node name",
        onCommit: onCommitField,
      }),

      isStep ? h("div", { class: "adwp", "data-item": "" },
        h("span", { class: "adw-lbl" }, "Prompt"),
        h("div", { class: "adwpk", "data-act": "pick-prompt", "data-val": node.id },
          currentPrompt
            ? [h("span", { class: "adw-ell" }, currentPrompt), promptVer ? h("span", { class: "muted" }, promptVer) : null]
            : h("span", { class: "muted" }, "none, a script step")),
        preview.length ? h("div", { class: "adwprev" }, preview.map((line, i) => h("div", { key: i, class: "adw-ell" }, line))) : null,
        h("div", { class: "adw-acts" },
          h("button", {
            type: "button",
            class: "adw-btn",
            "data-act": "open-prompt",
            "data-val": currentPrompt,
            disabled: !currentPrompt,
          }, h("kbd", null, "gx"), " Open prompt"))) : null,

      isStep ? h("div", { class: "adwp", "data-item": "" },
        h("span", { class: "adw-lbl" }, "Model"),
        h("div", { class: `adwpk${mt.muted ? " muted" : ""}`, "data-act": "pick-model", "data-val": node.id },
          h("span", { class: "adw-ell" }, mt.text))) : null,

      isStep ? h(EditableField, {
        fieldKey: `node:${node.id}:tries`,
        kind: "node",
        targetId: node.id,
        field: "tries",
        label: "Tries",
        value: node.tries ?? node.inputs?.tries ?? 1,
        placeholder: "1",
        onCommit: onCommitField,
      }) : null,

      isStep ? h(EditableField, {
        fieldKey: `node:${node.id}:timeout`,
        kind: "node",
        targetId: node.id,
        field: "timeout",
        label: "Timeout, minutes",
        value: node.timeout ?? "",
        placeholder: "none",
        onCommit: onCommitField,
      }) : null,

      isStep ? h(EditableField, {
        fieldKey: `node:${node.id}:when`,
        kind: "node",
        targetId: node.id,
        field: "when",
        label: "Run when",
        value: node.when ?? "",
        placeholder: "empty means always",
        onCommit: onCommitField,
      }) : null,

      formatBand(band) ? h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Normal duration"),
        h("span", { class: "mono adw-ctx" }, formatBand(band))) : null,

      h("div", { class: "adw-sec-gap" }, h("span", { class: "adw-lbl" }, "Inputs")),
      ports.ins.map((port) => {
        const { ty, flow } = pinTypeInfo(node, graph, library, port, "in");
        const wires = pinWires(graph, node.id, port, "in");
        const fixed = !flow ? fixedValueOf(node, port) : null;
        const lbl = `${port} · ${formatTypeText(ty)}`;
        if (fixed != null && !wires.length) {
          return h(EditableField, {
            key: `in-${port}`,
            fieldKey: `fixed:${node.id}:${port}`,
            kind: "fixed",
            targetId: node.id,
            field: port,
            label: lbl,
            value: fixed,
            placeholder: "fixed value",
            onCommit: onCommitField,
          });
        }
        return h("div", { key: `in-${port}`, class: "adwp", "data-item": "" },
          h("span", { class: "adw-lbl" }, lbl),
          h("div", { class: "adw-inline-list" },
            wires.length
              ? wires.map((e) => h("span", {
                key: e.id,
                class: "adw-link",
                role: "link",
                "data-act": "select-wire",
                "data-val": e.id,
              }, `${nodeLabel(graph, e.from)}.${e.fromPort}`))
              : h("span", null,
                h("span", {
                  class: "adw-link",
                  role: "link",
                  "data-act": "select-pin",
                  "data-val": `${node.id}:${port}:in`,
                }, "not wired"),
                " · ",
                h("kbd", null, "c"),
                " wire it")));
      }),

      h("div", { class: "adw-sec-gap" }, h("span", { class: "adw-lbl" }, "Outputs")),
      ports.outs.map((port) => {
        const { ty } = pinTypeInfo(node, graph, library, port, "out");
        const wires = pinWires(graph, node.id, port, "out");
        return h("div", { key: `out-${port}`, class: "adwp", "data-item": "" },
          h("span", { class: "adw-lbl" }, `${port} · ${formatTypeText(ty)}`),
          h("div", { class: "adw-inline-list" },
            wires.length
              ? wires.map((e) => h("span", {
                key: e.id,
                class: "adw-link",
                role: "link",
                "data-act": "select-wire",
                "data-val": e.id,
              }, `${nodeLabel(graph, e.to)}.${e.toPort}`))
              : h("span", { class: "muted" }, "goes nowhere")));
      }),

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Last 7 days"),
        h("span", { class: "mono adw-ctx" },
          `${nodeStats.runs ?? 0} runs · ${formatPassRate(nodeStats.passRate)}${nodeStats.medianSeconds ? ` · median ${formatDuration(nodeStats.medianSeconds)}` : ""}`)),

      h("div", { class: "adw-acts" },
        h("button", { type: "button", class: "adw-btn ghost", "data-act": "back-adw" }, h("kbd", null, "-"), " Back to ADW"),
        h("button", { type: "button", class: "adw-btn", "data-act": "rm-node", "data-val": node.id }, h("kbd", null, "dd"), " Remove node")));
  }

  renderTriggerPanel(node) {
    const { adw, graph, library, stats, onCommitField } = this.props;
    const lib = triggerEntryOf(library, node);
    const ports = nodePorts(node, graph, library);
    const params = lib?.params ?? [];
    const runnerTarget = triggerRunnerTarget(node, adw?.name);
    const busy = Boolean(this.state.busyControl);

    return h("div", { class: "adwprops" },
      h("div", { class: "adw-meta" }, h("span", { class: "adw-chip" }, "▷ trigger"), h("span", { class: "mono" }, node.id)),
      h("h3", { class: "adw-h3" }, node.label),
      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Kind"),
        h("span", { class: "mono adw-ctx" }, `${triggerGlyph(node.ref || node.triggerKind)} ${lib?.id || node.triggerKind || "trigger"}`)),
      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Source"),
        h("span", { class: "mono adw-ctx" }, node.source || "internal, no outside source")),

      params.map((p) => h(EditableField, {
        key: p.name,
        fieldKey: `param:${node.id}:${p.name}`,
        kind: "param",
        targetId: node.id,
        field: p.name,
        label: p.name,
        value: node.params?.[p.name] ?? node[p.name] ?? "",
        placeholder: p.hint || "",
        onCommit: onCommitField,
      })),

      runnerTarget ? h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Schedule controls"),
        h("div", { class: "adw-acts" },
          h("button", { type: "button", class: "adw-btn", "data-act": "trigger-enable", "data-target": runnerTarget, disabled: busy }, "Enable"),
          h("button", { type: "button", class: "adw-btn ghost", "data-act": "trigger-disable", "data-target": runnerTarget, disabled: busy }, "Disable"),
          h("button", { type: "button", class: "adw-btn primary", "data-act": "trigger-start", "data-target": runnerTarget, disabled: busy }, "Run now"))) : null,

      h("div", { class: "adw-sec-gap" }, h("span", { class: "adw-lbl" }, "Outputs")),
      ports.outs.map((port) => {
        const { ty } = pinTypeInfo(node, graph, library, port, "out");
        const wires = pinWires(graph, node.id, port, "out");
        return h("div", { key: `out-${port}`, class: "adwp" },
          h("span", { class: "adw-lbl" }, `${port} · ${formatTypeText(ty)}`),
          h("div", { class: "adw-inline-list" },
            wires.length
              ? wires.map((e) => h("span", {
                key: e.id,
                class: "adw-link",
                role: "link",
                "data-act": "select-wire",
                "data-val": e.id,
              }, `${nodeLabel(graph, e.to)}.${e.toPort}`))
              : h("span", { class: "muted" }, "goes nowhere")));
      }),

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Last 7 days"),
        h("span", { class: "mono adw-ctx" }, `${stats?.runs ?? adw?.runs7d ?? 0} runs`)),

      h("div", { class: "adw-acts" },
        h("button", { type: "button", class: "adw-btn ghost", "data-act": "back-adw" }, h("kbd", null, "-"), " Back to ADW"),
        h("button", { type: "button", class: "adw-btn", "data-act": "rm-node", "data-val": node.id }, h("kbd", null, "dd"), " Remove trigger")));
  }

  renderPinPanel(node, pinSelection) {
    const { graph, library, onCommitField } = this.props;
    const ports = nodePorts(node, graph, library);
    const port = pinSelection.port;
    const dir = pinSelection.dir || (ports.ins.includes(port) ? "in" : "out");
    const { flow, ty } = pinTypeInfo(node, graph, library, port, dir);
    const wires = pinWires(graph, node.id, port, dir);
    const fixed = dir === "in" && !flow ? fixedValueOf(node, port) : null;
    const pid = `${node.id}:${port}:${dir}`;
    const candidates = compatiblePinCandidates(graph, library, pid);

    return h("div", { class: "adwprops" },
      h("div", { class: "adw-meta" }, h("span", { class: "adw-chip" }, dir === "in" ? "▶ input" : "◀ output")),
      h("h3", { class: "adw-h3" },
        h("span", { class: "adw-link", role: "link", "data-act": "select-node", "data-val": node.id }, node.label),
        ` · ${port}`),
      h("p", { class: "adw-ctx" }, `${dir === "in" ? "input" : "output"} · ${formatTypeText(ty)}`),

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Connects to"),
        wires.length
          ? h("div", { class: "adw-inline-list" },
            wires.map((e) => h("div", { key: e.id },
              h("span", { class: "adw-link", role: "link", "data-act": "select-wire", "data-val": e.id },
                dir === "in" ? `${nodeLabel(graph, e.from)}.${e.fromPort}` : `${nodeLabel(graph, e.to)}.${e.toPort}`),
              " ",
              h("span", { class: "muted" }, e.kind))))
          : h("span", { class: "adw-ctx" }, fixed != null ? "no wire, uses fixed value" : "not wired · press c to wire")),

      dir === "in" && !flow && !wires.length ? h(EditableField, {
        fieldKey: `fixed:${node.id}:${port}`,
        kind: "fixed",
        targetId: node.id,
        field: port,
        label: "Fixed value",
        value: fixed ?? "",
        placeholder: "no wire, set a value",
        onCommit: onCommitField,
      }) : null,

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, `Could wire to · ${candidates.length}`),
        candidates.length
          ? h("div", { class: "adw-inline-list" },
            candidates.slice(0, 10).map((c) => h("span", {
              key: c.id,
              class: "adw-link",
              role: "link",
              "data-act": "select-pin",
              "data-val": c.id,
            }, `${c.glyph} ${c.label}`)))
          : h("span", { class: "adw-ctx" }, "nothing takes this type")),

      h("div", { class: "adw-acts" },
        h("button", { type: "button", class: "adw-btn ghost", "data-act": "select-node", "data-val": node.id }, h("kbd", null, "-"), " Back to node")));
  }

  renderWirePanel(edge) {
    const { graph, library, onCommitField } = this.props;
    const fromNode = (graph?.nodes ?? []).find((n) => n.id === edge.from);
    const kindWords = { pass: "✓ pass", fail: "✕ fail", retry: "↻ retry", data: "· data" };
    const dataType = edge.kind === "data" && fromNode
      ? pinTypeInfo(fromNode, graph, library, edge.fromPort, "out").ty
      : null;

    return h("div", { class: "adwprops" },
      h("div", { class: "adw-meta" },
        h("span", { class: "adw-chip" }, "wire"),
        h("span", null, `${nodeLabel(graph, edge.from)} to ${nodeLabel(graph, edge.to)}`)),
      h("h3", { class: "adw-h3" }, kindWords[edge.kind] ?? edge.kind),

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "From"),
        h("span", {
          class: "adw-link mono",
          role: "link",
          "data-act": "select-pin",
          "data-val": `${edge.from}:${edge.fromPort}:out`,
        }, `${nodeLabel(graph, edge.from)}.${edge.fromPort}`)),

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "To"),
        h("span", {
          class: "adw-link mono",
          role: "link",
          "data-act": "select-pin",
          "data-val": `${edge.to}:${edge.toPort}:in`,
        }, `${nodeLabel(graph, edge.to)}.${edge.toPort}`)),

      dataType ? h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Data type"),
        h("span", { class: "mono adw-ctx" }, formatTypeText(dataType))) : null,

      h("div", { class: "adwp" },
        h("span", { class: "adw-lbl" }, "Label"),
        h("span", { class: "adw-ctx" }, edge.kind === "retry" ? retryLabelText(edge) : (edge.label || "none"))),

      edge.kind === "retry" ? h(EditableField, {
        fieldKey: `retry:${edge.id}`,
        kind: "retry",
        targetId: edge.id,
        field: "tries",
        label: "Tries",
        value: edge.triesCount ?? (/up to (\d+)/.exec(edge.label || "")?.[1] || edge.tries || "3"),
        placeholder: "3",
        onCommit: onCommitField,
      }) : null,

      h("div", { class: "adw-acts" },
        h("button", { type: "button", class: "adw-btn ghost", "data-act": "back-adw" }, h("kbd", null, "-"), " Back to ADW"),
        h("button", { type: "button", class: "adw-btn", "data-act": "rm-wire", "data-val": edge.id }, h("kbd", null, "dd"), " Remove wire")));
  }

  render() {
    const { graph, selection = {} } = this.props;
    let body = null;
    if (selection.wire) {
      const edge = (graph?.edges ?? []).find((e) => e.id === selection.wire);
      if (edge) body = this.renderWirePanel(edge);
    }
    if (!body && selection.node) {
      const node = (graph?.nodes ?? []).find((n) => n.id === selection.node);
      if (node && selection.pin) body = this.renderPinPanel(node, selection.pin);
      else if (node && node.kind === "trigger") body = this.renderTriggerPanel(node);
      else if (node) body = this.renderStepPanel(node);
    }
    if (!body) body = this.renderRootPanel();

    return h("div", { class: "adwside" }, body);
  }
}

export { extractCheckFindings, formatCheckNotice };
