import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { deleteConfigWithUndo } from "./ui-write.js";
import { onLiveEvent } from "./ui-live.js";
import { failed, succeeded } from "./ui-notice.js";
import { pane } from "./ui-keys.js";
import { openPalette, pickerModes } from "./ui-palette.js";
import { Fault, Loading } from "./ui-states.js";
import { registerSettingsQueueCreate, registerSettingsSection, resolveSection } from "./ui-settings.js";
import { SettingsTableFrame, registerCreatePicker, registerSettingsForm } from "./ui-settings-frame.js";
import { describeConfigError, encodeToml, parseToml, readJson, saveConfigItem, wrapConfigError } from "./ui-settings-tables.js";
import { safeDecodeURIComponent } from "./ui-safe.js";

const html = htm.bind(h);

const RULE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const SOURCE_ID_RE = /^[a-z0-9][a-z0-9-]{0,63}$/;
const PROMPT_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
const OUTBOX_KINDS = ["issue", "comment", "reply", "label", "status", "transition", "pr", "push", "loop", "email"];
const OUTBOX_AUDIENCES = ["self", "team", "client", "public"];
const OUTBOX_DRAFTERS = ["non-person", "agent", "system", "person", "any"];
const OUTBOX_ACTIONS = ["approve", "draft"];
const INTAKE_ACTIONS = ["create", "link", "ignore"];
const INTAKE_KINDS = ["feat", "fix", "chore", "research", "bug", "task", "decision", "action_item"];

const ATTENTION_DEFAULTS = {
  standingLimit: 10,
  standingAim: 5,
  needsYouPerDay: 6,
  newPer10Min: 1,
  floodBurst: 10,
  highOnScreen: 1,
  shelvedLimit: 30,
  demoteAfterShelves: 3,
};

const ATTENTION_INT_KEYS = Object.keys(ATTENTION_DEFAULTS);

const ATTENTION_ZONES = [
  ["ROBUST", "under 5 standing and at most 1 new per 10 min"],
  ["STABLE", "under 10 standing"],
  ["REACTIVE", "10 or more standing, or more than 1 new per 10 min for an hour"],
  ["OVERLOADED", "a flood in progress, or 20 or more standing"],
];

export const SETTINGS_CREATE_PROMPT = "Create: device, credential, rule, connector or line";

export const SETTINGS_CREATE_ITEMS = [
  { id: "device", title: "device", description: "a VM or box that runs work", glyph: "▣", group: "Create", section: "devices", kind: "device" },
  { id: "credential", title: "credential", description: "a key or token Arete uses", glyph: "◆", group: "Create", section: "credentials", kind: "credential" },
  { id: "intake rule", title: "intake rule", description: "when an item arrives, then do this", glyph: "→", group: "Create", section: "intake rules", kind: "intake rule" },
  { id: "outbox rule", title: "outbox rule", description: "before a draft goes out, then do this", glyph: "↗", group: "Create", section: "outbox rules", kind: "outbox rule" },
  { id: "connector", title: "connector", description: "an account linked to a system", glyph: "⇄", group: "Create", section: "connectors", kind: "connector" },
  { id: "line", title: "line", description: "a lane of work with its own priority and limit", glyph: "≡", group: "Create", section: "lines", kind: "line" },
];

pickerModes.create = [SETTINGS_CREATE_PROMPT, "create"];

let pendingCreateTimer = null;

function cancelPendingCreate() {
  if (pendingCreateTimer != null) {
    clearTimeout(pendingCreateTimer);
    pendingCreateTimer = null;
  }
}

export function openTargetCreateForm(section) {
  cancelPendingCreate();
  const targetHash = `#settings/${encodeURIComponent(section)}`;
  if (typeof globalThis.location !== "undefined" && globalThis.location.hash !== targetHash) {
    globalThis.location.hash = targetHash;
  }
  const deadline = Date.now() + 3000;
  const attempt = () => {
    pendingCreateTimer = null;
    if (typeof globalThis.document === "undefined") return;
    const rawSection = safeDecodeURIComponent((globalThis.location?.hash || "").replace(/^#settings\/?/, "").split("/")[0] || "");
    const [activeSection] = resolveSection(rawSection);
    if (rawSection && activeSection !== section) return;
    const selector = `[data-list="settings-${section}"] button[data-act="new"]`;
    const button = globalThis.document.querySelector(selector);
    if (button) {
      button.click();
      return;
    }
    if (Date.now() < deadline) {
      pendingCreateTimer = setTimeout(attempt, 30);
    }
  };
  pendingCreateTimer = setTimeout(attempt, 0);
}

export function openSettingsCreatePicker(onPickOverride = null) {
  pickerModes.create = [SETTINGS_CREATE_PROMPT, "create"];
  return openPalette({
    mode: "create",
    rows: SETTINGS_CREATE_ITEMS,
    onPick: (row) => {
      if (typeof onPickOverride === "function") {
        onPickOverride(row);
        return;
      }
      openTargetCreateForm(row.section);
    },
  });
}

registerCreatePicker((options = {}) => {
  if (options.inList || !options.openLocal || pane.peek() === "queue") {
    openSettingsCreatePicker();
    return true;
  }
  return false;
});

registerSettingsQueueCreate(() => openSettingsCreatePicker());

function splitList(text) {
  return String(text ?? "")
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
}

async function readConfigDetails(kind, listUrl) {
  const listRes = await readJson(listUrl);
  if (!Array.isArray(listRes.data?.items)) {
    return { error: listRes.error ?? { status: null, message: "Malformed response" }, items: [] };
  }
  const items = listRes.data.items;
  const details = await Promise.all(items.map(async (item) => {
    const detailRes = await readJson(`${listUrl}/${encodeURIComponent(item.name)}`);
    const full = detailRes.data?.item ?? item;
    const parsed = parseToml(full.content ?? "");
    return { ...item, ...full, parsed };
  }));
  return { items: details, error: null };
}

export function validateOutboxRuleInput(values) {
  const name = String(values.name ?? "").trim();
  const target = String(values.target ?? "").trim();
  const audience = String(values.audience ?? "self").trim().toLowerCase();
  const drafter = String(values.drafter ?? "non-person").trim().toLowerCase();
  const action = String(values.action ?? "approve").trim().toLowerCase();
  const kinds = splitList(values.kinds);
  if (!RULE_NAME_RE.test(name)) return "Rule name must start with a letter or digit and use letters, digits, _, ., or -.";
  if (!RULE_NAME_RE.test(target)) return "Enter a valid target name (e.g. github, jira, email).";
  if (!OUTBOX_AUDIENCES.includes(audience)) return `Audience must be one of: ${OUTBOX_AUDIENCES.join(", ")}.`;
  if (!OUTBOX_DRAFTERS.includes(drafter)) return `Drafter must be one of: ${OUTBOX_DRAFTERS.join(", ")}.`;
  if (!OUTBOX_ACTIONS.includes(action)) return `Action must be one of: ${OUTBOX_ACTIONS.join(", ")}.`;
  const badKind = kinds.find((k) => !OUTBOX_KINDS.includes(k));
  if (badKind) return `Unsupported kind '${badKind}'. Use: ${OUTBOX_KINDS.join(", ")}.`;
  return "";
}

export function buildOutboxRuleToml(values) {
  const doc = {
    domain: "outbox",
    target: String(values.target ?? "").trim(),
    audience: String(values.audience ?? "self").trim().toLowerCase(),
    drafter: String(values.drafter ?? "non-person").trim().toLowerCase(),
    action: String(values.action ?? "approve").trim().toLowerCase(),
  };
  if (values.enabled === false) doc.enabled = false;
  const kinds = Array.isArray(values.kinds) ? values.kinds : splitList(values.kinds);
  if (kinds.length) doc.kinds = [...new Set(kinds)];
  return encodeToml(doc);
}

export function buildOutboxRuleRows(ruleDetails = [], targetDetails = []) {
  const targetByName = new Map((Array.isArray(targetDetails) ? targetDetails : []).map((t) => [t.name, t]));
  return (Array.isArray(ruleDetails) ? ruleDetails : [])
    .filter((entry) => entry.parsed?.domain === "outbox")
    .map((entry) => {
      const p = entry.parsed ?? {};
      const targetName = String(p.target ?? "");
      const targetInfo = targetByName.get(targetName)?.parsed ?? null;
      const kinds = Array.isArray(p.kinds) ? p.kinds : [];
      const enabled = p.enabled !== false;
      const removable = entry.level !== "engine";
      return {
        ...entry,
        id: entry.name,
        name: entry.name,
        target: targetName,
        targetConnector: targetInfo?.connector ?? "",
        kinds,
        kindsText: kinds.length ? kinds.join(", ") : "all",
        audience: String(p.audience ?? ""),
        drafter: String(p.drafter ?? ""),
        action: String(p.action ?? ""),
        enabled,
        removable,
        removeTitle: removable ? `Remove outbox rule ${entry.name}` : "Built-in default rule cannot be removed.",
      };
    });
}

let activeOutboxReload = null;

export function createOutboxRuleFormSpec(onSaved) {
  return {
    kind: "outbox rule",
    section: "outbox rules",
    noun: "rule",
    label: "NEW OUTBOX RULE",
    submitLabel: "Create rule",
    fields: [
      { name: "name", label: "Name", placeholder: "Rule name (e.g. github-labels)", className: "set-bar-short" },
      { name: "target", label: "Target", defaultValue: "github", placeholder: "Target (github, jira)", className: "set-bar-xs" },
      { name: "kinds", label: "Kinds", placeholder: "Kinds (e.g. label, comment)", className: "set-bar-short" },
      { name: "audience", label: "Audience", defaultValue: "self", placeholder: "self, team, client, public", className: "set-bar-xs" },
      { name: "drafter", label: "Drafter", defaultValue: "non-person", placeholder: "non-person, agent, any", className: "set-bar-xs" },
      { name: "action", label: "Action", defaultValue: "approve", placeholder: "approve or draft", className: "set-bar-xs" },
    ],
    validate: validateOutboxRuleInput,
    async submit(values) {
      const name = String(values.name ?? "").trim();
      try {
        const result = await saveConfigItem("rule", name, buildOutboxRuleToml(values), { why: `create outbox rule ${name}` });
        succeeded(`Created outbox rule ${name}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("outbox rule", createOutboxRuleFormSpec(async () => {
  await activeOutboxReload?.();
}));

class OutboxRuleEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    return {
      target: row?.target ?? "github",
      kinds: Array.isArray(row?.kinds) ? row.kinds.join(", ") : "",
      audience: row?.audience ?? "self",
      drafter: row?.drafter ?? "non-person",
      action: row?.action ?? "approve",
      enabled: row?.enabled !== false,
      busy: false,
      error: "",
      status: "",
    };
  }
  componentDidUpdate(prevProps) {
    if (prevProps.row?.id !== this.props.row?.id || prevProps.row?.version !== this.props.row?.version) {
      this.setState(this.stateFrom(this.props.row));
    }
  }
  save = async (event) => {
    event.preventDefault();
    const { row, onSaved } = this.props;
    if (!row || this.state.busy) return;
    const payload = {
      name: row.name,
      target: this.state.target,
      kinds: this.state.kinds,
      audience: this.state.audience,
      drafter: this.state.drafter,
      action: this.state.action,
      enabled: this.state.enabled,
    };
    const problem = validateOutboxRuleInput(payload);
    if (problem) {
      this.setState({ error: problem, status: "" });
      return;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      await saveConfigItem("rule", row.name, buildOutboxRuleToml(payload), {
        baseVersion: row.version ?? 0,
        why: `update outbox rule ${row.name}`,
      });
      const text = `Updated outbox rule ${row.name}`;
      succeeded(text, false);
      this.setState({ status: text, error: "" });
      await onSaved?.();
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ error: msg, status: "" });
      failed(new Error(msg));
    } finally {
      this.setState({ busy: false });
    }
  };
  render({ row, targets }, { target, kinds, audience, drafter, action, enabled, busy, error, status }) {
    return html`<div class="set-stack">
      ${row ? html`<section class="set-panel set-editor" aria-label=${`Edit outbox rule ${row.name}`}>
        <div class="set-qh">
          <div class="set-line-row">
            <span class="mono set-cred-name">${row.name}</span>
            <span class="muted">${`domain=outbox · ${row.level}`}</span>
          </div>
        </div>
        <form class="ops-form set-edit-form" onSubmit=${this.save}>
          <input class="set-inp set-bar-xs" type="text" value=${target} disabled=${busy}
            aria-label="Target" placeholder="Target"
            onInput=${(e) => this.setState({ target: e.currentTarget.value, error: "" })} />
          <input class="set-inp set-bar-short" type="text" value=${kinds} disabled=${busy}
            aria-label="Kinds" placeholder="Kinds (comma-separated)"
            onInput=${(e) => this.setState({ kinds: e.currentTarget.value, error: "" })} />
          <input class="set-inp set-bar-xs" type="text" value=${audience} disabled=${busy}
            aria-label="Audience" placeholder="Audience"
            onInput=${(e) => this.setState({ audience: e.currentTarget.value, error: "" })} />
          <input class="set-inp set-bar-xs" type="text" value=${drafter} disabled=${busy}
            aria-label="Drafter" placeholder="Drafter"
            onInput=${(e) => this.setState({ drafter: e.currentTarget.value, error: "" })} />
          <input class="set-inp set-bar-xs" type="text" value=${action} disabled=${busy}
            aria-label="Action" placeholder="approve or draft"
            onInput=${(e) => this.setState({ action: e.currentTarget.value, error: "" })} />
          <button type="button" class="set-btn" disabled=${busy}
            aria-pressed=${enabled ? "true" : "false"}
            onClick=${() => this.setState({ enabled: !enabled })}>
            ${enabled ? "● ON" : "■ OFF"}
          </button>
          <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
            <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
          </button>
        </form>
        ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
        ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
      </section>` : null}
      ${targets.length ? html`<section class="set-panel" aria-label="Outbox targets">
        <div class="set-lbl set-tile-lbl">${`Targets (${targets.length})`}</div>
        <div class="set-target-strip">
          ${targets.map((t) => html`<span key=${t.name} class="set-target-chip mono">
            <strong>${t.name}</strong>
            <span class="muted">${` → ${t.parsed?.connector || t.name} (${Array.isArray(t.parsed?.kinds) ? t.parsed.kinds.join(", ") : "all"})`}</span>
          </span>`)}
        </div>
      </section>` : null}
    </div>`;
  }
}

class OutboxRulesSection extends Component {
  state = { loaded: false, rules: [], targets: [], error: null };
  componentDidMount() {
    activeOutboxReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (["config.rule.changed", "config.target.changed", "config.connector.changed", "reset"].includes(event.kind)) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeOutboxReload === this.load) activeOutboxReload = null;
    this.unsubLive?.();
  }
  load = async () => {
    const [rulesRes, targetsRes] = await Promise.all([
      readConfigDetails("rule", "/api/v1/config/rule"),
      readConfigDetails("target", "/api/v1/config/target"),
    ]);
    if (!rulesRes.error) {
      this.setState({
        loaded: true,
        rules: rulesRes.items,
        targets: targetsRes.error ? this.state.targets : targetsRes.items,
        error: null,
      });
    } else {
      this.setState({ loaded: true, error: rulesRes.error });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render(_props, { loaded, rules, targets, error }) {
    if (!loaded && !error) return html`<${Loading} what="outbox rules" />`;
    if (error && !rules.length) return html`<${Fault} what="Outbox rules" fault=${error} retry=${this.load} />`;
    const rows = buildOutboxRuleRows(rules, targets);
    const columns = [
      { id: "rule", label: "Rule", key: "name", cellClass: "mono set-cred-name set-cell-ell", title: (r) => r.name },
      { id: "target", label: "Target", key: "target", cellClass: "mono set-cell-ell", title: (r) => r.targetConnector ? `${r.target} (${r.targetConnector})` : r.target },
      { id: "kinds", label: "Kinds", key: "kindsText", cellClass: "mono muted set-cell-ell", title: (r) => r.kindsText },
      { id: "audience", label: "Audience", key: "audience", cellClass: "mono muted set-cell-ell" },
      { id: "drafter", label: "Drafter", key: "drafter", cellClass: "mono muted set-cell-ell" },
      {
        id: "action",
        label: "Action",
        key: "action",
        render: (r) => {
          if (!r.enabled) return html`<span class="set-st">■ OFF</span>`;
          return r.action === "approve"
            ? html`<span class="set-st set-st-up">● APPROVE</span>`
            : html`<span class="set-st set-st-ok">○ DRAFT</span>`;
        },
      },
    ];
    const facets = [
      { key: "target", label: "Target", value: (r) => r.target },
      { key: "action", label: "Action", value: (r) => r.action },
      { key: "audience", label: "Audience", value: (r) => r.audience },
      { key: "drafter", label: "Drafter", value: (r) => r.drafter },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "name", label: "Rule", key: "name" },
      { id: "target", label: "Target", key: "target" },
      { id: "action", label: "Action", key: "action" },
    ];
    const remove = {
      noun: "rule",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("rule", row.name, { version: row.version }, {
            why,
            label: `Removed outbox rule ${row.name}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed outbox rule ${row.name}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Outbox rules" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="outbox rules"
        noun="rule"
        tableClass="set-tbl-outbox-rules"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="outbox rule"
        searchText=${(r) => [r.name, r.target, r.kindsText, r.audience, r.drafter, r.action].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No outbox rules configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${OutboxRuleEditor} row=${selected} targets=${targets} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

export function validateIntakeRuleInput(values) {
  const name = String(values.name ?? "").trim();
  const sources = splitList(values.sources);
  const kinds = splitList(values.kinds);
  const prompt = String(values.prompt ?? "").trim();
  const action = String(values.default_action ?? "").trim().toLowerCase();
  const kind = String(values.default_kind ?? "").trim().toLowerCase();
  if (!RULE_NAME_RE.test(name)) return "Rule name must start with a letter or digit and use letters, digits, _, ., or -.";
  if (!sources.length && !kinds.length) return "Specify at least one source or kind for an intake rule.";
  const badSource = sources.find((s) => !SOURCE_ID_RE.test(s));
  if (badSource) return `Source '${badSource}' must use lowercase letters, digits, or -.`;
  if (prompt && !PROMPT_NAME_RE.test(prompt)) return "Prompt name must start with a letter or digit and use letters, digits, _, or -.";
  if (action && !INTAKE_ACTIONS.includes(action)) return `Default action must be one of: ${INTAKE_ACTIONS.join(", ")}.`;
  if (kind && !INTAKE_KINDS.includes(kind)) return `Default kind must be one of: ${INTAKE_KINDS.join(", ")}.`;
  return "";
}

export function buildIntakeRuleToml(values) {
  const doc = {
    domain: "intake",
    enabled: values.enabled === undefined ? true : Boolean(values.enabled),
  };
  const rawPriority = String(values.priority ?? "").trim();
  if (rawPriority !== "") {
    const priority = Number.parseInt(rawPriority, 10);
    if (Number.isInteger(priority) && priority >= 0 && priority <= 1000) doc.priority = priority;
  }
  const sources = Array.isArray(values.sources) ? values.sources : splitList(values.sources);
  if (sources.length) doc.sources = [...new Set(sources)];
  const kinds = Array.isArray(values.kinds) ? values.kinds : splitList(values.kinds);
  if (kinds.length) doc.kinds = [...new Set(kinds)];
  const prompt = String(values.prompt ?? "").trim();
  if (prompt) doc.prompt = prompt;
  const guidance = String(values.guidance ?? "").trim();
  if (guidance) doc.guidance = guidance;
  const match = {};
  const titleContains = String(values.title_contains ?? "").trim();
  const author = String(values.author ?? "").trim();
  if (titleContains) match.title_contains = titleContains;
  if (author) match.author = author;
  if (Object.keys(match).length) doc.match = match;
  const defaults = {};
  const defaultProject = String(values.default_project ?? "").trim();
  const defaultRepo = String(values.default_repo ?? "").trim();
  const defaultLine = String(values.default_line ?? "").trim();
  const defaultKind = String(values.default_kind ?? "").trim().toLowerCase();
  const defaultAction = String(values.default_action ?? "").trim().toLowerCase();
  if (defaultProject) defaults.project = defaultProject;
  if (defaultRepo) defaults.repo = defaultRepo;
  if (defaultLine) defaults.line = defaultLine;
  if (defaultKind) defaults.kind = defaultKind;
  if (defaultAction) defaults.action = defaultAction;
  if (Object.keys(defaults).length) doc.defaults = defaults;
  return encodeToml(doc);
}

function summarizeIntakeWhen(parsed) {
  const parts = [];
  if (Array.isArray(parsed.sources) && parsed.sources.length) parts.push(parsed.sources.join(", "));
  if (Array.isArray(parsed.kinds) && parsed.kinds.length) parts.push(parsed.kinds.join(", "));
  if (parsed.match?.title_contains) parts.push(`title ~ "${parsed.match.title_contains}"`);
  if (parsed.match?.title_regex) parts.push(`/${parsed.match.title_regex}/`);
  if (parsed.match?.author) parts.push(`by ${parsed.match.author}`);
  return parts.length ? parts.join(" · ") : "any intake item";
}

function summarizeIntakeThen(parsed) {
  const parts = [];
  if (parsed.defaults?.action) parts.push(parsed.defaults.action);
  if (parsed.defaults?.project) parts.push(`project ${parsed.defaults.project}`);
  if (parsed.defaults?.line) parts.push(`line ${parsed.defaults.line}`);
  if (parsed.defaults?.repo) parts.push(`repo ${parsed.defaults.repo}`);
  if (parsed.prompt) parts.push(`prompt ${parsed.prompt}`);
  if (parsed.guidance) parts.push(parsed.guidance);
  return parts.length ? parts.join("; ") : "default extraction";
}

export function buildIntakeRuleRows(ruleDetails = []) {
  return (Array.isArray(ruleDetails) ? ruleDetails : [])
    .filter((entry) => entry.parsed?.domain === "intake")
    .map((entry) => {
      const p = entry.parsed ?? {};
      const enabled = p.enabled !== false;
      const removable = entry.level !== "engine";
      return {
        ...entry,
        id: entry.name,
        name: entry.name,
        enabled,
        stateLabel: enabled ? "on" : "off",
        priority: p.priority ?? 100,
        sources: Array.isArray(p.sources) ? p.sources : [],
        whenText: summarizeIntakeWhen(p),
        thenText: summarizeIntakeThen(p),
        defaultAction: p.defaults?.action ?? "create",
        removable,
        removeTitle: removable ? `Remove intake rule ${entry.name}` : "Built-in default rule cannot be removed.",
      };
    });
}

let activeIntakeReload = null;

export function createIntakeRuleFormSpec(onSaved) {
  return {
    kind: "intake rule",
    section: "intake rules",
    noun: "rule",
    label: "NEW INTAKE RULE",
    submitLabel: "Create rule",
    fields: [
      { name: "name", label: "Name", placeholder: "Rule name (e.g. slack-support)", className: "set-bar-short" },
      { name: "sources", label: "Sources", placeholder: "Sources (optional)", className: "set-bar-short" },
      { name: "kinds", label: "Kinds", defaultValue: "issue", placeholder: "Kinds (e.g. issue, email)", className: "set-bar-xs" },
      { name: "title_contains", label: "Match title", placeholder: "Title contains (optional)", className: "set-bar-short" },
      { name: "default_project", label: "Project", placeholder: "Default project (optional)", className: "set-bar-xs" },
      { name: "guidance", label: "Guidance", placeholder: "Extractor guidance (optional)", className: "set-bar-grow" },
    ],
    validate: validateIntakeRuleInput,
    async submit(values) {
      const name = String(values.name ?? "").trim();
      try {
        const result = await saveConfigItem("rule", name, buildIntakeRuleToml(values), { why: `create intake rule ${name}` });
        succeeded(`Created intake rule ${name}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("intake rule", createIntakeRuleFormSpec(async () => {
  await activeIntakeReload?.();
}));

class IntakeRuleEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    const p = row?.parsed ?? {};
    return {
      sources: Array.isArray(p.sources) ? p.sources.join(", ") : "",
      title_contains: p.match?.title_contains ?? "",
      prompt: p.prompt ?? "",
      default_project: p.defaults?.project ?? "",
      default_line: p.defaults?.line ?? "",
      guidance: p.guidance ?? "",
      priority: p.priority == null ? "100" : String(p.priority),
      enabled: p.enabled !== false,
      busy: false,
      error: "",
      status: "",
    };
  }
  componentDidUpdate(prevProps) {
    if (prevProps.row?.id !== this.props.row?.id || prevProps.row?.version !== this.props.row?.version) {
      this.setState(this.stateFrom(this.props.row));
    }
  }
  save = async (event) => {
    event.preventDefault();
    const { row, onSaved } = this.props;
    if (!row || this.state.busy) return;
    const payload = {
      name: row.name,
      sources: this.state.sources,
      title_contains: this.state.title_contains,
      prompt: this.state.prompt,
      default_project: this.state.default_project,
      default_line: this.state.default_line,
      guidance: this.state.guidance,
      priority: this.state.priority,
      enabled: this.state.enabled,
      kinds: row.parsed?.kinds ?? [],
      author: row.parsed?.match?.author ?? "",
      default_repo: row.parsed?.defaults?.repo ?? "",
      default_kind: row.parsed?.defaults?.kind ?? "",
      default_action: row.parsed?.defaults?.action ?? "",
    };
    const problem = validateIntakeRuleInput(payload);
    if (problem) {
      this.setState({ error: problem, status: "" });
      return;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      await saveConfigItem("rule", row.name, buildIntakeRuleToml(payload), {
        baseVersion: row.version ?? 0,
        why: `update intake rule ${row.name}`,
      });
      const text = `Updated intake rule ${row.name}`;
      succeeded(text, false);
      this.setState({ status: text, error: "" });
      await onSaved?.();
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ error: msg, status: "" });
      failed(new Error(msg));
    } finally {
      this.setState({ busy: false });
    }
  };
  render({ row }, { sources, title_contains, prompt, default_project, default_line, guidance, priority, enabled, busy, error, status }) {
    if (!row) return null;
    return html`<section class="set-panel set-editor" aria-label=${`Edit intake rule ${row.name}`}>
      <div class="set-qh">
        <div class="set-line-row">
          <span class="mono set-cred-name">${row.name}</span>
          <span class="muted">${`domain=intake · ${row.level}`}</span>
        </div>
      </div>
      <form class="ops-form set-edit-form" onSubmit=${this.save}>
        <input class="set-inp set-bar-short" type="text" value=${sources} disabled=${busy}
          aria-label="Sources" placeholder="Sources (comma-separated)"
          onInput=${(e) => this.setState({ sources: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-short" type="text" value=${title_contains} disabled=${busy}
          aria-label="Title contains" placeholder="Title contains"
          onInput=${(e) => this.setState({ title_contains: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-xs" type="text" value=${prompt} disabled=${busy}
          aria-label="Prompt" placeholder="Prompt"
          onInput=${(e) => this.setState({ prompt: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-xs" type="text" value=${default_project} disabled=${busy}
          aria-label="Default project" placeholder="Project"
          onInput=${(e) => this.setState({ default_project: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-xs" type="text" value=${default_line} disabled=${busy}
          aria-label="Default line" placeholder="Line"
          onInput=${(e) => this.setState({ default_line: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-xs" type="number" min="0" max="1000" value=${priority} disabled=${busy}
          aria-label="Priority" placeholder="Priority"
          onInput=${(e) => this.setState({ priority: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-grow" type="text" value=${guidance} disabled=${busy}
          aria-label="Guidance" placeholder="Extractor guidance"
          onInput=${(e) => this.setState({ guidance: e.currentTarget.value, error: "" })} />
        <button type="button" class="set-btn" disabled=${busy}
          aria-pressed=${enabled ? "true" : "false"}
          onClick=${() => this.setState({ enabled: !enabled })}>
          ${enabled ? "● ON" : "■ OFF"}
        </button>
        <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
          <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
        </button>
      </form>
      ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
      ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
    </section>`;
  }
}

class IntakeRulesSection extends Component {
  state = { loaded: false, rules: [], error: null };
  componentDidMount() {
    activeIntakeReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (["config.rule.changed", "config.source.changed", "reset"].includes(event.kind)) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeIntakeReload === this.load) activeIntakeReload = null;
    this.unsubLive?.();
  }
  load = async () => {
    const res = await readConfigDetails("rule", "/api/v1/config/rule");
    if (!res.error) {
      this.setState({ loaded: true, rules: res.items, error: null });
    } else {
      this.setState({ loaded: true, error: res.error });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render(_props, { loaded, rules, error }) {
    if (!loaded && !error) return html`<${Loading} what="intake rules" />`;
    if (error && !rules.length) return html`<${Fault} what="Intake rules" fault=${error} retry=${this.load} />`;
    const rows = buildIntakeRuleRows(rules);
    const columns = [
      { id: "rule", label: "Rule", key: "name", cellClass: "mono set-cred-name set-cell-ell", title: (r) => r.name },
      { id: "when", label: "When", key: "whenText", cellClass: "mono set-cell-ell", title: (r) => r.whenText },
      { id: "then", label: "Then", key: "thenText", cellClass: "muted set-cell-ell", title: (r) => r.thenText },
      { id: "priority", label: "Priority", key: "priority", numeric: true },
      {
        id: "state",
        label: "State",
        key: "stateLabel",
        render: (r) => (r.enabled
          ? html`<span class="set-st set-st-up">● ON</span>`
          : html`<span class="set-st">■ OFF</span>`),
      },
    ];
    const facets = [
      { key: "state", label: "State", value: (r) => r.stateLabel },
      { key: "source", label: "Source", value: (r) => (r.sources.length ? r.sources : ["any"]) },
      { key: "action", label: "Action", value: (r) => r.defaultAction },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "priority", label: "Priority", key: "priority" },
      { id: "name", label: "Rule", key: "name" },
    ];
    const remove = {
      noun: "rule",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("rule", row.name, { version: row.version }, {
            why,
            label: `Removed intake rule ${row.name}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed intake rule ${row.name}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Intake rules" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="intake rules"
        noun="rule"
        tableClass="set-tbl-intake-rules"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="intake rule"
        searchText=${(r) => [r.name, r.whenText, r.thenText, r.stateLabel, r.defaultAction].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No intake rules configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${IntakeRuleEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

export function validateAttentionInput(values) {
  for (const key of ATTENTION_INT_KEYS) {
    const raw = values[key];
    if (raw == null || String(raw).trim() === "") continue;
    const num = Number(raw);
    if (!Number.isInteger(num) || num < 1) {
      return `${key} must be an integer >= 1.`;
    }
  }
  return "";
}

export function buildAttentionToml(values) {
  const doc = {};
  for (const key of ATTENTION_INT_KEYS) {
    const raw = values[key];
    if (raw == null || String(raw).trim() === "") continue;
    doc[key] = Number.parseInt(String(raw), 10);
  }
  if (values.max_per_run != null && String(values.max_per_run).trim() !== "") {
    doc.max_per_run = Number.parseInt(String(values.max_per_run), 10);
  }
  if (values.expire_days != null && String(values.expire_days).trim() !== "") {
    doc.expire_days = Number(values.expire_days);
  }
  if (values.remind_hours != null && String(values.remind_hours).trim() !== "") {
    doc.remind_hours = Number(values.remind_hours);
  }
  if (typeof values.settle === "boolean") doc.settle = values.settle;
  if (values.push_contact != null && String(values.push_contact).trim() !== "") {
    doc.push_contact = String(values.push_contact).trim();
  }
  return encodeToml(doc);
}

export function buildAttentionRows(attentionDetails = []) {
  return (Array.isArray(attentionDetails) ? attentionDetails : []).map((entry) => {
    const p = { ...ATTENTION_DEFAULTS, ...(entry.parsed ?? {}) };
    const removable = entry.level !== "engine" && entry.path === "attention.toml";
    return {
      ...entry,
      id: entry.name,
      name: entry.name,
      values: p,
      standingLimit: p.standingLimit,
      standingAim: p.standingAim,
      needsYouPerDay: p.needsYouPerDay,
      newPer10Min: p.newPer10Min,
      summary: `limit ${p.standingLimit} · aim ${p.standingAim} · ${p.needsYouPerDay}/day · ${p.newPer10Min}/10m`,
      removable,
      removeTitle: removable ? `Remove ${entry.name}` : "Default attention config in config.toml cannot be deleted; edit its limits instead.",
    };
  });
}

function currentZoneFor(triageData, limits) {
  const explicit = triageData?.andon?.zone || triageData?.zone;
  if (explicit) return String(explicit).toUpperCase();
  const standing = triageData?.counts?.open ?? 0;
  if (standing >= (limits.standingLimit ?? 10) * 2) return "OVERLOADED";
  if (standing >= (limits.standingLimit ?? 10)) return "REACTIVE";
  if (standing >= (limits.standingAim ?? 5)) return "STABLE";
  return "ROBUST";
}

let activeAttentionReload = null;

export function createAttentionFormSpec(onSaved) {
  return {
    kind: "attention",
    section: "attention",
    noun: "attention",
    label: "EDIT ATTENTION BUDGET",
    submitLabel: "Save budget",
    fields: [
      { name: "standingLimit", label: "Standing limit", defaultValue: "10", placeholder: "Standing limit (10)", className: "set-bar-xs" },
      { name: "standingAim", label: "Standing aim", defaultValue: "5", placeholder: "Standing aim (5)", className: "set-bar-xs" },
      { name: "needsYouPerDay", label: "Needs you/day", defaultValue: "6", placeholder: "Needs you/day (6)", className: "set-bar-xs" },
      { name: "newPer10Min", label: "New/10m", defaultValue: "1", placeholder: "New/10m (1)", className: "set-bar-xs" },
      { name: "shelvedLimit", label: "Shelved limit", defaultValue: "30", placeholder: "Shelved limit (30)", className: "set-bar-xs" },
    ],
    validate: validateAttentionInput,
    async submit(values) {
      const merged = { ...ATTENTION_DEFAULTS, ...values };
      try {
        const result = await saveConfigItem("attention", "defaults", buildAttentionToml(merged), {
          why: "update attention budget",
        });
        succeeded("Saved attention budget", false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("attention", createAttentionFormSpec(async () => {
  await activeAttentionReload?.();
}));

class AttentionEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    const v = { ...ATTENTION_DEFAULTS, ...(row?.values ?? {}) };
    return {
      standingLimit: String(v.standingLimit),
      standingAim: String(v.standingAim),
      needsYouPerDay: String(v.needsYouPerDay),
      newPer10Min: String(v.newPer10Min),
      floodBurst: String(v.floodBurst),
      highOnScreen: String(v.highOnScreen),
      shelvedLimit: String(v.shelvedLimit),
      demoteAfterShelves: String(v.demoteAfterShelves),
      busy: false,
      error: "",
      status: "",
    };
  }
  componentDidUpdate(prevProps) {
    if (prevProps.row?.id !== this.props.row?.id || prevProps.row?.version !== this.props.row?.version) {
      this.setState(this.stateFrom(this.props.row));
    }
  }
  save = async (event) => {
    event.preventDefault();
    const { row, onSaved } = this.props;
    if (!row || this.state.busy) return;
    const payload = {};
    for (const key of ATTENTION_INT_KEYS) payload[key] = this.state[key];
    const problem = validateAttentionInput(payload);
    if (problem) {
      this.setState({ error: problem, status: "" });
      return;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      const baseVer = row.path === "attention.toml" ? (row.version ?? 0) : null;
      await saveConfigItem("attention", row.name || "defaults", buildAttentionToml(payload), {
        baseVersion: baseVer,
        why: "update attention budget",
      });
      const text = "Saved attention budget";
      succeeded(text, false);
      this.setState({ status: text, error: "" });
      await onSaved?.();
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ error: msg, status: "" });
      failed(new Error(msg));
    } finally {
      this.setState({ busy: false });
    }
  };
  render({ row }, state) {
    if (!row) return null;
    const fields = [
      ["standingLimit", "Standing limit"],
      ["standingAim", "Standing aim"],
      ["needsYouPerDay", "Needs you a day"],
      ["newPer10Min", "New per 10 min"],
      ["floodBurst", "Flood burst"],
      ["highOnScreen", "High on screen"],
      ["shelvedLimit", "Shelved limit"],
      ["demoteAfterShelves", "Demote after shelves"],
    ];
    return html`<section class="set-panel set-editor" aria-label="Edit attention limits">
      <div class="set-qh">
        <span class="set-lbl">Edit limits</span>
        <span class="mono muted">${row.path || "attention.toml"}</span>
      </div>
      <form class="ops-form set-att-form" onSubmit=${this.save}>
        <div class="set-att-grid">
          ${fields.map(([key, label]) => html`<label key=${key} class="set-att-field">
            <span class="set-lbl">${label}</span>
            <input class="set-inp" type="number" min="1" value=${state[key]} disabled=${state.busy}
              aria-label=${label} onInput=${(e) => this.setState({ [key]: e.currentTarget.value, error: "" })} />
          </label>`)}
        </div>
        <div class="set-acts">
          <button type="submit" class="set-btn set-btn-primary" disabled=${state.busy}>
            <span>${state.busy ? "Saving…" : "Save limits"}</span><kbd class="cap">⌘↵</kbd>
          </button>
        </div>
      </form>
      ${state.error ? html`<p class="set-status set-status-err" role="alert">${state.error}</p>` : null}
      ${state.status ? html`<p class="set-status" role="status">${state.status}</p>` : null}
    </section>`;
  }
}

class AttentionSection extends Component {
  state = { loaded: false, entries: [], triage: null, error: null };
  componentDidMount() {
    activeAttentionReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (["config.attention.changed", "config.step_settings.changed", "reset"].includes(event.kind)
        || event.kind.startsWith("inbox.")) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeAttentionReload === this.load) activeAttentionReload = null;
    this.unsubLive?.();
  }
  load = async () => {
    const [attRes, triageRes] = await Promise.all([
      readConfigDetails("attention", "/api/v1/config/attention"),
      readJson("/api/v1/screens/triage"),
    ]);
    if (!attRes.error) {
      this.setState({
        loaded: true,
        entries: attRes.items,
        triage: triageRes.data ?? this.state.triage,
        error: null,
      });
    } else {
      this.setState({ loaded: true, error: attRes.error });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render(_props, { loaded, entries, triage, error }) {
    if (!loaded && !error) return html`<${Loading} what="attention budget" />`;
    if (error && !entries.length) return html`<${Fault} what="Attention budget" fault=${error} retry=${this.load} />`;
    const rows = buildAttentionRows(entries);
    const activeLimits = rows[0]?.values ?? ATTENTION_DEFAULTS;
    const zone = currentZoneFor(triage, activeLimits);
    const counts = triage?.counts ?? {};
    const high = triage?.by_priority?.high?.length ?? 0;
    const med = triage?.by_priority?.med?.length ?? 0;
    const low = triage?.by_priority?.low?.length ?? 0;
    const columns = [
      { id: "name", label: "Policy", key: "name", cellClass: "mono set-cred-name set-cell-ell" },
      { id: "path", label: "Path", key: "path", cellClass: "mono muted set-cell-ell" },
      { id: "level", label: "Level", key: "level", cellClass: "mono muted set-cell-ell" },
      { id: "summary", label: "Limits", key: "summary", cellClass: "mono set-cell-ell", title: (r) => r.summary },
    ];
    const facets = [
      { key: "level", label: "Level", value: (r) => r.level },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "name", label: "Policy", key: "name" },
    ];
    const remove = {
      noun: "attention",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("attention", row.name, { version: row.version }, {
            why,
            label: `Removed attention policy ${row.name}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed attention policy ${row.name}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Attention budget" fault=${error} retry=${this.load} />` : null}
      <div class="set-hgrid">
        <section class="set-panel" aria-label="Limits">
          <div class="set-lbl set-tile-lbl">Limits</div>
          <div class="set-kv">
            <span class="set-lbl">Standing limit</span><span class="set-kv-v">${activeLimits.standingLimit}</span>
            <span class="set-lbl">Standing aim</span><span class="set-kv-v">${activeLimits.standingAim}</span>
            <span class="set-lbl">Needs you a day</span><span class="set-kv-v">${activeLimits.needsYouPerDay}</span>
            <span class="set-lbl">New per 10 min</span><span class="set-kv-v">${activeLimits.newPer10Min}</span>
            <span class="set-lbl">Flood burst</span><span class="set-kv-v">${activeLimits.floodBurst}</span>
            <span class="set-lbl">High on screen</span><span class="set-kv-v">${activeLimits.highOnScreen}</span>
            <span class="set-lbl">Shelved limit</span><span class="set-kv-v">${activeLimits.shelvedLimit}</span>
            <span class="set-lbl">Demote after</span><span class="set-kv-v">${`${activeLimits.demoteAfterShelves} shelves`}</span>
          </div>
        </section>
        <section class="set-panel" aria-label="Now">
          <div class="set-lbl set-tile-lbl">Now</div>
          <div class="set-kv">
            <span class="set-lbl">Standing</span><span class="set-kv-v">${counts.open ?? 0}</span>
            <span class="set-lbl">High</span><span class="set-kv-v">${high}</span>
            <span class="set-lbl">Medium</span><span class="set-kv-v">${med}</span>
            <span class="set-lbl">Low</span><span class="set-kv-v">${low}</span>
            <span class="set-lbl">Snoozed</span><span class="set-kv-v">${counts.snoozed ?? 0}</span>
            <span class="set-lbl">Shelved</span><span class="set-kv-v">${counts.shelved ?? 0}</span>
            <span class="set-lbl">Zone</span><span class="set-kv-v set-zone-lbl">${zone}</span>
          </div>
        </section>
      </div>
      <section class="set-panel set-zones" aria-label="Zones">
        <div class="set-lbl set-tile-lbl">Zones</div>
        ${ATTENTION_ZONES.map(([zName, zRule]) => html`<div key=${zName} class=${`set-zone-row${zName === zone ? " set-zone-cur" : ""}`}>
          <span class="mono set-zone-name">${zName === zone ? `${zName} ◂ now` : zName}</span>
          <span class="muted">${zRule}</span>
        </div>`)}
      </section>
      <${SettingsTableFrame}
        id="attention"
        noun="attention"
        tableClass="set-tbl-attention"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="attention"
        createLabel="Edit budget"
        searchText=${(r) => [r.name, r.path, r.level, r.summary].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No attention entries configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${AttentionEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

registerSettingsSection("attention", ({ retry }) => html`<${AttentionSection} retry=${retry} />`);
registerSettingsSection("outbox rules", ({ retry }) => html`<${OutboxRulesSection} retry=${retry} />`);
registerSettingsSection("intake rules", ({ retry }) => html`<${IntakeRulesSection} retry=${retry} />`);
