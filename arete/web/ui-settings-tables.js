import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { webFetch } from "./ui-request.js";
import { deleteConfigWithUndo, prepareWrite, sendWrite } from "./ui-write.js";
import { onLiveEvent } from "./ui-live.js";
import { failed, notice, succeeded } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";
import { Fault, Loading } from "./ui-states.js";
import { registerSettingsSection, refreshSettingsSecrets } from "./ui-settings.js";
import { SettingsTableFrame, registerSettingsForm } from "./ui-settings-frame.js";
import { isSafeKey, safeSetProp, stripUnsafeKeys } from "./ui-safe.js";

const html = htm.bind(h);

const ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const LINE_ID_RE = /^[a-z0-9][a-z0-9-]{0,63}$/;
const SOURCE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const SECRET_REF_RE = /^secret:(?:global|(?:repo|line|device|connector):[A-Za-z0-9][A-Za-z0-9_.-]{0,63})\/[A-Z][A-Z0-9_]{0,63}$/;
const CONNECTOR_SERVICES = ["github", "jira"];
const DEVICE_KINDS = ["local", "ssh", "exe", "proxmox"];
const SOURCE_TYPES = ["github", "jira", "log", "command", "closed-specs", "pipeline", "transcript"];
const LINE_KINDS = ["pipeline", "loops"];

export async function readJson(url) {
  try {
    const response = await webFetch(url, { cache: "no-store" });
    const body = await response.json().catch(() => null);
    if (!response.ok) {
      return {
        error: {
          status: response.status,
          code: body?.code ?? null,
          message: body?.detail ?? body?.error ?? `HTTP ${response.status}`,
        },
      };
    }
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      return { error: { status: response.status, message: "Malformed response" } };
    }
    return { data: body };
  } catch (error) {
    return { error: { status: null, message: error?.message || "Network error" } };
  }
}

function stripTomlComment(line) {
  let quote = "";
  let escaped = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (quote) {
      if (quote === '"' && ch === "\\" && !escaped) {
        escaped = true;
        continue;
      }
      if (ch === quote && !escaped) quote = "";
      escaped = false;
    } else if (ch === '"' || ch === "'") {
      quote = ch;
    } else if (ch === "#") {
      return line.slice(0, i);
    }
  }
  return line;
}

function splitTopLevel(text, sep) {
  const parts = [];
  let start = 0;
  let quote = "";
  let escaped = false;
  let depth = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (quote) {
      if (quote === '"' && ch === "\\" && !escaped) {
        escaped = true;
        continue;
      }
      if (ch === quote && !escaped) quote = "";
      escaped = false;
      continue;
    }
    if (ch === '"' || ch === "'") quote = ch;
    else if (ch === "[" || ch === "{") depth += 1;
    else if (ch === "]" || ch === "}") depth = Math.max(0, depth - 1);
    else if (ch === sep && depth === 0) {
      parts.push(text.slice(start, i));
      start = i + 1;
    }
  }
  parts.push(text.slice(start));
  return parts;
}

function parseTomlValue(raw) {
  const value = raw.trim();
  if (!value) return "";
  if (value.startsWith('"') && value.endsWith('"')) {
    try {
      return JSON.parse(value);
    } catch {
      return value.slice(1, -1);
    }
  }
  if (value.startsWith("'") && value.endsWith("'")) {
    return value.slice(1, -1);
  }
  if (value === "true") return true;
  if (value === "false") return false;
  if (/^-?\d+$/.test(value)) return Number.parseInt(value, 10);
  if (/^-?\d+\.\d+$/.test(value)) return Number.parseFloat(value);
  if (value.startsWith("[") && value.endsWith("]")) {
    const inner = value.slice(1, -1).trim();
    if (!inner) return [];
    return splitTopLevel(inner, ",").map((item) => item.trim()).filter(Boolean).map(parseTomlValue);
  }
  if (value.startsWith("{") && value.endsWith("}")) {
    const inner = value.slice(1, -1).trim();
    const out = {};
    if (!inner) return out;
    for (const pair of splitTopLevel(inner, ",")) {
      const idx = pair.indexOf("=");
      if (idx < 0) continue;
      const key = pair.slice(0, idx).trim().replace(/^['"]|['"]$/g, "");
      safeSetProp(out, key, parseTomlValue(pair.slice(idx + 1)));
    }
    return out;
  }
  return value;
}

function bracketBalance(text) {
  let quote = "";
  let escaped = false;
  let balance = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (quote) {
      if (quote === '"' && ch === "\\" && !escaped) {
        escaped = true;
        continue;
      }
      if (ch === quote && !escaped) quote = "";
      escaped = false;
      continue;
    }
    if (ch === '"' || ch === "'") quote = ch;
    else if (ch === "[" || ch === "{") balance += 1;
    else if (ch === "]" || ch === "}") balance -= 1;
  }
  return balance;
}

export function parseToml(text) {
  if (text && typeof text === "object" && !Array.isArray(text)) return stripUnsafeKeys(text);
  if (typeof text !== "string") return {};
  const trimmed = text.trim();
  if (trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return stripUnsafeKeys(parsed);
    } catch {
      return {};
    }
  }
  const root = {};
  let current = root;
  let pendingKey = "";
  let pendingVal = "";
  for (const rawLine of text.split(/\r?\n/)) {
    const clean = stripTomlComment(rawLine).trim();
    if (!clean) continue;
    if (pendingKey) {
      pendingVal += ` ${clean}`;
      if (bracketBalance(pendingVal) <= 0) {
        safeSetProp(current, pendingKey, parseTomlValue(pendingVal));
        pendingKey = "";
        pendingVal = "";
      }
      continue;
    }
    if (clean.startsWith("[") && clean.endsWith("]") && !clean.startsWith("[[")) {
      const path = clean.slice(1, -1).trim().split(".").map((part) => part.trim().replace(/^['"]|['"]$/g, "")).filter(Boolean);
      if (!path.length || path.some((segment) => !isSafeKey(segment))) {
        current = Object.create(null);
        continue;
      }
      current = root;
      for (const segment of path) {
        if (!Object.hasOwn(current, segment) || !current[segment] || typeof current[segment] !== "object" || Array.isArray(current[segment])) {
          current[segment] = {};
        }
        current = current[segment];
      }
      continue;
    }
    const eq = clean.indexOf("=");
    if (eq < 1) continue;
    const key = clean.slice(0, eq).trim().replace(/^['"]|['"]$/g, "");
    const rhs = clean.slice(eq + 1).trim();
    if (bracketBalance(rhs) > 0) {
      pendingKey = key;
      pendingVal = rhs;
    } else {
      safeSetProp(current, key, parseTomlValue(rhs));
    }
  }
  return root;
}

function encodeTomlScalar(value) {
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  if (Array.isArray(value)) return `[${value.map(encodeTomlScalar).join(", ")}]`;
  return JSON.stringify(String(value ?? ""));
}

export function encodeToml(obj) {
  const topLines = [];
  const tableBlocks = [];
  for (const [key, value] of Object.entries(obj ?? {})) {
    if (value == null) continue;
    if (typeof value === "object" && !Array.isArray(value)) {
      const entries = Object.entries(value).filter(([, v]) => v != null);
      if (!entries.length) continue;
      const lines = [`[${key}]`];
      for (const [subKey, subVal] of entries) {
        lines.push(`${subKey} = ${encodeTomlScalar(subVal)}`);
      }
      tableBlocks.push(lines.join("\n"));
    } else {
      topLines.push(`${key} = ${encodeTomlScalar(value)}`);
    }
  }
  const sections = [];
  if (topLines.length) sections.push(topLines.join("\n"));
  if (tableBlocks.length) sections.push(tableBlocks.join("\n\n"));
  return `${sections.join("\n\n")}\n`;
}

export function describeConfigError(error) {
  if (!error) return "Request failed.";
  const blockers = error.answer?.blockers;
  if (Array.isArray(blockers) && blockers.length) {
    const details = blockers.map((b) => (typeof b === "string" ? b : b?.detail || b?.id || b?.kind)).filter(Boolean);
    if (details.length) return `${error.message || "Blocked"}: ${details.join("; ")}`;
  }
  if (error.code === "forbidden" && error.reason === "presence_required") {
    return "A paired owner browser session with the owner present is required for this change.";
  }
  return error.message || "Request failed.";
}

export function wrapConfigError(error) {
  const wrapped = new Error(describeConfigError(error));
  wrapped.status = error?.status ?? null;
  wrapped.code = error?.code ?? null;
  wrapped.reason = error?.reason ?? null;
  wrapped.conflict = Boolean(error?.conflict);
  wrapped.current = error?.current;
  wrapped.answer = error?.answer;
  return wrapped;
}

function reportProblems(report) {
  const problems = [];
  for (const stage of report?.stages ?? []) {
    if (stage?.ok === false) {
      for (const problem of stage.problems ?? []) {
        if (problem) problems.push(String(problem));
      }
      for (const finding of stage.findings ?? []) {
        if (finding?.message) problems.push(String(finding.message));
      }
    }
  }
  return problems;
}

export async function saveConfigItem(kind, name, body, { baseVersion = null, why = "" } = {}) {
  const encodedKind = encodeURIComponent(kind);
  const encodedName = encodeURIComponent(name);
  const draftPayload = { body, check: true };
  if (why) draftPayload.why = why;
  const draftObj = baseVersion != null ? { version: baseVersion } : null;
  const draftRes = await sendWrite(
    prepareWrite(`/api/v1/config/${encodedKind}/${encodedName}/draft`, draftPayload, draftObj, { method: "PUT" }),
  );
  const draft = draftRes?.draft ?? null;
  const report = draftRes?.report ?? draft?.check_report ?? null;
  if (report?.ok === false || draft?.state === "invalid") {
    const details = reportProblems(report);
    const err = new Error(details.length ? details.join("; ") : `Validation failed for ${kind}/${name}.`);
    err.report = report;
    throw err;
  }
  if (!draft?.id) throw new Error(`Draft creation failed for ${kind}/${name}.`);
  const effectiveBase = baseVersion != null
    ? baseVersion
    : (/^\d+$/.test(String(draft.base_version ?? "")) ? Number(draft.base_version) : 0);
  const activateRes = await sendWrite(
    prepareWrite(
      `/api/v1/config/${encodedKind}/${encodedName}/activate`,
      { draft: draft.id },
      { version: effectiveBase },
      { method: "POST" },
    ),
  );
  return { draft, activated: activateRes };
}

export function formatHm(stamp) {
  if (!stamp) return "never";
  const ms = Date.parse(stamp);
  if (!Number.isFinite(ms)) return String(stamp);
  const d = new Date(ms);
  return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
}

export function formatAge(stamp, now = Date.now()) {
  if (!stamp) return "never";
  const ms = Date.parse(stamp);
  if (!Number.isFinite(ms)) return String(stamp);
  const seconds = Math.max(0, Math.floor((now - ms) / 1000));
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h`;
  return `${Math.floor(seconds / 86400)}d`;
}

export function buildConnectorRows(connectors = [], accounts = [], configItems = []) {
  const accountById = new Map((Array.isArray(accounts) ? accounts : []).map((a) => [a.id, a]));
  const configByName = new Map((Array.isArray(configItems) ? configItems : []).map((c) => [c.name, c]));
  const sourceList = Array.isArray(connectors) && connectors.length
    ? connectors
    : (Array.isArray(configItems) ? configItems.map((item) => ({
      id: item.name,
      name: item.name,
      service: item.name,
      driver: item.name,
      level: item.level,
      path: item.path,
      content_version: item.content_version,
      status: "connected",
      account: null,
      endpoint: null,
      enabled: true,
      protected: item.level === "engine",
      usable: true,
      version: item.version ?? 0,
      options: {},
      secrets: {},
      problems: [],
      account_status: null,
      sources: [],
      source_count: 0,
      targets: [],
    })) : []);
  return sourceList.map((raw) => {
    const cfg = configByName.get(raw.id) ?? null;
    const acct = raw.account ? accountById.get(raw.account) : null;
    const acctStatus = raw.account_status ?? null;
    const rawStatus = String(raw.status || (raw.usable ? "connected" : "fault"));
    const isMissing = /missing/i.test(rawStatus) || acctStatus?.status === "missing";
    const isDisabled = raw.enabled === false || rawStatus === "disabled";
    const isConnected = !isDisabled && !isMissing && (raw.usable === true || rawStatus === "connected" || rawStatus === "ready" || rawStatus === "ok");
    const statusCategory = isMissing ? "missing" : isDisabled ? "disabled" : isConnected ? "connected" : "fault";
    const secretValues = Object.values(raw.secrets ?? {});
    const credentialLabel = acctStatus?.secret_name
      || acct?.secret_name
      || (secretValues[0] ? String(secretValues[0]).split("/").pop() : "")
      || "none";
    const sourcesList = Array.isArray(raw.sources) ? raw.sources : [];
    const sourceCount = raw.source_count ?? sourcesList.length;
    const sourcesText = sourcesList.length
      ? sourcesList.join(", ")
      : (sourceCount > 0 ? `${sourceCount} linked` : "none");
    const version = raw.version ?? cfg?.version ?? 0;
    const level = raw.level ?? cfg?.level ?? "config";
    const protectedFlag = Boolean(raw.protected) || level === "engine";
    return {
      ...raw,
      id: raw.id,
      name: raw.name || raw.id,
      service: raw.service || raw.driver || "",
      version,
      level,
      accountLabel: raw.account || acctStatus?.holder || raw.endpoint || "none",
      statusText: rawStatus,
      statusCategory,
      credentialLabel,
      sourcesList,
      sourceCount,
      sourcesText,
      targetsList: Array.isArray(raw.targets) ? raw.targets : [],
      removable: !protectedFlag,
      removeTitle: protectedFlag ? "Built-in default connector cannot be removed." : `Remove connector ${raw.id}`,
      rowClass: isMissing ? "set-row-ny" : statusCategory === "fault" ? "set-row-fault" : "",
    };
  });
}

export function buildConnectorToml(values) {
  const id = String(values.id ?? "").trim();
  const service = String(values.service ?? "").trim().toLowerCase();
  const name = String(values.name ?? "").trim() || id;
  const account = String(values.account ?? "").trim();
  const endpoint = String(values.endpoint ?? "").trim();
  const secretRef = String(values.secretRef ?? "").trim();
  const email = String(values.email ?? "").trim();
  const project = String(values.project ?? "").trim();
  const owner = String(values.owner ?? "").trim();
  const enabled = values.enabled === undefined ? true : Boolean(values.enabled);
  const doc = {
    schema: 1,
    id,
    name,
    service,
    driver: service,
    enabled,
  };
  if (account) doc.account = account;
  if (endpoint) doc.endpoint = endpoint;
  const secrets = {};
  if (secretRef) secrets.api_token = secretRef;
  if (Object.keys(secrets).length) doc.secrets = secrets;
  const options = {};
  if (email) options.email = email;
  if (project) options.project = project;
  if (owner) options.owner = owner;
  if (Object.keys(options).length) doc.options = options;
  return encodeToml(doc);
}

export function validateConnectorInput(values) {
  const id = String(values.id ?? "").trim();
  const service = String(values.service ?? "").trim().toLowerCase();
  const secretRef = String(values.secretRef ?? "").trim();
  if (!ID_RE.test(id)) return "Connector ID must start with a letter or number and use letters, digits, _, ., or -.";
  if (!CONNECTOR_SERVICES.includes(service)) return `Service must be one of: ${CONNECTOR_SERVICES.join(", ")}.`;
  if (secretRef && !SECRET_REF_RE.test(secretRef)) {
    return "Credential reference must look like secret:global/TOKEN_NAME (never paste raw secrets here).";
  }
  return "";
}

let activeConnectorsReload = null;

export function createConnectorFormSpec(onSaved) {
  return {
    kind: "connector",
    section: "connectors",
    noun: "connector",
    label: "NEW CONNECTOR",
    submitLabel: "Create connector",
    fields: [
      { name: "id", label: "ID", placeholder: "ID (e.g. github-work)", className: "set-bar-short" },
      { name: "service", label: "Service", defaultValue: "github", placeholder: "github or jira", className: "set-bar-xs" },
      { name: "account", label: "Account", placeholder: "Account id (optional)", className: "set-bar-short" },
      { name: "endpoint", label: "Endpoint", placeholder: "Endpoint URL (optional)", className: "set-bar-grow" },
      { name: "secretRef", label: "Secret ref", placeholder: "secret:global/GITHUB_TOKEN (optional)", className: "set-bar-short" },
    ],
    validate: validateConnectorInput,
    async submit(values) {
      const id = String(values.id ?? "").trim();
      const body = buildConnectorToml(values);
      try {
        const result = await saveConfigItem("connector", id, body, { why: `create connector ${id}` });
        succeeded(`Created connector ${id}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("connector", createConnectorFormSpec(async () => {
  await Promise.all([activeConnectorsReload?.(), refreshSettingsSecrets()]);
}));

class ConnectorEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    return {
      name: row?.name ?? row?.id ?? "",
      account: row?.account ?? "",
      endpoint: row?.endpoint ?? "",
      secretRef: row?.secrets?.api_token ?? "",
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
      id: row.id,
      name: this.state.name,
      service: row.service || row.driver,
      account: this.state.account,
      endpoint: this.state.endpoint,
      secretRef: this.state.secretRef,
      enabled: this.state.enabled,
      email: row.options?.email ?? "",
      project: row.options?.project ?? "",
      owner: row.options?.owner ?? "",
    };
    const problem = validateConnectorInput(payload);
    if (problem) {
      this.setState({ error: problem, status: "" });
      return;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      const body = buildConnectorToml(payload);
      await saveConfigItem("connector", row.id, body, {
        baseVersion: row.version ?? 0,
        why: `update connector ${row.id}`,
      });
      const text = `Updated connector ${row.id}`;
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
  render({ row }, { name, account, endpoint, secretRef, enabled, busy, error, status }) {
    if (!row) return null;
    const problems = Array.isArray(row.problems) ? row.problems : [];
    const readOnly = Boolean(row.protected);
    return html`<section class="set-panel set-editor" aria-label=${`Edit connector ${row.id}`}>
      <div class="set-qh">
        <div class="set-line-row">
          <span class="mono set-cred-name">${row.id}</span>
          <span class="muted">${row.service}</span>
          <span class="mono muted">${`sources: ${row.sourceCount} · targets: ${row.targetsList.length}`}</span>
        </div>
        ${readOnly ? html`<span class="set-lbl">Built-in default</span>` : null}
      </div>
      ${problems.map((p, i) => html`<p key=${i} class="set-status set-status-err">${p}</p>`)}
      ${readOnly ? null : html`<form class="ops-form set-edit-form" onSubmit=${this.save}>
        <input class="set-inp set-bar-short" type="text" value=${name} disabled=${busy}
          aria-label="Connector name" placeholder="Display name"
          onInput=${(e) => this.setState({ name: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-short" type="text" value=${account} disabled=${busy}
          aria-label="Account" placeholder="Account id"
          onInput=${(e) => this.setState({ account: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-grow" type="text" value=${endpoint} disabled=${busy}
          aria-label="Endpoint" placeholder="Endpoint URL"
          onInput=${(e) => this.setState({ endpoint: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-short" type="text" value=${secretRef} disabled=${busy}
          aria-label="Secret reference" placeholder="secret:global/TOKEN"
          onInput=${(e) => this.setState({ secretRef: e.currentTarget.value, error: "" })} />
        <button type="button" class="set-btn" disabled=${busy}
          aria-pressed=${enabled ? "true" : "false"}
          onClick=${() => this.setState({ enabled: !enabled })}>
          ${enabled ? "● ON" : "■ OFF"}
        </button>
        <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
          <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
        </button>
      </form>`}
      ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
      ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
    </section>`;
  }
}

class ConnectorsSection extends Component {
  state = { loaded: false, connectors: [], accounts: [], configItems: [], error: null };
  componentDidMount() {
    activeConnectorsReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (["config.connector.changed", "config.source.changed", "config.target.changed", "credential.changed", "reset"].includes(event.kind)
        || event.kind.startsWith("source.")) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeConnectorsReload === this.load) activeConnectorsReload = null;
    this.unsubLive?.();
  }
  load = async () => {
    const [connRes, acctRes, cfgRes] = await Promise.all([
      readJson("/api/v1/connectors"),
      readJson("/api/v1/accounts"),
      readJson("/api/v1/config/connector"),
    ]);
    const hasConnectors = Array.isArray(connRes.data?.connectors);
    const hasCfg = Array.isArray(cfgRes.data?.items);
    if (hasConnectors || hasCfg) {
      this.setState({
        loaded: true,
        connectors: hasConnectors ? connRes.data.connectors : this.state.connectors,
        accounts: Array.isArray(acctRes.data?.accounts) ? acctRes.data.accounts : this.state.accounts,
        configItems: hasCfg ? cfgRes.data.items : this.state.configItems,
        error: null,
      });
    } else {
      this.setState({
        loaded: true,
        error: connRes.error ?? cfgRes.error ?? { status: null, message: "Malformed response" },
      });
    }
  };
  afterWrite = async () => {
    await Promise.all([this.load(), refreshSettingsSecrets()]);
    this.props.retry?.();
  };
  render(_props, { loaded, connectors, accounts, configItems, error }) {
    if (!loaded && !error) return html`<${Loading} what="connectors" />`;
    if (error && !connectors.length && !configItems.length) {
      return html`<${Fault} what="Connectors" fault=${error} retry=${this.load} />`;
    }
    const rows = buildConnectorRows(connectors, accounts, configItems);
    const columns = [
      { id: "system", label: "System", key: "name", cellClass: "set-cred-name set-cell-ell", title: (r) => `${r.name} (${r.service})` },
      { id: "account", label: "Account", key: "accountLabel", cellClass: "mono muted set-cell-ell", title: (r) => r.accountLabel },
      {
        id: "status",
        label: "Status",
        key: "statusCategory",
        render: (r) => {
          if (r.statusCategory === "connected") return html`<span class="set-st set-st-ok">✓ CONNECTED</span>`;
          if (r.statusCategory === "missing") return html`<span class="set-line-row"><span class="set-chip set-chip-ny">◆ NEEDS YOU</span><span class="muted">${r.statusText}</span></span>`;
          if (r.statusCategory === "disabled") return html`<span class="set-st">■ DISABLED</span>`;
          return html`<span class="set-st set-st-fault">${`▲ ${r.statusText}`}</span>`;
        },
      },
      { id: "credential", label: "Credential", key: "credentialLabel", cellClass: "mono set-cell-ell", title: (r) => r.credentialLabel },
      { id: "sources", label: "Sources", key: "sourcesText", cellClass: "mono muted set-cell-ell", title: (r) => r.sourcesText },
    ];
    const facets = [
      { key: "status", label: "Status", value: (r) => r.statusCategory },
      { key: "system", label: "System", value: (r) => r.service || r.name },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "system", label: "System", key: "name" },
      { id: "status", label: "Status", key: "statusCategory" },
      { id: "sources", label: "Sources", key: "sourceCount", direction: -1 },
    ];
    const remove = {
      noun: "connector",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("connector", row.id, { version: row.version }, {
            why,
            label: `Removed connector ${row.id}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed connector ${row.id}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Connectors" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="connectors"
        noun="connector"
        tableClass="set-tbl-connectors"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="connector"
        searchText=${(r) => [r.id, r.name, r.service, r.accountLabel, r.statusText, r.credentialLabel, r.sourcesText].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No connectors configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${ConnectorEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

export function buildDeviceRows(devices = [], configItems = []) {
  const cfgByName = new Map((Array.isArray(configItems) ? configItems : []).map((c) => [c.name, c]));
  return (Array.isArray(devices) ? devices : []).map((raw) => {
    const cfg = cfgByName.get(raw.id) ?? null;
    const probe = raw.last_probe ?? null;
    const rawStatus = String(raw.status || "").toLowerCase();
    let stateLabel = "unprobed";
    if (probe?.ok === true || rawStatus === "up" || rawStatus === "ok" || rawStatus === "ready") stateLabel = "up";
    else if (probe?.ok === false || rawStatus === "fault" || rawStatus === "error" || rawStatus === "down") stateLabel = "fault";
    else if (rawStatus === "stopped" || rawStatus === "offline") stateLabel = "stopped";
    const tools = Array.isArray(raw.tools) && raw.tools.length
      ? raw.tools
      : (Array.isArray(raw.runners) ? raw.runners : []);
    const level = cfg?.level ?? (raw.id === "local" ? "engine" : "config");
    const configVersion = cfg?.version ?? raw.version ?? 0;
    const removable = level !== "engine";
    return {
      ...raw,
      name: raw.id,
      stateLabel,
      specText: raw.spec || raw.host || "",
      toolsText: tools.length ? tools.join(", ") : "none",
      runCount: Array.isArray(raw.leases) ? raw.leases.length : 0,
      probeAt: probe?.at ?? null,
      probeText: formatHm(probe?.at),
      noteText: raw.note || probe?.detail || "",
      level,
      configVersion,
      removable,
      removeTitle: removable ? `Remove device ${raw.id}` : "Built-in local device cannot be removed.",
      rowClass: stateLabel === "fault" ? "set-row-fault" : "",
    };
  });
}

export function validateDeviceInput(values) {
  const name = String(values.name ?? "").trim();
  const kind = String(values.kind ?? "").trim().toLowerCase();
  if (!ID_RE.test(name)) return "Device name must start with a letter or number and use letters, digits, _, ., or -.";
  if (!DEVICE_KINDS.includes(kind)) return `Kind must be one of: ${DEVICE_KINDS.join(", ")}.`;
  return "";
}

export function buildDeviceToml(values) {
  const kind = String(values.kind ?? "ssh").trim().toLowerCase();
  const host = String(values.host ?? "").trim();
  const note = String(values.note ?? "").trim();
  const dir = String(values.dir ?? "").trim();
  const user = String(values.user ?? "").trim();
  const doc = { kind };
  if (host) doc.host = host;
  if (dir) doc.dir = dir;
  if (user) doc.user = user;
  if (note) doc.note = note;
  return encodeToml(doc);
}

export async function probeDevice(deviceName) {
  return sendWrite(prepareWrite(`/api/v1/devices/${encodeURIComponent(deviceName)}/probe`, {}, null, { method: "POST" }));
}

let activeDevicesReload = null;

export function createDeviceFormSpec(onSaved) {
  return {
    kind: "device",
    section: "devices",
    noun: "device",
    label: "NEW DEVICE",
    submitLabel: "Create device",
    fields: [
      { name: "name", label: "Name", placeholder: "Device name (e.g. build-box)", className: "set-bar-short" },
      { name: "kind", label: "Kind", defaultValue: "ssh", placeholder: "local, ssh, exe, proxmox", className: "set-bar-xs" },
      { name: "host", label: "Host", placeholder: "Host or address (optional)", className: "set-bar-short" },
      { name: "note", label: "Note", placeholder: "Note (optional)", className: "set-bar-grow" },
    ],
    validate: validateDeviceInput,
    async submit(values) {
      const name = String(values.name ?? "").trim();
      const body = buildDeviceToml(values);
      try {
        const result = await saveConfigItem("device", name, body, { why: `create device ${name}` });
        succeeded(`Created device ${name}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("device", createDeviceFormSpec(async () => {
  await activeDevicesReload?.();
}));

class DeviceEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    return {
      kind: row?.kind ?? "ssh",
      host: row?.host ?? "",
      note: row?.note ?? "",
      busy: false,
      error: "",
      status: "",
    };
  }
  componentDidUpdate(prevProps) {
    if (prevProps.row?.id !== this.props.row?.id || prevProps.row?.configVersion !== this.props.row?.configVersion) {
      this.setState(this.stateFrom(this.props.row));
    }
  }
  save = async (event) => {
    event.preventDefault();
    const { row, onSaved } = this.props;
    if (!row || this.state.busy) return;
    const payload = { name: row.id, kind: this.state.kind, host: this.state.host, note: this.state.note };
    const problem = validateDeviceInput(payload);
    if (problem) {
      this.setState({ error: problem, status: "" });
      return;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      await saveConfigItem("device", row.id, buildDeviceToml(payload), {
        baseVersion: row.configVersion ?? 0,
        why: `update device ${row.id}`,
      });
      const text = `Updated device ${row.id}`;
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
  render({ row }, { kind, host, note, busy, error, status }) {
    if (!row) return null;
    return html`<section class="set-panel set-editor" aria-label=${`Edit device ${row.id}`}>
      <div class="set-qh">
        <div class="set-line-row">
          <span class="mono set-cred-name">${row.id}</span>
          <span class="muted">${row.specText || row.kind}</span>
        </div>
      </div>
      <form class="ops-form set-edit-form" onSubmit=${this.save}>
        <input class="set-inp set-bar-xs" type="text" value=${kind} disabled=${busy}
          aria-label="Device kind" placeholder="local, ssh, exe, proxmox"
          onInput=${(e) => this.setState({ kind: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-short" type="text" value=${host} disabled=${busy}
          aria-label="Host" placeholder="Host"
          onInput=${(e) => this.setState({ host: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-grow" type="text" value=${note} disabled=${busy}
          aria-label="Note" placeholder="Note"
          onInput=${(e) => this.setState({ note: e.currentTarget.value, error: "" })} />
        <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
          <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
        </button>
      </form>
      ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
      ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
    </section>`;
  }
}

class DevicesSection extends Component {
  state = { loaded: false, devices: [], configItems: [], probing: {}, error: null };
  componentDidMount() {
    activeDevicesReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (event.kind === "device.changed") {
        this.applyDeviceEvent(event.data);
        this.load();
      } else if (["config.device.changed", "run.started", "run.ended", "reset"].includes(event.kind)) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeDevicesReload === this.load) activeDevicesReload = null;
    this.unsubLive?.();
  }
  applyDeviceEvent(data) {
    if (!data?.device) return;
    const probe = data.probe ?? null;
    const next = this.state.devices.map((d) => {
      if (d.id !== data.device) return d;
      return {
        ...d,
        status: data.ok === true ? "up" : data.ok === false ? "fault" : d.status,
        last_probe: probe ? { ...(d.last_probe ?? {}), ...probe, ok: Boolean(data.ok), at: probe.at || new Date().toISOString() } : d.last_probe,
      };
    });
    this.setState({ devices: next });
  }
  load = async () => {
    const [devRes, cfgRes] = await Promise.all([
      readJson("/api/v1/devices"),
      readJson("/api/v1/config/device"),
    ]);
    if (Array.isArray(devRes.data?.devices)) {
      this.setState({
        loaded: true,
        devices: devRes.data.devices,
        configItems: Array.isArray(cfgRes.data?.items) ? cfgRes.data.items : this.state.configItems,
        error: null,
      });
    } else {
      this.setState({
        loaded: true,
        error: devRes.error ?? { status: null, message: "Malformed response" },
      });
    }
  };
  runProbe = async (row) => {
    if (!row || this.state.probing[row.id]) return;
    this.setState({ probing: { ...this.state.probing, [row.id]: true } });
    try {
      const result = await probeDevice(row.id);
      if (result?.device) {
        this.setState({
          devices: this.state.devices.map((d) => (d.id === row.id ? result.device : d)),
        });
        const ok = result.probe?.ok ?? result.device?.last_probe?.ok;
        succeeded(ok ? `Probed ${row.id}: UP` : `Probed ${row.id}: FAULT`, false);
      } else {
        notice.value = `Probing ${row.id}…`;
        await this.load();
      }
    } catch (error) {
      failed(new Error(describeConfigError(error)));
    } finally {
      const next = { ...this.state.probing };
      delete next[row.id];
      this.setState({ probing: next });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render(_props, { loaded, devices, configItems, probing, error }) {
    if (!loaded && !error) return html`<${Loading} what="devices" />`;
    if (error && !devices.length) return html`<${Fault} what="Devices" fault=${error} retry=${this.load} />`;
    const rows = buildDeviceRows(devices, configItems);
    const columns = [
      { id: "device", label: "Device", key: "id", cellClass: "mono set-cred-name set-cell-ell", title: (r) => r.id },
      { id: "kind", label: "Kind", key: "kind", cellClass: "mono muted set-cell-ell" },
      { id: "spec", label: "Spec", key: "specText", headerClass: "set-col-hide-md", cellClass: "muted set-cell-ell set-col-hide-md", title: (r) => r.specText },
      {
        id: "state",
        label: "State",
        key: "stateLabel",
        render: (r) => {
          if (r.stateLabel === "up") return html`<span class="set-st set-st-up">● UP</span>`;
          if (r.stateLabel === "fault") return html`<span class="set-st set-st-fault">▲ FAULT</span>`;
          if (r.stateLabel === "stopped") return html`<span class="set-st">■ STOPPED</span>`;
          return html`<span class="set-st set-st-ok">○ UNPROBED</span>`;
        },
      },
      { id: "tools", label: "Tools", key: "toolsText", cellClass: "mono muted set-cell-ell", title: (r) => r.toolsText },
      { id: "runs", label: "Runs", key: "runCount", numeric: true },
      { id: "probe", label: "Probe", key: "probeText", cellClass: "mono muted set-cell-ell", title: (r) => r.probeAt || "never" },
      { id: "note", label: "Note", key: "noteText", headerClass: "set-col-hide-md", cellClass: "muted set-cell-ell set-col-hide-md", title: (r) => r.noteText },
    ];
    const facets = [
      { key: "state", label: "State", value: (r) => r.stateLabel },
      { key: "kind", label: "Kind", value: (r) => r.kind },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "device", label: "Device", key: "id" },
      { id: "state", label: "State", key: "stateLabel" },
      { id: "runs", label: "Runs", key: "runCount", direction: -1 },
    ];
    const remove = {
      noun: "device",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("device", row.id, { version: row.configVersion }, {
            why,
            label: `Removed device ${row.id}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed device ${row.id}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Devices" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="devices"
        noun="device"
        tableClass="set-tbl-devices"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="device"
        searchText=${(r) => [r.id, r.kind, r.specText, r.stateLabel, r.toolsText, r.noteText].filter(Boolean).join(" ")}
        rowActions=${(row) => html`<button type="button" class="set-btn set-btn-ghost set-rm-btn"
          disabled=${Boolean(probing[row.id])}
          onClick=${(e) => { e.stopPropagation(); this.runProbe(row); }}>
          ${probing[row.id] ? "Probing…" : "Probe"}
        </button>`}
        remove=${remove}
        empty="No devices configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${DeviceEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

export function cloneRoleOverrides(overrides) {
  const models = {};
  if (overrides?.models && typeof overrides.models === "object") {
    for (const [k, v] of Object.entries(overrides.models)) {
      if (isSafeKey(k)) models[k] = String(v);
    }
  }
  const steps = {};
  if (overrides?.steps && typeof overrides.steps === "object") {
    for (const [physKey, table] of Object.entries(overrides.steps)) {
      if (!isSafeKey(physKey) || !table || typeof table !== "object") continue;
      const entry = {};
      for (const field of ["runner", "model", "effort"]) {
        if (Object.hasOwn(table, field) && typeof table[field] === "string") {
          entry[field] = table[field];
        }
      }
      steps[physKey] = entry;
    }
  }
  return { models, steps };
}

export function hasRoleOverrides(overrides) {
  if (!overrides || typeof overrides !== "object") return false;
  if (overrides.models && Object.keys(overrides.models).length > 0) return true;
  if (overrides.steps && Object.values(overrides.steps).some((tbl) => tbl && Object.keys(tbl).length > 0)) return true;
  return false;
}

export function buildModelRows(settingsData) {
  const roles = settingsData?.values?.roles ?? settingsData?.roles ?? [];
  return (Array.isArray(roles) ? roles : []).map((entry) => {
    const overrides = cloneRoleOverrides(entry.overrides);
    const hasOverride = hasRoleOverrides(overrides);
    return {
      id: entry.role,
      name: entry.role,
      role: entry.role,
      runner: entry.runner ?? null,
      model: entry.model ?? null,
      effort: entry.effort ?? null,
      level: entry.level ?? null,
      levelText: entry.level == null ? "null" : String(entry.level),
      overrides,
      hasOverride,
      sourceLabel: hasOverride ? "override" : "inherited",
      removeTitle: `Clear explicit overrides for ${entry.role}`,
    };
  });
}

export function buildRolePatch(row, draft = {}) {
  const patch = { role: row.role };
  for (const field of ["runner", "model", "effort"]) {
    if (!Object.hasOwn(draft, field)) continue;
    const raw = String(draft[field] ?? "").trim();
    const current = row[field] == null ? "" : String(row[field]);
    if (raw === current) continue;
    patch[field] = raw ? raw : null;
  }
  return patch;
}

export async function patchSettingsRoles(rolePatches, baseVersion) {
  return sendWrite(
    prepareWrite("/api/v1/settings", { values: { roles: rolePatches } }, { version: baseVersion }, { method: "PATCH" }),
  );
}

export async function patchSettingsLimit(maxParallel, baseVersion) {
  return sendWrite(
    prepareWrite("/api/v1/settings", { values: { max_parallel: maxParallel } }, { version: baseVersion }, { method: "PATCH" }),
  );
}

export async function clearRoleOverrideWithUndo(row, baseVersion, onSynced) {
  const savedOverrides = cloneRoleOverrides(row.overrides);
  const saved = await patchSettingsRoles(
    [{ role: row.role, runner: null, model: null, effort: null }],
    baseVersion,
  );
  const postWriteVersion = saved?.settings?.version ?? (baseVersion + 1);
  await onSynced?.(saved?.settings ?? null);
  return {
    saved,
    label: `Cleared overrides for ${row.role}`,
    undo: {
      label: `Cleared overrides for ${row.role}`,
      inverse: async () => {
        const restored = await patchSettingsRoles(
          [{ role: row.role, restore: savedOverrides }],
          postWriteVersion,
        );
        await onSynced?.(restored?.settings ?? null);
        return restored;
      },
    },
  };
}

let activeModelsState = { settings: null, reload: null };

export function createModelOverrideFormSpec(getState, onSaved) {
  return {
    kind: "model",
    section: "models",
    noun: "route",
    label: "SET ROLE OVERRIDE",
    submitLabel: "Save override",
    fields: [
      { name: "role", label: "Role", placeholder: "Existing role (e.g. build)", className: "set-bar-short" },
      { name: "runner", label: "Runner", placeholder: "Runner (optional)", className: "set-bar-xs" },
      { name: "model", label: "Model", placeholder: "Model (e.g. sonnet)", className: "set-bar-short" },
      { name: "effort", label: "Effort", placeholder: "low, medium, high, max", className: "set-bar-xs" },
    ],
    validate(values) {
      const role = String(values.role ?? "").trim();
      if (!role) return "Choose an existing canonical role.";
      const roles = getState()?.settings?.values?.roles ?? getState()?.settings?.roles ?? [];
      if (roles.length && !roles.some((r) => r.role === role)) {
        return `Unknown role '${role}'. Models only allows overrides for canonical roles.`;
      }
      const hasField = ["runner", "model", "effort"].some((f) => String(values[f] ?? "").trim() !== "");
      if (!hasField) return "Provide at least one of runner, model, or effort.";
      return "";
    },
    async submit(values) {
      const current = getState()?.settings;
      const role = String(values.role ?? "").trim();
      const existing = (current?.values?.roles ?? current?.roles ?? []).find((r) => r.role === role);
      const savedOverrides = cloneRoleOverrides(existing?.overrides);
      const patch = { role };
      for (const field of ["runner", "model", "effort"]) {
        const val = String(values[field] ?? "").trim();
        if (val) patch[field] = val;
      }
      const saved = await patchSettingsRoles([patch], current?.version ?? 0);
      const postWriteVersion = saved?.settings?.version ?? ((current?.version ?? 0) + 1);
      await onSaved?.(saved?.settings ?? null);
      pushUndo({
        label: `Updated role ${role}`,
        explanation: null,
        inverse: async () => {
          const restored = await patchSettingsRoles([{ role, restore: savedOverrides }], postWriteVersion);
          await onSaved?.(restored?.settings ?? null);
          return restored;
        },
      });
      succeeded(`Updated role ${role}`, true);
      return saved;
    },
  };
}

registerSettingsForm(
  "model",
  createModelOverrideFormSpec(
    () => activeModelsState,
    async (nextSettings) => { await activeModelsState.reload?.(nextSettings); },
  ),
);

class ModelsSection extends Component {
  state = { loaded: false, settings: null, drafts: {}, saving: {}, rowErrors: {}, error: null };
  componentDidMount() {
    activeModelsState = { settings: this.state.settings, reload: this.applyOrLoad };
    this.unsubLive = onLiveEvent((event) => {
      if (event.kind === "config.step_settings.changed" || event.kind === "reset") this.load();
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeModelsState.reload === this.applyOrLoad) activeModelsState = { settings: null, reload: null };
    this.unsubLive?.();
  }
  applyOrLoad = async (nextSettings) => {
    if (nextSettings?.values?.roles || nextSettings?.roles) {
      activeModelsState.settings = nextSettings;
      this.setState({ loaded: true, settings: nextSettings, error: null });
      return;
    }
    await this.load();
  };
  load = async () => {
    const res = await readJson("/api/v1/settings");
    if (res.data?.settings) {
      activeModelsState.settings = res.data.settings;
      this.setState({ loaded: true, settings: res.data.settings, error: null });
    } else {
      this.setState({ loaded: true, error: res.error ?? { status: null, message: "Malformed response" } });
    }
  };
  setDraftField = (role, field, value) => {
    const current = this.state.drafts[role] ?? {};
    const nextErrors = { ...this.state.rowErrors };
    delete nextErrors[role];
    this.setState({
      drafts: { ...this.state.drafts, [role]: { ...current, [field]: value } },
      rowErrors: nextErrors,
    });
  };
  revertDraft = (role) => {
    const nextDrafts = { ...this.state.drafts };
    delete nextDrafts[role];
    const nextErrors = { ...this.state.rowErrors };
    delete nextErrors[role];
    this.setState({ drafts: nextDrafts, rowErrors: nextErrors });
  };
  saveRole = async (row) => {
    if (!row || this.state.saving[row.role] || !this.state.settings) return;
    const draft = this.state.drafts[row.role] ?? {};
    const patch = buildRolePatch(row, draft);
    if (Object.keys(patch).length <= 1) return;
    const savedOverrides = cloneRoleOverrides(row.overrides);
    const baseVersion = this.state.settings.version;
    this.setState({ saving: { ...this.state.saving, [row.role]: true } });
    try {
      const saved = await patchSettingsRoles([patch], baseVersion);
      const nextSettings = saved?.settings ?? null;
      const postWriteVersion = nextSettings?.version ?? (baseVersion + 1);
      this.revertDraft(row.role);
      await this.applyOrLoad(nextSettings);
      pushUndo({
        label: `Updated role ${row.role}`,
        explanation: null,
        inverse: async () => {
          const restored = await patchSettingsRoles([{ role: row.role, restore: savedOverrides }], postWriteVersion);
          await this.applyOrLoad(restored?.settings ?? null);
          return restored;
        },
      });
      succeeded(`Updated role ${row.role}`, true);
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ rowErrors: { ...this.state.rowErrors, [row.role]: msg } });
      failed(new Error(msg));
    } finally {
      const nextSaving = { ...this.state.saving };
      delete nextSaving[row.role];
      this.setState({ saving: nextSaving });
    }
  };
  onCellKeyDown = (event, row) => {
    if ((event.metaKey || event.ctrlKey) && event.key === "Enter") {
      event.preventDefault();
      event.stopPropagation();
      this.saveRole(row);
    } else if (event.key === "Escape") {
      this.revertDraft(row.role);
    }
  };
  render(_props, { loaded, settings, drafts, saving, rowErrors, error }) {
    if (!loaded && !error) return html`<${Loading} what="models and routing" />`;
    if (error && !settings) return html`<${Fault} what="Models and routing" fault=${error} retry=${this.load} />`;
    const rows = buildModelRows(settings);
    const aliases = settings?.values?.aliases ?? settings?.aliases ?? [];
    const payment = settings?.values?.payment ?? "subscription";
    const fallback = Boolean(settings?.values?.api_key_fallback);
    const columns = [
      {
        id: "role",
        label: "Role",
        key: "role",
        cellClass: "mono set-cred-name set-cell-ell",
        render: (r) => html`<span class="set-line-row">
          <span>${r.role}</span>
          ${r.hasOverride ? null : html`<span class="set-tag-inh">inherited</span>`}
        </span>`,
      },
      {
        id: "runner",
        label: "Runner",
        key: "runner",
        render: (r) => {
          const val = Object.hasOwn(drafts[r.role] ?? {}, "runner") ? drafts[r.role].runner : (r.runner ?? "");
          return html`<input class="set-cell-inp" type="text" value=${val}
            placeholder="inherits" aria-label=${`${r.role} runner`} disabled=${Boolean(saving[r.role])}
            onClick=${(e) => e.stopPropagation()}
            onKeyDown=${(e) => this.onCellKeyDown(e, r)}
            onInput=${(e) => this.setDraftField(r.role, "runner", e.currentTarget.value)} />`;
        },
      },
      {
        id: "model",
        label: "Model",
        key: "model",
        render: (r) => {
          const val = Object.hasOwn(drafts[r.role] ?? {}, "model") ? drafts[r.role].model : (r.model ?? "");
          return html`<input class="set-cell-inp" type="text" list="set-model-aliases" value=${val}
            placeholder="inherits" aria-label=${`${r.role} model`} disabled=${Boolean(saving[r.role])}
            onClick=${(e) => e.stopPropagation()}
            onKeyDown=${(e) => this.onCellKeyDown(e, r)}
            onInput=${(e) => this.setDraftField(r.role, "model", e.currentTarget.value)} />`;
        },
      },
      {
        id: "effort",
        label: "Effort",
        key: "effort",
        render: (r) => {
          const val = Object.hasOwn(drafts[r.role] ?? {}, "effort") ? drafts[r.role].effort : (r.effort ?? "");
          return html`<input class="set-cell-inp" type="text" value=${val}
            placeholder="inherits" aria-label=${`${r.role} effort`} disabled=${Boolean(saving[r.role])}
            onClick=${(e) => e.stopPropagation()}
            onKeyDown=${(e) => this.onCellKeyDown(e, r)}
            onInput=${(e) => this.setDraftField(r.role, "effort", e.currentTarget.value)} />`;
        },
      },
      {
        id: "level",
        label: "Level",
        key: "levelText",
        cellClass: "mono muted set-cell-ell",
        render: (r) => html`<span class="mono muted" title=${`Resolved level: ${r.levelText}`}>${r.levelText}</span>`,
      },
    ];
    const facets = [
      { key: "runner", label: "Runner", value: (r) => r.runner || "inherits" },
      { key: "source", label: "Override", value: (r) => r.sourceLabel },
      { key: "level", label: "Level", value: (r) => r.levelText },
    ];
    const sorts = [
      { id: "source", label: "Registry order" },
      { id: "role", label: "Role", key: "role" },
      { id: "model", label: "Model", value: (r) => r.model || "" },
      { id: "runner", label: "Runner", value: (r) => r.runner || "" },
    ];
    const remove = {
      noun: "route",
      onRemove: async (row) => {
        try {
          const outcome = await clearRoleOverrideWithUndo(row, this.state.settings?.version ?? 0, this.applyOrLoad);
          this.revertDraft(row.role);
          return { label: outcome.label, undo: outcome.undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    const errorEntries = Object.entries(rowErrors);
    return html`<div class="set-stack">
      <div class="set-meta-bar mono muted">
        <span>${`payment ${payment}`}</span>
        <span>${`API key fallback ${fallback ? "on" : "off"}`}</span>
        ${aliases.length ? html`<span>${`aliases: ${aliases.join(", ")}`}</span>` : null}
      </div>
      <datalist id="set-model-aliases">
        ${aliases.map((a) => html`<option key=${a} value=${a} />`)}
      </datalist>
      ${error ? html`<${Fault} what="Models and routing" fault=${error} retry=${this.load} />` : null}
      ${errorEntries.map(([role, msg]) => html`<p key=${role} class="set-status set-status-err" role="alert">${`${role}: ${msg}`}</p>`)}
      <${SettingsTableFrame}
        id="models"
        noun="route"
        tableClass="set-tbl-models"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="model"
        createLabel="Override"
        searchText=${(r) => [r.role, r.runner, r.model, r.effort, r.levelText, r.sourceLabel].filter(Boolean).join(" ")}
        rowActions=${(row) => {
          const dirty = Object.keys(buildRolePatch(row, drafts[row.role] ?? {})).length > 1;
          if (!dirty) return null;
          return html`<button type="button" class="set-btn set-btn-primary set-rm-btn"
            disabled=${Boolean(saving[row.role])}
            onClick=${(e) => { e.stopPropagation(); this.saveRole(row); }}>
            <span>${saving[row.role] ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
          </button>`;
        }}
        remove=${remove}
        empty="No roles found."
      />
    </div>`;
  }
}

export function buildLineRows(lines = []) {
  return (Array.isArray(lines) ? lines : [])
    .filter((line) => !line.archived)
    .map((raw) => ({
      ...raw,
      name: raw.name || raw.id,
      stateLabel: raw.paused ? "paused" : "on",
      priorityNum: raw.priority ?? 999,
      concurrencyNum: raw.concurrency ?? 1,
      removeTitle: `Remove line ${raw.id}`,
    }));
}

export function validateLineInput(values) {
  const id = String(values.id ?? "").trim();
  const repo = String(values.repo ?? "").trim();
  const kind = String(values.kind ?? "pipeline").trim().toLowerCase();
  const concurrency = Number.parseInt(String(values.concurrency ?? "1"), 10);
  if (!LINE_ID_RE.test(id)) return "Line id must start with a lowercase letter or digit and use a-z, 0-9, or -.";
  if (!repo) return "Enter a configured repo name.";
  if (!LINE_KINDS.includes(kind)) return `Kind must be one of: ${LINE_KINDS.join(", ")}.`;
  if (!Number.isInteger(concurrency) || concurrency < 1) return "Concurrency must be an integer >= 1.";
  return "";
}

export async function createLineItem(values, defaultProject = "") {
  const id = String(values.id ?? "").trim();
  const repo = String(values.repo ?? "").trim();
  const project = String(values.project ?? "").trim() || defaultProject || repo;
  const name = String(values.name ?? "").trim() || id;
  const kind = String(values.kind ?? "pipeline").trim().toLowerCase();
  const concurrency = Number.parseInt(String(values.concurrency ?? "1"), 10) || 1;
  const body = { id, project, name, kind, repo, concurrency };
  const rawPriority = String(values.priority ?? "").trim();
  if (rawPriority !== "") {
    const priority = Number.parseInt(rawPriority, 10);
    if (Number.isInteger(priority)) body.priority = priority;
  }
  return sendWrite(prepareWrite("/api/v1/lines", body, null, { method: "POST" }));
}

export async function updateLineItem(lineId, fields, baseVersion) {
  return sendWrite(
    prepareWrite(`/api/v1/lines/${encodeURIComponent(lineId)}`, fields, { version: baseVersion }, { method: "PATCH" }),
  );
}

export async function deleteLineWithUndo(row, { onOptimisticRemove, onRestoreOptimistic, onSynced } = {}) {
  onOptimisticRemove?.(row.id);
  let deleted;
  try {
    deleted = await sendWrite(
      prepareWrite(`/api/v1/lines/${encodeURIComponent(row.id)}`, {}, { version: row.version }, { method: "DELETE" }),
    );
  } catch (error) {
    onRestoreOptimistic?.(row);
    throw wrapConfigError(error);
  }
  const tombstoneVersion = deleted?.ver ?? deleted?.data?.version ?? deleted?.version;
  const preRemovalSeq = deleted?.pre_removal_seq ?? null;
  await onSynced?.();
  return {
    deleted,
    label: `Removed line ${row.id}`,
    undoable: Boolean(preRemovalSeq != null && tombstoneVersion != null),
    undo: preRemovalSeq != null && tombstoneVersion != null
      ? {
        label: `Removed line ${row.id}`,
        inverse: async () => {
          const restored = await sendWrite(
            prepareWrite(
              `/api/v1/lines/${encodeURIComponent(row.id)}/restore`,
              { seq: preRemovalSeq },
              { version: tombstoneVersion },
              { method: "POST" },
            ),
          );
          await onSynced?.();
          return restored;
        },
      }
      : null,
  };
}

let activeLinesContext = { defaultProject: "", reload: null };

export function createLineFormSpec(getContext, onSaved) {
  return {
    kind: "line",
    section: "lines",
    noun: "line",
    label: "NEW LINE",
    submitLabel: "Create line",
    fields: [
      { name: "id", label: "ID", placeholder: "Line id (e.g. ops)", className: "set-bar-short" },
      { name: "project", label: "Project", placeholder: "Project id (optional)", className: "set-bar-short" },
      { name: "repo", label: "Repo", placeholder: "Repo name", className: "set-bar-short" },
      { name: "kind", label: "Kind", defaultValue: "pipeline", placeholder: "pipeline or loops", className: "set-bar-xs" },
      { name: "priority", label: "Priority", placeholder: "Priority (1)", className: "set-bar-xs" },
      { name: "concurrency", label: "Concurrency", defaultValue: "1", placeholder: "Runs", className: "set-bar-xs" },
    ],
    validate: validateLineInput,
    async submit(values) {
      const id = String(values.id ?? "").trim();
      try {
        const result = await createLineItem(values, getContext()?.defaultProject ?? "");
        succeeded(`Created line ${id}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm(
  "line",
  createLineFormSpec(
    () => activeLinesContext,
    async () => { await activeLinesContext.reload?.(); },
  ),
);

class LineEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    return {
      priority: row?.priority == null ? "" : String(row.priority),
      concurrency: String(row?.concurrency ?? 1),
      paused: Boolean(row?.paused),
      pausedWhy: row?.paused_why ?? "",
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
    const concurrency = Number.parseInt(this.state.concurrency, 10);
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      this.setState({ error: "Concurrency must be an integer >= 1.", status: "" });
      return;
    }
    const fields = {
      concurrency,
      paused: this.state.paused,
      paused_why: this.state.paused ? (this.state.pausedWhy.trim() || "Paused in settings") : "",
    };
    if (this.state.priority.trim() === "") {
      fields.priority = null;
    } else {
      const p = Number.parseInt(this.state.priority, 10);
      if (!Number.isInteger(p)) {
        this.setState({ error: "Priority must be an integer.", status: "" });
        return;
      }
      fields.priority = p;
    }
    this.setState({ busy: true, error: "", status: "" });
    try {
      await updateLineItem(row.id, fields, row.version);
      const text = `Updated line ${row.id}`;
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
  render({ row }, { priority, concurrency, paused, pausedWhy, busy, error, status }) {
    if (!row) return null;
    return html`<section class="set-panel set-editor" aria-label=${`Edit line ${row.id}`}>
      <div class="set-qh">
        <div class="set-line-row">
          <span class="mono set-cred-name">${row.id}</span>
          <span class="muted">${`${row.repo} · ${row.kind}`}</span>
        </div>
      </div>
      <form class="ops-form set-edit-form" onSubmit=${this.save}>
        <label class="set-inline-fld">
          <span class="set-lbl">Priority</span>
          <input class="set-inp set-bar-xs" type="number" value=${priority} disabled=${busy}
            aria-label="Priority" onInput=${(e) => this.setState({ priority: e.currentTarget.value, error: "" })} />
        </label>
        <label class="set-inline-fld">
          <span class="set-lbl">Concurrency</span>
          <input class="set-inp set-bar-xs" type="number" min="1" value=${concurrency} disabled=${busy}
            aria-label="Concurrency" onInput=${(e) => this.setState({ concurrency: e.currentTarget.value, error: "" })} />
        </label>
        <button type="button" class="set-btn" disabled=${busy}
          aria-pressed=${paused ? "true" : "false"}
          onClick=${() => this.setState({ paused: !paused })}>
          ${paused ? "■ PAUSED" : "● ON"}
        </button>
        ${paused ? html`<input class="set-inp set-bar-short" type="text" value=${pausedWhy} disabled=${busy}
          aria-label="Pause reason" placeholder="Pause reason"
          onInput=${(e) => this.setState({ pausedWhy: e.currentTarget.value, error: "" })} />` : null}
        <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
          <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
        </button>
      </form>
      ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
      ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
    </section>`;
  }
}

class LinesSection extends Component {
  state = { loaded: false, lines: [], settings: null, maxParallelInput: "", limitBusy: false, limitError: "", error: null };
  componentDidMount() {
    activeLinesContext.reload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (["line.changed", "project.changed", "config.step_settings.changed", "reset"].includes(event.kind)) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeLinesContext.reload === this.load) activeLinesContext.reload = null;
    this.unsubLive?.();
  }
  load = async () => {
    const [linesRes, settingsRes, projectsRes] = await Promise.all([
      readJson("/api/v1/lines"),
      readJson("/api/v1/settings"),
      readJson("/api/v1/projects"),
    ]);
    const projects = Array.isArray(projectsRes.data?.projects) ? projectsRes.data.projects : [];
    const loadedLines = Array.isArray(linesRes.data?.lines) ? linesRes.data.lines : null;
    const loadedSettings = settingsRes.data?.settings ?? this.state.settings;
    activeLinesContext.defaultProject = projects[0]?.id ?? loadedLines?.[0]?.project ?? "";
    if (loadedLines) {
      const mp = loadedSettings?.values?.max_parallel ?? loadedSettings?.max_parallel ?? "";
      this.setState({
        loaded: true,
        lines: loadedLines,
        settings: loadedSettings,
        maxParallelInput: this.state.limitBusy ? this.state.maxParallelInput : String(mp),
        error: null,
      });
    } else {
      this.setState({
        loaded: true,
        error: linesRes.error ?? { status: null, message: "Malformed response" },
      });
    }
  };
  saveMaxParallel = async (event) => {
    event.preventDefault();
    const { settings, maxParallelInput, limitBusy } = this.state;
    if (limitBusy || !settings) return;
    const val = Number.parseInt(maxParallelInput, 10);
    const maxCap = settings.values?.parallel_max ?? settings.parallel_max ?? 8;
    if (!Number.isInteger(val) || val < 1 || val > maxCap) {
      this.setState({ limitError: `Runs at once must be between 1 and ${maxCap}.` });
      return;
    }
    this.setState({ limitBusy: true, limitError: "" });
    try {
      const res = await patchSettingsLimit(val, settings.version);
      const next = res?.settings ?? settings;
      this.setState({ settings: next, maxParallelInput: String(next.values?.max_parallel ?? val) });
      succeeded(`Saved ${val} runs at once`, false);
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ limitError: msg });
      failed(new Error(msg));
    } finally {
      this.setState({ limitBusy: false });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render(_props, { loaded, lines, settings, maxParallelInput, limitBusy, limitError, error }) {
    if (!loaded && !error) return html`<${Loading} what="lines" />`;
    if (error && !lines.length) return html`<${Fault} what="Lines" fault=${error} retry=${this.load} />`;
    const rows = buildLineRows(lines);
    const maxCap = settings?.values?.parallel_max ?? settings?.parallel_max ?? 8;
    const currentLimit = settings?.values?.max_parallel ?? settings?.max_parallel ?? "";
    const columns = [
      { id: "line", label: "Line", key: "id", cellClass: "mono set-cred-name set-cell-ell", title: (r) => `${r.id} (${r.repo})` },
      { id: "repo", label: "Repo", key: "repo", cellClass: "mono muted set-cell-ell" },
      { id: "priority", label: "Priority", key: "priority", numeric: true, render: (r) => (r.priority == null ? "—" : r.priority) },
      { id: "concurrency", label: "Concurrency", key: "concurrency", numeric: true },
      {
        id: "state",
        label: "State",
        key: "stateLabel",
        render: (r) => (r.paused
          ? html`<span class="set-st">■ PAUSED</span>`
          : html`<span class="set-st set-st-up">● ON</span>`),
      },
    ];
    const facets = [
      { key: "state", label: "State", value: (r) => r.stateLabel },
      { key: "kind", label: "Kind", value: (r) => r.kind },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "priority", label: "Priority", key: "priorityNum" },
      { id: "line", label: "Line", key: "id" },
      { id: "concurrency", label: "Concurrency", key: "concurrencyNum", direction: -1 },
    ];
    const remove = {
      noun: "line",
      onRemove: async (row) => deleteLineWithUndo(row, {
        onOptimisticRemove: (id) => this.setState({ lines: this.state.lines.filter((l) => l.id !== id) }),
        onRestoreOptimistic: (restoredRow) => {
          if (!this.state.lines.some((l) => l.id === restoredRow.id)) {
            this.setState({ lines: [...this.state.lines, restoredRow] });
          }
        },
        onSynced: this.afterWrite,
      }),
    };
    return html`<div class="set-stack">
      <form class="ops-form set-meta-bar" onSubmit=${this.saveMaxParallel} aria-label="Global runs at once">
        <span class="mono muted">${`${currentLimit} runs at once`}</span>
        <input class="set-inp set-bar-xs" type="number" min="1" max=${maxCap} value=${maxParallelInput}
          disabled=${limitBusy || !settings} aria-label="Runs at once"
          onInput=${(e) => this.setState({ maxParallelInput: e.currentTarget.value, limitError: "" })} />
        <button type="submit" class="set-btn" disabled=${limitBusy || !settings}>
          <span>${limitBusy ? "Saving…" : "Save limit"}</span><kbd class="cap">⌘↵</kbd>
        </button>
        ${limitError ? html`<span class="set-status-err" role="alert">${limitError}</span>` : null}
      </form>
      ${error ? html`<${Fault} what="Lines" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="lines"
        noun="line"
        tableClass="set-tbl-lines"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="line"
        searchText=${(r) => [r.id, r.name, r.repo, r.kind, r.stateLabel].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No lines configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${LineEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

export function sourceHealth(raw) {
  if (!raw) return "ok";
  const explicit = String(raw.health || "").toLowerCase();
  if (explicit && ["degraded", "error", "unhealthy", "failing", "fault"].includes(explicit)) return "degraded";
  if ((raw.error_streak ?? 0) > 0 || raw.backoff_until || raw.rate_limit?.limited) return "degraded";
  if (Array.isArray(raw.polls) && raw.polls[0]?.ok === false) return "degraded";
  if (raw.enabled === false) return "paused";
  return "ok";
}

export function buildSourceRows(sources = [], configItems = [], now = Date.now()) {
  const cfgByName = new Map((Array.isArray(configItems) ? configItems : []).map((c) => [c.name, c]));
  return (Array.isArray(sources) ? sources : []).map((raw) => {
    const cfg = cfgByName.get(raw.id) ?? null;
    const health = sourceHealth(raw);
    const level = cfg?.level ?? "inline";
    const removable = Boolean(cfg && level !== "engine");
    const lastPoll = raw.polled || raw.last_ok || null;
    return {
      ...raw,
      name: raw.id,
      kindLabel: raw.kind || "source",
      health,
      everyText: raw.every != null && raw.every !== "" ? String(raw.every) : "manual",
      lastPoll,
      lastPollText: formatAge(lastPoll, now),
      ownerText: raw.line || raw.feeds || "",
      whyText: raw.why || raw.note || "",
      configVersion: cfg?.version ?? 0,
      level,
      removable,
      removeTitle: removable ? `Remove source ${raw.id}` : "Built-in or loop-defined source cannot be removed here.",
      rowClass: health === "degraded" ? "set-row-warn" : "",
    };
  });
}

export function validateSourceInput(values) {
  const name = String(values.name ?? "").trim();
  const type = String(values.type ?? "").trim().toLowerCase();
  if (!SOURCE_ID_RE.test(name)) return "Source id must start with a-z or 0-9 and use a-z, 0-9, _, or -.";
  if (!SOURCE_TYPES.includes(type)) return `Type must be one of: ${SOURCE_TYPES.join(", ")}.`;
  return "";
}

export function buildSourceToml(values) {
  const doc = {
    type: String(values.type ?? "github").trim().toLowerCase(),
    enabled: values.enabled === undefined ? true : Boolean(values.enabled),
  };
  const connector = String(values.connector ?? "").trim();
  const every = String(values.every ?? "").trim();
  const line = String(values.line ?? "").trim();
  const why = String(values.why ?? "").trim();
  if (connector) doc.connector = connector;
  if (every) doc.every = every;
  if (line) doc.line = line;
  if (why) doc.why = why;
  return encodeToml(doc);
}

let activeSourcesReload = null;

export function createSourceFormSpec(onSaved) {
  return {
    kind: "source",
    section: "sources",
    noun: "source",
    label: "NEW SOURCE",
    submitLabel: "Create source",
    fields: [
      { name: "name", label: "ID", placeholder: "Source id (e.g. github-inbox)", className: "set-bar-short" },
      { name: "type", label: "Type", defaultValue: "github", placeholder: "github, jira, log, command", className: "set-bar-xs" },
      { name: "connector", label: "Connector", placeholder: "Connector (optional)", className: "set-bar-short" },
      { name: "every", label: "Every", defaultValue: "5m", placeholder: "5m", className: "set-bar-xs" },
      { name: "line", label: "Line", placeholder: "Line (optional)", className: "set-bar-short" },
      { name: "why", label: "Why", placeholder: "Why it is yours", className: "set-bar-grow" },
    ],
    validate: validateSourceInput,
    async submit(values) {
      const name = String(values.name ?? "").trim();
      try {
        const result = await saveConfigItem("source", name, buildSourceToml(values), { why: `create source ${name}` });
        succeeded(`Created source ${name}`, false);
        await onSaved?.(result);
        return result;
      } catch (error) {
        throw wrapConfigError(error);
      }
    },
  };
}

registerSettingsForm("source", createSourceFormSpec(async () => {
  await activeSourcesReload?.();
}));

class SourceEditor extends Component {
  constructor(props) {
    super(props);
    this.state = this.stateFrom(props.row);
  }
  stateFrom(row) {
    return {
      every: row?.every == null ? "" : String(row.every),
      line: row?.line ?? "",
      why: row?.why ?? "",
      enabled: row?.enabled !== false,
      busy: false,
      polling: false,
      error: "",
      status: "",
    };
  }
  componentDidUpdate(prevProps) {
    if (prevProps.row?.id !== this.props.row?.id || prevProps.row?.configVersion !== this.props.row?.configVersion) {
      this.setState(this.stateFrom(this.props.row));
    }
  }
  pollNow = async () => {
    const { row, onSaved } = this.props;
    if (!row || this.state.polling) return;
    this.setState({ polling: true, error: "", status: "" });
    try {
      await sendWrite(prepareWrite(`/api/v1/sources/${encodeURIComponent(row.id)}/poll`, {}, null, { method: "POST" }));
      const text = `Polled source ${row.id}`;
      succeeded(text, false);
      this.setState({ status: text });
      await onSaved?.();
    } catch (error) {
      const msg = describeConfigError(error);
      this.setState({ error: msg });
      failed(new Error(msg));
    } finally {
      this.setState({ polling: false });
    }
  };
  save = async (event) => {
    event.preventDefault();
    const { row, onSaved } = this.props;
    if (!row || this.state.busy || !row.removable) return;
    this.setState({ busy: true, error: "", status: "" });
    try {
      const existing = await readJson(`/api/v1/config/source/${encodeURIComponent(row.id)}`);
      const parsed = parseToml(existing.data?.item?.content ?? "");
      const merged = {
        ...parsed,
        type: parsed.type || row.kind || "github",
        enabled: this.state.enabled,
      };
      if (this.state.every.trim()) merged.every = this.state.every.trim();
      else delete merged.every;
      if (this.state.line.trim()) merged.line = this.state.line.trim();
      else delete merged.line;
      if (this.state.why.trim()) merged.why = this.state.why.trim();
      else delete merged.why;
      await saveConfigItem("source", row.id, encodeToml(merged), {
        baseVersion: existing.data?.item?.version ?? row.configVersion ?? 0,
        why: `update source ${row.id}`,
      });
      const text = `Updated source ${row.id}`;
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
  render({ row }, { every, line, why, enabled, busy, polling, error, status }) {
    if (!row) return null;
    return html`<section class="set-panel set-editor" aria-label=${`Source ${row.id}`}>
      <div class="set-qh">
        <div class="set-line-row">
          <span class="mono set-cred-name">${row.id}</span>
          <span class="muted">${row.kindLabel}</span>
          ${row.error_streak > 0 ? html`<span class="set-st set-st-warn">${`${row.error_streak} errors`}</span>` : null}
        </div>
        <button type="button" class="set-btn" disabled=${polling} onClick=${this.pollNow}>
          ${polling ? "Polling…" : "Poll now"}
        </button>
      </div>
      ${row.removable ? html`<form class="ops-form set-edit-form" onSubmit=${this.save}>
        <input class="set-inp set-bar-xs" type="text" value=${every} disabled=${busy}
          aria-label="Cadence" placeholder="Every (5m)"
          onInput=${(e) => this.setState({ every: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-short" type="text" value=${line} disabled=${busy}
          aria-label="Line" placeholder="Line"
          onInput=${(e) => this.setState({ line: e.currentTarget.value, error: "" })} />
        <input class="set-inp set-bar-grow" type="text" value=${why} disabled=${busy}
          aria-label="Why it is yours" placeholder="Why it is yours"
          onInput=${(e) => this.setState({ why: e.currentTarget.value, error: "" })} />
        <button type="button" class="set-btn" disabled=${busy}
          aria-pressed=${enabled ? "true" : "false"}
          onClick=${() => this.setState({ enabled: !enabled })}>
          ${enabled ? "● ON" : "■ PAUSED"}
        </button>
        <button type="submit" class="set-btn set-btn-primary" disabled=${busy}>
          <span>${busy ? "Saving…" : "Save"}</span><kbd class="cap">⌘↵</kbd>
        </button>
      </form>` : null}
      ${error ? html`<p class="set-status set-status-err" role="alert">${error}</p>` : null}
      ${status ? html`<p class="set-status" role="status">${status}</p>` : null}
    </section>`;
  }
}

class SourcesSection extends Component {
  state = { loaded: false, sources: [], configItems: [], error: null };
  componentDidMount() {
    activeSourcesReload = this.load;
    this.unsubLive = onLiveEvent((event) => {
      if (event.kind.startsWith("source.")) {
        this.applySourceEvent(event);
        this.load();
      } else if (["config.source.changed", "config.loop.changed", "reset"].includes(event.kind)) {
        this.load();
      }
    });
    this.load();
  }
  componentWillUnmount() {
    if (activeSourcesReload === this.load) activeSourcesReload = null;
    this.unsubLive?.();
  }
  applySourceEvent(event) {
    const id = event.data?.id ?? event.data?.source ?? event.subject?.replace(/^source:/, "");
    if (!id) return;
    const unhealthy = event.kind === "source.failed" || event.kind === "source.degraded";
    this.setState({
      sources: this.state.sources.map((src) => {
        if (src.id !== id) return src;
        return {
          ...src,
          ...(event.data && typeof event.data === "object" ? event.data : {}),
          id: src.id,
          error_streak: unhealthy ? Math.max(1, src.error_streak ?? 0) : (event.kind === "source.polled" ? 0 : src.error_streak),
          health: unhealthy ? "degraded" : (event.kind === "source.polled" ? "ok" : src.health),
        };
      }),
    });
  }
  load = async () => {
    const [srcRes, cfgRes] = await Promise.all([
      readJson("/api/v1/sources"),
      readJson("/api/v1/config/source"),
    ]);
    if (Array.isArray(srcRes.data?.sources)) {
      this.setState({
        loaded: true,
        sources: srcRes.data.sources,
        configItems: Array.isArray(cfgRes.data?.items) ? cfgRes.data.items : this.state.configItems,
        error: null,
      });
    } else {
      this.setState({
        loaded: true,
        error: srcRes.error ?? { status: null, message: "Malformed response" },
      });
    }
  };
  afterWrite = async () => {
    await this.load();
    this.props.retry?.();
  };
  render({ now }, { loaded, sources, configItems, error }) {
    if (!loaded && !error) return html`<${Loading} what="sources" />`;
    if (error && !sources.length) return html`<${Fault} what="Sources" fault=${error} retry=${this.load} />`;
    const rows = buildSourceRows(sources, configItems, now);
    const columns = [
      { id: "source", label: "Source", key: "id", cellClass: "mono set-cred-name set-cell-ell", title: (r) => r.id },
      { id: "kind", label: "Kind", key: "kindLabel", cellClass: "mono muted set-cell-ell" },
      {
        id: "health",
        label: "Health",
        key: "health",
        render: (r) => {
          if (r.health === "degraded") return html`<span class="set-st set-st-warn">▲ DEGRADED</span>`;
          if (r.health === "paused") return html`<span class="set-st">■ PAUSED</span>`;
          return html`<span class="set-st set-st-ok">✓ OK</span>`;
        },
      },
      { id: "every", label: "Every", key: "everyText", cellClass: "mono muted set-cell-ell" },
      { id: "last_poll", label: "Last poll", key: "lastPollText", cellClass: "mono muted set-cell-ell", title: (r) => r.lastPoll || "never" },
      { id: "owner", label: "Owner", key: "ownerText", cellClass: "mono set-cell-ell", title: (r) => r.ownerText },
      { id: "why", label: "Why it is yours", key: "whyText", headerClass: "set-col-hide-md", cellClass: "muted set-cell-ell set-col-hide-md", title: (r) => r.whyText },
    ];
    const facets = [
      { key: "health", label: "Health", value: (r) => r.health },
      { key: "kind", label: "Kind", value: (r) => r.kindLabel },
    ];
    const sorts = [
      { id: "source", label: "Source order" },
      { id: "health", label: "Health", compare: (a, b) => (a.health === "degraded" ? 0 : 1) - (b.health === "degraded" ? 0 : 1) },
      { id: "name", label: "Source", key: "id" },
      { id: "last_poll", label: "Last poll", value: (r) => r.lastPoll || "", direction: -1 },
    ];
    const remove = {
      noun: "source",
      onRemove: async (row, why) => {
        try {
          const { undo } = await deleteConfigWithUndo("source", row.id, { version: row.configVersion }, {
            why,
            label: `Removed source ${row.id}`,
            onRestored: this.afterWrite,
          });
          return { label: `Removed source ${row.id}`, undo };
        } catch (err) {
          throw wrapConfigError(err);
        }
      },
    };
    return html`<div class="set-stack">
      ${error ? html`<${Fault} what="Sources" fault=${error} retry=${this.load} />` : null}
      <${SettingsTableFrame}
        id="sources"
        noun="source"
        tableClass="set-tbl-sources"
        columns=${columns}
        rows=${rows}
        facets=${facets}
        sorts=${sorts}
        formKind="source"
        searchText=${(r) => [r.id, r.kindLabel, r.health, r.everyText, r.ownerText, r.whyText].filter(Boolean).join(" ")}
        remove=${remove}
        empty="No sources configured."
        onCreated=${this.afterWrite}
        onRemoved=${this.afterWrite}
        below=${(selected) => html`<${SourceEditor} row=${selected} onSaved=${this.afterWrite} />`}
      />
    </div>`;
  }
}

registerSettingsSection("connectors", ({ retry }) => html`<${ConnectorsSection} retry=${retry} />`);
registerSettingsSection("devices", ({ retry }) => html`<${DevicesSection} retry=${retry} />`);
registerSettingsSection("models", ({ retry }) => html`<${ModelsSection} retry=${retry} />`);
registerSettingsSection("lines", ({ retry }) => html`<${LinesSection} retry=${retry} />`);
registerSettingsSection("sources", ({ now, retry }) => html`<${SourcesSection} now=${now} retry=${retry} />`);
