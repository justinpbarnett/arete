import { Component, h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { signal } from "./vendor-signals.js";
import {
  EditorState,
  EditorView,
  Prec,
  defaultKeymap,
  drawSelection,
  history,
  historyKeymap,
  keymap,
  lineNumbers,
} from "./vendor-codemirror.js";
import { prompts as promptsMeta } from "./ui-data.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { openReason } from "./ui-actions.js";
import { mode } from "./ui-keys.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { pushUndo } from "./ui-undo.js";

const html = htm.bind(h);
const unsavedBuffers = new Map();
export const dirtyRevision = signal(0);

const REVERT_ACTION = Object.freeze({
  name: "revert",
  label: "Revert to default",
  key: "",
  reason: true,
  explanation: null,
});

export function splitFrontMatter(text) {
  const raw = String(text ?? "");
  const match = raw.match(/^---\r?\n([\s\S]*?\r?\n)?---(?:\r?\n|$)/);
  if (!match) return { frontMatter: "", body: raw, isOverride: false };
  const frontMatter = match[0];
  return {
    frontMatter,
    body: raw.slice(frontMatter.length),
    isOverride: /^\s*overrides\s*:/m.test(frontMatter),
  };
}

export function buildOverrideBody(editorText, detailContent) {
  const text = String(editorText ?? "");
  if (/^---\r?\n/.test(text)) return text;
  const { frontMatter, isOverride } = splitFrontMatter(detailContent);
  return isOverride ? `${frontMatter}${text}` : text;
}

export function unsavedText(path) {
  return path && unsavedBuffers.has(path) ? unsavedBuffers.get(path) : null;
}

export function isPromptDirty(path) {
  return Boolean(path && unsavedBuffers.has(path));
}

export function setUnsavedText(path, text, baseline) {
  if (!path) return;
  const before = unsavedBuffers.get(path);
  if (text === baseline) {
    if (unsavedBuffers.delete(path)) dirtyRevision.value += 1;
    return;
  }
  if (before !== text) {
    unsavedBuffers.set(path, text);
    dirtyRevision.value += 1;
  }
}

export function clearUnsavedText(path) {
  if (path && unsavedBuffers.delete(path)) dirtyRevision.value += 1;
}

export function clearAllUnsaved() {
  if (unsavedBuffers.size) {
    unsavedBuffers.clear();
    dirtyRevision.value += 1;
  }
}

function parseProblemEntry(entry, fallbackPath = "") {
  if (entry && typeof entry === "object") {
    return {
      code: String(entry.code || "validation"),
      path: String(entry.path || fallbackPath),
      message: String(entry.message || entry.detail || ""),
    };
  }
  const text = String(entry ?? "").trim();
  if (!text) return null;
  const match = text.match(/^([a-z0-9_.-]+):\s*([^:\s][^:]*):\s*(.+)$/i);
  if (match) return { code: match[1], path: match[2].trim(), message: match[3].trim() };
  const simple = text.match(/^([a-z0-9_.-]+):\s*(.+)$/i);
  if (simple) return { code: simple[1], path: fallbackPath, message: simple[2].trim() };
  return { code: "validation", path: fallbackPath, message: text };
}

export function parseCheckProblems(report, fallbackPath = "", error = null) {
  const found = [];
  const push = (entry) => {
    const parsed = parseProblemEntry(entry, fallbackPath);
    if (parsed && !found.some((item) => item.code === parsed.code && item.path === parsed.path && item.message === parsed.message)) {
      found.push(parsed);
    }
  };
  if (Array.isArray(report?.stages)) {
    for (const stage of report.stages) {
      if (Array.isArray(stage?.problems)) {
        for (const item of stage.problems) push(item);
      }
    }
  }
  if (Array.isArray(report?.problems)) {
    for (const item of report.problems) push(item);
  }
  const answer = error?.answer;
  if (Array.isArray(answer?.problems)) {
    for (const item of answer.problems) push(item);
  }
  if (answer?.report) {
    for (const item of parseCheckProblems(answer.report, fallbackPath)) push(item);
  }
  if (!found.length && error) {
    const rawMessage = String(answer?.detail || answer?.error || error.message || "").trim();
    const parts = rawMessage.split(/;\s+/).filter(Boolean);
    if (parts.length > 1) {
      for (const part of parts) push(part);
    } else if (rawMessage) {
      const parsed = parseProblemEntry(rawMessage, answer?.path || fallbackPath);
      if (parsed) {
        if (parsed.code === "validation" && error.code && error.code !== "validation") parsed.code = error.code;
        push(parsed);
      }
    }
  }
  return found;
}

function splitLines(text) {
  const normalized = String(text ?? "").replace(/\r\n/g, "\n");
  if (!normalized) return [];
  const lines = normalized.split("\n");
  if (lines.length && lines.at(-1) === "") lines.pop();
  return lines;
}

function lcsOps(a, b) {
  let prefix = 0;
  const maxPrefix = Math.min(a.length, b.length);
  while (prefix < maxPrefix && a[prefix] === b[prefix]) prefix += 1;
  let suffix = 0;
  while (
    suffix < a.length - prefix &&
    suffix < b.length - prefix &&
    a[a.length - 1 - suffix] === b[b.length - 1 - suffix]
  ) {
    suffix += 1;
  }
  const ops = [];
  for (let i = 0; i < prefix; i += 1) ops.push({ kind: "ctx", mark: " ", text: a[i], aLine: i + 1, bLine: i + 1 });
  const midA = a.slice(prefix, a.length - suffix);
  const midB = b.slice(prefix, b.length - suffix);
  const n = midA.length;
  const m = midB.length;
  if (n * m > 400000) {
    for (let i = 0; i < n; i += 1) ops.push({ kind: "del", mark: "-", text: midA[i], aLine: prefix + i + 1, bLine: null });
    for (let j = 0; j < m; j += 1) ops.push({ kind: "add", mark: "+", text: midB[j], aLine: null, bLine: prefix + j + 1 });
  } else {
    const dp = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
    for (let i = n - 1; i >= 0; i -= 1) {
      for (let j = m - 1; j >= 0; j -= 1) {
        dp[i][j] = midA[i] === midB[j] ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1]);
      }
    }
    let i = 0;
    let j = 0;
    while (i < n || j < m) {
      if (i < n && j < m && midA[i] === midB[j]) {
        ops.push({ kind: "ctx", mark: " ", text: midA[i], aLine: prefix + i + 1, bLine: prefix + j + 1 });
        i += 1;
        j += 1;
      } else if (i < n && (j === m || dp[i + 1][j] >= dp[i][j + 1])) {
        ops.push({ kind: "del", mark: "-", text: midA[i], aLine: prefix + i + 1, bLine: null });
        i += 1;
      } else {
        ops.push({ kind: "add", mark: "+", text: midB[j], aLine: null, bLine: prefix + j + 1 });
        j += 1;
      }
    }
  }
  const tailA = a.length - suffix;
  const tailB = b.length - suffix;
  for (let k = 0; k < suffix; k += 1) {
    ops.push({ kind: "ctx", mark: " ", text: a[tailA + k], aLine: tailA + k + 1, bLine: tailB + k + 1 });
  }
  return ops;
}

export function computeLineDiff(baseText, currentText, context = 2) {
  const a = splitLines(baseText);
  const b = splitLines(currentText);
  if (a.length === b.length && a.every((line, index) => line === b[index])) {
    return { equal: true, lines: [] };
  }
  const ops = lcsOps(a, b);
  const changed = [];
  for (let i = 0; i < ops.length; i += 1) {
    if (ops[i].kind !== "ctx") changed.push(i);
  }
  if (!changed.length) return { equal: true, lines: [] };
  const ranges = [];
  for (const idx of changed) {
    const start = Math.max(0, idx - context);
    const end = Math.min(ops.length - 1, idx + context);
    const prev = ranges.at(-1);
    if (prev && start <= prev[1] + 1) prev[1] = Math.max(prev[1], end);
    else ranges.push([start, end]);
  }
  const lines = [];
  for (const [start, end] of ranges) {
    const slice = ops.slice(start, end + 1);
    const firstA = slice.find((op) => op.aLine != null)?.aLine ?? 1;
    const firstB = slice.find((op) => op.bLine != null)?.bLine ?? 1;
    const countA = slice.filter((op) => op.kind !== "add").length;
    const countB = slice.filter((op) => op.kind !== "del").length;
    lines.push({ kind: "hunk", mark: " ", text: `@@ -${firstA},${countA} +${firstB},${countB} @@` });
    for (const op of slice) lines.push({ kind: op.kind, mark: op.mark, text: op.text });
  }
  return { equal: false, lines };
}

export function parseUnifiedDiff(diffText) {
  const raw = String(diffText ?? "");
  if (!raw.trim()) return [];
  const rawLines = raw.replace(/\r\n/g, "\n").split("\n");
  if (rawLines.at(-1) === "") rawLines.pop();
  return rawLines.map((line) => {
    if (line.startsWith("+++") || line.startsWith("---")) return { kind: "meta", mark: " ", text: line };
    if (line.startsWith("@@")) return { kind: "hunk", mark: " ", text: line };
    if (line.startsWith("+")) return { kind: "add", mark: "+", text: line.slice(1) };
    if (line.startsWith("-")) return { kind: "del", mark: "-", text: line.slice(1) };
    if (line.startsWith(" ")) return { kind: "ctx", mark: " ", text: line.slice(1) };
    return { kind: "ctx", mark: " ", text: line };
  });
}

export function DiffView({ lines, empty = "No differences." }) {
  if (!Array.isArray(lines) || !lines.length) {
    return html`<p class="pr-diff-empty">${empty}</p>`;
  }
  return html`<div class="pr-diff" role="region" aria-label="Diff">
    ${lines.map((line, index) => html`<div key=${index} class=${`pr-diff-line pr-diff-${line.kind}`}>
      <span class="pr-diff-mark" aria-hidden="true">${line.mark}</span>
      <span class="pr-diff-text">${line.text}</span>
    </div>`)}
  </div>`;
}

export function CheckProblems({ problems }) {
  if (!Array.isArray(problems) || !problems.length) return null;
  return html`<div class="pr-problems" role="alert" aria-label="Check problems">
    <div class="pr-problems-head">Check failed (${problems.length})</div>
    <ul class="pr-problems-list">
      ${problems.map((problem, index) => html`<li key=${`${problem.code}-${problem.path}-${index}`} class="pr-problem-row">
        <span class="pr-problem-code mono">${problem.code}</span>
        ${problem.path ? html`<span class="pr-problem-path mono">${problem.path}</span>` : null}
        <span class="pr-problem-msg">${problem.message}</span>
      </li>`)}
    </ul>
  </div>`;
}

export async function savePromptOverride({ detail, title, editorText, onSaved, onProblems }) {
  if (!detail?.name) return { ok: false };
  const api = promptsMeta();
  const name = detail.name;
  const ver = Number.isFinite(detail.version) ? detail.version : 0;
  const wasOverride = Boolean(detail.overrides || detail.override || (detail.level && detail.level !== "engine" && ver > 0));
  const previousTo = detail.content_version || ver;
  const body = buildOverrideBody(editorText, detail.content);
  try {
    const draftReq = prepareWrite(api.draft(name), { body, level: "config" }, { version: ver }, { method: "PUT" });
    const draftRes = await sendWrite(draftReq);
    if (draftRes.report && draftRes.report.ok === false) {
      const problems = parseCheckProblems(draftRes.report, detail.path);
      onProblems?.(problems);
      notice.value = `Check failed for ${title}; nothing saved`;
      return { ok: false, problems };
    }
    const draftId = draftRes?.draft?.id;
    const activateReq = prepareWrite(api.activate(name), draftId ? { draft: draftId } : {}, { version: ver }, { method: "POST" });
    const activated = await sendWrite(activateReq);
    clearUnsavedText(detail.path);
    onProblems?.([]);
    staleWrite.value = "";
    let undoReq = null;
    pushUndo({
      label: `Saved ${title} as a local override`,
      inverse: async () => {
        if (!undoReq) {
          undoReq = wasOverride
            ? prepareWrite(api.rollback(name), { to: previousTo }, { version: activated.version }, { method: "POST" })
            : prepareWrite(api.item(name), { why: "undo save" }, { version: activated.version }, { method: "DELETE" });
        }
        await sendWrite(undoReq);
        await onSaved?.();
      },
    });
    succeeded(`Saved ${title} as a local override`, true);
    await onSaved?.(activated);
    return { ok: true, activated };
  } catch (error) {
    if (error?.conflict) return { ok: false, conflict: true, error };
    if (error?.status === 422) {
      const problems = parseCheckProblems(error.answer?.report, detail.path, error);
      onProblems?.(problems);
      notice.value = `Check failed for ${title}; nothing saved`;
      return { ok: false, problems, error };
    }
    failed(error);
    return { ok: false, error };
  }
}

export function revertPromptToDefault({ detail, title, onReverted }) {
  if (!detail?.name) return;
  const api = promptsMeta();
  const name = detail.name;
  const ver = Number.isFinite(detail.version) ? detail.version : 0;
  openReason(REVERT_ACTION, {
    item: { id: title, version: ver },
    compatible: `prompt-revert:${name}`,
    request: (_action, why) => ({
      url: api.item(name),
      data: why ? { why } : {},
      options: { method: "DELETE" },
    }),
    inverse: (_action, deleted) => ({
      url: api.rollback(name),
      data: { to: deleted.previous_content_version ?? deleted.previous_version },
      object: deleted.version != null ? { version: deleted.version } : null,
      options: { method: "POST" },
    }),
    commit: () => {
      clearUnsavedText(detail.path);
      onReverted?.();
      return {
        label: `Reverted ${title} to default`,
        undo: () => {
          clearUnsavedText(detail.path);
          onReverted?.();
        },
      };
    },
    stale: () => onReverted?.(),
  });
}

export class PromptCodeEditor extends Component {
  host = null;
  view = null;
  lastFileKey = "";

  createState(doc) {
    return EditorState.create({
      doc: String(doc ?? ""),
      extensions: [
        lineNumbers(),
        EditorView.lineWrapping,
        history(),
        drawSelection(),
        Prec.highest(keymap.of([
          {
            key: "Mod-Enter",
            run: () => {
              this.props.onSave?.();
              return true;
            },
          },
          {
            key: "Escape",
            run: (view) => {
              view.contentDOM.blur();
              mode.value = "NORMAL";
              return true;
            },
          },
        ])),
        keymap.of([...historyKeymap, ...defaultKeymap]),
        EditorView.contentAttributes.of({
          "aria-label": "Prompt editor",
          "data-prompt-editor": "true",
          spellcheck: "false",
        }),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) this.props.onChange?.(update.state.doc.toString());
        }),
      ],
    });
  }

  componentDidMount() {
    if (!this.host || typeof document === "undefined") return;
    this.lastFileKey = this.props.fileKey || "";
    this.view = new EditorView({
      state: this.createState(this.props.value),
      parent: this.host,
    });
  }

  componentDidUpdate() {
    if (!this.view) return;
    const nextKey = this.props.fileKey || "";
    const nextValue = String(this.props.value ?? "");
    if (nextKey !== this.lastFileKey) {
      this.lastFileKey = nextKey;
      this.view.setState(this.createState(nextValue));
      return;
    }
    const current = this.view.state.doc.toString();
    if (nextValue !== current) {
      this.view.dispatch({
        changes: { from: 0, to: current.length, insert: nextValue },
      });
    }
  }

  componentWillUnmount() {
    this.view?.destroy();
    this.view = null;
  }

  render() {
    return html`<div class="pr-editor" data-editor="prompt">
      <div class="pr-editor-host" ref=${(el) => { this.host = el; }} />
    </div>`;
  }
}

export function PromptEditorPanel({
  detail,
  title,
  editorText,
  engineBody,
  liveEntry,
  override,
  dirty,
  saving,
  problems,
  compare,
  onChange,
  onSave,
  onRevert,
  onClearCompare,
}) {
  const diffResult = compare ? null : computeLineDiff(engineBody, editorText, 2);
  const compareLines = compare ? parseUnifiedDiff(compare.diff) : [];
  const metaParts = [];
  if (liveEntry?.version != null) metaParts.push(`v${liveEntry.version}`);
  else if (detail?.version != null) metaParts.push(`v${detail.version}`);
  if (liveEntry?.author) metaParts.push(liveEntry.author);
  if (liveEntry?.at) metaParts.push(liveEntry.at);
  return html`<section class="pr-sec" data-prompt-section="editor">
    <div class="pr-sec-head">
      <div class="pr-sec-label">Text${dirty ? " · unsaved" : ""}</div>
    </div>
    <${PromptCodeEditor}
      fileKey=${detail.path || detail.name}
      value=${editorText}
      onChange=${onChange}
      onSave=${onSave}
    />
    <div class="pr-actions">
      <button type="button" class="pr-btn pr-btn-primary" data-act="save-override" disabled=${saving} onClick=${onSave}>
        <span>${saving ? "Saving…" : "Save as override"}</span>
        <kbd>Cmd Enter</kbd>
      </button>
      <button type="button" class="pr-btn" data-act="revert-default" disabled=${!override || saving} onClick=${onRevert}>
        Revert to default
      </button>
      ${metaParts.length ? html`<span class="pr-editor-meta mono muted">${metaParts.join(" · ")}</span>` : null}
    </div>
    <${CheckProblems} problems=${problems} />
  </section>
  <section class="pr-sec" data-prompt-section="diff">
    <div class="pr-sec-head">
      <div class="pr-sec-label">${compare ? compare.heading : "Against default"}</div>
      ${compare ? html`<button type="button" class="pr-link-btn" onClick=${onClearCompare}>Show against default</button>` : null}
    </div>
    ${compare
      ? (compare.loading
        ? html`<p class="pr-diff-empty">Loading diff…</p>`
        : compare.error
          ? html`<p class="pr-diff-empty ops-error">${compare.error}</p>`
          : html`<${DiffView} lines=${compareLines} empty="No differences between these versions." />`)
      : (diffResult.equal
        ? html`<p class="pr-diff-empty">Live matches the default, so nothing differs.</p>`
        : html`<${DiffView} lines=${diffResult.lines} />`)}
  </section>`;
}
