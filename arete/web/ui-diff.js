import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";

const html = htm.bind(h);
const MAX_DP_CELLS = 160000;

function lcsOps(a, b) {
  let start = 0;
  let endA = a.length;
  let endB = b.length;
  while (start < endA && start < endB && a[start] === b[start]) start += 1;
  while (endA > start && endB > start && a[endA - 1] === b[endB - 1]) {
    endA -= 1;
    endB -= 1;
  }
  const head = a.slice(0, start).map((t) => ["=", t]);
  const tail = a.slice(endA).map((t) => ["=", t]);
  const midA = a.slice(start, endA);
  const midB = b.slice(start, endB);
  if (!midA.length && !midB.length) return [...head, ...tail];
  if (!midA.length) return [...head, ...midB.map((t) => ["+", t]), ...tail];
  if (!midB.length) return [...head, ...midA.map((t) => ["-", t]), ...tail];

  const n = midA.length;
  const m = midB.length;
  if (n * m > MAX_DP_CELLS) {
    return [
      ...head,
      ...midA.map((t) => ["-", t]),
      ...midB.map((t) => ["+", t]),
      ...tail,
    ];
  }

  const dp = Array.from({ length: n + 1 }, () => new Int32Array(m + 1));
  for (let i = n - 1; i >= 0; i -= 1) {
    for (let j = m - 1; j >= 0; j -= 1) {
      dp[i][j] = midA[i] === midB[j]
        ? dp[i + 1][j + 1] + 1
        : Math.max(dp[i + 1][j], dp[i][j + 1]);
    }
  }
  const mid = [];
  let i = 0;
  let j = 0;
  while (i < n && j < m) {
    if (midA[i] === midB[j]) {
      mid.push(["=", midA[i]]);
      i += 1;
      j += 1;
    } else if (dp[i + 1][j] >= dp[i][j + 1]) {
      mid.push(["-", midA[i]]);
      i += 1;
    } else {
      mid.push(["+", midB[j]]);
      j += 1;
    }
  }
  while (i < n) { mid.push(["-", midA[i]]); i += 1; }
  while (j < m) { mid.push(["+", midB[j]]); j += 1; }
  return [...head, ...mid, ...tail];
}

function coalesceSide(ops, mark) {
  const filtered = ops
    .filter(([op]) => op === "=" || op === mark)
    .map(([op, token]) => [op, token]);
  for (let i = 1; i < filtered.length - 1; i += 1) {
    if (
      filtered[i][0] === "="
      && /^\s+$/.test(filtered[i][1])
      && filtered[i - 1][0] === mark
      && filtered[i + 1][0] === mark
    ) {
      filtered[i][0] = mark;
    }
  }
  const runs = [];
  for (const [op, token] of filtered) {
    if (!token) continue;
    const prev = runs.at(-1);
    if (prev && prev.op === op) prev.text += token;
    else runs.push({ op, text: token });
  }
  return runs;
}

export function computeWordDiff(before, after) {
  const aText = String(before ?? "");
  const bText = String(after ?? "");
  if (aText === bText) {
    const same = aText ? [{ op: "=", text: aText }] : [];
    return { beforeRuns: same, afterRuns: same, ops: aText ? [["=", aText]] : [], changed: false };
  }
  const tokensA = aText ? aText.split(/(\s+)/).filter(Boolean) : [];
  const tokensB = bText ? bText.split(/(\s+)/).filter(Boolean) : [];
  const ops = lcsOps(tokensA, tokensB);
  return {
    beforeRuns: coalesceSide(ops, "-"),
    afterRuns: coalesceSide(ops, "+"),
    ops,
    changed: ops.some(([op]) => op !== "="),
  };
}

export function computeLineDiff(before, after) {
  const aLines = String(before ?? "").split("\n");
  const bLines = String(after ?? "").split("\n");
  const ops = lcsOps(aLines, bLines);
  return ops.map(([op, text]) => ({ op, text }));
}

export function WordDiff({
  before = "",
  after = "",
  beforeLabel = "AI draft",
  afterLabel = "Your edit",
  showLegend = true,
}) {
  const diff = computeWordDiff(before, after);
  return html`<div class="ob-diff-wrap">
    ${showLegend ? html`<div class="ob-diff-legend" aria-label="Diff legend">
      <span class="ob-legend-item"><i class="ob-sw del" aria-hidden="true"></i>removed from the AI draft</span>
      <span class="ob-legend-item"><i class="ob-sw add" aria-hidden="true"></i>added by you</span>
    </div>` : null}
    <div class="ob-wd2">
      <div class="ob-wl">
        <span class="ob-lbl">${beforeLabel}</span>
        <div class="ob-wl-txt">${diff.beforeRuns.map((run, idx) => (run.op === "-"
          ? html`<del key=${idx} class="ob-del">${run.text}</del>`
          : html`<span key=${idx} class="ob-eq">${run.text}</span>`))}</div>
      </div>
      <div class="ob-wl">
        <span class="ob-lbl">${afterLabel}</span>
        <div class="ob-wl-txt">${diff.afterRuns.map((run, idx) => (run.op === "+"
          ? html`<ins key=${idx} class="ob-ins">${run.text}</ins>`
          : html`<span key=${idx} class="ob-eq">${run.text}</span>`))}</div>
      </div>
    </div>
  </div>`;
}

export function LineDiff({ before = "", after = "" }) {
  const lines = computeLineDiff(before, after);
  return html`<div class="ob-ldiff">${lines.map((line, idx) => {
    const cls = line.op === "+" ? "add" : line.op === "-" ? "del" : "eq";
    const mark = line.op === "+" ? "+" : line.op === "-" ? "-" : " ";
    return html`<span key=${idx} class=${`ob-ldiff-row ${cls}`}>
      <i class="ob-dm" aria-hidden="true">${mark}</i>
      <span class="ob-dt">${line.text || " "}</span>
    </span>`;
  })}</div>`;
}

export const wordDiff = WordDiff;
