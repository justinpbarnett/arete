import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";

const html = htm.bind(h);

export function formatHistoryDate(iso) {
  if (!iso) return "";
  const parsed = Date.parse(iso);
  if (!Number.isFinite(parsed)) return String(iso);
  const date = new Date(parsed);
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const hh = String(date.getHours()).padStart(2, "0");
  const mm = String(date.getMinutes()).padStart(2, "0");
  return `${months[date.getMonth()]} ${date.getDate()} ${hh}:${mm}`;
}

export function firstWords(text, limit = 72) {
  const clean = String(text ?? "").replace(/\s+/g, " ").trim();
  if (!clean) return "";
  return clean.length > limit ? `${clean.slice(0, limit - 1)}…` : clean;
}

export function versionKindLabel(entry) {
  const origin = String(entry?.origin || entry?.level || "").toLowerCase();
  if (origin === "engine" || origin === "default") return "default";
  return "override";
}

export function normalizeVersionEntries(payload, detail) {
  const entries = Array.isArray(payload?.entries) ? payload.entries : [];
  if (entries.length) {
    return entries.map((entry) => ({
      id: entry.version != null ? `v${entry.version}` : String(entry.commit_sha || "").slice(0, 7),
      version: entry.version ?? null,
      selector: entry.version != null ? String(entry.version) : String(entry.commit_sha || ""),
      commitSha: entry.commit_sha || "",
      contentVersion: entry.content_version || "",
      label: versionKindLabel(entry),
      author: entry.author || "",
      source: entry.source || "",
      note: entry.note || "",
      at: entry.at || "",
      live: Boolean(entry.live),
      deleted: String(entry.content_version || "").endsWith("@deleted"),
    }));
  }
  const shas = Array.isArray(payload?.versions) ? payload.versions : [];
  if (shas.length) {
    return shas.map((sha, index) => ({
      id: index === 0 && Number.isFinite(detail?.version) && detail.version > 0 ? `v${detail.version}` : String(sha).slice(0, 7),
      version: index === 0 && Number.isFinite(detail?.version) ? detail.version : null,
      selector: String(sha),
      commitSha: String(sha),
      contentVersion: "",
      label: detail?.level === "engine" ? "default" : "override",
      author: "",
      source: "engine",
      note: "",
      at: "",
      live: index === 0,
      deleted: false,
    }));
  }
  if (detail) {
    const ver = Number.isFinite(detail.version) ? detail.version : 0;
    return [{
      id: `v${ver}`,
      version: ver,
      selector: String(ver),
      commitSha: "",
      contentVersion: detail.content_version || "",
      label: detail.level === "engine" ? "default" : "override",
      author: "",
      source: detail.level || "engine",
      note: "",
      at: "",
      live: true,
      deleted: false,
    }];
  }
  return [];
}

export function compareHeading(selected, liveEntry) {
  const fromLabel = selected?.id || (selected?.version != null ? `v${selected.version}` : "selected");
  const toLabel = liveEntry?.id || (liveEntry?.version != null ? `v${liveEntry.version}` : "live");
  return `${fromLabel} against live ${toLabel}`;
}

export function PromptHistory({ entries, compareSelector, loading, error, onSelect }) {
  const rows = Array.isArray(entries) ? entries : [];
  const liveEntry = rows.find((row) => row.live) ?? rows[0] ?? null;
  return html`<section class="pr-side-sec" data-prompt-section="history" aria-label="Version history">
    <div class="pr-side-head">Version history</div>
    ${error ? html`<p class="pr-side-empty ops-error">${error.message || "Could not load version history."}</p>` : null}
    ${loading && !rows.length ? html`<p class="pr-side-empty">Loading versions…</p>` : null}
    ${!loading && !rows.length && !error ? html`<p class="pr-side-empty">No version history yet.</p>` : null}
    ${rows.length ? html`<div class="pr-ver-list" role="list">
      ${rows.map((row) => {
        const active = compareSelector ? row.selector === compareSelector : row.live;
        const summary = firstWords(row.note || row.source);
        const byline = [row.author, formatHistoryDate(row.at)].filter(Boolean).join(" · ");
        return html`<button
          key=${`${row.selector}-${row.commitSha}`}
          type="button"
          class=${`pr-ver${active ? " selected" : ""}${row.live ? " pr-ver-live" : ""}`}
          data-version=${row.id}
          aria-pressed=${active ? "true" : "false"}
          disabled=${row.deleted}
          onClick=${() => onSelect?.(row, liveEntry)}
        >
          <span class="pr-ver-id mono">${row.id}</span>
          <span class="pr-ver-meta">
            <span class="pr-ver-label">${row.label}${row.live ? " · live" : ""}${row.deleted ? " · reverted" : ""}</span>
            ${byline ? html`<span class="pr-ver-date mono">${byline}</span>` : null}
          </span>
          ${summary ? html`<span class="pr-ver-note">${summary}</span>` : null}
        </button>`;
      })}
    </div>` : null}
  </section>`;
}
