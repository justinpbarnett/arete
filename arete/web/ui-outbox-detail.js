import { h } from "./vendor-preact.js";
import htm from "./vendor-htm.js";
import { outbox as outboxRoutes } from "./ui-data.js";
import { prepareWrite, sendWrite } from "./ui-write.js";
import { failed, notice, staleWrite, succeeded } from "./ui-notice.js";
import { safeLink } from "./ui-operations.js";

const html = htm.bind(h);

export const MAX_ATTEMPTS = 8;
export const OUTBOX_RETRY_SUFFIX = "/retry";

const SYSTEM_LABELS = {
  github: "GitHub",
  jira: "Jira",
  slack: "Slack",
  email: "Email",
  git: "Git",
  loop: "Loop",
  fake: "Fake",
};

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function systemOfItem(item) {
  const target = String(item?.target ?? "").trim();
  if (target) {
    const head = target.split(/[:/]/)[0].toLowerCase();
    if (head) return head;
  }
  const obj = String(item?.object ?? "").trim();
  if (obj.includes(":")) return obj.split(":")[0].toLowerCase();
  if (obj.startsWith("#")) return "slack";
  return "outbox";
}

export function systemLabel(sys) {
  const key = String(sys ?? "").trim().toLowerCase();
  return SYSTEM_LABELS[key] ?? (key ? key[0].toUpperCase() + key.slice(1) : "Outbox");
}

export function formatOutboxStamp(iso) {
  const ts = Date.parse(iso ?? "");
  if (!Number.isFinite(ts)) return "";
  const d = new Date(ts);
  const pad = (n) => String(n).padStart(2, "0");
  return `${MONTHS[d.getMonth()]} ${d.getDate()} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function isWarnAudience(audience) {
  const val = String(audience ?? "").toLowerCase();
  return val === "team" || val === "client" || val === "public";
}

function pluralizeKind(kind, count) {
  const clean = String(kind ?? "secret").trim().toLowerCase().replace(/[_-]+/g, " ") || "secret";
  if (count === 1) return clean;
  if (clean.endsWith("s")) return clean;
  return `${clean}s`;
}

export function summarizeRedactions(redactions, currentRev = null) {
  const rows = Array.isArray(redactions) ? redactions : [];
  if (!rows.length) return [];
  const scoped = currentRev != null && rows.some((r) => Number(r?.rev) === Number(currentRev))
    ? rows.filter((r) => Number(r?.rev) === Number(currentRev))
    : rows;
  const counts = new Map();
  for (const row of scoped) {
    if (!row || typeof row !== "object") continue;
    const kind = String(row.kind ?? "secret").trim().toLowerCase() || "secret";
    counts.set(kind, (counts.get(kind) ?? 0) + 1);
  }
  return [...counts.entries()].map(([kind, count]) => ({
    kind,
    count,
    label: `${count} ${pluralizeKind(kind, count)} masked`,
  }));
}

export function formatCountdown(sendAt, nowMs = Date.now()) {
  const ts = Date.parse(sendAt ?? "");
  if (!Number.isFinite(ts)) return "";
  const remaining = Math.ceil((ts - nowMs) / 1000);
  if (remaining <= 0) return "sending soon";
  if (remaining < 60) return `in ${remaining}s`;
  const mins = Math.floor(remaining / 60);
  const secs = remaining % 60;
  return secs ? `in ${mins}m ${secs}s` : `in ${mins}m`;
}

export function latestFailureInfo(item, attempts = []) {
  const list = Array.isArray(attempts) ? attempts : [];
  const last = list.length ? list[list.length - 1] : null;
  const count = Math.max(Number(item?.attempts) || 0, list.length, 1);
  const message = String(item?.error || last?.error || "Delivery failed").trim();
  const at = last?.ended || last?.started || item?.updated || "";
  const httpStatus = Number.isInteger(last?.http_status) ? last.http_status : null;
  const isCredError = /credential|token|secret|auth|401|403|unauthorized|forbidden/i.test(message)
    || httpStatus === 401
    || httpStatus === 403;
  return { message, at, count, maxAttempts: MAX_ATTEMPTS, httpStatus, isCredError };
}

export async function retryOutboxItem(item, { onUpdated = null, onReload = null } = {}) {
  if (!item?.id) return { ok: false };
  if (item.state !== "failed") {
    notice.value = `${item.id} is not failed`;
    return { ok: false };
  }
  const url = `${outboxRoutes(item.id).item(item.id)}${OUTBOX_RETRY_SUFFIX}`;
  try {
    const res = await sendWrite(prepareWrite(url, {}, { version: item.version }));
    const updated = res?.item ?? null;
    succeeded(`Queued retry for ${item.id}`, false);
    if (updated) onUpdated?.(updated);
    else onReload?.(item.id);
    return { ok: true, item: updated };
  } catch (error) {
    if (error?.status === 409) {
      staleWrite.value = error.message || `${item.id} changed before retry. Reloaded latest state.`;
      notice.value = error.message || `${item.id} cannot be retried in its current state`;
      onReload?.(item.id);
    } else {
      failed(error);
    }
    return { ok: false, error };
  }
}

export function OutboxErrorBlock({ item, attempts = [], triageId = "", busy = false, onRetry = null }) {
  if (!item || item.state !== "failed") return null;
  const info = latestFailureInfo(item, attempts);
  const stamp = formatOutboxStamp(info.at);
  const metaParts = [
    stamp || null,
    `attempt ${info.count} of ${info.maxAttempts}`,
    info.httpStatus ? `HTTP ${info.httpStatus}` : null,
  ].filter(Boolean);
  return html`<section class="ob-sec ob-err-sec" aria-label="Delivery error" data-outbox-error="">
    <div class="ob-lbl ob-err-lbl">Error</div>
    <div class="ob-err-block">
      <div class="ob-err-msg mono">▲ ${info.message}</div>
      <div class="ob-err-meta mono muted">${metaParts.join(" · ")}</div>
    </div>
    <div class="ob-acts">
      <button type="button" class="ob-btn primary" data-act="retry-outbox" disabled=${busy} onClick=${onRetry}>
        Retry <kbd>⇧r</kbd>
      </button>
      ${info.isCredError ? html`<a class="ob-btn" href="#settings/credentials">Fix the credential <kbd>gx</kbd></a>` : null}
      ${triageId ? html`<a class="ob-btn" href=${`#triage/${encodeURIComponent(triageId)}`}>Open ${triageId}</a>` : null}
    </div>
  </section>`;
}

export function OutboxDestinationBlock({ item, now = Date.now() }) {
  if (!item) return null;
  const sys = systemOfItem(item);
  const audience = String(item.audience || "self");
  const audClass = isWarnAudience(audience) ? "ob-aud-warn" : "ob-aud-self";
  const sentHref = safeLink(item.sent_url);
  const showWindow = item.state === "approved" && item.send_at && Date.parse(item.send_at) > now;
  return html`<section class="ob-sec" aria-label="Destination" data-outbox-destination="">
    <div class="ob-lbl">Destination</div>
    <div class="ob-panel ob-pad">
      <dl class="ob-kv">
        <dt class="ob-lbl">System</dt>
        <dd class="ob-kv-val mono">${systemLabel(sys)}${item.target && item.target !== sys ? ` · ${item.target}` : ""}</dd>
        <dt class="ob-lbl">Object</dt>
        <dd class="ob-kv-val mono">${item.object || "—"}</dd>
        <dt class="ob-lbl">Audience</dt>
        <dd class=${`ob-kv-val mono ${audClass}`} data-audience=${audience}>${audience}</dd>
        <dt class="ob-lbl">Posts as</dt>
        <dd class="ob-kv-val mono">${item.posts_as || "—"}</dd>
        ${showWindow ? html`
          <dt class="ob-lbl">Sends</dt>
          <dd class="ob-kv-val mono">${formatCountdown(item.send_at, now)} (${formatOutboxStamp(item.send_at)})</dd>
        ` : null}
        ${item.sent_at ? html`
          <dt class="ob-lbl">Sent</dt>
          <dd class="ob-kv-val mono">
            ${formatOutboxStamp(item.sent_at)}
            ${sentHref
              ? html` · <a class="ob-link" href=${sentHref} target="_blank" rel="noopener noreferrer">${item.sent_ref || sentHref}</a>`
              : item.sent_ref ? ` · ${item.sent_ref}` : null}
          </dd>
        ` : null}
      </dl>
    </div>
  </section>`;
}

export function OutboxRedactionsBlock({ redactions = [], currentRev = null }) {
  const summary = summarizeRedactions(redactions, currentRev);
  if (!summary.length) return null;
  return html`<section class="ob-sec" aria-label="Redactions" data-outbox-redactions="">
    <div class="ob-lbl">Redactions</div>
    <div class="ob-panel ob-pad">
      ${summary.map((entry) => html`<div key=${entry.kind} class="ob-redaction-row">
        <span class="ob-redaction-mark" aria-hidden="true">■</span>
        <span class="ob-redaction-txt">${entry.label}</span>
        <span class="muted mono">replaced before send</span>
      </div>`)}
    </div>
  </section>`;
}

export function OutboxRevisionsBlock({ revisions = [], selectedRev = null, onSelectRevision = null }) {
  const list = Array.isArray(revisions)
    ? [...revisions].sort((a, b) => Number(b?.rev ?? 0) - Number(a?.rev ?? 0))
    : [];
  if (!list.length) return null;
  return html`<section class="ob-sec" aria-label="Revisions" data-outbox-revisions="">
    <div class="ob-sec-head">
      <div class="ob-lbl">Revisions</div>
      ${selectedRev != null ? html`<button type="button" class="ob-btn ghost ob-back-live" onClick=${() => onSelectRevision?.(null)}>
        Back to live
      </button>` : null}
    </div>
    <div class="ob-panel">
      ${list.map((rev) => {
        const revNum = Number(rev.rev);
        const active = selectedRev != null && Number(selectedRev) === revNum;
        return html`<button key=${revNum} type="button"
          class=${`ob-rev-row${active ? " sel" : ""}`}
          aria-pressed=${active ? "true" : "false"}
          onClick=${() => onSelectRevision?.(active ? null : revNum)}>
          <span class="ob-rev-num mono">rev ${revNum}</span>
          <span class="ob-rev-by">${rev.by || "unknown"}</span>
          ${rev.base_rev ? html`<span class="ob-rev-base mono muted">from rev ${rev.base_rev}</span>` : null}
          <span class="ob-spacer"></span>
          <span class="ob-rev-at mono muted">${formatOutboxStamp(rev.at)}</span>
        </button>`;
      })}
    </div>
  </section>`;
}
