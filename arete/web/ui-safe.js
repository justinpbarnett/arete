const CONTROL_OR_SPACE = /[\u0000-\u0020\u007f-\u009f\s]/;
const CONTROL_CHARS = /[\u0000-\u001f\u007f-\u009f]/;
const UNSAFE_KEYS = new Set(["__proto__", "constructor", "prototype"]);

export function safeExternalUrl(url, { protocols = ["https:", "http:"] } = {}) {
  if (typeof url !== "string" || !url || CONTROL_OR_SPACE.test(url)) return undefined;
  if (url.startsWith("//") || url.startsWith("\\\\")) return undefined;
  try {
    const parsed = new URL(url);
    if (!protocols.includes(parsed.protocol)) return undefined;
    if (!parsed.hostname) return undefined;
    if (parsed.username || parsed.password) return undefined;
    return parsed.href;
  } catch {
    return undefined;
  }
}

export function safeHttpsUrl(url) {
  return safeExternalUrl(url, { protocols: ["https:"] }) ?? null;
}

export function safeHashPath(hash, fallback = undefined) {
  if (typeof hash !== "string") return fallback;
  const trimmed = hash.trim();
  if (!trimmed || CONTROL_CHARS.test(trimmed)) return fallback;
  const normalized = trimmed.startsWith("/#") ? trimmed.slice(1) : trimmed;
  if (!normalized.startsWith("#")) return fallback;
  if (/^#(?:\/\/|\\\\)/.test(normalized)) return fallback;
  return normalized;
}

export function replaceHash(hash) {
  const safe = safeHashPath(hash);
  if (safe && typeof location !== "undefined") location.replace(safe);
  return safe;
}

export function safeHref(href, { allowHash = true, allowSameOriginPath = false, protocols = ["https:", "http:"] } = {}) {
  if (typeof href !== "string") return undefined;
  const trimmed = href.trim();
  if (!trimmed || CONTROL_CHARS.test(trimmed)) return undefined;
  if (allowHash && (trimmed.startsWith("#") || trimmed.startsWith("/#"))) {
    return safeHashPath(trimmed);
  }
  if (allowSameOriginPath && trimmed.startsWith("/") && !trimmed.startsWith("//") && !trimmed.startsWith("/\\") && !CONTROL_OR_SPACE.test(trimmed)) {
    return trimmed;
  }
  return safeExternalUrl(href, { protocols });
}

export function safeDecodeURIComponent(value) {
  try {
    return decodeURIComponent(String(value ?? ""));
  } catch {
    return String(value ?? "");
  }
}

export function isSafeKey(key) {
  return typeof key === "string" && key.length > 0 && !UNSAFE_KEYS.has(key);
}

export function safeSetProp(target, key, value) {
  if (!target || typeof target !== "object" || !isSafeKey(key)) return false;
  target[key] = value;
  return true;
}

export function safeDict(source = null) {
  const out = Object.create(null);
  if (source && typeof source === "object" && !Array.isArray(source)) {
    for (const [key, value] of Object.entries(source)) {
      if (isSafeKey(key)) out[key] = value;
    }
  }
  return out;
}

export function stripUnsafeKeys(value, depth = 0) {
  if (depth > 32 || !value || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map((item) => stripUnsafeKeys(item, depth + 1));
  const out = {};
  for (const [key, entry] of Object.entries(value)) {
    if (isSafeKey(key)) out[key] = stripUnsafeKeys(entry, depth + 1);
  }
  return out;
}

export function finiteNumber(value, fallback = 0) {
  const num = typeof value === "number" ? value : Number(value);
  return Number.isFinite(num) ? num : fallback;
}

export function clampFiniteInt(value, fallback, min, max) {
  const num = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(num)) return fallback;
  return Math.max(min, Math.min(max, Math.floor(num)));
}
