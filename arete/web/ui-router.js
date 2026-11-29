import { webFetch } from "./ui-request.js";
import { safeDecodeURIComponent } from "./ui-safe.js";

export const screens = ["floor", "triage", "board", "task", "run", "intake", "outbox", "prompts", "adws", "insights", "settings"];

const LEGACY_SCREENS = {
  live: () => ({ screen: "floor", path: [] }),
  runs: () => ({ screen: "run", path: [] }),
  sessions: () => ({ screen: "run", path: [] }),
  session: (parts) => ({ screen: "run", path: parts[0] ? parts : [] }),
  loops: () => ({ screen: "adws", path: [] }),
  loop: () => ({ screen: "adws", path: [] }),
  ticket: (parts) => ({ screen: "task", path: parts[0] ? parts : [] }),
  outcomes: () => ({ screen: "insights", path: [] }),
  trends: () => ({ screen: "insights", path: [] }),
  health: () => ({ screen: "settings", path: ["health"] }),
  fleet: () => ({ screen: "settings", path: ["health"] }),
  usage: () => ({ screen: "settings", path: ["about"] }),
  incidents: () => ({ screen: "triage", path: [] }),
  incident: () => ({ screen: "triage", path: [] }),
  launch: () => ({ screen: "floor", path: [], legacyAction: "launch" }),
  chat: () => ({ screen: "floor", path: [], legacyAction: "chat" }),
  ask: (parts) => ({ screen: "triage", path: [], ...(parts[0] ? { legacyAction: "ask", askId: parts[0] } : {}) }),
};

export function parse(hash) {
  const raw = String(hash ?? "").replace(/^#/, "").split("/");
  const head = raw[0];
  const parts = raw.slice(1).map((part) => safeDecodeURIComponent(part));
  let screen;
  let path;
  let extra = null;
  if (screens.includes(head)) {
    screen = head;
    path = screen === "floor" ? [] : parts;
  } else if (Object.hasOwn(LEGACY_SCREENS, head)) {
    const mapped = LEGACY_SCREENS[head](parts);
    screen = mapped.screen;
    path = mapped.path;
    if (mapped.legacyAction) {
      extra = { legacyAction: mapped.legacyAction, ...(mapped.askId ? { askId: mapped.askId } : {}) };
    }
  } else {
    screen = "floor";
    path = [];
  }
  if (screen === "settings" && !path[0]) path[0] = "health";
  const canonical = "#" + [screen, ...path.map(encodeURIComponent)].join("/");
  const active = screen === "task" ? "board" : screen === "run" ? "runs"
    : screen === "board" && path[0] === "open-work" ? "my-work" : screen;
  return extra ? { screen, path, hash: canonical, active, ...extra } : { screen, path, hash: canonical, active };
}

export async function resolveAskHash(askId, fetcher = webFetch) {
  if (!askId) return null;
  try {
    const response = await fetcher("/api/v1/inbox?kind=ask", { cache: "no-store" });
    if (!response?.ok) return null;
    const body = await response.json().catch(() => null);
    const items = Array.isArray(body?.items) ? body.items : [];
    const subject = `ask:${askId}`;
    const match = items.find((item) => item?.subject === subject);
    if (!match?.id) return null;
    const rawId = String(match.id);
    const itemId = /^TR-/i.test(rawId) ? `TR-${rawId.slice(3)}` : `TR-${rawId}`;
    return `#triage/${encodeURIComponent(itemId)}`;
  } catch {
    return null;
  }
}

export function current() {
  const route = parse(location.hash);
  if (location.hash !== route.hash) history.replaceState(null, "", route.hash);
  return route;
}

export function listen(onRoute) {
  const changed = () => onRoute(current());
  window.addEventListener("hashchange", changed);
  return () => window.removeEventListener("hashchange", changed);
}
