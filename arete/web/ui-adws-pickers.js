import { openPalette, pickerModes } from "./ui-palette.js";
import { prompts as promptsMeta } from "./ui-data.js";
import { triggerGlyph } from "./ui-canvas-nodes.js";

export const ADW_PICKER_MODES = Object.freeze({
  prompts: ["Choose a prompt…", "choose"],
  roles: ["Choose a role…", "choose"],
  steps: ["Add a step…", "add"],
  triggers: ["Add a trigger…", "add"],
  pins: ["Wire to…", "wire"],
  drop: ["Add a compatible step…", "add + wire"],
});

export function registerAdwPickerModes() {
  for (const [mode, spec] of Object.entries(ADW_PICKER_MODES)) {
    if (!pickerModes[mode]) pickerModes[mode] = spec;
  }
}

registerAdwPickerModes();

function titleCase(value) {
  const s = String(value ?? "");
  return s ? s[0].toUpperCase() + s.slice(1) : "";
}

function normalizePromptKey(value) {
  return String(value ?? "").trim().split("/").filter(Boolean).pop()?.replace(/\.md$/i, "") ?? "";
}

export function promptPickerRows({ prompts = [], adwName = "", currentAdwPrompts = [], otherAdwPrompts = [] } = {}) {
  const ownSet = new Set(currentAdwPrompts.map(normalizePromptKey).filter(Boolean));
  const otherSet = new Set(otherAdwPrompts.map(normalizePromptKey).filter(Boolean));
  const rows = [
    {
      id: "none",
      title: "none",
      description: "a script step, no prompt",
      glyph: "○",
      group: "None",
      path: "",
    },
  ];
  const groupRank = { "This ADW": 0, "Other ADWs": 1, Other: 2 };
  const mapped = (Array.isArray(prompts) ? prompts : []).map((item) => {
    const key = normalizePromptKey(item.name || item.path);
    const group = ownSet.has(key) ? "This ADW" : otherSet.has(key) ? "Other ADWs" : "Other";
    const path = item.path || (item.name ? `arete/prompts/${item.name}.md` : "");
    const ver = item.version != null && item.version !== "" ? `v${String(item.version).replace(/^v/, "")}` : "";
    const parts = [item.description || "", ver].filter(Boolean);
    return {
      id: path || item.name,
      title: path || item.name,
      description: parts.join(" · "),
      glyph: "¶",
      group,
      path,
      name: item.name || key,
    };
  });
  mapped.sort((a, b) => (groupRank[a.group] ?? 9) - (groupRank[b.group] ?? 9) || a.title.localeCompare(b.title));
  rows.push(...mapped);
  return rows;
}

export function openPromptPicker({ prompts = [], adwName = "", current = "", currentAdwPrompts = [], otherAdwPrompts = [], onPick } = {}) {
  registerAdwPickerModes();
  const rows = promptPickerRows({ prompts, adwName, currentAdwPrompts, otherAdwPrompts });
  const wantedKey = normalizePromptKey(current);
  const currentRow = wantedKey
    ? rows.find((row) => row.id === current || normalizePromptKey(row.path) === wantedKey)
    : rows.find((row) => row.id === "none");
  return openPalette({
    mode: "prompts",
    rows,
    current: currentRow?.id ?? "none",
    onPick: (row) => onPick?.(row.id === "none" ? "" : (row.path || row.name || row.id)),
  });
}

export function modelPickerRows({ roles = [], defaultRole = "", defaultModel = "" } = {}) {
  const defaultDesc = defaultRole
    ? `this step's own role ${defaultRole}${defaultModel ? ` · ${defaultModel}` : ""}`
    : "this step's own role";
  const rows = [
    {
      id: "default",
      title: "Default",
      description: defaultDesc,
      glyph: "○",
      group: "Default",
      role: "",
    },
  ];
  for (const entry of Array.isArray(roles) ? roles : []) {
    const role = typeof entry === "string" ? entry : (entry.role || entry.name || entry.id || "");
    if (!role) continue;
    const model = typeof entry === "object" ? (entry.model || entry.default || "") : "";
    const about = typeof entry === "object" ? (entry.about || entry.description || "") : "";
    const descParts = [model, about].filter(Boolean);
    rows.push({
      id: role,
      title: role,
      description: descParts.join(" · ") || "routing role",
      glyph: "◆",
      group: "Roles",
      role,
    });
  }
  return rows;
}

export function openModelPicker({ roles = [], current = "", defaultRole = "", defaultModel = "", onPick } = {}) {
  registerAdwPickerModes();
  const rows = modelPickerRows({ roles, defaultRole, defaultModel });
  return openPalette({
    mode: "roles",
    rows,
    current: current || "default",
    onPick: (row) => onPick?.(row.id === "default" ? "" : (row.role || row.id)),
  });
}

export function stepPickerRows({ steps = [], typeFilter = null } = {}) {
  const filtered = (Array.isArray(steps) ? steps : []).filter((step) => {
    if (!typeFilter) return true;
    if (typeFilter.flow) return true;
    return (step.in ?? []).some((pin) => pin.type === typeFilter.type || pin.type === "any" || typeFilter.type === "any");
  });
  const rank = (kind) => kind === "agent" ? 0 : kind === "script" ? 1 : 2;
  const sorted = [...filtered].sort((a, b) => rank(a.kind) - rank(b.kind) || String(a.id).localeCompare(String(b.id)));
  return sorted.map((step) => ({
    id: step.id,
    title: step.name || titleCase(String(step.id ?? "").replace(/_/g, " ")),
    description: step.about || "",
    glyph: step.kind === "agent" ? "◆" : "▸",
    group: step.kind === "agent" ? "Agent" : "Script",
    step,
  }));
}

export function openStepPicker({ steps = [], typeFilter = null, mode = "steps", onPick } = {}) {
  registerAdwPickerModes();
  const rows = stepPickerRows({ steps, typeFilter });
  return openPalette({
    mode: mode === "drop" ? "drop" : "steps",
    rows,
    onPick: (row) => onPick?.(row.step ?? row),
  });
}

export function triggerPickerRows({ triggers = [] } = {}) {
  return (Array.isArray(triggers) ? triggers : []).map((trig) => {
    const hints = (trig.params ?? []).map((p) => p.hint ? `${p.name} (${p.hint})` : p.name).slice(0, 3).join(", ");
    return {
      id: trig.id,
      title: trig.name || titleCase(String(trig.id ?? "").replace(/-/g, " ")),
      description: [trig.kind, hints].filter(Boolean).join(" · "),
      glyph: triggerGlyph(trig.id || trig.kind),
      group: "Triggers",
      trigger: trig,
    };
  });
}

export function openTriggerPicker({ triggers = [], onPick } = {}) {
  registerAdwPickerModes();
  const rows = triggerPickerRows({ triggers });
  return openPalette({
    mode: "triggers",
    rows,
    onPick: (row) => onPick?.(row.trigger ?? row),
  });
}

export function pinPickerRows({ pins = [] } = {}) {
  return (Array.isArray(pins) ? pins : []).map((cand) => {
    const label = cand.label || `${cand.nodeId}.${cand.port}`;
    return {
      id: cand.id || `${cand.nodeId}:${cand.port}:${cand.dir || "in"}`,
      title: label,
      description: [cand.typeWord || cand.type || "", cand.dir === "out" ? "output" : "input"].filter(Boolean).join(" · "),
      glyph: cand.glyph || "○",
      group: cand.group || cand.nodeLabel || cand.nodeId || "Pins",
      candidate: cand,
    };
  });
}

export function openPinPicker({ pins = [], onPick } = {}) {
  registerAdwPickerModes();
  const rows = pinPickerRows({ pins });
  return openPalette({
    mode: "pins",
    rows,
    onPick: (row) => onPick?.(row.candidate ?? row),
  });
}

export function openNodePrompt(promptPath) {
  const clean = String(promptPath ?? "").trim();
  if (!clean) return false;
  const fullPath = clean.includes("/") ? clean : `arete/prompts/${clean.endsWith(".md") ? clean : `${clean}.md`}`;
  const hash = promptsMeta().hash(fullPath);
  if (globalThis.location) globalThis.location.hash = hash;
  return true;
}
