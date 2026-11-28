import { signal } from "./vendor-signals.js";

export const notice = signal("");
export const clientNotice = signal("");
export const browserPaired = signal(false);
export const staleWrite = signal("");
export const newCodeReady = signal(false);
let pageCode = "";
export function setPageCode(code) { pageCode = String(code || ""); newCodeReady.value = false; }
export function checkServedCode(code) {
  const served = String(code || "");
  if (pageCode && served && served !== pageCode) newCodeReady.value = true;
}
export function succeeded(label, undoable = true) { notice.value = undoable ? `${label} · u to undo` : label; }
export function failed(error) { notice.value = `Failed: ${error.message ?? error}`; }
