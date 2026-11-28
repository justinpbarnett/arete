// #978 was observed after release. Replay the user's chat switch while B's fetch is outstanding.
import { existsSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import vm from "node:vm";

const candidate = process.argv[2];
const classicPath = resolve(candidate, "arete/web/console.js");
if (existsSync(classicPath)) {
  const elements = new Map();
  function element(id) {
    if (!elements.has(id)) elements.set(id, {value: "", hidden: false, disabled: false});
    return elements.get(id);
  }
  const page = vm.createContext({
    document: {getElementById: element}, matchMedia: () => ({matches: false}),
    putBackConsoleScroll: () => {}, money: () => "$0", quiet: () => "", fill: () => {}, clock: () => "", withFigures: x => x,
  });
  vm.runInContext(readFileSync(classicPath, "utf8"), page);
  vm.runInContext(`
    switchChat(1);
    drawChat({id:1, draft:{chat:1,title:"A",body:"A"}, messages:[], sessions:{sessions:[]}});
  `, page);
  const initiallyEnabled = !element("draft-file").disabled && !element("draft-drop").disabled;
  vm.runInContext("switchChat(2)", page);
  const held = element("draft-file").disabled && element("draft-drop").disabled;
  vm.runInContext('drawChat({id:1,draft:{chat:1,title:"A",body:"A"},messages:[],sessions:{sessions:[]}})', page);
  const staleIgnored = element("draft-file").disabled && element("draft-drop").disabled;
  vm.runInContext('drawChat({id:2,draft:{chat:2,title:"B",body:"B"},messages:[],sessions:{sessions:[]}})', page);
  const resumed = !element("draft-file").disabled && !element("draft-drop").disabled && element("draft-title").textContent === "B";
  console.log(JSON.stringify({pass:initiallyEnabled && held && staleIgnored && resumed, initiallyEnabled, held, staleIgnored, resumed}));
} else {
  const uiConsole = await import(pathToFileURL(resolve(candidate, "arete/web/ui-console.js")).href);
  const pending = [];
  const chatsPayload = { chats: [{ id: 1 }, { id: 2 }], projects: [] };
  globalThis.fetch = (url) => {
    const target = String(url);
    if (target === "/api/chats") return Promise.resolve(Response.json(chatsPayload));
    return new Promise((res) => pending.push({ target, resolve: res }));
  };
  uiConsole.consoleOpen.value = true;
  uiConsole.switchChat(1);
  const p1 = uiConsole.pollChat();
  while (!pending.length) await new Promise((r) => setTimeout(r, 0));
  pending.shift().resolve(Response.json({ id: 1, draft: { chat: 1, title: "A", body: "A", fingerprint: "a".repeat(64) }, messages: [], sessions: { sessions: [] } }));
  await p1;
  const initiallyEnabled = uiConsole.consoleState.value.chat?.draft?.title === "A" && !uiConsole.consoleState.value.draftBusy;

  const pStale = uiConsole.pollChat();
  while (!pending.length) await new Promise((r) => setTimeout(r, 0));
  const staleFetch = pending.shift();

  uiConsole.switchChat(2);
  const held = uiConsole.consoleState.value.chat === null;

  staleFetch.resolve(Response.json({ id: 1, draft: { chat: 1, title: "A", body: "A", fingerprint: "a".repeat(64) }, messages: [], sessions: { sessions: [] } }));
  await pStale;
  const staleIgnored = uiConsole.consoleState.value.chat === null && uiConsole.consoleState.value.openChat === 2;

  const p2 = uiConsole.pollChat();
  while (!pending.length) await new Promise((r) => setTimeout(r, 0));
  pending.shift().resolve(Response.json({ id: 2, draft: { chat: 2, title: "B", body: "B", fingerprint: "b".repeat(64) }, messages: [], sessions: { sessions: [] } }));
  await p2;
  const resumed = uiConsole.consoleState.value.chat?.draft?.title === "B" && !uiConsole.consoleState.value.draftBusy;
  uiConsole.closeConsole();
  console.log(JSON.stringify({pass:initiallyEnabled && held && staleIgnored && resumed, initiallyEnabled, held, staleIgnored, resumed}));
  process.exit(0);
}
