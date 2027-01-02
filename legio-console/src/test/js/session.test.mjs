import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = name => readFileSync(new URL("../../main/resources/io/fginc/legio/console/" + name, import.meta.url), "utf8");

test("the trust registry uses the same French title in the browser and on the page", () => {
  const page = script("trust/index.html");
  assert.ok(page.includes("<title>Nœuds autorisés · Legio</title>"));
  assert.ok(page.includes("<h1>Nœuds autorisés</h1>"));
});

test("a broken event stream can reconnect, but a rejected session tells the user how to reopen it", async () => {
  const handlers = {}, nodes = {}, notices = [];
  let closed = false, status = 503;
  const ui = vm.createContext({
    AbortSignal, window: { addEventListener() {} }, setInterval() {}, createNetworkView() {},
    installedViews: { discover() {} }, rolling: { refresh() {} }, durableBatches: {}, workflowMonitor: {},
    route: () => ({ view: "cluster" }), loading() {}, observatory: { mount() {}, header() {} },
    h: (_, attrs, content) => ({ attrs, content }),
    document: {
      querySelector: name => name === ".column" ? { prepend: el => notices.push(el) } : { content: "session" },
      getElementById: id => nodes[id] ??= { classList: { toggle() {} }, addEventListener() {} }
    },
    EventSource: class {
      addEventListener(name, action) { handlers[name] = action; }
      close() { closed = true; }
    },
    fetch: async (url, options) => {
      if (url === "/api/trusted-nodes") return { ok: true, json: () => ({ status: "UNCONFIGURED" }) };
      assert.equal(url, "/api/observatory/views");
      assert.equal(options.headers["X-Legio-Token"], "session");
      return { status, ok: false, json: () => null };
    }
  });
  vm.runInContext(script("ui/console.js"), ui);
  await handlers.error();
  assert.equal(closed, false);
  assert.equal(nodes["live-label"].textContent, "Reconnexion…");
  handlers.open();
  assert.equal(nodes["live-label"].textContent, "En direct");
  status = 401;
  await handlers.error();
  assert.equal(closed, true);
  assert.equal(nodes["live-label"].textContent, "Session expirée");
  assert.equal(notices[0].attrs.role, "alert");
  assert.match(notices[0].content, /ouvrez l’adresse affichée par legio-console/);
});

test("a trust decision interrupts a pending refresh and reports a refusal", async () => {
  const calls = [], alerts = [], field = {}, notice = { hidden: true };
  const dialog = { querySelector: () => field, showModal() {} };
  const ui = vm.createContext({
    AbortController, AbortSignal, location: {}, window: { alert: text => alerts.push(text) },
    localStorage: { getItem() {} }, sessionStorage: { getItem() {} }, setTimeout() {}, clearTimeout() {},
    document: { documentElement: { dataset: {} },
      querySelector: selector => ({ dialog, select: {}, "[role=alert]": notice })[selector] },
    fetch: (url, options) => new Promise(resolve => calls.push({ url, options, resolve }))
  });
  vm.runInContext(script("trust/trust.js"), ui);
  ui.decide("approve", "node-1", "hash");
  dialog.returnValue = "confirm";
  const action = dialog.onclose();
  assert.equal(calls[0].options.signal.aborted, true);
  assert.equal(calls[1].url, "/admin/approve");
  assert.equal(calls[1].options.method, "POST");
  assert.equal(calls[1].options.body, "node-1\thash");
  calls[1].resolve({ ok: false });
  await action;
  assert.match(alerts[0], /Décision non confirmée/);
  assert.equal(calls[2].url, "/admin/nodes");
  calls[0].resolve({ ok: false });
  await new Promise(setImmediate);
  assert.equal(notice.hidden, true, "the cancelled request cannot replace the decision result");
});
