import { beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

/** The part of an element that installedViews uses. */
class Node {
  constructor(name) { Object.assign(this, { name, attributes: new Map(), children: [], parent: null, listeners: {} }); }
  setAttribute(name, value) { this.attributes.set(name, value); }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  get firstElementChild() { return this.children.find(c => c instanceof Node) ?? null; }
  get lastElementChild() { return this.children.findLast(c => c instanceof Node) ?? null; }
  get textContent() { return this.children.map(c => c.textContent).join(""); }
  remove() { this.parent?.children.splice(this.parent.children.indexOf(this), 1); this.parent = null; }
  insert(node, at) { node.remove?.(); node.parent = this; this.children.splice(at, 0, node); }
  append(...nodes) { for (const node of nodes) this.insert(node, this.children.length); }
  prepend(node) { this.insert(node, 0); }
  focus() { this.focused = true; }
  find(id) { return this.attributes.get("id") === id ? this : this.children.reduce((found, c) => found ?? c.find?.(id), undefined); }
}

const script = readFileSync(new URL("../../main/resources/io/fginc/legio/reports/ui/common.js", import.meta.url), "utf8")
  // A script run by node:vm has no import(): the context provides the module.
  .replace("import(prefix", "importView(prefix") + '\nconst VIEWS = ["cluster", "events"]; installedViews;';
let ui, views, fake, answers, renders;

/** An answer of the host that is not a 200. */
const refused = (status, message) => () => { throw Object.assign(new Error(message), { status }); };
const request = async path => answers[path]();
const shown = () => views.view("view-orders");
const tabs = () => vm.runInContext("VIEWS.join()", ui);

beforeEach(async () => {
  renders = 0;
  answers = {
    "/api/observatory/views": () => ({ version: 1, views: ["orders"] }),
    "/api/observatory/views/orders/status": () => ({ ready: true }),
  };
  const create = host => {
    const element = host.h("div", {}, "12 commandes");
    return fake = { section: "events", title: "Commandes", element, disposed: 0, offered: true,
      async available() { await host.request("status"); return this.offered; },
      view() { return element; }, dispose() { this.disposed++; } };
  };
  ui = vm.createContext({ Node, importView: async () => ({ create }), setTimeout, clearTimeout, render: () => renders++,
    location: { hash: "#view-orders", replace(hash) { this.hash = hash; } },
    document: { createElement: name => new Node(name), createTextNode: textContent => ({ textContent }),
      getElementById: id => shown().find(id) } });
  views = vm.runInContext(script, ui);
  await views.discover(request);
  assert.equal(tabs(), "cluster,events,view-orders");
  assert.equal(shown().textContent, "12 commandes");
});

test("a view whose service is down keeps its tab and its content, and says why", async () => {
  const shell = shown();
  for (const [failure, text] of [
    [refused(503, "Service des commandes arrêté"), "Son service ne répond pas (Service des commandes arrêté)."],
    [refused(500, "500 Server Error"), "Son service ne répond pas (500 Server Error)."],
    [() => { throw new TypeError("Failed to fetch"); }, "Connexion interrompue ou réponse illisible."]]) {
    answers["/api/observatory/views/orders/status"] = failure;
    renders = 0;
    await views.discover(request);
    assert.equal(renders, 1);
    assert.equal(tabs(), "cluster,events,view-orders");
    assert.equal(shown(), shell, "the element shown stays, with its focus");
    assert.equal(shell.textContent, "Commandes indisponible. " + text + " Nouvel essai toutes les 30 s. Réessayer12 commandes");
    assert.equal(fake.disposed, 0);
    await views.discover(request);
    assert.equal(renders, 1, "nothing new to draw");
  }
  answers["/api/observatory/views/orders/status"] = () => ({ ready: true });
  await views.discover(request);
  assert.equal(shown(), shell);
  assert.equal(shell.textContent, "12 commandes");
});

test("the button asks again at once", async () => {
  answers["/api/observatory/views/orders/status"] = refused(503, "503 Service Unavailable");
  await views.discover(request);
  const button = shown().find("retry-view");
  const again = button.listeners.click({ target: button });
  assert.equal(button.disabled, true);
  await again;
  assert.equal(button.disabled, false);
  assert.ok(button.focused);
  answers["/api/observatory/views/orders/status"] = () => ({ ready: true });
  await button.listeners.click({ target: button });
  assert.equal(shown().textContent, "12 commandes");
});

test("a refused view keeps its tab without what it had read", async () => {
  answers["/api/observatory/views/orders/status"] = refused(403, "Droit de lecture requis");
  await views.discover(request);
  assert.equal(tabs(), "cluster,events,view-orders");
  assert.match(shown().textContent, /Accès refusé \(Droit de lecture requis\)\. Vérifiez vos droits\./);
  assert.doesNotMatch(shown().textContent, /12 commandes/);
  assert.equal(shown(), shown(), "the same element at each refresh");
  answers["/api/observatory/views/orders/status"] = () => ({ ready: true });
  await views.discover(request);
  assert.equal(shown().textContent, "12 commandes");
});

test("a list of views that cannot be read removes nothing", async () => {
  answers["/api/observatory/views"] = refused(503, "503 Service Unavailable");
  await views.discover(request);
  assert.equal(tabs(), "cluster,events,view-orders");
  assert.match(shown().textContent, /Commandes indisponible\..*12 commandes/);
});

test("a view that is no longer installed or offered loses its tab", async () => {
  for (const gone of [
    () => { answers["/api/observatory/views"] = refused(404, "404 Not Found"); },
    () => { answers["/api/observatory/views"] = () => ({ version: 1, views: [] }); },
    () => { fake.offered = false; }]) {
    const found = answers["/api/observatory/views"], before = fake.disposed;
    ui.location.hash = "#view-orders";
    gone();
    await views.discover(request);
    assert.equal(tabs(), "cluster,events");
    assert.equal(fake.disposed, before + 1);
    assert.equal(ui.location.hash, "#events");
    answers["/api/observatory/views"] = found;
    fake.offered = true;
    await views.discover(request);
    assert.equal(tabs(), "cluster,events,view-orders");
  }
});

test("a view whose service is down when the page opens has its tab too", async () => {
  const opened = vm.runInContext(script, vm.createContext({ ...ui }));
  answers["/api/observatory/views/orders/status"] = refused(503, "Service des commandes arrêté");
  await opened.discover(request);
  assert.ok(opened.has("view-orders"));
  assert.match(opened.view("view-orders").textContent, /Son service ne répond pas \(Service des commandes arrêté\)/);
  assert.doesNotMatch(opened.view("view-orders").textContent, /12 commandes/);
});

test("a silent service does not hold the others back", { timeout: 5000 }, async () => {
  ui.setTimeout = callback => setTimeout(callback, 0);
  answers["/api/observatory/views/orders/status"] = () => new Promise(() => {});
  await views.discover(request);
  assert.match(shown().textContent, /Aucune réponse en 10 s\./);
});
