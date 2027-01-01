import { beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

class Node {
  constructor(name) { Object.assign(this, { name, attributes: new Map(), children: [], listeners: {} }); }
  setAttribute(name, value) { this.attributes.set(name, value); }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  append(...nodes) { this.children.push(...nodes); }
  get textContent() { return this.children.map(c => c.textContent).join(""); }
  set textContent(text) { this.children = [{ textContent: text }]; }
  all(name) { return [...this.name === name ? [this] : [], ...this.children.flatMap(c => c.all?.(name) ?? [])]; }
}

const read = name => readFileSync(new URL("../../main/resources/io/fginc/legio/reports/ui/" + name, import.meta.url), "utf8");
const script = read("common.js").replace("import(prefix", "importView(prefix") + "\n" + read("about.js")
  + '\nconst VIEWS = ["cluster", "events", "about"]; ({ aboutPage, installedViews, markSection });';
const BUILD = { built: "2027-01-01T09:20:41Z", nativeExecutable: false, java: "25.0.1", vendor: "Eclipse Adoptium",
  system: "Linux aarch64", links: [["Documentation", "https://docs.getlegio.dev/"]] };
let ui, answers, about, copied, menu;
const request = async path => answers[path]();
const lines = page => page.all("dl")[0].children.map(line => line.children.map(c => c.textContent).join(" : "));
/** The page once what it asked for has answered. */
const shown = async () => { ui.aboutPage.view(request); await new Promise(setImmediate); return ui.aboutPage.view(request); };

beforeEach(() => {
  about = () => null;
  copied = [];
  menu = ["#cluster", "#about"].map(hash => ({ hash, current: false,
    setAttribute() { this.current = true; }, removeAttribute() { this.current = false; } }));
  answers = { "/api/observatory/about": () => BUILD,
    "/api/observatory/views": () => ({ version: 1, views: ["orders"] }) };
  ui = vm.runInContext(script, vm.createContext({ Node, setTimeout: (...args) => setTimeout(...args).unref(), clearTimeout, render() {}, location: { hash: "#about" },
    state: { info: { cluster: "shop", version: "0.11.0", members: [{ state: "ALIVE" }, { state: "ALIVE" }, { state: "DEAD" }] } },
    navigator: { clipboard: { writeText: async text => { copied.push(text); } } },
    importView: async () => ({ create: () => ({ section: "events", title: "Commandes", view() {}, about: () => about() }) }),
    document: { createElement: name => new Node(name), createTextNode: textContent => ({ textContent }), querySelectorAll: () => menu } }));
});

test("the Community page gives the version, the build, the runtime and the cluster", async () => {
  assert.equal(ui.aboutPage.view(request).textContent, "À proposChargement…");
  await ui.installedViews.discover(request);
  const page = await shown();
  assert.equal(page.all("h1")[0].textContent, "Legio Community");
  assert.equal(page.all("img")[0].attributes.get("src"), "/ui/legionnaire.png");
  assert.deepEqual(lines(page), ["Date : 1 janvier 2027", "Exécution : JVM, Java 25.0.1 (Eclipse Adoptium)",
    "Système : Linux aarch64", "Cluster : shop, 2 membres", "Licence : Apache 2.0"]);
  assert.equal(page.all("a")[0].attributes.get("href"), "https://docs.getlegio.dev/");
  assert.equal(ui.aboutPage.view(request), page, "the same element while nothing changes");
  const button = page.all("button")[0];
  await button.listeners.click({ currentTarget: button });
  assert.match(copied[0], /^Legio Community 0\.11\.0\nDate : 1 janvier 2027\n/);
  assert.equal(button.textContent, "Copié");
});

test("an installed view names its edition, its picture and its own lines", async () => {
  about = () => ({ name: "Legio Orders", version: "2.0.0", built: "2026-12-31T12:00:00Z", image: "mosaic",
    facts: [["Licence", "Active"], ["Nœuds", 3]],
    links: [["Aide", "https://example.com/"], ["Droits", "#view-orders/droits"], ["Piège", "javascript:alert(1)"]] });
  await ui.installedViews.discover(request);
  const page = await shown();
  assert.equal(page.all("h1")[0].textContent, "Legio Orders");
  assert.equal(page.all("img")[0].attributes.get("src"), "/api/observatory/views/orders/mosaic");
  assert.deepEqual(lines(page), ["Construit sur : Legio Community 0.11.0", "Date : 31 décembre 2026",
    "Exécution : JVM, Java 25.0.1 (Eclipse Adoptium)", "Système : Linux aarch64", "Cluster : shop, 2 membres", "Licence : Active"]);
  assert.deepEqual(page.all("a").map(a => [a.textContent, a.attributes.get("target")]), [["Aide", "_blank"], ["Droits", undefined]]);
});

test("a picture outside the path of the view and a failing about() are ignored", async () => {
  about = () => ({ name: "Legio Orders", version: "2.0.0", image: "../../other" });
  await ui.installedViews.discover(request);
  assert.equal((await shown()).all("img")[0].attributes.get("src"), "/ui/legionnaire.png");
  about = () => { throw new Error(); };
  assert.equal((await shown()).all("h1")[0].textContent, "Legio Community");
});

test("the page stays readable when the build cannot be read", async () => {
  answers["/api/observatory/about"] = () => { throw new Error("503"); };
  await ui.installedViews.discover(request);
  assert.deepEqual(lines(await shown()), ["Cluster : shop, 2 membres", "Licence : Apache 2.0"]);
});

test("the foot of the menu is marked, and no section is", () => {
  ui.markSection();
  assert.deepEqual(menu.map(a => a.current), [false, true]);
});
