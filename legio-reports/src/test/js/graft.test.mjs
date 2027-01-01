import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

/** The part of an element that graft() uses. moves counts how often it left its parent. */
class Element {
  constructor(localName, attributes, children) {
    Object.assign(this, { localName, attributes: new Map(Object.entries(attributes)), childNodes: [], parentNode: null, moves: 0 });
    this.replaceChildren(...children);
    if (localName === "input") Object.assign(this, { value: attributes.value ?? "", selectionStart: 0 });
    if (localName === "select") this.value = children.find(c => c.attributes.has("selected"))?.attributes.get("value");
  }
  get id() { return this.attributes.get("id") ?? ""; }
  get innerHTML() { return JSON.stringify(this.childNodes.map(c => [c.localName, ...c.attributes])); }
  getAttributeNames() { return [...this.attributes.keys()]; }
  hasAttribute(name) { return this.attributes.has(name); }
  getAttribute(name) { return this.attributes.get(name) ?? null; }
  setAttribute(name, value) { this.attributes.set(name, value); }
  removeAttribute(name) { this.attributes.delete(name); }
  setSelectionRange(start) { this.selectionStart = start; }
  matches() { return ["input", "select"].includes(this.localName) && this.getAttribute("type") !== "checkbox"; }
  contains(other) { return other === this || this.childNodes.some(c => c.contains(other)); }
  querySelector(selector) {
    for (const c of this.childNodes) {
      const found = "#" + c.id === selector ? c : c.querySelector(selector);
      if (found) return found;
    }
    return null;
  }
  remove() {
    if (!this.parentNode) return;
    this.parentNode.childNodes.splice(this.parentNode.childNodes.indexOf(this), 1);
    this.parentNode = null;
    this.moves++;
  }
  insert(nodes, at) {
    for (const node of nodes) node.remove();
    this.childNodes.splice(at(), 0, ...nodes);
    for (const node of nodes) node.parentNode = this;
  }
  before(...nodes) { this.parentNode.insert(nodes, () => this.parentNode.childNodes.indexOf(this)); }
  after(...nodes) { this.parentNode.insert(nodes, () => this.parentNode.childNodes.indexOf(this) + 1); }
  replaceChildren(...nodes) {
    for (const child of [...this.childNodes]) child.remove();
    this.insert(nodes, () => 0);
  }
}
const el = (name, attributes = {}, ...children) => new Element(name, attributes, children);
const names = node => node.childNodes.map(c => c.id || c.localName).join(",");

const document = { activeElement: null };
const script = new URL("../../main/resources/io/fginc/legio/reports/ui/common.js", import.meta.url);
const graft = vm.runInContext(readFileSync(script, "utf8") + "\ngraft;", vm.createContext({ document, CSS: { escape: String } }));

function view(field, count) {
  return el("div", { class: "page v" + count }, el("h1", { id: "title" + count }),
    el("div", {}, ...Array.from({ length: count }, (_, i) => el("a", { id: "link" + i })), field, el("button", { id: "go" + count })));
}

test("the field in use never leaves the page while everything around it is replaced", () => {
  const field = el("input", { id: "search", value: "" }), shown = view(field, 1);
  document.activeElement = field;
  Object.assign(field, { value: "abc", selectionStart: 1, moves: 0 });
  assert.equal(graft(shown, view(el("input", { id: "search", value: "abc", disabled: "" }), 2)), shown);
  assert.equal(field.moves, 0);
  assert.equal(field.value + field.selectionStart, "abc1");
  assert.ok(field.hasAttribute("disabled"));
  assert.equal(shown.getAttribute("class"), "page v2");
  assert.equal(names(shown), "title2,div");
  assert.equal(names(shown.childNodes[1]), "link0,link1,search,go2");
  // The page corrected the text: partition numbers hold digits only.
  graft(shown, view(el("input", { id: "search", value: "bc" }), 0));
  assert.equal(field.value + field.selectionStart, "bc1");
  assert.equal(names(shown.childNodes[1]), "search,go0");
});

test("an open list is touched only when its choices change", () => {
  const list = (...members) => el("select", { id: "member" }, ...members.map((value, i) =>
    el("option", i ? { value } : { value, selected: "" })));
  const field = list("a", "b"), option = field.childNodes[0], shown = view(field, 1);
  document.activeElement = field;
  field.moves = 0;
  assert.equal(graft(shown, view(list("a", "b"), 1)), shown);
  assert.equal(field.childNodes[0], option);
  graft(shown, view(list("a"), 1));
  assert.equal(field.childNodes.length, 1);
  assert.equal(field.value, "a");
  assert.equal(field.moves, 0);
});

test("the new page is shown as it is without the same field at the same place", () => {
  const field = el("input", { id: "search" }), shown = view(field, 1);
  const next = view(el("input", { id: "search" }), 1);
  document.activeElement = el("input", { id: "search" });
  assert.equal(graft(shown, next), next, "focus elsewhere");
  document.activeElement = field;
  assert.equal(graft(undefined, next), next, "nothing shown yet");
  assert.equal(graft(shown, null), null, "panel closed");
  for (const other of [view(el("input", { id: "other" }), 1), view(el("label", {}, el("input", { id: "search" })), 1),
    el("div", {}, el("input", { id: "search" }))]) assert.equal(graft(shown, other), other);
  assert.equal(names(shown.childNodes[1]), "link0,search,go1", "the page shown is untouched");
});
