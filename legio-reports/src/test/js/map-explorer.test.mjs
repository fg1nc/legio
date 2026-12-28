import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const ui = new URL("../../main/resources/io/fginc/legio/reports/ui/map-explorer.js", import.meta.url);
const json = vm.runInNewContext(readFileSync(ui, "utf8") + "\nmapJson");

test("reads shell JSON and server descriptions without inspecting inaccessible or cut entries", () => {
  const value = JSON.stringify({ order: [{ price: 42 }] });
  assert.equal(json.parse({ value }).order[0].price, 42);
  assert.equal(json.parse({ value: JSON.stringify(value) }, true).order[0].price, 42);
  for (const metadata of [{ encrypted: true }, { truncated: true }, { error: "unreadable" }]) {
    assert.equal(json.parse({ ...metadata, value }), undefined);
  }
  for (const value of ["", "not-json", "{", "null", "true", "[1", '"plain"', undefined]) {
    assert.equal(json.parse({ value }), undefined);
  }
});

test("sorts nested numeric fields, missing last in either direction, without modifying source order", () => {
  const rows = [undefined, 10, 2, 0].map(price => ({ json: { order: [{ price }] } }));
  const values = direction => json.select(rows, "order.0.price", "", direction).map(row => row.value);
  assert.deepEqual(values("asc"), [0, 2, 10, undefined]);
  assert.deepEqual(values("desc"), [10, 2, 0, undefined]);
  assert.deepEqual(values(""), [undefined, 10, 2, 0]);
  assert.ok(json.fields(rows).includes("order.0.price"));
});

test("distinguishes explicit nulls from missing and ignores properties on prototypes", () => {
  const rows = [{ json: { a: null } }, { json: { a: false } }, { json: { a: "Paris" } }, {}];
  for (const value of ["null", "FALSE", "par"]) assert.equal(json.select(rows, "a", value, "").length, 1);
  assert.equal(json.select(rows, "constructor.name", "Object", "").length, 0);
  assert.equal(json.select(rows, "toString", "", "desc")[0].value, undefined);
});

test("caps suggestions on wide and deeply nested payloads", () => {
  const jsonRow = { json: Object.fromEntries(Array.from({ length: 500 }, (_, i) => ["k" + i, true])) };
  assert.equal(json.fields([jsonRow]).length, 120);
  const deep = { json: JSON.parse('{"a":'.repeat(10000) + "0" + "}".repeat(10000)) };
  assert.equal(json.fields([deep]).length, 8);
  assert.equal(json.format(deep.json, true), "Structure trop profonde");
});
