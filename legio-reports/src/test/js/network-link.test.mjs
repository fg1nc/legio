import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const ui = new URL("../../main/resources/io/fginc/legio/reports/ui/network.js", import.meta.url);
const context = vm.createContext({});
vm.runInContext(readFileSync(ui, "utf8"), context);
const { linkInterval } = context;
const a = { connection: 5, sampleMs: 2000, sent: 50, received: 90, requests: 2, micros: 8000 };
const b = { connection: 5, sampleMs: 4000, sent: 70, received: 170, requests: 6, micros: 18000 };

test("measure deltas per direction and keep idle latency unknown", () => {
  const d = linkInterval(a, b);
  assert.equal(d.sent, 10);
  assert.equal(d.received, 40);
  assert.equal(d.rtt, 2.5);
  assert.equal(linkInterval(a, { ...a, sampleMs: 4000 }).rtt, null);
});

test("do not span downtime, reconnects or counters that went backwards", () => {
  for (const other of [null, a, { ...b, sampleMs: 12000 }, { ...b, connection: 6 }, { ...b, sent: 10 }])
    assert.equal(linkInterval(a, other), null);
  assert.equal(linkInterval(null, b), null);
});
