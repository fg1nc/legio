import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const context = vm.createContext({ window: { addEventListener() {} } });
for (const file of ["network", "flow"]) {
  const ui = new URL("../../main/resources/io/fginc/legio/reports/ui/" + file + ".js", import.meta.url);
  vm.runInContext(readFileSync(ui, "utf8"), context);
}
const { flowRates, keyDeltas } = context;
const a = { connection: 2, sampleMs: 2000, sent: 50, received: 90, requests: 2, micros: 8000 };
const b = { ...a, sampleMs: 4000, sent: 70, received: 170, requests: 6, micros: 18000 };

test("count request and response bytes in their physical direction", () => {
  const idle = { connection: 0 };
  const rates = flowRates({ forward: a, reverse: idle }, { forward: b, reverse: idle });
  assert.equal(rates.out, 10);
  assert.equal(rates.back, 40);
  assert.equal(flowRates({ forward: a, reverse: a }, { forward: b, reverse: b }).out, 50);
  assert.equal(flowRates(null, { forward: b, reverse: b }), null);
  assert.equal(flowRates({ forward: a, reverse: idle }, { forward: b, reverse: null }), null);
  assert.equal(flowRates({ forward: a, reverse: idle }, { forward: b, reverse: b }), null);
});

test("never report artificial operations on promotion, restart, lease expiry or a missing sample", () => {
  const sample = { uuid: "a", generation: 1, series: 2, reads: 4, writes: 1, backups: 0 };
  const start = { partition: 3, replicas: ["a", "b"], samples: [sample] };
  const end = { ...start, samples: [{ ...sample, reads: 12, writes: 3 }] };
  assert.equal(keyDeltas(start, end).get("a").reads, 8);
  assert.equal(keyDeltas(start, end).get("a").writes, 2);
  for (const other of [null, { ...start, partition: 9 }, { ...start, replicas: ["b", "a"] },
    { ...start, samples: [] }, { ...start, samples: [{ ...sample, series: 3 }] },
    { ...start, samples: [{ ...sample, generation: 2 }] }, end]) {
    assert.equal(keyDeltas(other, start).size, 0);
  }
});
