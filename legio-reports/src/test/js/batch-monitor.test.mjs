import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = new URL("../../main/resources/io/fginc/legio/reports/ui/compute-monitor.js", import.meta.url);

async function monitor(workers) {
  const buttons = new Map();
  const h = (tag, attrs, ...items) => {
    const text = items.flat(Infinity).filter(x => x != null && x !== false).join(" ");
    if (tag === "button") buttons.set(text, attrs.onclick);
    return text;
  };
  const ui = vm.createContext({
    AbortSignal, h, num: String, shortId: String, shortJobId: String, render() {}, memberRef: (_, uuid) => uuid,
    dataTable: (titles, rows) => h("table", {}, titles, rows),
    datasetRequest: async () => ({ workers, total: workers.length })
  });
  const result = vm.runInContext(readFileSync(script, "utf8") + "\ncomputeMonitor;", ui);
  await result.refresh();
  return { buttons, show: () => result.view(new Map(), "", []) };
}

test("reports per-member rates and individual errors, including partial responses", async () => {
  const { show } = await monitor([
    { uuid: "alpha", available: true, tasks: [], batches: [
      { job: "run", indices: "77", errors: "3", indicesPerSecond: 52.3 }] },
    { uuid: "beta", available: true, tasks: [], batchAvailable: false }
  ]);
  assert.match(show(), /Compteurs indisponibles pour\s+beta/);
  assert.match(show(), /run alpha 77 52 3/);
});

test("pages the contributions and filters the selected run", async () => {
  const batches = Array.from({ length: 22 }, (_, i) =>
    ({ job: "run-" + i, indices: "12", errors: "0", indicesPerSecond: null }));
  const { buttons, show } = await monitor([{ uuid: "a", available: true, tasks: [], batches }]);
  assert.doesNotMatch(show(), /run-21/);
  buttons.get("Suivant")();
  assert.match(show(), /run-21 a 12 — 0/);
  buttons.get("run-21")();
  assert.doesNotMatch(show(), /run-20/);
});
