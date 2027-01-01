import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = new URL("../../main/resources/io/fginc/legio/reports/ui/durable-batches.js", import.meta.url);
const running = { id: "cloture", state: "RUNNING", owner: "b", attempt: 2, count: 1000, saved: 600, unsaved: 180,
  failed: 12, redone: 436, written: 0, savedAt: Date.now() - 2000, output: "resultats" };
const safe = { margin: "PROTECTED", copies: 2, incomplete: 0, voters: 3, machines: 3, absent: [] };

async function monitor(batches, protection) {
  let failing = false;
  const h = (tag, attrs, ...items) => items.flat(Infinity).filter(x => x != null && x !== false).join("");
  const ui = vm.createContext({
    AbortSignal, h, num: String, render() {}, location: {}, memberRef: (_, uuid) => uuid, memberLabel: m => m.host,
    progress: (done, total) => `${done}/${total}`,
    dataTable: (titles, rows) => h("table", {}, rows.join("\n")),
    datasetRequest: async () => { if (failing) throw new Error("down"); return { batches, protection }; }
  });
  const result = vm.runInContext(readFileSync(script, "utf8") + "\ndurableBatches;", ui);
  await result.refresh();
  return {
    show: id => [result.view(new Map([["c", { host: "machine-c" }]]), id)].flat(Infinity).filter(Boolean).join("\n"),
    fail: () => { failing = true; return result.refresh(); }
  };
}

test("separates what is on disk from what a stop would cost", async () => {
  const { show } = await monitor([running], safe);
  assert.match(show(), /600 enregistrés sur deux disques180 calculés, pas encore enregistrés220 à calculer/);
  assert.match(show(), /Si tout s’arrête maintenant : 180 indices à recalculer, aucun résultat enregistré perdu/);
  assert.match(show(), /12, gardés avec leur erreur.*436 au plus/);
  assert.match(show(), /il y a 2 s/);
  assert.match(show(), /Protégé/);
  assert.doesNotMatch(show(), /ne répond plus/);
});

test("names the machine that is missing, and says when the batches wait", async () => {
  const less = await monitor([running], { ...safe, margin: "NO_MARGIN", machines: 2, absent: ["c"] });
  assert.match(less.show(), /La machine c \(machine-c\) ne répond plus\. Les lots continuent\./);
  assert.match(less.show(), /Sans marge/);
  const waiting = await monitor([running], { ...safe, margin: "WAITING", machines: 1, absent: ["c", "d"] });
  assert.match((await monitor([{ ...running, state: "SUSPENDED" }], safe)).show(), /clotureEn attente/);
  assert.match(waiting.show(), /Les machines c \(machine-c\) et d ne répondent plus\. Les lots attendent/);
});

test("says that a count is unknown when its member does not answer", async () => {
  const { show } = await monitor([{ ...running, unsaved: -1, written: -1 }], safe);
  assert.match(show(), /\? calculés/);
  assert.match(show(), /recalculer inconnus/);
});

test("a finished batch has nothing at risk", async () => {
  const done = { ...running, id: "fini", state: "SUCCEEDED", owner: null, saved: 1000, unsaved: 0, written: 1000 };
  const { show } = await monitor([done, running], { ...safe, margin: "NO_MARGIN", absent: ["c"] });
  assert.ok(show().indexOf("cloture") < show().indexOf("fini"));
  assert.doesNotMatch(show("fini"), /Si tout s’arrête/);
  assert.match(show("fini"), /1000 sur 1000/);
  assert.match(show("autre"), /Le lot autre n’existe pas/);
  assert.doesNotMatch((await monitor([done], { ...safe, margin: "NO_MARGIN", absent: ["c"] })).show(), /ne répond plus/);
});

test("keeps the last figures when the member stops answering", async () => {
  const { show, fail } = await monitor([running], safe);
  await fail();
  assert.match(show(), /derniers reçus/);
  assert.match(show(), /600 enregistrés/);
});

test("a slow batch refresh does not start a second request and a failure releases the guard", async () => {
  const calls = [];
  const ui = vm.createContext({ AbortSignal, datasetRequest: () => new Promise((resolve, reject) => calls.push({ resolve, reject })) });
  const control = vm.runInContext(readFileSync(script, "utf8") + "\ndurableBatches;", ui);
  const first = control.refresh(), repeat = control.refresh();
  assert.equal(calls.length, 1);
  calls[0].reject(new Error("offline"));
  await Promise.all([first, repeat]);
  const next = control.refresh();
  assert.equal(calls.length, 2);
  calls[1].resolve({ batches: [] });
  await next;
});
