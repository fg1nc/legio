import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = new URL("../../main/resources/io/fginc/legio/reports/ui/cp.js", import.meta.url);

function monitor() {
  const h = (tag, attrs, ...items) => ({
    classList: { add() {} }, querySelector: () => null,
    toString: () => items.flat(Infinity).filter(Boolean).join(" ")
  });
  const ui = vm.createContext({
    AbortSignal, performance, state: { live: true }, route: () => ({ view: "cp" }),
    EVENT_LIMIT: 500, num: n => n ?? "?", h,
    page: (...items) => h("div", {}, items), dataTable: (titles, rows) => h("table", {}, titles, rows)
  });
  const cp = vm.runInContext(readFileSync(script, "utf8") + "\ncpMonitor;", ui);
  const identity = ["legio", "lite", 123];
  const key = JSON.stringify(identity);
  cp.reset(key);
  async function sample(data, events = [], clusterScope = true) {
    await cp.refresh(async url => {
      assert.equal(url, "/api/observatory/cp");
      return { data, clusterScope, events, identity, now: 10, sampledAt: 10 };
    }, key);
    return String(cp.view());
  }
  return { cp: { ...cp, view: () => String(cp.view()) }, sample, ui };
}

test("unavailable voters, an election and an empty lock list are distinct", async () => {
  const { sample, cp } = monitor();
  const data = { sources: 3, received: 2, groups: [{ name: "cp-structures", observed: false, voters: [] }] };
  assert.match(await sample(null), /indisponible/);
  assert.match(await sample(data), /Source indisponible/);
  assert.doesNotMatch(cp.view(), /Aucun leader|Aucun verrou/);
  const group = data.groups[0];
  Object.assign(group, { observed: true, term: 2, leader: null, locks: [], held: -1 });
  assert.match(await sample(data), /Aucun leader observé/);
  assert.match(cp.view(), /Quorum inconnu/);
  assert.match(cp.view(), /Couverture partielle/);
  Object.assign(group, { leader: "b", contact: "RECENT", held: 1,
    voters: [{ uuid: "b", address: "host:5702", role: "LEADER", term: 2, leader: "b" }],
    locks: [{ name: "invoices", holds: 1, waiting: 2 }] });
  assert.match(await sample(data), /Majorité contactée.*host:5702.*Verrous détenus.*invoices 1 2/);
  Object.assign(group, { held: 0, locks: [] });
  assert.match(await sample(data), /Aucun verrou détenu/);
  assert.doesNotMatch(cp.view(), /invoices/);
});

test("the page of a server does not call a voter it never asks unavailable", async () => {
  const { sample } = monitor();
  const voters = [{ uuid: "a", address: "host:1", role: "FOLLOWER", term: 2, leader: "b", commit: 4, applied: 4 },
    { uuid: "b", address: "host:2" }];
  const data = { sources: 1, received: 1, groups: [{ name: "cp-structures", observed: true, term: 2, leader: "b",
    contact: "UNKNOWN", held: -1, locks: [], voters }] };
  const server = await sample(data, [], false);
  assert.match(server, /Quorum mesuré par le leader/);
  assert.match(server, /host:2 Non interrogé  — —/);
  assert.doesNotMatch(server, /Indisponible|inconnu/);
  // The console asks every voter: a silent one is unavailable, and so is the measure of the leader.
  assert.match(await sample(data), /Quorum inconnu.*host:2 Indisponible/);
  // The leader itself, at the start of its term.
  voters[0].role = "LEADER";
  assert.match(await sample(data, [], false), /Quorum inconnu/);
});

test("elections appear once and never follow a change of source", async () => {
  const { cp, sample } = monitor();
  const election = { title: "Raft · Mandat", time: 5 };
  await sample(null, [election]);
  assert.equal(cp.merge([election, { title: "Membre détecté", time: 1 }]).length, 2);
  assert.equal(cp.merge([]).length, 1);
  cp.reset("another generation");
  assert.equal(cp.merge([]).length, 0);
});

test("Flux does not request the consensus snapshot", async () => {
  const { cp, ui } = monitor();
  ui.route = () => ({ view: "flux" });
  let calls = 0;
  await cp.refresh(async () => { calls++; }, "local");
  assert.equal(calls, 0);
});
