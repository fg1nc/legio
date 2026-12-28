import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const ui = new URL("../../main/resources/io/fginc/legio/reports/ui/common.js", import.meta.url);
const context = vm.createContext({});
vm.runInContext(readFileSync(ui, "utf8"), context);

function sample() {
  const members = ["a", "b", "c"].map(uuid => ({ uuid, state: "ALIVE", storage: {} }));
  const partitions = [["a", "b"], ["b"], ["b", "c"], ["a", "c"]].map((replicas, id) => ({
    id, replicas, copies: replicas.map(member => ({ member, state: "ACTIVE" }))
  }));
  partitions[2].copies[1].state = "SYNCING";
  return { members, partitions, backupCount: 1, partitionsAtRisk: 2, migrations: [{partition: 2, target: "c"}] };
}

function grid(info, query, member) {
  return context.partitionGrid(info, new Map(info.members.map(m => [m.uuid, m])), member, new URLSearchParams(query));
}

test("filters intersect and recompute on refresh, including SYNCING and missing backups", () => {
  const info = sample();
  const ids = (q, m) => grid(info, q, m).visible.map(p => p.id);
  assert.deepEqual(ids("risk"), [1, 2]);
  assert.deepEqual(ids("risk&moving", "b"), [2]);
  assert.deepEqual(ids("risk&moving", "a"), []);
  assert.deepEqual(ids("id=0"), [0]);
  assert.deepEqual(ids("id=1&risk", "b"), [1]);
  assert.equal(grid(info, "").moving.get(2).size, 1);
  info.migrations = [];
  assert.deepEqual(ids("moving"), [2]);
  info.partitions[2].copies[1].state = "ACTIVE";
  info.partitionsAtRisk = 1;
  assert.deepEqual(ids("moving"), []);
  assert.deepEqual(ids(""), [0, 1, 2, 3]);
});

test("a primary change links to current partitions and tolerates missing historic ids", () => {
  const link = context.partitionLink("", new URLSearchParams({changed: "0,2,9"}));
  const [route, member, query] = link.split("/").map(decodeURIComponent);
  assert.equal(route, "#partitions");
  assert.deepEqual(grid(sample(), query, member).visible.map(p => p.id), [0, 2]);
  assert.deepEqual(grid(sample(), query + "&moving").visible.map(p => p.id), [2]);
});

test("distinguish unpolled peers from unreachable peers, including insufficient nodes", () => {
  const info = sample();
  info.members[0].storage = null;
  assert.deepEqual([...grid(info, "").risk], [1, 2]);
  info.partitionsAtRisk = 4;
  assert.equal(grid(info, "").risk.size, 4);
  info.members = info.members.slice(1, 2);
  assert.equal(grid(info, "").risk.size, 4);
});
