import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = new URL("../../main/resources/io/fginc/legio/reports/ui/event-log.js", import.meta.url);
const ui = vm.createContext({ document: { addEventListener() {} } });
const log = vm.runInContext(readFileSync(script, "utf8")
  + "\n({ eventKind, indexEvents, filterEvents, eventBuckets, eventLine, EVENT_LIMIT });", ui);
const none = { q: "", level: new Set(), source: "", span: 0, from: null, to: null };
const kind = (title, detail) => { const k = log.eventKind({ title, detail }); return k.source + "/" + k.level; };

test("the level follows the state an event ends in", () => {
  assert.equal(kind("État du membre", "h:1 · ALIVE → SUSPECT"), "members/warn");
  assert.equal(kind("État du membre", "h:1 · SUSPECT → DEAD"), "members/bad");
  assert.equal(kind("État du membre", "h:1 · SUSPECT → ALIVE"), "members/ok");
  assert.equal(kind("Redondance", "SAFE → AT_RISK"), "redundancy/warn");
  assert.equal(kind("Redondance", "AT_RISK → SAFE"), "redundancy/ok");
  assert.equal(kind("Raft · Leader", "cp · a → aucun leader observé"), "raft/warn");
  assert.equal(kind("Raft · Leader", "cp · aucun leader observé → a"), "raft/info");
  assert.equal(kind("Titre inconnu", undefined), "other/info");
});

test("every title the service writes has a source", () => {
  const java = readFileSync(new URL("../../main/java/io/fginc/legio/reports/IncidentHistory.java", import.meta.url), "utf8");
  const titles = [...java.matchAll(/"((?:Début|Collecte|Reprise|Membre|Nouvelle|État|Changement|Transferts|Redondance)[^"]*)"/g)];
  assert.ok(titles.length >= 10);
  for (const [, title] of titles) assert.notEqual(log.eventKind({ title, detail: "" }).source, "other", title);
});

test("keys survive a newer identical event and a drifting clock offset", () => {
  const e = { title: "Raft · Mandat", detail: "cp · 1 → 2", at: 5, time: 1005 };
  const [before] = log.indexEvents([e]);
  const after = log.indexEvents([{ ...e, time: 1007 }, { ...e, time: 1006 }]);
  assert.equal(after[1].key, before.key);
  assert.notEqual(after[0].key, after[1].key);
});

test("filters combine, ignore accents and can leave one out", () => {
  const rows = log.indexEvents([
    { title: "État du membre", detail: "h:5703 · SUSPECT → DEAD", member: "abc", time: 9000 },
    { title: "Membre détecté", detail: "h:5703", member: "abc", time: 5000 },
    { title: "Redondance", detail: "SAFE → AT_RISK", time: 1000 }]);
  const count = (f, except) => log.filterEvents(rows, { ...none, ...f }, 10000, except).length;
  assert.equal(count({}), 3);
  assert.equal(count({ q: "ETAT 5703" }), 1);
  assert.equal(count({ q: "abc" }), 2);
  assert.equal(count({ level: new Set(["bad", "warn"]) }), 2);
  assert.equal(count({ level: new Set(["bad"]), source: "members" }, "level"), 2);
  assert.equal(count({ from: 5000, to: 9000 }), 1);
  assert.equal(count({ from: 5000, to: 9000 }, "range"), 3);
});

test("buckets cover the whole period and count each event once", () => {
  for (const span of [300000, 3600000, 86400000, 400 * 86400000]) {
    const end = 1.7e12 + 1234, rows = [end, end - span / 2, end - span].map(time => ({ time, level: "info" }));
    const buckets = log.eventBuckets(rows, end - span, end);
    assert.ok(buckets.length <= 73, String(buckets.length));
    assert.equal(buckets.reduce((n, b) => n + b.total, 0), 3);
    assert.ok(buckets[0].from <= end - span && buckets.at(-1).to > end);
  }
});

test("the page and the service keep as many events", () => {
  const java = readFileSync(new URL("../../main/java/io/fginc/legio/reports/IncidentHistory.java", import.meta.url), "utf8");
  assert.equal(Number(java.match(/int EVENTS = (\d+);/)[1]), log.EVENT_LIMIT);
});
