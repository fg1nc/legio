import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = name => readFileSync(new URL("../../main/resources/io/fginc/legio/reports/ui/" + name, import.meta.url), "utf8");
const h = (tag, attrs, ...items) => items.flat(Infinity).filter(x => x != null && x !== false).join("");
const usage = { job: null, done: 5, total: 5, failed: 0 };
const step = (name, dependsOn, startedAt, endedAt, state = "SUCCEEDED") =>
  ({ name, kind: "BATCH", dependsOn, state, child: null, attempts: 1, startedAt, endedAt, usage });
const event = (kind, name, from, until, more) =>
  ({ kind, step: name, from, until, member: null, cause: null, attempt: 0, count: 0, error: null, ...more });
/** "a" and "b" read an input, "c" reads both: "b" ends last. */
const diamond = (events = [], more = {}) => ({ id: "close", state: "SUCCEEDED", now: 999000, acceptedAt: 0, decidedAt: 100000, submitter: "A", conductor: "A",
  addresses: { A: "paris:5701", B: "lyon:5701" }, dropped: 0, events,
  steps: [step("a", ["in"], 0, 20000), step("b", ["in"], 0, 60000), step("c", ["a", "b"], 60000, 100000)], ...more });

function monitor(answer, args = []) {
  const asked = [];
  const ui = vm.createContext({ AbortSignal, URLSearchParams, structuredClone, h, num: String, bytes: String, shortId: id => id.slice(0, 8), render() {}, location: {}, navigator: {},
    window: { history: { pushState() {} } }, state: { info: { members: [] } }, memberLabel: m => m.host,
    document: { createElementNS: (_, name) => ({ text: "", setAttribute(key, value) { assert.doesNotMatch(String(value), /NaN|undefined/, `${name} ${key}`); }, addEventListener() {}, append(...c) { this.text += name === "title" ? "" : c.join(" "); }, toString() { return this.text; } }) },
    route: () => ({ view: "workflows", args }), page: (_, ...content) => h("div", {}, content), facts: items => items.map(([k, v]) => [k, " ", v, "\n"]),
    dataTable: (_, rows) => rows.join("\n"), sidePanel: (title, _, ...content) => ({ dataset: {}, text: title + "\n" + h("div", {}, content) }),
    datasetRequest: async path => { asked.push(path); return answer(path); } });
  const file = vm.runInContext(script("workflow-file.js") + "\nworkflowFile;", ui);
  return { ...vm.runInContext(script("workflow-monitor.js") + "\nworkflowMonitor;", ui), file, asked, args };
}
const shown = async (w, args = [w.id]) => {
  const m = monitor(path => path.includes("history") ? { events: [] } : w, args);
  await m.refresh();
  return m.view(args);
};

test("the critical path goes back through the last step each one waited for", () => {
  const { critical } = monitor();
  assert.deepEqual([...critical(diamond())], ["c", "b"]);
  const waiting = diamond([], { state: "RUNNING", now: 70000, steps: [step("a", ["in"], 0, 20000), step("b", ["in"], 0, null, "RUNNING"), step("c", ["a", "b"], null, null, "PENDING")] });
  assert.deepEqual([...critical(waiting)], ["b"], "the step in progress decides");
});

test("a step is shown as it was at each moment", () => {
  const { at } = monitor(), w = diamond([event("WAIT", "b", 10000, 30000, { cause: "QUEUED" })]);
  const b = t => ({ ...at(w, w.steps[1], t) });
  assert.deepEqual(b(5000), { state: "RUNNING" });
  assert.deepEqual(b(10000), { state: "HELD", cause: "QUEUED" });
  assert.deepEqual(b(30000), { state: "RUNNING" });
  assert.deepEqual(b(60000), { state: "SUCCEEDED" });
  assert.equal(at(w, w.steps[2], 59999).state, "PENDING");
  const failed = diamond([], { state: "FAILED", steps: [step("a", [], 0, 100000, "FAILED"), step("c", ["a"], null, null, "BLOCKED")] });
  assert.equal(at(failed, failed.steps[1], 50000).state, "PENDING");
  assert.equal(at(failed, failed.steps[1], 100000).state, "BLOCKED");
});

test("only what happened on the critical path delayed the end", () => {
  const { reasons } = monitor();
  const found = reasons(diamond([event("WAIT", "a", 0, 15000, { cause: "QUEUED" }), event("WAIT", "b", 0, 9000, { cause: "PAUSED" }),
    event("TAKEOVER", null, 70000, 80000, { member: "B", cause: "LEFT" }), event("TAKEOVER", null, 90000, 91000, { member: "A", cause: "SILENT" })]));
  assert.deepEqual([...found.map(r => [r.event.kind, r.millis, r.effect])],
    [["WAIT", 15000, "none"], ["TAKEOVER", 10000, "late"], ["WAIT", 9000, "late"], ["TAKEOVER", 1000, null]]);
});

test("the failure that ended a step comes first, and one that a wait explains is not told twice", () => {
  const { reasons } = monitor();
  const failed = reasons(diamond([event("WAIT", "a", 0, 9000, { cause: "QUEUED" }), event("FAILURE", "c", 100000, 100000, { cause: "INDICES", attempt: 1, count: 1 })],
    { state: "FAILED", steps: [step("a", [], 0, 60000), step("c", ["a"], 60000, 100000, "FAILED")] }));
  assert.deepEqual([...failed.map(r => r.effect)], ["failed", "late"]);
  const retried = reasons(diamond([event("WAIT", "c", 60000, 90000, { cause: "DESTINATION" }), event("FAILURE", "c", 60000, 90000, { cause: "DESTINATION", attempt: 9, count: 9 })]));
  assert.deepEqual([...retried.map(r => r.event.kind)], ["WAIT"]);
});

test("the ticks stay readable from a second to a month", () => {
  const { ticks } = monitor();
  for (const size of [900, 10000, 3600000, 86400000, 30 * 86400000]) {
    const found = ticks(1798700000000, 1798700000000 + size);
    assert.ok(found.length <= 9, `${size}: ${found.length}`);
  }
});

test("names the members that left, and who conducted before each takeover", async () => {
  const text = String(await shown(diamond([event("TAKEOVER", null, 70000, 80000, { member: "B", cause: "LEFT" }), event("TAKEOVER", null, 80000, 90000, { member: "B", cause: "RESTARTED" })], { conductor: "B" })));
  assert.match(text, /paris:5701 avait quitté le cluster, lyon:5701 a pris le relais/);
  assert.match(text, /lyon:5701 avait redémarré, puis a repris/);
  assert.match(text, /Conduit par paris:5701, puis lyon:5701/);
});

test("the panel of a step tells its waits and what it consumed", async () => {
  const w = diamond([event("WAIT", "b", 10000, 30000, { cause: "UNAVAILABLE" })]);
  const [, panel] = await shown(w, ["close", "b"]);
  assert.match(panel.text, /dont retenue20 s/);
  assert.match(panel.text, /Lue parc/);
  assert.match(panel.text, /Indices calculés5 sur 5/);
});

test("compares two runs along the critical path of the one examined", async () => {
  const slow = diamond([event("WAIT", "c", 100000, 160000, { cause: "DESTINATION" })], { id: "monday", decidedAt: 160000 });
  slow.steps[2] = step("c", ["a", "b"], 60000, 160000);
  const m = monitor(path => path.includes("monday") ? slow : diamond(), ["monday", "vs", "close"]);
  await m.refresh();
  const text = String(m.view(m.args));
  assert.match(text, /D’où viennent les 1 min 00 de plus/);
  assert.match(text, /\+ 1 min 00cdestination muette, 1 min 00/);
  await m.refresh();
  assert.equal(m.asked.length, 2, "two workflows that ended are read once");
});

test("the list counts the filters and says what it leaves out", async () => {
  const line = (id, state, takeovers) => ({ id, state, acceptedAt: 0, decidedAt: 5000, submitter: "A", conductor: "A", addresses: {}, takeovers, steps: { SUCCEEDED: 2 } });
  const m = monitor(() => ({ now: 9000, total: 300, workflows: [line("x", "RUNNING", 0), line("y", "FAILED", 1)] }));
  await m.refresh();
  const text = String(m.view([]));
  assert.match(text, /Toutes les exécutions 2.*En cours 1.*Échoués 1.*Avec reprise 1/);
  assert.match(text, /2 workflows affichés sur 300/);
});

test("says that a workflow is unknown, and keeps the last facts when nobody answers", async () => {
  const unknown = monitor(() => { throw new Error("Unknown workflow"); }, ["gone"]);
  await unknown.refresh();
  assert.match(String(unknown.view(["gone"])), /n’existe pas ou plus/);
  let down = false;
  const live = diamond([], { state: "RUNNING", now: 100000 });
  const m = monitor(() => { if (down) throw new Error("503"); return live; }, ["close"]);
  await m.refresh();
  down = true;
  await m.refresh();
  assert.match(String(m.view(["close"])), /derniers reçus.*Dépendances/s);
});

test("a workflow that reads no frozen input has its graph too", async () => {
  const files = diamond([], { steps: [step("a", [], 0, 20000), step("c", ["a"], 20000, 100000)] });
  assert.match(String(await shown(files)), /Dépendances.*Lot · 20 s.*Lot · 1 min 20/s);
});

test("a workflow that ended without a history is shown without dates", async () => {
  const old = diamond([], { submitter: null, decidedAt: null, addresses: {}, steps: ["a", "b"].map(n => step(n, ["in"], null, null)) });
  const text = String(await shown(old));
  assert.match(text, /n’enregistrait pas l’historique/);
  assert.match(text, /Durée —/);
  assert.match(text, /aaucune date enregistrée—/);
});

test("failures that outlast a wait are not counted once per wait", async () => {
  const wait = (from, until) => event("WAIT", "c", from, until, { cause: "DESTINATION" });
  const failures = (from, until, count) => event("FAILURE", "c", from, until, { cause: "DESTINATION", attempt: count, count, error: "java.sql.SQLException" });
  const across = String(await shown(diamond([wait(60000, 70000), failures(60000, 90000, 15), wait(80000, 90000)])));
  assert.equal(across.split("15 tentatives ont échoué en tout avec java.sql.SQLException").length, 3);
  const apart = String(await shown(diamond([wait(60000, 70000), failures(60000, 69000, 4), wait(80000, 90000), failures(80000, 89000, 7)])));
  assert.match(apart, /4 tentatives ont échoué avec/);
  assert.match(apart, /7 tentatives ont échoué avec/);
});

test("the comparison adds up the waits of a step, and the time nobody conducted it", async () => {
  const slow = diamond([event("WAIT", "c", 60000, 70000, { cause: "DESTINATION" }), event("TAKEOVER", null, 70000, 75000, { member: "B", cause: "LEFT" }),
    event("WAIT", "c", 75000, 90000, { cause: "DESTINATION" })]);
  const quick = { ...diamond(), id: "before", decidedAt: 65000, steps: [step("a", ["in"], 0, 20000), step("b", ["in"], 0, 60000), step("c", ["a", "b"], 60000, 65000)] };
  const m = monitor(path => path.includes("history") ? { events: [] } : path.includes("before") ? quick : slow, ["close", "vs", "before"]);
  await m.refresh();
  assert.match(String(m.view(m.args)), /destination muette, 25 s ; sans conducteur, 5 s/);
});

const TEXT = `# The sales above a threshold.
workflow: sales-\${day}
parameters: { day: date, least: { type: decimal, default: 100 } }

steps:
  sales:
    type: CsvReader
    path: "sales/\${day}.csv"

  # Two outputs,
  # one file each.
  sort: { type: RowFilter, from: sales, filter: amount > \${least} } # strict
  big: { type: CsvWriter, from: sort.filter_on, folder: big/\${day} }

  small:
    type: CsvWriter
    from: sort.filter_off
`;
const fileStep = (name, type, line, lastLine, reads, computedBy) => ({ name, type, line, lastLine, reads, computedBy });
/** "sort" is light: "big" and "small" each read "sales" through it. */
const described = (more = {}) => diamond([], {
  steps: [step("sales", [], 0, 20000), step("big", ["sales"], 20000, 100000), step("small", ["sales"], 20000, 30000)],
  file: { name: "sales-\${day}", text: TEXT, values: [{ name: "day", text: "2026-12-31", given: true }, { name: "least", text: "100", given: false }],
    steps: [fileStep("sales", "CsvReader", 6, 8, [], ["sales"]), fileStep("sort", "RowFilter", 12, 12, ["sales"], ["big", "small"]),
      fileStep("big", "CsvWriter", 13, 13, ["sort.filter_on"], ["big"]), fileStep("small", "CsvWriter", 15, 17, ["sort.filter_off"], ["small"])] }, ...more });

test("a workflow is told with the steps of its file, and the critical path goes through the light ones", () => {
  const { file, critical } = monitor(), w = described(), t = file.told(w, critical(w));
  assert.deepEqual([...t.path], ["big", "sort", "sales"]);
  const sort = t.steps[1];
  assert.equal(sort.light, true);
  assert.deepEqual([...sort.hosts], ["big", "small"]);
  assert.deepEqual([...t.steps[2].after], ["sales"]);
  assert.equal(file.told(diamond(), []).path, undefined, "nothing changes without a file");
});

test("the outputs of one step are one step, which fails when one of them does", () => {
  const { file, critical } = monitor();
  const w = described({ state: "FAILED", events: [event("FAILURE", "sort-filter_off", 30000, 50000, { cause: "ERROR", attempt: 1, count: 1 })],
    steps: [step("sales", [], 0, 20000), step("sort", ["sales"], 20000, 40000), step("sort-filter_off", ["sales"], 20000, 50000, "FAILED"),
      step("big", ["sort"], null, null, "BLOCKED"), step("small", ["sort-filter_off"], null, null, "BLOCKED")] });
  w.file.steps[1].computedBy = ["sort", "sort-filter_off"];
  const t = file.told(w, critical(w)), sort = t.steps[1];
  assert.deepEqual([sort.state, sort.startedAt, sort.endedAt, sort.usage.done, sort.light], ["FAILED", 20000, 50000, 10, undefined]);
  assert.equal(t.events[0].step, "sort");
  assert.deepEqual([...t.path], ["sort", "sales"]);
});

test("a map copied at the submission has no step of the workflow", () => {
  const { file, critical } = monitor(), w = described();
  w.file.steps[0].computedBy = [];
  const frozen = file.told(w, critical(w)).steps[0];
  assert.deepEqual([frozen.light, [...frozen.hosts], frozen.state], [true, [], "SUCCEEDED"]);
});

test("the file is cut by step, each with the comment above it", () => {
  const { file } = monitor(), blocks = file.blocks(described().file);
  assert.deepEqual([...blocks.map(b => [b.step, b.lines[0][0], b.lines.at(-1)[0]])], [[null, 1, 5], ["sales", 6, 8], ["sort", 10, 12], ["big", 13, 13], ["small", 15, 17]]);
});

test("the values are put in the file or left as written, never in a comment", () => {
  const { file } = monitor(), f = described().file;
  const text = (line, filled, name) => file.parts(line, f, filled, name).map(([cls, part]) => cls ? `<${cls}:${part}>` : part).join("");
  assert.equal(text('    path: "sales/${day}.csv" # ${day}', true), '    <k:path>: "sales/<v:2026-12-31>.csv" <c:# ${day}>');
  assert.equal(text("  sort: { filter: n > ${least} }", false, "sort"), "  <n:sort>: { <k:filter>: n > <v:${least}> }");
  assert.equal(text("  filter: city = 'a # b' # c", true), "  <k:filter>: city = 'a # b' <c:# c>");
  assert.equal(text("  path: ${other}", true), "  <k:path>: <v:${other}>");
  assert.deepEqual([...file.place(f, f.steps[0])], ["path", "sales/2026-12-31.csv"]);
  assert.deepEqual([...file.place(f, f.steps[2])], ["folder", "big/2026-12-31"]);
  assert.equal(file.place(f, f.steps[1]), null);
});

test("the graph shows the steps of the file, and the card of a light one says where it is computed", async () => {
  const [text] = await shown(described(), ["close", "sort"]);
  assert.match(text, /day 2026-12-31.*least 100 \(par défaut\)/s);
  assert.match(text, /GrapheFichier/);
  assert.match(text, /sort RowFilter/);
  assert.match(text, /filter_on/);
  assert.match(text, /passent directement dans big et small\./);
  const [card] = await shown(described(), ["close", "big"]);
  assert.match(card, /Écrit dansbig\/2026-12-31/);
  assert.match(card, /Peut commencersales vient de finir/);
});

test("the file tab shows the lines and what each step did", async () => {
  const [text] = await shown(described(), ["close", "", "file"]);
  assert.match(text, /8    path: "sales\/2026-12-31\.csv"/);
  assert.match(text, /5 lignes lues20 s/);
  assert.match(text, /Calculée dans big et small/);
  assert.doesNotMatch(text, /Chronologie/);
});

test("the list puts the runs under their file, and those without one apart", async () => {
  const line = (id, acceptedAt, file, state = "SUCCEEDED") => ({ id, state, acceptedAt, decidedAt: acceptedAt + 5000, submitter: "A", conductor: "A", addresses: {}, takeovers: 0, steps: { SUCCEEDED: 2 }, file });
  const sales = day => ({ name: "sales-${day}", steps: 4, values: [{ name: "day", text: day, given: true }, { name: "least", text: "100", given: false }] });
  const m = monitor(() => ({ now: 9000, total: 6, workflows: [line("java", 900), line("s1", 100, sales("d1")), line("s2", 200, sales("d2")), line("s3", 300, sales("d3")), line("s4", 400, sales("d4"), "FAILED")] }));
  await m.refresh();
  const text = String(m.view([]));
  assert.match(text, /Par fichier.*sales-\$\{day\}4 étapes · 4 exécutions.*Durée habituelle5 s.*day d4Échoué.*day d2.*1 exécution plus ancienne.*Sans fichier.*java/s);
  assert.doesNotMatch(text, /least|day d1/);
});

test("coalesces slow workflow requests and ignores the earlier list after navigating away and back", async () => {
  const calls = [];
  const m = monitor(() => new Promise((resolve, reject) => calls.push({ resolve, reject })));
  const list = m.refresh(), duplicate = m.refresh();
  assert.equal(calls.length, 1);
  m.args.push("close");
  const detail = m.refresh();
  assert.equal(calls.length, 2);
  m.args.pop();
  const back = m.refresh();
  calls[2].resolve({ workflows: [] });
  await back;
  calls[0].reject(new Error("offline"));
  calls[1].resolve(diamond());
  await Promise.all([list, duplicate, detail]);
  assert.match(m.view([]), /Aucun workflow durable/);
  assert.doesNotMatch(m.view([]), /ne répond plus/);
});
