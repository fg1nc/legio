import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const script = new URL("../../main/resources/io/fginc/legio/server/ui/stream-monitor.js", import.meta.url);

function monitor() {
  const calls = [], inputs = [];
  let submit, local, cursor;
  function h(tag, attrs, ...items) {
    if (tag === "input") inputs.push(attrs);
    if (tag === "form") submit = attrs.onsubmit;
    return { toString: () => items.flat(Infinity).filter(Boolean).join(" ") };
  }
  const ui = vm.createContext({
    AbortSignal, route: () => ({ view: "streams" }), render() {},
    getJson(url, options) {
      calls.push({ url, ...options });
      return options.method === "GET" ? local : cursor;
    },
    num: String, shortId: String, h, facts: items => items, page: (...items) => h("div", {}, items)
  });
  const control = vm.runInContext(readFileSync(script, "utf8") + "\nstreamMonitor;", ui);
  return {
    calls, control,
    view: () => String(control.view()),
    async sample(pressure, generation = "1", result) {
      local = { member: "a", generation, local: pressure == null ? null : {
        subtasks: 1, elementsIn: 123, elementsOut: 456, lateElements: 7, backpressureMs: pressure
      } };
      cursor = result;
      await control.refresh();
      return String(control.view());
    },
    select() {
      inputs.length = 0;
      control.view();
      ["orders", "subscriber", "128", "7"].forEach((value, i) => inputs[i].oninput({ target: { value } }));
      submit({ preventDefault() {} });
    }
  };
}

test("waiting time is local to one incarnation and cannot bridge a missing or reset counter", async () => {
  const { sample } = monitor();
  assert.match(await sample(null), /désactivé/);
  assert.match(await sample(42), /42 ms.*précédente —/);
  assert.match(await sample(54), /54 ms.*précédente \+12 ms/);
  assert.match(await sample(72, "2"), /72 ms.*précédente —/);
  assert.match(await sample(2, "2"), /2 ms.*précédente —/);
});

test("CDC is opt-in, keeps identifiers out of URLs and distinguishes expiry from zero and failed reads", async () => {
  const { calls, control, sample, select } = monitor();
  assert.match(await sample(1), /dernier instantané/);
  assert.equal(calls.length, 1);
  select();
  const bounds = { next: "9223372036854775807", oldest: "1", end: "9223372036854775807" };
  assert.match(await sample(2, "1", { ...bounds, status: "available", lagRecords: "0" }), /0 enreg.*9223372036854775807/);
  assert.equal(calls.at(-1).method, "POST");
  assert.equal(calls.at(-1).url, "/api/observatory/streams/cursor");
  assert.equal(calls.at(-1).body, "orders\nsubscriber\n128\n7");
  assert.match(await sample(3, "1", { next: "0", oldest: "1", end: "3", status: "expired", lagRecords: null }),
    /Retard inconnu.*Position expirée/);
  assert.match(await sample(4, "1", Promise.reject(new Error("unavailable"))), /Retard inconnu.*Vérifiez/);
  control.close();
  assert.doesNotMatch(await sample(5), /orders|subscriber/);
  assert.equal(calls.at(-1).method, "GET");
});

test("leaving the page discards a late reply, including the previous member sample", async () => {
  const { control, sample, select, view } = monitor();
  await sample(10);
  select();
  let resolve;
  const waiting = sample(20, "1", new Promise(done => { resolve = done; }));
  control.close();
  resolve({ status: "available", next: "0", oldest: "0", end: "4", lagRecords: "4" });
  await waiting;
  assert.doesNotMatch(view(), /orders|20 ms|4 enreg/);
  assert.match(await sample(90), /90 ms.*précédente —/);
});
