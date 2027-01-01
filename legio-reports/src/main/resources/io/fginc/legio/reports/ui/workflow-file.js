// The file a workflow was described in, next to what its run did. A workflow computes fewer steps than its file writes:
// the rows of a light step, such as a filter, go through it while another step is computed.
"use strict";
const workflowFile = (() => {
  /** What a light step takes from the steps it is computed in, the first found. */
  const LIGHT = ["RUNNING", "SUCCEEDED", "PENDING"];

  /** The step of the file a step of the workflow computes. One with several outputs adds "-output" to its name. */
  function owners(file) {
    const names = new Set(file.steps.map(s => s.name));
    return name => names.has(name) ? name
      : [...names].filter(n => name.startsWith(n + "-")).sort((a, b) => b.length - a.length)[0] ?? name;
  }

  /** Adds up what the outputs of one step consumed. */
  function added(usages) {
    const known = usages.filter(Boolean);
    if (known.length < 2) return known[0] ?? null;
    const sum = { ...known[0], job: null };
    for (const u of known.slice(1)) for (const [k, v] of Object.entries(u)) if (typeof v === "number") sum[k] = (sum[k] ?? 0) + v;
    return sum;
  }

  /**
   * The same workflow told with the steps of its file, which keeps the shape the page draws. A light step has
   * `light: true` and `hosts`, the steps it is computed in: none for a map copied when the workflow was submitted.
   * Returns w itself without a file.
   */
  function told(w, critical) {
    if (!w.file?.steps.length) return w;
    const owner = owners(w.file), names = new Set(w.file.steps.map(s => s.name)), unique = all => [...new Set(all)];
    const stepOf = name => w.steps.find(s => s.name === name);
    const steps = w.file.steps.map(f => {
      const read = f.reads.map(r => { const dot = r.lastIndexOf("."); return names.has(r) || dot < 0 ? { name: r } : { name: r.slice(0, dot), output: r.slice(dot + 1) }; });
      const computed = f.computedBy.map(stepOf).filter(Boolean), own = computed.filter(s => owner(s.name) === f.name);
      const common = { name: f.name, type: f.type, line: f.line, lastLine: f.lastLine, read, dependsOn: unique(read.map(r => r.name)), attempts: 0, usage: null, child: null };
      const from = own.length ? own : computed, starts = from.map(s => s.startedAt).filter(t => t != null);
      const startedAt = starts.length ? Math.min(...starts) : null;
      const endedAt = from.length && from.every(s => s.endedAt != null) ? Math.max(...from.map(s => s.endedAt)) : null;
      if (own.length) return { ...common, kind: own[0].kind, startedAt, endedAt, attempts: Math.max(...own.map(s => s.attempts)), usage: added(own.map(s => s.usage)),
        child: own[0].child, after: unique(own.flatMap(s => s.dependsOn).filter(stepOf).map(owner)),
        state: ["FAILED", "CANCELLED", "BLOCKED", "RUNNING", "PENDING"].find(state => own.some(s => s.state === state)) ?? "SUCCEEDED" };
      if (!computed.length) return { ...common, kind: null, light: true, hosts: [], startedAt: w.acceptedAt, endedAt: w.acceptedAt, state: "SUCCEEDED" };
      // Nobody knows which of the steps computed together failed: this one is not said to.
      return { ...common, kind: null, light: true, hosts: unique(computed.map(s => owner(s.name))), startedAt, endedAt,
        state: LIGHT.find(state => computed.some(s => s.state === state)) ?? "BLOCKED" };
    });
    const at = name => steps.find(s => s.name === name);
    /** From a step back to one it waited for, through the light steps between them. */
    function between(name, goal, seen = new Set()) {
      for (const n of at(name).dependsOn) {
        if (n === goal) return [];
        if (!at(n)?.light || seen.has(n)) continue;
        seen.add(n);
        const more = between(n, goal, seen);
        if (more) return [n, ...more];
      }
      return null;
    }
    const heavy = unique(critical.map(owner)).filter(at);
    const path = heavy.flatMap((n, i) => i + 1 < heavy.length ? [n, ...between(n, heavy[i + 1]) ?? []] : [n]);
    return { ...w, steps, path, owner, events: w.events.map(e => e.step ? { ...e, step: owner(e.step) } : e) };
  }

  /**
   * The lines of the file as [number, text], in blocks: one for each step, with the comment written just above it, and
   * one for what is between two steps.
   */
  function blocks(file) {
    const lines = file.text.replace(/\r/g, "").replace(/\n+$/, "").split("\n").map((text, i) => [i + 1, text]), found = [];
    const comment = n => /^\s*#/.test(lines[n - 1]?.[1] ?? "");
    let next = 1;
    const plain = last => {
      const rest = lines.slice(next - 1, last);
      while (rest.length && !rest[0][1].trim()) rest.shift();
      while (rest.length && !rest.at(-1)[1].trim()) rest.pop();
      if (rest.length) found.push({ step: null, lines: rest });
    };
    for (const s of [...file.steps].sort((a, b) => a.line - b.line)) {
      let first = s.line;
      while (first - 1 >= next && comment(first - 1)) first--;
      plain(first - 1);
      found.push({ step: s.name, lines: lines.slice(first - 1, s.lastLine) });
      next = s.lastLine + 1;
    }
    plain(lines.length);
    return found;
  }

  /** Where a comment starts on a line, its length without one. A # in quotes, or stuck to a word, is text. */
  function commentAt(text) {
    let quote = null;
    for (let i = 0; i < text.length; i++) {
      const c = text[i];
      if (quote) { if (c === quote) quote = null; }
      else if (c === '"' || c === "'" && !/\w/.test(text[i - 1] ?? "")) quote = c;
      else if (c === "#" && (!i || /\s/.test(text[i - 1]))) return i;
    }
    return text.length;
  }

  /** One line as [class, text] parts: "k" a key, "n" the name of a step, "v" a value, "c" a comment, "" the rest. */
  function parts(text, file, filled, name) {
    const end = commentAt(text), found = [];
    const values = new Map(file.values.map(v => [v.name, v.text]));
    for (let rest = text.slice(0, end); rest;) {
      const m = /\$\{([^}]*)\}|(?<=^|[\s{,])([\w-]+)(?=:(?:\s|$))/.exec(rest);
      if (!m) { found.push(["", rest]); break; }
      if (m.index) found.push(["", rest.slice(0, m.index)]);
      if (m[2] != null) found.push([m[2] === name ? "n" : "k", m[2]]);
      else found.push(["v", filled && values.has(m[1]) ? values.get(m[1]) : m[0], m[1]]);
      rest = rest.slice(m.index + m[0].length);
      if (m[2] != null) { found.push(["", ":"]); rest = rest.slice(1); }
    }
    if (end < text.length) found.push(["c", text.slice(end)]);
    return found;
  }

  /** What a step reads or writes outside the workflow, as its file writes it with the values: ["folder", "out/v7"]. */
  function place(file, s) {
    for (const text of file.text.split("\n").slice(s.line - 1, s.lastLine)) {
      const m = /(?:^\s+|[{,]\s*)(path|folder|map|table):\s+("[^"]*"|'[^']*'|(?:\$\{[^}]*\}|[^,}#])+)/.exec(text);
      if (m) return [m[1], m[2].trim().replace(/^(["'])(.*)\1$/, "$2").replace(/\$\{([^}]*)\}/g, (all, k) => file.values.find(v => v.name === k)?.text ?? all)];
    }
    return null;
  }

  return { told, blocks, parts, place };
})();
