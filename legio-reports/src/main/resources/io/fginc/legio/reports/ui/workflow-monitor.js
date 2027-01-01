// The durable workflows: the list, the steps of one on a time line, two side by side, and the replay on screen of what
// was recorded. Nothing here starts or changes a workflow. Both web applications supply their own authenticated request.
// Routes: #workflows, #workflows/<workflow>[/<step>], #workflows/<workflow>/vs/<reference>. A workflow described in a
// file has the steps of this file, and #workflows/<workflow>/[<step>]/file shows it.
"use strict";
const workflowMonitor = (() => {
  const PAGE = 20;
  const STATE = { RUNNING: ["ok", "En cours"], CANCELLING: ["warn", "Annulation"], SUCCEEDED: ["ok", "Terminé"],
    FAILED: ["bad", "Échoué"], CANCELLED: ["", "Annulé"] };
  const STEP = { PENDING: ["", "En attente"], RUNNING: ["ok", "En cours"], SUCCEEDED: ["ok", "Terminée"],
    FAILED: ["bad", "Échouée"], BLOCKED: ["", "Bloquée"], CANCELLED: ["", "Annulée"], HELD: ["warn", "Retenue"] };
  const KIND = { BATCH: "Lot", DATASET: "Dataset", EXPORT: "Export" };
  const HELD = { QUEUED: "file d’attente", PAUSED: "en pause", UNAVAILABLE: "données absentes", CLUSTER: "nouvel essai",
    DESTINATION: "destination muette" };
  const WAITS = { QUEUED: "aucun membre ne calculait encore son lot", PAUSED: "son lot était en pause",
    UNAVAILABLE: "les votants ou les copies des données ne répondaient pas", CLUSTER: "le cluster relançait le calcul",
    DESTINATION: "la destination de l’export ne répondait pas" };
  const GONE = { LEFT: "avait quitté le cluster", MAINTENANCE: "était en maintenance", SILENT: "ne donnait plus signe",
    RESTARTED: "avait redémarré" };
  const FILTERS = [["", "Toutes les exécutions", () => true], ["run", "En cours", w => running(w)], ["bad", "Échoués", w => w.state === "FAILED"],
    ["take", "Avec reprise", w => w.takeovers > 0]];

  /** The steps without a time of their own are out of the time line. */
  const timed = w => w.steps.filter(s => !s.light);
  /** Runs shown under their file, before the older ones are asked for. */
  const RECENT = 3;

  /** The filter is null until someone picks one, "file" for the runs under their file. */
  let list, listError, filter = null, first = 0;
  /** The files with all their runs shown, and whether the values are put in the file read. */
  const unfolded = new Set();
  let filled = true;
  /** What the open page shows, by identifier: a workflow, or { error }. Forgotten when another page opens. */
  let opened = "", known = new Map(), pending;
  const chosen = new Set();
  /** The replay in progress: a copy of its workflow, the moment shown and the element that shows it. */
  let replay;
  /** The events of the cluster, read once per step opened. */
  let journal;

  // ---------------------------------------------------------------- facts

  const running = w => w.state === "RUNNING" || w.state === "CANCELLING";
  const end = w => Math.max(w.acceptedAt, running(w) ? w.now : w.decidedAt ?? 0);
  /** False for one that ended with a version that kept no history. */
  const isDated = w => running(w) || w.decidedAt != null;
  const step = (w, name) => w.steps.find(s => s.name === name);
  const eventsOf = (w, name) => w.events.filter(e => e.step === name);
  const until = (w, x) => (x.until === undefined ? x.endedAt : x.until) ?? end(w);

  /** The steps that set the duration: from the last one that ended, back through the last one each waited for. */
  function critical(w) {
    if (w.path) return w.path;
    const path = [];
    const last = names => names.map(n => step(w, n)).filter(s => s?.startedAt != null)
      .sort((a, b) => until(w, b) - until(w, a))[0];
    for (let s = last(w.steps.map(s => s.name)); s; s = last(s.dependsOn)) path.push(s.name);
    return path;
  }

  /** Who conducted at that time, from the takeovers still known. */
  function conductorAt(w, t) {
    let who = w.submitter;
    for (const e of w.events) if (e.member && e.until <= t) who = e.member;
    return who;
  }

  /** Who conducted before this takeover. */
  const former = (w, e) => w.events.slice(0, w.events.indexOf(e)).findLast(o => o.member)?.member ?? w.submitter;

  /** What a step was at a time: a state, or HELD with its cause. */
  function at(w, s, t) {
    if (s.endedAt != null && t >= s.endedAt) return { state: s.state };
    // Blocked or cancelled before it could start: known when the workflow ended.
    if (s.startedAt == null && t >= end(w)) return { state: s.state };
    if (s.startedAt == null || t < s.startedAt) return { state: "PENDING" };
    const wait = eventsOf(w, s.name).find(e => e.kind === "WAIT" && e.from <= t && t < (e.until ?? Infinity));
    return wait ? { state: "HELD", cause: wait.cause } : { state: "RUNNING" };
  }

  /**
   * What explains the duration, the longest first: { millis, event, effect }. The effect is "failed" for the failure that
   * ended a step, "late" for what delayed the end, "none" for what did not, null when nobody can tell.
   */
  function reasons(w) {
    const path = critical(w), found = [];
    for (const event of w.events) {
      const millis = until(w, event) - event.from, on = path.includes(event.step);
      if (event.kind === "TAKEOVER") {
        const stopped = path.some(n => { const s = step(w, n); return s.startedAt < event.until && until(w, s) > event.from; });
        found.push({ millis, event, effect: stopped && millis >= Math.min(60000, (end(w) - w.acceptedAt) / 20) ? "late" : null });
      } else if (event.kind === "WAIT") {
        found.push({ millis, event, effect: on ? "late" : "none" });
      } else if (event.kind === "CANCELLATION") {
        found.push({ millis: 0, event, effect: null });
      } else {
        const over = step(w, event.step).state === "FAILED" && event === eventsOf(w, event.step).findLast(e => e.kind === "FAILURE");
        // The wait between two attempts already says it.
        if (!over && w.events.some(e => e.kind === "WAIT" && e.step === event.step && e.cause === event.cause)) continue;
        found.push({ millis: over ? 0 : millis, event, effect: over ? "failed" : on ? "late" : "none" });
      }
    }
    const rank = r => r.effect === "failed" ? 0 : r.event.kind === "CANCELLATION" ? 1 : 2;
    return found.sort((a, b) => rank(a) - rank(b) || b.millis - a.millis || a.event.from - b.event.from);
  }

  // ---------------------------------------------------------------- text

  const two = n => String(n).padStart(2, "0");
  const plural = (n, one, many) => num(n) + " " + (n > 1 ? many : one);
  const clock = t => new Date(t).toLocaleTimeString("fr-FR");
  const dated = t => new Date(t).toLocaleDateString("fr-FR", { day: "numeric", month: "short" }) + " à " + clock(t).slice(0, 5);
  function span(millis) {
    if (millis < 1000) return Math.round(millis) + " ms";
    const s = Math.round(millis / 1000);
    if (s < 60) return s + " s";
    if (s < 3600) return `${Math.floor(s / 60)} min ${two(s % 60)}`;
    if (s < 86400) return `${Math.floor(s / 3600)} h ${two(Math.floor(s % 3600 / 60))}`;
    return `${Math.floor(s / 86400)} j ${two(Math.floor(s % 86400 / 3600))} h`;
  }
  const badge = ([cls, text]) => h("span", { class: "badge " + cls }, text);

  /** A member by its address, also once it left the cluster. */
  function who(w, uuid) {
    if (!uuid) return "un membre inconnu";
    const m = state.info?.members.find(m => m.uuid === uuid);
    return h("span", { class: "wf-member", title: uuid + (m ? "" : " · absent du cluster") },
      m ? memberLabel(m) : w.addresses?.[uuid] ?? shortId(uuid));
  }
  const conductors = w => !w.submitter || w.submitter === w.conductor ? who(w, w.conductor) : [who(w, w.submitter), ", puis ", who(w, w.conductor)];

  /** The steps as the page shows them: those of the file when there is one. */
  const told = w => workflowFile.told(w, critical(w));

  const href = (...parts) => "#workflows/" + parts.map(encodeURIComponent).join("/");
  const journalHref = (from, to) => "#events/" + encodeURIComponent(`from=${from}&to=${to + 1}`);

  const inFile = () => route().args[2] === "file";
  const address = (w, name, file) => file ? href(w.id, name ?? "", "file") : name ? href(w.id, name) : href(w.id);

  /** Opens or closes a step without moving the page: a new address, but no hashchange, which would scroll to the top. */
  function open(w, name, file = inFile()) {
    window.history.pushState(null, "", address(w, name, file));
    render();
  }
  /** A link that opens a step in the file or in the graph. */
  const opens = (w, name, file, attrs, ...content) => h("a", { ...attrs, href: address(w, name, file),
    onclick: e => { if (e.ctrlKey || e.metaKey || e.shiftKey) return; e.preventDefault(); e.stopPropagation(); open(w, name, file); } }, content);
  const stepLink = (w, name) => opens(w, name, false, { class: "mono" }, name);

  /** As h, for the shapes of the graph. */
  function svg(tag, attrs, ...children) {
    const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
      else if (v != null) el.setAttribute(k, v);
    }
    el.append(...children.flat());
    return el;
  }

  // ---------------------------------------------------------------- requests

  const request = path => datasetRequest("/api/observatory/workflows" + path, { cache: "no-store", signal: AbortSignal.timeout(6000) });

  /** The workflows the page needs, the one it is about first. */
  const wanted = args => !args[0] ? [] : args[1] === "vs" && args[2] ? [args[0], args[2]] : [args[0]];

  async function refresh() {
    const { args } = route(), ids = wanted(args), key = ids.join("/");
    if (pending?.key === key) return;
    if (key !== opened) { opened = key; known = new Map(); }
    const current = pending = { key };
    try {
      if (!ids.length) {
        try {
          const next = await request("");
          if (current === pending) { list = next; listError = false; }
        } catch { if (current === pending) listError = true; }
        return;
      }
      for (const id of ids) {
        const former = known.get(id);
        if (former?.steps && !running(former)) continue; // it does not change any more
        let next;
        try { next = await request("?id=" + encodeURIComponent(id)); }
        catch (e) { next = { ...former, error: e.message }; }
        if (current !== pending) return;
        known.set(id, next);
      }
    } finally {
      if (current === pending) pending = null;
    }
  }

  async function readJournal(key) {
    const entry = journal = { key };
    try { entry.events = (await datasetRequest("/api/observatory/history", { cache: "no-store", signal: AbortSignal.timeout(5000) })).events; }
    catch { entry.events = false; }
    if (journal === entry && route().view === "workflows") render();
  }

  // ---------------------------------------------------------------- list

  function row(w) {
    const cells = Object.entries(w.steps).flatMap(([name, n]) => Array(n).fill(
      { SUCCEEDED: "done", FAILED: "bad", RUNNING: "run", PENDING: "todo" }[name] ?? "off"));
    const rank = c => ["done", "bad", "run", "todo", "off"].indexOf(c), total = cells.length;
    const link = href(w.id), live = running(w);
    return h("tr", { class: "go", onclick: e => { if (!e.target.closest("a, input, label")) location.hash = link; } },
      h("td", {}, h("input", { type: "checkbox", id: "wf-pick-" + w.id, "aria-label": "Comparer " + w.id, checked: chosen.has(w.id),
        disabled: live || !isDated(w), title: live ? "Un workflow en cours ne se compare pas encore" : !isDated(w) && "Aucune date enregistrée",
        onclick: e => { if (e.target.checked) chosen.add(w.id); else chosen.delete(w.id); render(); } })),
      h("td", {}, h("a", { class: "name mono", href: link }, w.id)),
      h("td", {}, badge(STATE[w.state])),
      h("td", {}, h("div", { class: "wf-count" },
        h("div", { class: "wf-steps", "aria-hidden": "true" }, cells.sort((a, b) => rank(a) - rank(b)).map(c => h("i", { class: c }))),
        `${num(w.steps.SUCCEEDED ?? 0)} sur ${num(total)}`)),
      h("td", {}, dated(w.acceptedAt)),
      h("td", { class: "num" }, isDated(w) ? span(end({ ...w, now: list.now }) - w.acceptedAt) : "—"),
      h("td", {}, who(w, w.conductor)),
      h("td", { class: "num" }, w.takeovers ? num(w.takeovers) : "—"));
  }

  /** The name a file gives to its runs, with each parameter apart. */
  const template = name => name.split(/(\$\{[^}]*\})/).map(part => part.startsWith("${") ? h("em", {}, part) : part);

  /** The workflows under the file they come from, the latest first. Those without a file come last, together. */
  function files() {
    const groups = new Map();
    for (const w of [...list.workflows].sort((a, b) => b.acceptedAt - a.acceptedAt)) {
      const name = w.file?.name ?? "";
      if (!groups.has(name)) groups.set(name, []);
      groups.get(name).push(w);
    }
    return [...groups].sort(([a], [b]) => !a - !b).map(([name, runs]) => {
      const [last] = runs, length = w => end({ ...w, now: list.now }) - w.acceptedAt, all = unfolded.has(name);
      const ended = runs.filter(w => !running(w) && isDated(w)), bars = ended.slice(0, 12).reverse(), most = Math.max(1, ...bars.map(length));
      const sizes = ended.filter(w => w.state === "SUCCEEDED").map(length).sort((a, b) => a - b);
      return h("article", { class: "wf-file" },
        h("header", {}, h("div", {}, h("h2", { class: name && "mono" }, name ? template(name) : "Sans fichier"),
            h("small", {}, name ? plural(last.file.steps, "étape", "étapes") + " · " + plural(runs.length, "exécution", "exécutions") : "Écrits en Java, ou gardés par une version plus ancienne")),
          name ? h("div", { class: "wf-spark", role: "img", "aria-label": "Durée des dernières exécutions" }, bars.length > 1 && bars.map(w =>
            h("i", { class: w.state === "SUCCEEDED" ? null : "bad", title: `${dated(w.acceptedAt)} · ${span(length(w))}`, style: `height:${Math.max(6, 100 * length(w) / most)}%` }))) : h("span"),
          name ? h("div", {}, h("small", {}, "Durée habituelle"), sizes.length ? span(sizes[Math.floor(sizes.length / 2)]) : "—") : h("span"),
          name ? h("a", { class: "button", href: address(last, null, true) }, "Voir le fichier") : h("span", { class: "muted" }, "Pas de fichier")),
        runs.slice(0, all ? runs.length : RECENT).map(w => {
          const given = w.file?.values.filter(v => v.given) ?? [];
          return h("a", { class: "wf-run", href: href(w.id), title: w.id },
            h("div", { class: "wf-values" }, !name ? w.id : given.length ? given.map(v => h("div", {}, h("span", {}, v.name), " ", v.text)) : h("span", {}, "sans paramètre")),
            badge(STATE[w.state]), h("span", { class: "muted wf-more" }, dated(w.acceptedAt)), h("span", { class: "num" }, isDated(w) ? span(length(w)) : "—"),
            h("span", { class: "muted wf-more" }, "conduit par ", who(w, w.conductor)));
        }),
        runs.length > RECENT && h("div", { class: "wf-older" }, h("button", { type: "button", class: "link", id: "wf-older-" + name, "aria-expanded": String(all),
          onclick: () => { if (all) unfolded.delete(name); else unfolded.add(name); render(); } },
          all ? "Ne montrer que les dernières" : plural(runs.length - RECENT, "exécution plus ancienne", "exécutions plus anciennes"))));
    });
  }

  function viewList() {
    if (!list) return h("div", { class: "empty" }, listError ? "Suivi des workflows indisponible." : "Chargement…");
    if (!list.workflows.length) return [
      listError && h("div", { class: "notice" }, "Le suivi ne répond plus."), h("div", { class: "empty" }, "Aucun workflow durable.")];
    const described = list.workflows.some(w => w.file), shown = filter ?? (described ? "file" : "");
    const rows = shown === "file" ? [] : list.workflows.filter(FILTERS.find(([id]) => id === shown)[2]);
    for (const id of chosen) if (!list.workflows.some(w => w.id === id)) chosen.delete(id);
    first = first < rows.length ? first : 0;
    // The latest accepted is the one examined, the other its reference.
    const pair = [...chosen].map(id => list.workflows.find(w => w.id === id)).sort((a, b) => b.acceptedAt - a.acceptedAt);
    const move = by => () => { first += by; render(); };
    return [
      listError && h("div", { class: "notice" }, "Le suivi ne répond plus : ces chiffres sont les derniers reçus."),
      h("div", { class: "toolbar" }, h("div", { class: "chips" }, described && h("button", { type: "button", class: "chip", id: "wf-filter-file",
          "aria-pressed": String(shown === "file"), onclick: () => { filter = "file"; render(); } }, "Par fichier"),
        FILTERS.map(([id, text, test]) =>
        h("button", { type: "button", class: "chip", id: "wf-filter-" + id, "aria-pressed": String(shown === id),
          onclick: () => { filter = id; first = 0; render(); } }, text, " ", h("span", { class: "muted" }, num(list.workflows.filter(test).length))))),
        shown !== "file" && [h("span", { class: "grow" }),
        h("span", { class: "muted" }, ["Cochez deux workflows pour les comparer", "Cochez un deuxième workflow", "", "Deux workflows au plus"][Math.min(3, pair.length)]),
        h("button", { type: "button", id: "wf-compare", disabled: pair.length !== 2,
          onclick: () => { location.hash = href(pair[0].id, "vs", pair[1].id); } }, "Comparer")]),
      shown === "file" ? h("div", { class: "wf-files" }, files()) : rows.length ? dataTable(["", "Workflow", "État", "Étapes terminées", "Accepté", ">Durée", "Conduit par", ">Reprises"],
        rows.slice(first, first + PAGE).map(row)) : h("div", { class: "empty" }, "Aucun workflow dans ce filtre."),
      rows.length > PAGE && h("div", { class: "toolbar pager" },
        h("button", { type: "button", id: "wf-previous", disabled: !first, onclick: move(-PAGE) }, "Précédent"),
        h("span", {}, num(first + 1), " à ", num(Math.min(first + PAGE, rows.length)), " sur ", num(rows.length)),
        h("button", { type: "button", id: "wf-next", disabled: first + PAGE >= rows.length, onclick: move(PAGE) }, "Suivant")),
      list.total > list.workflows.length && h("p", { class: "note" }, `${num(list.workflows.length)} workflows affichés sur ${num(list.total)} : `,
        "ceux en cours, puis les autres par identifiant décroissant."),
    ];
  }

  // ---------------------------------------------------------------- dependencies

  const cut = (text, max) => text.length > max ? text.slice(0, max - 1) + "…" : text;

  /** Columns by depth, each step after all it reads. The inputs come first. */
  function graph(w, selected, t) {
    // Narrower beside the panel of a step.
    const narrow = selected && !w.file, [WIDTH, INPUT, GAP] = narrow ? [150, 84, 32] : w.file?.steps.some(s => s.reads.some(r => r.includes("."))) ? [160, 110, 74] : [172, 110, 46];
    const HEIGHT = 48, LINE = 14, hosts = selected && step(w, selected).hosts || [];
    const path = critical(w), depth = new Map(), pos = new Map(), columns = [];
    const inputs = [...new Set(w.steps.flatMap(s => s.dependsOn))].filter(n => !step(w, n));
    for (const n of inputs) depth.set(n, 0);
    for (const s of w.steps) depth.set(s.name, 1 + Math.max(0, ...s.dependsOn.map(n => depth.get(n))));
    for (const [n, x] of depth) (columns[x] ??= []).push(n);
    const rows = Math.max(...Array.from(columns, c => c?.length ?? 0)); // no first column without inputs
    columns.forEach((names, x) => {
      // Near the middle of what each reads, to cross fewer lines.
      const middle = n => { const ys = (step(w, n)?.dependsOn ?? []).map(p => pos.get(p)?.y ?? 0); return ys.reduce((a, b) => a + b, 0) / (ys.length || 1); };
      if (x) names.sort((a, b) => middle(a) - middle(b));
      const left = 14 + (x && columns[0] ? INPUT + GAP : 0) + Math.max(0, x - 1) * (WIDTH + GAP);
      names.forEach((n, i) => pos.set(n, { x: left, w: x ? WIDTH : INPUT, y: LINE + (rows - names.length) * (HEIGHT + LINE) / 2 + i * (HEIGHT + LINE) }));
    });
    const edges = w.steps.flatMap(s => s.dependsOn.map(n => {
      const a = pos.get(n), b = pos.get(s.name), x1 = a.x + a.w, y1 = a.y + HEIGHT / 2, y2 = b.y + HEIGHT / 2, m = b.x - GAP / 2;
      const hot = path.includes(s.name) && path[path.indexOf(s.name) + 1] === n;
      // Above one column or more: most of the way at a height of its own.
      const far = depth.get(s.name) - depth.get(n) > 1;
      const d = far ? `M${x1} ${y1}C${x1 + 30} ${y1} ${x1 + 10} ${y1 + (y2 - y1) * .25} ${x1 + GAP} ${y1 + (y2 - y1) * .3}L${b.x - GAP} ${y1 + (y2 - y1) * .85}C${b.x - 14} ${y2} ${b.x - 24} ${y2} ${b.x} ${y2}`
        : `M${x1} ${y1}C${m} ${y1} ${m} ${y2} ${b.x} ${y2}`;
      const output = (s.read ?? []).filter(r => r.name === n && r.output).map(r => r.output).join(", ");
      return { hot, line: svg("path", { class: "edge" + (hot ? " crit" : ""), d }),
        output: output && svg("text", { class: "out", x: b.x - 5, y: y2 + (y2 > y1 ? 13 : -6), "text-anchor": "end" }, cut(output, 11)) };
    })).sort((a, b) => a.hot - b.hot);
    const nodes = w.steps.map(s => {
      const p = pos.get(s.name), now = at(w, s, t), started = s.startedAt != null && s.startedAt <= t;
      const text = s.light ? s.type : now.state === "HELD" ? "Retenue · " + HELD[now.cause]
        : [now.state === "RUNNING" ? "En cours" : s.type ?? KIND[s.kind], !["RUNNING", "SUCCEEDED"].includes(now.state) && STEP[now.state][1].toLowerCase(), started && span(Math.min(until(w, s), t) - s.startedAt)].filter(Boolean).join(" · ");
      const go = () => open(w, selected === s.name ? null : s.name);
      return svg("g", { class: `node ${now.state}${s.light ? " light" : ""}${selected === s.name ? " selected" : hosts.includes(s.name) ? " host" : ""}`, id: "wf-node-" + s.name, transform: `translate(${p.x} ${p.y})`,
        tabindex: 0, role: "button", "aria-pressed": String(selected === s.name), "aria-label": `${s.name}, ${text}`,
        onclick: go, onkeydown: e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); go(); } } },
        svg("title", {}, s.name + " · " + text),
        svg("rect", { class: "box", width: WIDTH, height: HEIGHT, rx: 6 }), svg("rect", { class: "mark", y: 8, width: 4, height: HEIGHT - 16, rx: 2 }),
        svg("text", { class: "t", x: 14, y: 20 }, cut(s.name, narrow ? 17 : 20)), svg("text", { class: "s", x: 14, y: 37 }, cut(text, narrow ? 23 : 27)));
    });
    const sources = inputs.map(n => { const p = pos.get(n);
      return svg("g", { class: "input", transform: `translate(${p.x} ${p.y + 10})` }, svg("title", {}, "Entrée figée " + n),
        svg("rect", { width: INPUT, height: HEIGHT - 20, rx: 14 }), svg("text", { x: INPUT / 2, y: 18, "text-anchor": "middle" }, cut(n, narrow ? 11 : 15))); });
    const width = Math.max(...[...pos.values()].map(p => p.x + p.w)) + 14, height = LINE + rows * (HEIGHT + LINE);
    return h("div", { class: "wf-graph table-scroll" },
      svg("svg", { width, height, viewBox: `0 0 ${width} ${height}`, role: "group", "aria-label": "Dépendances des étapes" }, edges.map(e => e.line), sources, nodes, edges.map(e => e.output).filter(Boolean)));
  }

  // ---------------------------------------------------------------- time line

  /** Round times, nine at most. */
  function ticks(from, to) {
    const size = to - from, units = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 43200, 86400].map(s => s * 1000);
    const unit = units.find(u => size / u <= 9) ?? Math.ceil(size / 9 / 86400000) * 86400000;
    const offset = new Date(from).getTimezoneOffset() * 60000, found = [];
    for (let t = Math.ceil((from - offset) / unit) * unit + offset; t < to; t += unit) found.push(t);
    const text = unit < 60000 ? clock : unit < 86400000 ? t => clock(t).slice(0, 5) : t => new Date(t).toLocaleDateString("fr-FR", { day: "numeric", month: "short" });
    return found.map(t => [t, text(t)]);
  }

  function timeline(w, selected, t) {
    const from = w.acceptedAt, to = Math.max(end(w), from + 1), size = to - from, path = critical(w), marks = ticks(from, to);
    const x = v => 100 * (Math.min(to, v) - from) / size, place = (a, b) => `left:${x(a)}%;width:${x(b) - x(a)}%`;
    const gaps = w.events.filter(e => e.kind === "TAKEOVER");
    /** The longest wait in words, where there is room: on it, after the step, or before it. */
    function label(s) {
      const wait = eventsOf(w, s.name).filter(e => e.kind === "WAIT").sort((a, b) => until(w, b) - b.from - until(w, a) + a.from)[0];
      if (!wait) return null;
      const hidden = gaps.some(e => e.until <= wait.from && (e.until - e.from) / size > .1);
      const stop = until(w, wait), last = until(w, s), text = `${HELD[wait.cause]} · ${span(stop - wait.from)}`;
      const style = (stop - wait.from) / size > .22 ? `left:${x((wait.from + stop) / 2)}%;transform:translateX(-50%)`
        : x(last) <= 72 ? `left:calc(${x(last)}% + 8px)` : x(wait.from) >= 28 && !hidden ? `right:calc(${100 - x(wait.from)}% + 6px)` : null;
      return style && h("span", { class: "wf-label", style }, text);
    }
    const line = s => {
      const waiting = s.state === "SUCCEEDED" || s.state === "FAILED" ? "aucune date enregistrée" : s.state === "BLOCKED" ? "bloquée : une étape qu’elle lit a échoué" : s.state === "CANCELLED" ? "annulée avant de commencer"
        : "attend " + (s.after ?? s.dependsOn).filter(n => step(w, n) && step(w, n).state !== "SUCCEEDED").join(" et ");
      return h("button", { type: "button", id: "wf-line-" + s.name, "aria-pressed": String(selected === s.name),
        class: "wf-line" + (path.includes(s.name) ? " crit" : "") + (selected === s.name ? " selected" : ""), onclick: () => open(w, selected === s.name ? null : s.name) },
        h("span", { class: "n", title: s.name }, s.name),
        h("span", { class: "wf-track" }, s.startedAt == null ? h("span", { class: "wf-none" }, waiting) : [
          h("i", { class: `wf-bar ${s.state}${s.endedAt == null ? " open" : ""}`, style: place(s.startedAt, until(w, s)) }),
          eventsOf(w, s.name).map(e => e.kind === "WAIT"
            ? h("i", { class: "wf-wait", style: place(e.from, until(w, e)), title: `Retenue ${span(until(w, e) - e.from)} : ${WAITS[e.cause]}` })
            : [...new Set([e.from, e.until])].map(v => h("i", { class: "wf-fail", style: `left:${x(v)}%`, title: "Tentative en échec à " + clock(v) }))),
          label(s)]),
        h("span", { class: "d" }, s.startedAt == null ? "—" : span(until(w, s) - s.startedAt)));
    };
    return h("div", { class: "wf-time" },
      h("div", { class: "wf-line" }, h("span"), h("div", { class: "wf-track wf-axis" }, marks.map(([v, text]) => h("span", { style: `left:${x(v)}%` }, text))), h("span")),
      h("div", { class: "wf-over" }, marks.map(([v]) => h("i", { class: "wf-grid", style: `left:${x(v)}%` }))),
      h("div", { class: "wf-over wf-gaps" }, gaps.map(e => h("i", { class: "wf-gap", style: place(e.from, e.until) }))),
      timed(w).map(line),
      t < end(w) && h("div", { class: "wf-over wf-gaps" }, h("i", { class: "wf-future", style: `left:${x(t)}%` }), h("i", { class: "wf-now", style: `left:${x(t)}%` })));
  }

  // ---------------------------------------------------------------- explanations

  function explained(w, { event: e, effect }) {
    const link = h("a", { href: journalHref(e.from, until(w, e)) }, "Journal de ce moment");
    if (e.kind === "TAKEOVER") {
      const gone = former(w, e);
      return h("div", {}, "Personne ne conduisait : ", who(w, gone), " ", GONE[e.cause],
        gone === e.member ? ", puis a repris à " : [", ", who(w, e.member), " a pris le relais à "], clock(e.until), ".",
        h("small", {}, e.until - e.from >= 60000 ? "Aucun membre n’a pu reprendre avant : tout le cluster était arrêté, ou la majorité des votants manquait. "
          : "Les étapes en cours ont repris à leur dernier résultat enregistré. ", link));
    }
    if (e.kind === "CANCELLATION") return h("div", {}, "Annulation demandée à ", who(w, e.member), " à ", clock(e.until), ".", h("small", {}, link));
    if (e.kind === "WAIT") {
      const own = eventsOf(w, e.step), during = (a, b) => a.cause === b.cause && a.from <= until(w, b) && until(w, a) >= b.from;
      const failure = own.find(f => f.kind === "FAILURE" && during(f, e));
      // Failures that follow each other are one fact, which may outlast this wait.
      const total = failure?.count > 1 && own.some(o => o.kind === "WAIT" && o !== e && during(failure, o)) ? " en tout" : "";
      return h("div", {}, stepLink(w, e.step), e.until == null ? " est retenue : " : " a été retenue : ", WAITS[e.cause], ".",
        h("small", {}, `De ${clock(e.from)} à ${e.until == null ? "maintenant" : clock(e.until)}. `,
          failure && `${plural(failure.count, "tentative a échoué", "tentatives ont échoué")}${total}${failure.error ? " avec " + failure.error : ""}. `, link));
    }
    const failed = step(w, e.step).usage?.failed;
    const text = effect !== "failed" ? ` : ${e.count > 1 ? `${num(e.count)} tentatives ont` : `la tentative ${num(e.attempt)} a`} échoué, l’étape a recommencé.`
      : e.cause === "INDICES" ? ` a échoué : ${failed > 0 ? plural(failed, "indice", "indices") : "des indices"} en échec, plus que l’étape n’en tolère.`
      : e.cause === "CANCELLED" ? " a échoué : son lot a été annulé à part." : e.cause === "DESTINATION" ? " a échoué : la destination a refusé l’export." : " a échoué.";
    return h("div", {}, stepLink(w, e.step), text, h("small", {}, `À ${clock(e.until)}${e.error ? ", exception " + e.error : ""}. `, link));
  }

  function whySection(w, found) {
    const effects = { failed: ["bad", "Cause de l’échec"], late: ["warn", running(w) ? "Retarde la fin" : "A retardé la fin"], none: ["", "Sans effet sur la fin"] };
    return h("section", {}, h("h2", {}, ["FAILED", "CANCELLED", "CANCELLING"].includes(w.state) ? "Ce qui s’est passé" : "Ce qui a pris du temps"),
      found.length ? h("ul", { class: "wf-why" }, found.map(r => h("li", {}, h("span", { class: "t" }, r.millis >= 1000 ? span(r.millis) : ""), explained(w, r),
        r.effect ? badge(effects[r.effect]) : h("span")))) : h("p", { class: "muted" }, "Aucune attente, aucune reprise, aucune tentative en échec."),
      w.dropped > 0 && h("p", { class: "note" }, plural(w.dropped, "fait n’a", "faits n’ont"), " pas été gardé", w.dropped > 1 && "s",
        " : un workflow garde ses 300 derniers."));
  }

  const legend = (cls, text) => h("span", {}, h("i", { class: cls }), text);

  const graphSection = (w, selected, t) => h("section", {}, h("div", { class: "wf-head" }, h("h2", {}, w.file ? "Étapes" : "Dépendances"),
    h("span", { class: "note" }, "Trait épais : le chemin critique, celui qui fixe la durée")), graph(w, selected, t));
  const timeSection = (w, selected, t) => h("section", {}, h("div", { class: "wf-head" }, h("h2", {}, "Chronologie"), h("div", { class: "wf-key" }, legend("k-run", "avance"), legend("k-wait", "retenue"),
    legend("k-fail", "tentative en échec"), legend("k-gap", "personne ne conduit"), legend("k-crit", "chemin critique"))), timeline(w, selected, t));

  /** The run of a file: its values, then either the graph of its steps or the file itself. */
  function fileDetail(w, selected) {
    const t = replay ? replay.t : end(w), file = !replay && inFile(), found = reasons(w);
    const tab = (id, text, on) => opens(w, selected, on, { id, role: "tab", "aria-selected": String(file === on) }, text);
    return [
      facts([["Accepté", dated(w.acceptedAt)], [running(w) ? "En cours depuis" : "Durée", isDated(w) ? span(end(w) - w.acceptedAt) : "—"],
        ...w.file.values.map(v => [v.name, [h("span", { class: "mono" }, v.text), !v.given && h("span", { class: "muted" }, " (par défaut)")]]), ["Conduit par", conductors(w)]]),
      !replay && h("div", { class: "wf-tabs", role: "tablist", "aria-label": "Workflow" }, tab("wf-tab-graph", "Graphe", false), tab("wf-tab-file", "Fichier", true)),
      ...file ? [fileSection(w, selected)] : [graphSection(w, selected, t),
        h("div", { class: selected ? "wf-below" : "wf-page" }, timeSection(w, selected, t), selected && stepCard(w, selected)),
        (found.length > 0 || w.dropped > 0) && whySection(w, found)],
    ];
  }

  function detail(w, selected) {
    if (w.file) return fileDetail(w, selected);
    const t = replay ? replay.t : end(w), found = reasons(w);
    const late = found.filter(r => r.effect === "late" && r.event.kind !== "FAILURE").reduce((sum, r) => sum + r.millis, 0);
    return [
      facts([["Accepté", dated(w.acceptedAt)], [running(w) ? "En cours depuis" : "Durée", isDated(w) ? span(end(w) - w.acceptedAt) : "—"],
        ["Étapes terminées", `${num(w.steps.filter(s => at(w, s, t).state === "SUCCEEDED").length)} sur ${num(w.steps.length)}`], ["Conduit par", conductors(w)],
        ["Temps perdu sur le chemin critique", late ? span(late) : "aucun", "Attentes et absences de conducteur qui ont retardé la fin"]]),
      graphSection(w, selected, t), timeSection(w, selected, t), whySection(w, found),
    ];
  }

  // ---------------------------------------------------------------- file

  /** The rows a step produced or wrote, once known. */
  const rowsOf = s => s.usage?.done == null ? null : s.kind === "EXPORT" ? plural(s.usage.done, "ligne écrite", "lignes écrites")
    : s.dependsOn.length ? plural(s.usage.done, "ligne produite", "lignes produites") : plural(s.usage.done, "ligne lue", "lignes lues");

  /** Where a step without a time of its own is computed. */
  const hostsOf = (w, s, file) => s.hosts.map((n, i) => [i > 0 && (i + 1 < s.hosts.length ? ", " : " et "), opens(w, n, file, { class: "mono" }, n)]);

  /** What a step did, beside its lines. */
  function margin(w, s) {
    if (s.light) return h("small", {}, s.hosts.length ? ["Calculée dans ", hostsOf(w, s, true)] : "Copie de la map, faite à la soumission");
    const now = at(w, s, end(w)), size = Math.max(1, end(w) - w.acceptedAt), rows = now.state === "SUCCEEDED" && rowsOf(s);
    return [h("div", { class: "row" }, rows ? h("span", {}, rows) : badge(STEP[now.state]), h("b", {}, s.startedAt == null ? "—" : span(until(w, s) - s.startedAt))),
      s.startedAt != null && h("div", { class: "wf-when" }, h("i", { class: s.state, style: `left:${100 * (s.startedAt - w.acceptedAt) / size}%;width:${100 * (until(w, s) - s.startedAt) / size}%` }))];
  }

  function fileSection(w, selected) {
    const choice = (on, text) => h("button", { type: "button", id: on ? "wf-filled" : "wf-written", "aria-pressed": String(filled === on), onclick: () => { filled = on; render(); } }, text);
    const line = name => ([number, text]) => h("div", { class: "wf-code" }, h("i", { "aria-hidden": "true" }, number),
      h("span", {}, workflowFile.parts(text, w.file, filled, name).map(([cls, part, parameter]) =>
        cls === "n" ? opens(w, part, true, { class: "y-n" }, part) : cls ? h("span", { class: "y-" + cls, title: parameter }, part) : part), !text && " "));
    let first = true;
    return h("section", {}, h("div", { class: "wf-head" }, h("h2", { class: "mono" }, template(w.file.name)),
        h("div", { class: "toolbar" }, w.file.values.length > 0 && h("div", { class: "seg", role: "group", "aria-label": "Valeurs" }, choice(true, "Avec les valeurs"), choice(false, "Tel qu’écrit")),
          navigator.clipboard && h("button", { type: "button", id: "wf-copy", title: "Copie le fichier tel qu’il a été écrit", onclick: async e => {
            const button = e.currentTarget;
            try { await navigator.clipboard.writeText(w.file.text); button.textContent = "Copié"; } catch { button.textContent = "Copie refusée"; }
          } }, "Copier"))),
      h("div", { class: "wf-blocks" }, workflowFile.blocks(w.file).map(b => {
        const s = b.step && step(w, b.step), values = !s && first && w.file.values;
        first = false;
        return h("div", { class: "wf-block" + (s ? " go" : "") + (s && b.step === selected ? " selected" : ""), id: s && "wf-block-" + b.step,
          onclick: s && (() => { if (!String(window.getSelection?.() ?? "")) open(w, b.step === selected ? null : b.step, true); }) },
          h("div", { class: "wf-lines" }, b.lines.map(line(b.step))),
          h("div", { class: "wf-margin" }, s ? [margin(w, s), b.step === selected && opens(w, b.step, false, { class: "wf-see" }, "Voir dans le graphe")]
            : values && values.map(v => h("div", { class: "row" }, h("span", {}, v.name), h("b", { class: "mono" }, v.text)))));
      })));
  }

  /** What a step of the file did, under the graph. */
  function stepCard(w, name) {
    const s = step(w, name), target = workflowFile.place(w.file, s);
    const where = target && h("dl", {}, h("dt", {}, s.dependsOn.length ? "Écrit dans" : "Lit"), h("dd", { class: "mono" }, target[1]));
    return h("aside", { class: "wf-card", "aria-label": "Étape " + name }, h("div", { class: "wf-head" }, h("h3", { class: "mono" }, name),
        h("button", { type: "button", id: "wf-close", class: "link", onclick: () => open(w, null) }, "Fermer")),
      h("p", { class: "muted" }, s.type),
      s.light ? [h("p", {}, s.hosts.length ? ["Cette étape n’a pas de durée à elle : ses lignes passent directement dans ", hostsOf(w, s, false), "."]
        : "Cette étape n’a pas de durée à elle : la map a été copiée quand le workflow a été soumis."), where] : [where, stepFacts(w, name)],
      !replay && h("p", {}, opens(w, name, true, {}, "Voir dans le fichier")));
  }

  // ---------------------------------------------------------------- replay

  const SPEEDS = [1, 5, 20, 60, 300, 1200, 3600, 14400, 86400];
  const FRAME = 250;

  /** Three speeds: the whole workflow lasts about a minute with the first one. */
  function speeds(w) {
    const least = SPEEDS.findLastIndex(s => s <= (end(w) - w.acceptedAt) / 45000);
    const from = Math.min(Math.max(0, least), SPEEDS.length - 3);
    return SPEEDS.slice(from, from + 3);
  }

  function moments(w) {
    const all = [w.acceptedAt, end(w), ...w.steps.flatMap(s => [s.startedAt, s.endedAt]), ...w.events.flatMap(e => [e.from, e.until])];
    return [...new Set(all.filter(t => t != null))].sort((a, b) => a - b);
  }

  /** The moment in words. */
  function saying(w, t) {
    const gap = w.events.find(e => e.kind === "TAKEOVER" && e.from <= t && t < e.until);
    if (gap) return ["Personne ne conduit : ", who(w, former(w, gap)), " ", GONE[gap.cause]];
    const states = timed(w).map(s => ({ name: s.name, ...at(w, s, t) })), of = state => states.filter(s => s.state === state);
    const failed = of("FAILED"), held = of("HELD"), run = of("RUNNING");
    const parts = [failed.length && `${failed.map(s => s.name).join(", ")} ${failed.length > 1 ? "ont" : "a"} échoué`,
      ...held.map(s => `${s.name} est retenue (${HELD[s.cause]})`),
      run.length && `${run.map(s => s.name).join(", ")} ${run.length > 1 ? "avancent" : "avance"}`].filter(Boolean);
    return parts.join(" · ") || (t >= end(w) ? "Le workflow est terminé" : "Le workflow est accepté");
  }

  function seek(t) {
    replay.t = Math.max(replay.w.acceptedAt, Math.min(end(replay.w), t));
    render();
  }

  function play(on) {
    clearInterval(replay.timer);
    replay.timer = null;
    if (on) {
      if (replay.t >= end(replay.w)) replay.t = replay.w.acceptedAt;
      let last = performance.now();
      replay.timer = setInterval(() => {
        if (!replay || route().view !== "workflows") return stop();
        const now = performance.now(), t = replay.t + replay.speed * (now - last);
        last = now;
        if (t >= end(replay.w)) play(false);
        seek(t);
      }, FRAME);
    }
    render();
  }

  function start(w) {
    // A copy: a workflow in progress goes on behind the replay.
    const { owner, ...facts } = w; // no function can be copied
    replay = { w: { ...structuredClone(facts), owner }, t: w.acceptedAt, speed: speeds(w)[1], timer: null };
    if (inFile()) open(w, null, false); else render();
  }
  function stop() {
    clearInterval(replay?.timer);
    replay = null;
  }

  /** Built once per replay, so that the cursor stays under the pointer while the rest is drawn again. */
  function replayBar() {
    const { w } = replay, from = w.acceptedAt, to = end(w), all = moments(w), who_ = h("span"), said = h("b"), clockNow = h("span", { class: "clock" });
    const button = (id, text, onclick, cls) => h("button", { type: "button", id, class: cls, onclick }, text);
    const playing = button("wf-play", "", () => play(!replay.timer), "main");
    const back = button("wf-back", "◂ Fait précédent", () => seek(all.findLast(m => m < replay.t) ?? from));
    const next = button("wf-forward", "Fait suivant ▸", () => seek(all.find(m => m > replay.t) ?? to));
    const rates = speeds(w).map(v => [v, h("button", { type: "button", onclick: () => { replay.speed = v; render(); } }, "×" + num(v))]);
    const cursor = h("input", { type: "range", id: "wf-cursor", min: from, max: to, step: Math.max(1, Math.round((to - from) / 1000)), "aria-label": "Moment rejoué",
      oninput: e => { clearInterval(replay.timer); replay.timer = null; seek(Number(e.target.value)); } });
    const bar = h("section", { class: "wf-replay", "aria-label": "Rejeu" },
      h("div", { class: "toolbar" }, back, playing, next, h("div", { class: "seg", role: "group", "aria-label": "Vitesse" }, rates.map(([, b]) => b)), clockNow, who_),
      h("div", { class: "slide" }, w.events.map(e => h("i", { class: "tick " + e.kind, style: `left:calc(8px + (100% - 16px) * ${(e.from - from) / Math.max(1, to - from)})` })), cursor),
      h("p", {}, said),
      h("p", { class: "note" }, "Le rejeu montre les faits enregistrés pendant l’exécution. Il ne relance aucun calcul et n’écrit rien."));
    return { bar, update() {
      const { t } = replay, gap = w.events.some(e => e.kind === "TAKEOVER" && e.from <= t && t < e.until);
      playing.textContent = replay.timer ? "Pause" : "Lire";
      back.disabled = t <= from;
      next.disabled = t >= to;
      for (const [v, b] of rates) b.setAttribute("aria-pressed", String(v === replay.speed));
      clockNow.textContent = clock(t);
      who_.replaceChildren(...gap ? ["sans conducteur"] : ["conduit par ", who(w, conductorAt(w, t))]);
      said.replaceChildren(...[saying(w, t)].flat());
      cursor.value = t;
      cursor.setAttribute("aria-valuetext", clock(t));
    } };
  }

  /** The page of the replay: the same element until it stops. */
  function replayed(w, selected) {
    replay.controls ??= replayBar();
    replay.body ??= h("div", { class: "wf-page" });
    replay.root ??= page(leave(), crumbs(w), replay.controls.bar, replay.body);
    replay.controls.update();
    const focused = replay.body.contains(document.activeElement) && document.activeElement.id, scroll = replay.body.querySelector(".wf-graph")?.scrollLeft ?? 0;
    replay.body.replaceChildren(...detail(w, selected).filter(Boolean));
    replay.body.querySelector(".wf-graph").scrollLeft = scroll;
    if (focused) document.getElementById(focused)?.focus({ preventScroll: true });
    return replay.root;
  }
  const leave = () => h("button", { type: "button", id: "wf-replay", onclick: () => { stop(); render(); } }, "Quitter le rejeu");

  // ---------------------------------------------------------------- one step

  function stepPanel(w, name) {
    const panel = sidePanel(name, () => open(w, null), stepFacts(w, name));
    panel.dataset.key = w.id + "/" + name;
    return panel;
  }

  function stepFacts(w, name) {
    const s = step(w, name), t = replay ? replay.t : end(w), now = at(w, s, t), u = s.usage, last = until(w, s), events = eventsOf(w, name);
    const field = (label, ...value) => [h("dt", {}, label), h("dd", {}, value)];
    const before = (s.after ?? s.dependsOn).map(n => step(w, n)).filter(p => p?.endedAt != null).sort((a, b) => b.endedAt - a.endedAt)[0];
    const held = events.filter(e => e.kind === "WAIT").reduce((sum, e) => sum + until(w, e) - e.from, 0);
    const readers = w.steps.filter(o => o.dependsOn.includes(name)).map(o => o.name);
    const taken = s.startedAt == null ? [] : w.events.filter(e => e.kind === "TAKEOVER" && e.until > s.startedAt && e.from < last);
    const story = s.startedAt == null ? [] : [
      [s.startedAt, "Peut commencer", before ? before.name + " vient de finir" : s.after ? "elle n’attend aucune autre étape" : "elle ne lit que des entrées figées"],
      ...events.map(e => e.kind === "WAIT" ? [e.from, "Retenue " + span(until(w, e) - e.from), WAITS[e.cause]]
        : e.count > 1 ? [e.from, plural(e.count, "tentative", "tentatives") + " en échec", [e.error && e.error + ", ", "la dernière à " + clock(e.until)]]
        : [e.from, `Tentative ${num(e.attempt)} en échec`, e.error]),
      ...taken.map(e => [e.until, ["Reprise par ", who(w, e.member)], [who(w, former(w, e)), " ", GONE[e.cause]]]),
      s.endedAt != null && [s.endedAt, STEP[s.state][1]]].filter(Boolean).sort((a, b) => a[0] - b[0]);
    const recent = u?.job && Date.now() - last < 600000;
    return [
      h("div", {}, badge(STEP[now.state]), " ", h("span", { class: "muted" }, [!s.type && KIND[s.kind], now.cause && HELD[now.cause], critical(w).includes(name) && "sur le chemin critique"].filter(Boolean).join(" · "))),
      h("dl", {}, field("Début", s.startedAt == null ? "pas commencée" : clock(s.startedAt)),
        s.startedAt != null && [field("Fin", s.endedAt == null ? "—" : clock(s.endedAt)), field("Durée", span(last - s.startedAt)), held > 0 && field("dont retenue", span(held)),
          field("Conduite par", [conductorAt(w, s.startedAt), ...taken.map(e => e.member)].filter((m, i, all) => m !== all[i - 1]).map((m, i) => [i > 0 && ", puis ", who(w, m)]))],
        field("Tentatives", s.attempts ? num(s.attempts) : "—"), s.dependsOn.length > 0 && field("Lit", s.dependsOn.join(", ")), field("Lue par", readers.join(", ") || "aucune étape")),
      story.length > 0 && h("section", {}, h("h3", {}, "Déroulé"), h("ol", { class: "wf-story" }, story.map(([t, title, more]) =>
        h("li", {}, h("time", {}, clock(t)), h("div", {}, title, more && h("small", {}, more)))))),
      u && h("section", {}, h("h3", {}, "Consommation"),
        h("dl", {}, s.kind === "BATCH" ? [field("Indices calculés", `${num(u.done)} sur ${num(u.total)}`), field("Indices en échec", num(u.failed))]
          : [u.done != null && field(s.kind === "EXPORT" ? "Lignes écrites" : s.type ? "Lignes produites" : "Entrées produites", num(u.done)),
            u.tasks != null && field("Tâches", num(u.tasks), u.retries > 0 && `, ${plural(u.retries, "relancée", "relancées")}`),
            u.stageMillis != null && field("Temps passé dans les phases", span(u.stageMillis)),
            u.shuffledBytes > 0 && field("Échangé entre phases", bytes(u.shuffledBytes)), u.receivedBytes > 0 && field("Reçu d’autres membres", bytes(u.receivedBytes))]),
        s.kind !== "BATCH" && h("p", { class: "note" }, "Chiffres de la dernière tentative.", recent && [" ", h("a", { href: "#datasets/" + encodeURIComponent(u.job) }, "Voir son job"), ", gardé dix minutes."])),
      s.kind === "BATCH" && s.child && h("a", { href: "#batches/" + encodeURIComponent(s.child) }, "Ouvrir le lot"),
      s.startedAt != null && around(w, s, last)];
  }

  /** What the cluster went through while a step ran. */
  function around(w, s, last) {
    const key = w.id + "/" + s.name, link = h("a", { href: journalHref(s.startedAt, last) }, `Tout le journal de ${clock(s.startedAt).slice(0, 5)} à ${clock(last).slice(0, 5)}`);
    if (journal?.key !== key) readJournal(key);
    const events = journal.events && journal.events.filter(e => e.time >= s.startedAt && e.time <= last).sort((a, b) => a.time - b.time);
    return h("section", {}, h("h3", {}, "Journal du cluster"),
      events === undefined ? h("p", { class: "muted" }, "Chargement…") : events === false ? h("p", { class: "muted" }, "Journal indisponible sur ce membre.")
        : !events.length ? h("p", { class: "muted" }, "Aucun événement conservé pendant cette étape.")
        : [h("ol", { class: "wf-story" }, events.slice(0, 5).map(e => h("li", {}, h("time", {}, clock(e.time)), h("div", {}, e.title, h("small", {}, e.detail))))),
          events.length > 5 && h("p", { class: "muted" }, plural(events.length - 5, "autre événement", "autres événements"))],
      link);
  }

  // ---------------------------------------------------------------- comparison

  function compare(a, b) {
    const total = w => end(w) - w.acceptedAt, scale = Math.max(1, total(a), total(b)), least = Math.max(1000, scale / 100), path = critical(a);
    const length = (w, s) => s?.startedAt == null ? null : until(w, s) - s.startedAt;
    const signed = d => Math.abs(d) < 1000 ? "=" : (d > 0 ? "+ " : "− ") + span(Math.abs(d));
    const delta = d => h("span", { class: "delta" + (d > least ? " up" : d < -least ? " down" : "") }, d == null ? "—" : signed(d));
    const because = n => {
      const x = step(a, n), y = step(b, n), found = [];
      const waits = new Map();
      for (const e of eventsOf(a, n)) {
        if (e.kind === "WAIT") waits.set(HELD[e.cause], (waits.get(HELD[e.cause]) ?? 0) + until(a, e) - e.from);
        else if (!eventsOf(a, n).some(o => o.kind === "WAIT" && o.cause === e.cause)) found.push(e.count > 1 ? num(e.count) + " tentatives en échec" : `tentative ${num(e.attempt)} en échec`);
      }
      if (x?.startedAt != null) for (const e of a.events) {
        const alone = e.kind === "TAKEOVER" ? Math.min(e.until, until(a, x)) - Math.max(e.from, x.startedAt) : 0;
        if (alone > 0) waits.set("sans conducteur", (waits.get("sans conducteur") ?? 0) + alone);
      }
      found.unshift(...[...waits].filter(([, millis]) => millis >= 1000).map(([why, millis]) => `${why}, ${span(millis)}`));
      if (!x || !y) found.push(x ? "absente de la référence" : "seulement dans la référence");
      else {
        if (x.state !== y.state) found.push(`${STEP[x.state][1].toLowerCase()} au lieu de ${STEP[y.state][1].toLowerCase()}`);
        if (x.attempts !== y.attempts && x.startedAt != null && y.startedAt != null) found.push(`${plural(x.attempts, "tentative", "tentatives")} au lieu de ${num(y.attempts)}`);
        if (x.usage?.total != null && y.usage?.total != null && x.usage.total !== y.usage.total) found.push(`${num(x.usage.total)} indices au lieu de ${num(y.usage.total)}`);
      }
      return found.join(" ; ");
    };
    const difference = total(a) - total(b), sign = difference < 0 ? -1 : 1;
    const chain = path.toReversed().map(n => [n, length(a, step(a, n)) - (length(b, step(b, n)) ?? 0)]).filter(([, d]) => Math.abs(d) >= least).sort((x, y) => sign * (y[1] - x[1]));
    const card = (w, title) => h("div", {}, h("span", { class: "muted" }, title), h("a", { class: "mono", href: href(w.id) }, w.id),
      h("div", {}, h("b", { class: "big" }, span(total(w))), " ", badge(STATE[w.state])),
      h("span", { class: "muted" }, dated(w.acceptedAt), " · ", plural(w.events.filter(e => e.kind === "TAKEOVER").length, "reprise", "reprises"), " · conduit par ", conductors(w)));
    const bar = (w, s, cls) => s?.startedAt != null && h("i", { class: cls, style: `left:${100 * (s.startedAt - w.acceptedAt) / scale}%;width:${100 * length(w, s) / scale}%` });
    const names = [...new Set([...a.steps, ...b.steps].map(s => s.name))];
    return [h("div", { class: "wf-versus" }, card(a, "Exécution examinée"), card(b, "Référence")),
      h("section", {}, h("h2", {}, Math.abs(difference) < 1000 ? "Même durée" : `D’où viennent les ${span(Math.abs(difference))} ${difference > 0 ? "de plus" : "de moins"}`),
        chain.length ? h("ul", { class: "wf-why" }, chain.map(([n, d]) => h("li", {}, h("span", { class: "t" }, signed(d)), h("div", {}, h("a", { class: "mono", href: href(a.id, n) }, n), h("small", {}, because(n))), h("span"))))
          : h("p", { class: "muted" }, "Aucune étape du chemin critique n’a un écart notable."),
        h("p", { class: "note" }, "Seules comptent ici les étapes du chemin critique : allonger les autres ne change pas la fin.")),
      h("section", {}, h("div", { class: "wf-head" }, h("h2", {}, "Étape par étape"), h("div", { class: "wf-key" }, legend("k-run", a.id), legend("k-b", b.id))),
        h("div", { class: "wf-cmp" }, h("div", { class: "h" }, ["Étape", "Depuis l’acceptation", "Examinée", "Référence", "Écart", "Ce qui diffère"].map(t => h("span", {}, t))),
          names.map(n => { const x = step(a, n), y = step(b, n), dx = length(a, x), dy = length(b, y);
            return h("div", { class: path.includes(n) && "crit" }, h("a", { class: "n", title: n, href: x ? href(a.id, n) : href(b.id, n) }, n), h("div", { class: "duo" }, bar(a, x, "a"), bar(b, y, "b")),
              h("span", {}, dx == null ? "—" : span(dx)), h("span", {}, dy == null ? "—" : span(dy)), delta(dx == null || dy == null ? null : dx - dy), h("small", {}, because(n))); })))];
  }

  // ---------------------------------------------------------------- pages

  const crumbs = (w, title) => h("div", { class: "crumbs" }, h("a", { href: "#workflows" }, "Workflows"), h("span", { class: "sep" }, "/"), !title && w.file && [h("span", { class: "mono" }, template(w.file.name)), h("span", { class: "sep" }, "/")],
    h("h2", { class: title ? null : "mono" }, title ?? w.id), !title && w.state && badge(STATE[w.state]));

  function missing(id) {
    const w = known.get(id);
    return !w ? "Chargement…" : w.error === "Unknown workflow" ? ["Le workflow ", h("span", { class: "mono" }, id), " n’existe pas ou plus."] : "Suivi des workflows indisponible.";
  }

  /** The page, with the panel of the step selected. */
  function view(args) {
    const [id, name] = args, ids = wanted(args);
    if (replay && (ids.length !== 1 || replay.w.id !== id)) stop();
    if (!id) return page(null, viewList());
    const absent = ids.find(i => !known.get(i)?.steps);
    if (absent) return page(null, crumbs({ id }), h("div", { class: "empty" }, missing(absent)));
    if (ids.length === 2) return page(h("button", { type: "button", id: "wf-swap", onclick: () => { location.hash = href(ids[1], "vs", ids[0]); } }, "Inverser"),
      crumbs(null, "Comparaison"), compare(known.get(ids[0]), known.get(ids[1])));
    const w = replay ? replay.w : told(known.get(id)), asked = name && (w.owner?.(name) ?? name), selected = step(w, asked) && asked;
    const panel = selected && !w.file && stepPanel(w, selected);
    if (replay) return [replayed(w, selected), panel];
    if (!isDated(w)) return [page(null, crumbs(w), h("div", { class: "notice" }, "Ce workflow s’est terminé avec une version de Legio qui n’enregistrait pas l’historique : ses étapes ne sont pas datées."),
      detail(w, selected)), panel];
    return [page([!running(w) && h("button", { type: "button", id: "wf-with", onclick: () => { chosen.clear(); chosen.add(id); filter = ""; location.hash = "#workflows"; } }, "Comparer…"),
      h("button", { type: "button", class: "main", id: "wf-replay", onclick: () => start(w) }, "Rejouer à l’écran")],
      crumbs(w), w.error && h("div", { class: "notice" }, w.error === "Unknown workflow" ? "Ce workflow vient d’être effacé." : "Le suivi ne répond plus : ces faits sont les derniers reçus."),
      detail(w, selected)), panel];
  }

  return { refresh, view, critical, at, reasons, ticks };
})();
