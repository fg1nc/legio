// Local page of legio-console --ui. Plain JavaScript, no dependency, on top of common.js (shared
// with the web console of legio-server). Forms run console commands through POST /api/run
// (the shell's own commands, the same output); the cluster view comes live from /api/events.
// The forms build their commands with command(): what is typed in a field is always data.
// Views below; #partitions[/<member>], #maps[/<map>], #files[/<path>], #datasets[/<job>] and #tasks[/<job>] take arguments.
"use strict";

/** The session token, for the header of the page's calls; reads go with the session cookie. */
const TOKEN = document.querySelector('meta[name="legio-token"]').content;

const state = {
  info: null,            // last "info" event: the document of info --json
  apps: null,            // last "apps" event: the document of apps --json
  undeployed: null,      // the result of the last undeploy of this visit
  live: false,
  selectedPartition: null,
  datasets: null, datasetsError: null,
  openMap: { name: "" }, // the name typed to open a map
  map: null,             // explorer and entry form of the open map
  structures: { open: "counter", form: { counter: "visites", delta: "1", set: "tags", setValue: "", queue: "jobs", queueValue: "",
    capacity: "", wait: "0", topic: "actu", topicValue: "" }, log: [] },
  files: { path: null, listing: null, error: null, view: null, open: null, sending: null },
  compute: { open: "fill", form: { count: "10000", seed: "2026", n: "5", map: "orders", key: "", nodesMap: "" }, log: [] },
  terminal: { open: false, lines: [], history: [], index: 0, prompt: "legio> ", busy: false },
  quit: false, expired: false,
};

// ---------------------------------------------------------------- calls

/** The console that gave this page its token has stopped. Another one may answer at the same address. */
const EXPIRED = "Session expirée : ouvrez l’adresse affichée par legio-console à son dernier démarrage.";

/** fetch with the token; JSON answers parsed, errors thrown with the server's message and status, and expired: true on a 401. */
async function api(url, init) {
  let res;
  try {
    res = await fetch(url, { ...init, headers: { "X-Legio-Token": TOKEN, ...(init && init.headers) } });
  } catch (error) {
    if (error.name === "AbortError") throw error;
    throw Object.assign(new Error(requestMessage(error), { cause: error }), { name: error.name });
  }
  let body = null;
  try { body = await res.json(); } catch (e) { if (res.ok && res.status !== 204) throw e; }
  if (res.status === 401) throw Object.assign(new Error(EXPIRED), { status: 401, expired: true });
  if (!res.ok) throw Object.assign(new Error((body && body.error) || `${res.status} ${res.statusText}`), { status: res.status });
  return body;
}

/** Runs a console command given as words: { code, output, errors, finished, prompt }. */
async function run(words, signal) {
  const form = new URLSearchParams();
  for (const w of words) form.append("w", String(w));
  const result = await api("/api/run", { method: "POST", body: form, signal });
  if (result.finished) stopped();
  return result;
}

/**
 * The words of a form's command: its name (one word, or two as in ["set", "add"]), the options the
 * page generates, then "--" and the operands typed in the form. After "--" no word is an option:
 * a key "--help", a value "-42" or a path "-f" is sent as typed. No "--" without operands.
 */
function command(name, operands = [], options = []) {
  const words = [...[].concat(name), ...options];
  return operands.length === 0 ? words : [...words, "--", ...operands];
}

/** An option and its value in one word, --name=value: a value such as -5 is never read as an option. */
const option = (name, value) => `${name}=${value}`;

/** A --json command's document (see command()); null when absent (code 1); throws with the command's error. */
async function runJson(name, operands = [], options = [], signal) {
  const r = await run(command(name, operands, [...options, "--json"]), signal);
  if (r.code !== 0 && r.code !== 1) throw Object.assign(new Error(r.errors || r.output || `code ${r.code}`), { code: r.code });
  return r.output ? JSON.parse(r.output) : null;
}

/** A URL of the page's API, for links and the event stream: the session cookie opens it, no token in it. */
const withToken = (path, params) => params ? path + "?" + new URLSearchParams(params) : path;

/** The words of a command as the shell would show them. */
const commandText = words => words.map(w => /^[^\s"]+$/.test(w) ? w : `"${w}"`).join(" ");

/** A text input bound to obj[key]: re-rendering keeps what was typed. */
function field(obj, key, attrs) {
  return h("input", { ...attrs, value: obj[key], oninput: e => { obj[key] = e.target.value; } });
}

/** A command's output as a block: the command, then its output and errors. */
function resultBlock(entry) {
  return h("div", { class: "entry" },
    h("div", { class: "cmd" }, "legio> " + entry.command),
    entry.output ? h("pre", {}, entry.output) : null,
    entry.errors ? h("pre", { class: "err" }, entry.errors) : null,
    !entry.output && !entry.errors ? h("pre", { class: "muted" }, entry.code === 0 ? "(fait)" : `(code ${entry.code})`) : null);
}

/** Runs words; the result for resultBlock(), a failed call included. */
async function execute(words) {
  try {
    const r = await run(words);
    return { command: commandText(words), output: r.output, errors: r.errors, code: r.code };
  } catch (err) {
    return { command: commandText(words), output: "", errors: err.message, code: -1 };
  }
}

/** Keeps a result at the top of log (at most 30), then re-renders. */
function keep(log, entry) {
  log.unshift(entry);
  log.length = Math.min(log.length, 30);
  render();
}

/** The commands of destroy() without an answer yet. */
const destroying = new Set();
/** Whether destroy() runs these words: a button drawn meanwhile stays disabled. */
const isDestroying = words => destroying.has(commandText(words));

/**
 * Runs a command that deletes or replaces data: asks first, disables button until the answer, then show(result) tells how it
 * ended. Draw the button with disabled: isDestroying(words) when its view can be drawn again during the call.
 */
async function destroy(button, question, words, show) {
  if (isDestroying(words) || !confirm(question)) return;
  const key = commandText(words);
  destroying.add(key);
  button.disabled = true;
  const entry = await execute(words);
  destroying.delete(key);
  button.disabled = false;
  show(entry);
}

// ---------------------------------------------------------------- routing

const VIEWS = ["cluster", "members", "network", "flux", "cp", "maintenance", "trust", "partitions", "balance", "transfers",
  "maps", "files", "structures", "datasets", "tasks", "batches", "workflows", "compute", "apps", "events", "logs", "sql", "jobs", "about"];

const selectPartition = id => { state.selectedPartition = id; render(); };

function render() {
  const { view, args } = route();
  closeLogs();
  if (view !== "maps" || args[0]) state.mapOverview = null;
  if (view !== "apps") state.undeployed = null;
  if (state.map && (view !== "maps" || args[0] !== state.map.name)) {
    state.map.explorer.close();
    state.map = null;
  }
  const info = state.info;
  // What the node's description is enough to draw, once it is there.
  const cluster = { cluster: () => observatory.overview(info),
    trust: () => page(null, trustedNodesPanel()),
    partitions: () => partitionsView(info, state.selectedPartition, selectPartition, args[0]),
    balance: () => balanceView(info, state.selectedPartition, selectPartition),
    transfers: () => transfersView(info, state.selectedPartition, selectPartition) }[view];
  observatory.mount(cluster ? info ? cluster() : loading(null)
    : { logs: viewLogs, cp: cpMonitor.view, maintenance: rolling.view, maps: viewMaps, files: viewFiles, structures: viewStructures,
      datasets: viewDatasets, tasks: viewTasks, batches: viewBatches, workflows: viewWorkflows, sql: () => sqlStudio.view(), jobs: () => jobs.view(), compute: viewCompute, apps: viewApps }[view]?.(args)
      ?? observatory.extra(view, networkView));
  renderHeader();
}

function renderHeader() {
  const info = state.info;
  const cluster = document.getElementById("cluster-name");
  cluster.textContent = cluster.title = info ? info.cluster : "…";
  const live = document.getElementById("live");
  live.classList.toggle("on", state.live);
  live.classList.toggle("off", !state.live && (!state.quit || state.expired));
  document.getElementById("live-label").textContent = state.expired ? "Session expirée" : state.quit ? "Arrêtée" : state.live ? "En direct" : "Reconnexion…";
  observatory.header();
  const local = info && info.members.find(m => m.uuid === info.localMember);
  live.title = local ? `Console de ${memberLabel(local)}, membre ${local.lite ? "lite" : "de données"}, `
    + `mise à jour à ${observatory.updated()}` : "";
}

/** Views that show the live cluster state re-render when it changes; the others keep their forms. */
function liveUpdate() {
  if (["cluster", "members", "network", "flux", "cp", "maintenance", "trust", "partitions", "balance", "transfers", "events", "about"]
    .includes(route().view)) render();
  else renderHeader();
}

// ---------------------------------------------------------------- SQL Studio

/** A React module (src/main/web), loaded when it is first shown. Its elements stay between renders. */
const sqlStudio = {
  view() {
    if (this.root) return this.root;
    const body = h("div", {}, loading(null));
    this.root = page(null, body);
    this.ready = import("/ui/studio/sql-studio.js").then(studio => studio.mount(body, this.root.querySelector(".acts")));
    this.ready.catch(e => body.replaceChildren(h("p", { class: "error", role: "alert" }, "SQL Studio indisponible. " + requestMessage(e))));
    return this.root;
  },
  /** Opens the studio with a query on one file or directory of a tree. */
  async open(path) {
    this.view();
    location.hash = "#sql";
    (await this.ready).open(path);
  },
};

// ---------------------------------------------------------------- detached jobs

/** A React module too, with its details in a panel on the right. */
const jobs = {
  view() {
    if (!this.root) {
      const body = h("div", { class: "jobs" }, loading(null));
      this.root = page(null, body);
      this.panel = h("aside", { class: "side", "aria-label": "Détail" });
      import("/ui/studio/jobs.js").then(module => module.mount(body, {
        panel: this.panel,
        showPanel: shown => { this.shown = shown; if (route().view === "jobs") render(); },
        visible: () => route().view === "jobs" && !state.quit,
        memberName: uuid => { const m = state.info?.members.find(m => m.uuid === uuid); return m ? memberLabel(m) : shortId(uuid); },
      })).catch(e => body.replaceChildren(h("p", { class: "error", role: "alert" }, "Calculs indisponibles. " + requestMessage(e))));
    }
    return this.shown ? [this.root, this.panel] : this.root;
  },
};

const networkView = createNetworkView(api, () => { if (!state.quit && route().view === "network") render(); });

function viewApps() {
  const apps = state.apps ? state.apps.applications : null;
  if (!apps) return loading(null);
  return page(null, state.undeployed && h("div", { class: "log", role: "status" }, resultBlock(state.undeployed)), apps.length === 0
    ? h("div", { class: "empty" }, "Aucune application. Le premier calcul y range les classes de la console.")
    : dataTable(["Identifiant", ">Classes", ">Taille", "Déployée", ""], apps.map(a => h("tr", {},
      h("td", { class: "mono" }, a.id),
      h("td", { class: "num" }, num(a.classes)),
      h("td", { class: "num" }, bytes(a.bytes)),
      h("td", { class: "muted" }, new Date(a.deployedAt).toLocaleString("fr-FR")),
      h("td", { class: "num" }, h("button", { type: "button", class: "danger", disabled: isDestroying(command("undeploy", [a.id])),
        onclick: e => destroy(e.target, `Retirer l’application ${a.id} du cluster ?`, command("undeploy", [a.id]), entry => {
          state.undeployed = entry;
          if (route().view === "apps") render();
        }) }, "Retirer"))))));
}

// ---------------------------------------------------------------- maps

function viewMaps([name]) {
  if (!name) {
    const open = state.openMap;
    const go = e => { e.preventDefault(); if (open.name) location.hash = "#maps/" + encodeURIComponent(open.name); };
    return mapOverview(api, h("form", { class: "toolbar", onsubmit: go },
      field(open, "name", { id: "open-map", "aria-label": "Nom de la map à ouvrir", placeholder: "Ouvrir une map…" }),
      h("button", { type: "submit" }, "Ouvrir")));
  }
  if (!state.map || state.map.name !== name) openMap(name);
  const m = state.map;
  return mapPage(name, m.replicated ? null : m.stats, [
    h("button", { type: "button", onclick: loadMap }, "Actualiser"),
    h("button", { type: "button", class: "danger", disabled: isDestroying(command("clear", [m.name], mapOptions(m, false))),
      onclick: e => destroy(e.target, `Vider la map ${m.name} ?`, command("clear", [m.name], mapOptions(m, false)),
        entry => showResult(m, entry)) }, "Vider"),
    h("button", { type: "button", id: "write-entry", class: "main", onclick: () => { m.side = true; render(); m.key.focus(); } },
      "Écrire une entrée")],
    m.explorer, m.side && m.aside,
    h("label", { class: "check" }, h("input", { id: "replicated", type: "checkbox", checked: m.replicated,
      onchange: e => {
        m.replicated = m.consistency.disabled = e.target.checked;
        m.stats = null; m.explorer.reset(); loadMap();
      } }), "Map répliquée"));
}

/** The explorer and the entry form of a map: the same elements until another one is opened. */
function openMap(name) {
  const m = state.map = { name, replicated: false, stats: null, side: false };
  m.explorer = createMapExplorer((offset, size, filter, signal) =>
    runJson("list", [name, ...(filter ? [filter] : [])],
      [option("--offset", offset), option("--limit", size), ...mapOptions(m, false)], signal),
    entry => { m.key.value = entry.key; m.value.value = entry.value; m.side = true; render(); });
  const labelled = (label, input, title) => h("label", { title }, label, input);
  m.key = h("input", { id: "entry-key" });
  m.value = h("input", { id: "entry-value" });
  m.ttl = h("input", { id: "entry-ttl", type: "number", min: "0", placeholder: "Aucune" });
  // Only a plain put takes a time to live.
  m.when = h("select", { id: "entry-when", onchange: () => { m.ttl.disabled = m.when.value !== "put"; } },
    [["put", "Toujours"], ["putIfAbsent", "Si la clé est absente"], ["replace", "Si la clé existe"]]
      .map(([value, label]) => h("option", { value }, label)));
  m.consistency = h("select", { id: "entry-consistency" }, ["", "ONE", "QUORUM", "ALL"].map(c =>
    h("option", { value: c }, c || "Par défaut")));
  m.result = h("div", { class: "log", role: "status" });
  const key = name => command(name, [m.name, m.key.value], mapOptions(m, true));
  const write = e => {
    e.preventDefault();
    const ttl = m.when.value === "put" && m.ttl.value ? [option("--ttl", m.ttl.value)] : [];
    mapCommand(command(m.when.value, [m.name, m.key.value, m.value.value], [...ttl, ...mapOptions(m, true)]));
  };
  m.aside = sidePanel("Entrée", () => { m.side = false; m.explorer.unselect(); render(); }, m.explorer.detail,
    h("form", { class: "form", novalidate: true, onsubmit: write },
      labelled("Clé", m.key), labelled("Valeur", m.value),
      h("div", { class: "fields" }, labelled("Écrire", m.when),
        labelled("Durée de vie (s)", m.ttl, "Maps partitionnées uniquement"),
        labelled("Cohérence", m.consistency, "Pour une clé, en lecture et en écriture")),
      h("div", { class: "toolbar" }, h("button", { type: "submit", class: "main" }, "Écrire"),
        h("button", { type: "button", title: "get", onclick: () => mapCommand(key("get"), false) }, "Lire"),
        h("button", { type: "button", title: "contains", onclick: () => mapCommand(key("contains"), false) }, "Vérifier"),
        h("button", { type: "button", title: "del", class: "danger", onclick: e =>
          destroy(e.target, `Supprimer la clé « ${m.key.value} » de la map ${m.name} ?`, key("del"), entry => showResult(m, entry)) },
        "Supprimer"))),
    m.result);
  loadMap();
}

/** The options of the open map: --replicated, --consistency. */
function mapOptions(m, singleKey) {
  const options = [];
  if (m.replicated) options.push("--replicated");
  if (singleKey && m.consistency.value && !m.replicated) options.push(option("--consistency", m.consistency.value));
  return options;
}

async function loadMap() {
  const m = state.map;
  m.explorer.load();
  if (!m.replicated) {
    try {
      const stats = await runJson("stats", [m.name]);
      if (!m.replicated) m.stats = stats?.stats;
    } catch { m.stats = null; }
  }
  if (state.map === m && route().view === "maps") render();
}

/** Runs a map command and shows its result. */
async function mapCommand(words, write) {
  const m = state.map;
  showResult(m, await execute(words), write);
}

/** Shows the result of a command of m, unless another map is open; a write reloads the entries. */
function showResult(m, result, write = true) {
  if (state.map !== m) return;
  m.side = true;
  m.result.replaceChildren(resultBlock(result));
  if (write) loadMap(); else render();
}

// ---------------------------------------------------------------- structures

/**
 * A menu of command groups and the form of the open one, then the results. A group is
 * [id, title, note, fields as [key, label, input attributes], actions as [label, words, main, question]].
 * An action with a question deletes or replaces data: see destroy().
 * The command checks the values, not the browser: what is typed is always sent.
 */
function commandForms(store, groups, hint) {
  const [, title, note, fields, actions] = groups.find(([id]) => id === store.open);
  // The words are read at the click: the page is not drawn again while typing.
  const go = async ([, words, , question], button) => {
    if (question) destroy(button, question(), words(), entry => keep(store.log, entry));
    else keep(store.log, await execute(words()));
  };
  const main = actions.find(([, , main]) => main) ?? actions[0];
  return h("div", { class: "commands" },
    h("div", { class: "menu", role: "group", "aria-label": "Commandes" }, groups.map(([id, label]) => h("button", {
      id: "form-" + id, type: "button", "aria-pressed": String(id === store.open),
      onclick: () => { store.open = id; render(); } }, label))),
    h("div", {},
      h("form", { class: "form", novalidate: true, onsubmit: e => { e.preventDefault(); go(main, e.target.querySelector("[type=submit]")); } },
        h("h2", {}, title), note && h("p", { class: "note" }, note),
        fields.length > 0 && h("div", { class: "fields" }, fields.map(([key, label, attrs]) =>
          h("label", {}, label, field(store.form, key, { id: "field-" + key, ...attrs })))),
        h("div", { class: "toolbar" }, actions.map(action => {
          const [label, words, , question] = action;
          return h("button", { type: action === main ? "submit" : "button", class: action === main ? "main" : question && "danger",
            disabled: question && isDestroying(words()), onclick: action === main ? null : e => go(action, e.target) }, label);
        }))),
      h("section", {}, h("h2", {}, "Résultats"),
        store.log.length === 0 ? h("p", { class: "note" }, hint) : h("div", { class: "log" }, store.log.map(resultBlock)))));
}

function viewStructures() {
  const f = state.structures.form;
  const capacity = () => f.capacity ? [option("--capacity", f.capacity)] : [];
  const size = ["capacity", "Capacité", { type: "number", min: "1", placeholder: "Sans limite",
    title: "Fixée au premier accès, la même à chaque appel" }];
  return page(null, commandForms(state.structures, [
    ["counter", "Compteur", null, [["counter", "Nom"], ["delta", "Incrément", { type: "number" }]], [
      ["Ajouter", () => command(["counter", "add"], [f.counter, f.delta || "1"]), true],
      ["Lire", () => command(["counter", "get"], [f.counter])]]],
    ["set", "Ensemble", null, [["set", "Nom"], ["setValue", "Élément"]], [
      ["Ajouter", () => command(["set", "add"], [f.set, f.setValue]), true],
      ["Retirer", () => command(["set", "remove"], [f.set, f.setValue]), false,
        () => `Retirer « ${f.setValue} » de l’ensemble ${f.set} ?`],
      ["Lister", () => command(["set", "list"], [f.set])]]],
    ["queue", "File", null, [["queue", "Nom"], ["queueValue", "Élément"], size,
      ["wait", "Attente au plus (s)", { type: "number", min: "0", max: "300", title: "Pour retirer un élément d’une file vide" }]], [
      ["Déposer", () => command(["queue", "offer"], [f.queue, f.queueValue], capacity()), true],
      ["Consulter", () => command(["queue", "peek"], [f.queue], capacity())],
      ["Retirer", () => command(["queue", "poll"], [f.queue],
        [...capacity(), ...(f.wait && f.wait !== "0" ? [option("--wait", f.wait)] : [])]), false,
        () => `Retirer le premier élément de la file ${f.queue} ? Les autres membres ne le recevront plus.`],
      ["Compter", () => command(["queue", "size"], [f.queue], capacity())]]],
    ["topic", "Topic", null, [["topic", "Nom"], ["topicValue", "Message"], size], [
      ["Publier", () => command(["topic", "publish"], [f.topic, f.topicValue], capacity()), true]]],
    ["id", "Identifiant", "Un identifiant triable, croissant sur ce membre.", [], [
      ["Générer", () => command("id"), true]]],
  ], "Les commandes lancées ici et leurs résultats s’affichent ici."));
}

// ---------------------------------------------------------------- files

function viewFiles(args) {
  const path = args.join("/");
  const f = state.files;
  if (f.path !== path) {
    f.path = path; f.listing = null; f.error = null; f.view = null; f.open = null;
    loadListing();
  }
  const segments = path ? path.split("/") : [];
  const href = n => "#files" + (n ? "/" + segments.slice(0, n).map(encodeURIComponent).join("/") : "");
  const crumbs = h("div", { class: "crumbs" },
    h("a", { href: href(0), class: "mono" }, "legio:/demo"),
    segments.map((s, i) => [h("span", { class: "sep" }, "/"), h("a", { href: href(i + 1), class: "mono" }, s)]));
  const child = name => (path ? path + "/" : "") + name;
  let body;
  if (f.error) body = h("div", { class: "empty error" }, f.error);
  else if (!f.listing) body = h("div", { class: "empty" }, "Chargement…");
  else if (f.listing.entries.length === 0) body = h("div", { class: "empty" }, "Répertoire vide");
  else body = dataTable(["Nom", ">Taille", "Modifié", ""], f.listing.entries.map(e => {
    const pick = () => { f.open = f.open === e.path ? null : e.path; f.view = null; render(); };
    return h("tr", { class: "go" + (f.open === e.path ? " selected" : ""), onclick: ev => { if (!ev.target.closest("a")) pick(); } },
      h("td", {}, icon(e.directory ? "folder" : "box"), " ", e.directory
        ? h("a", { href: "#files/" + e.path.split("/").map(encodeURIComponent).join("/") }, e.name + "/")
        : h("button", { type: "button", class: "name", id: "file-" + e.path }, e.name)),
      h("td", { class: "num" }, e.directory ? "" : bytes(e.size)),
      h("td", { class: "muted" }, new Date(e.modified).toLocaleString("fr-FR")),
      h("td", { class: "num" }, h("button", { type: "button", class: "dismiss", "aria-label": "Actions sur " + e.name },
        icon("chevron-right"))));
  }));

  const upload = h("input", { type: "file", multiple: true, hidden: true, "aria-label": "Fichiers à déposer", onchange: ev =>
    uploadFiles([...ev.target.files], child) });
  const result = f.view && h("div", { class: "log", role: "status" }, resultBlock(f.view));
  const entry = f.listing?.entries.find(e => e.path === f.open);
  return [page([
    h("button", { type: "button", onclick: loadListing }, "Actualiser"),
    h("button", { type: "button", id: "new-directory", onclick: () => {
      const name = prompt("Nom du nouveau dossier :");
      if (name) fileCommand(command("mkdir", [child(name)]));
    } }, "Nouveau dossier"),
    h("button", { type: "button", id: "upload", class: "main", disabled: !!f.sending, onclick: () => upload.click() },
      f.sending ?? "Déposer un fichier"), upload],
    crumbs, body, !entry && result),
    entry && sidePanel(entry.name, () => { f.open = null; f.view = null; render(); },
      h("dl", {}, h("dt", {}, "Chemin"), h("dd", { class: "mono" }, entry.path),
        !entry.directory && [h("dt", {}, "Taille"), h("dd", {}, bytes(entry.size))],
        h("dt", {}, "Modifié"), h("dd", {}, new Date(entry.modified).toLocaleString("fr-FR"))),
      h("div", { class: "toolbar" },
        !entry.directory && [
          h("button", { type: "button", onclick: () => fileCommand(command("cat", [entry.path]), true) }, "Afficher"),
          entry.name.endsWith(".parquet") && h("button", { type: "button", id: "query-file",
            onclick: () => sqlStudio.open(f.listing.tree + "/" + entry.path) }, "Interroger en SQL"),
          h("a", { class: "button", href: withToken("/api/files/content", { path: entry.path }), download: entry.name }, "Télécharger")],
        h("button", { type: "button", onclick: () => {
          const to = prompt(`Déplacer ou renommer ${entry.path} vers :`, entry.path);
          if (to && to !== entry.path) fileCommand(command("mv", [entry.path, to]));
        } }, "Renommer"),
        h("button", { type: "button", class: "danger", disabled: isDestroying(command("rm", [entry.path])), onclick: e =>
          destroy(e.target, `Supprimer ${entry.path} ?`, command("rm", [entry.path]), result => { f.view = result; loadListing(); })
        }, "Supprimer")), result)];
}

/** Sends the chosen files one after the other, whatever happens to each; child(name) is the path where one goes. */
async function uploadFiles(files, child) {
  const f = state.files;
  const replaced = files.map(file => file.name).filter(name => f.listing?.entries.some(e => e.name === name));
  if (replaced.length && !confirm(`Remplacer ${replaced.join(", ")} ?`)) return render();
  const sent = [], failed = [];
  for (const file of files) {
    f.sending = files.length > 1 ? `Envoi ${sent.length + failed.length + 1} sur ${files.length}…` : "Envoi…";
    if (route().view === "files") render();
    try {
      sent.push(await api(withToken("/api/files/content", { path: child(file.name) }), { method: "PUT", body: file }));
    } catch (err) {
      failed.push(`${file.name} : ${err.message}`);
    }
  }
  f.sending = null;
  const total = `${num(sent.length)} envoyé${sent.length > 1 ? "s" : ""}` + (failed.length ? `, ${num(failed.length)} en échec` : "");
  f.view = { command: files.length > 1 ? `upload (${num(files.length)} fichiers)` : `upload ${files[0].name}`, code: failed.length ? -1 : 0,
    output: files.length > 1 ? total : sent.map(r => `${r.path} : ${bytes(r.size)}`).join(), errors: failed.join("\n") };
  loadListing();
}

async function loadListing() {
  const f = state.files;
  const path = f.path;
  try {
    const listing = await api(withToken("/api/files", { path }));
    if (f.path === path) { f.listing = listing; f.error = null; }
  } catch (err) {
    if (f.path === path) f.error = err.message;
  }
  if (route().view === "files") render();
}

/** mv, mkdir, cat: the console's file commands. */
async function fileCommand(words, readOnly = false) {
  state.files.view = await execute(words);
  if (readOnly) render(); else loadListing();
}

// ---------------------------------------------------------------- compute

function viewCompute() {
  const f = state.compute.form;
  const lite = state.info && state.info.members.find(m => m.uuid === state.info.localMember)?.lite;
  return page(h("a", { class: "button", href: "#tasks" }, "Suivre les tâches"), commandForms(state.compute, [
    ["fill", "Données de démo", "Remplace le contenu de la map orders par des commandes inventées.",
      [["count", "Nombre", { type: "number", min: "1" }], ["seed", "Graine", { type: "number" }]], [
        ["Remplir", () => command("fill", [f.count], f.seed ? [option("--seed", f.seed)] : []), true,
          () => "Remplacer tout le contenu de la map orders ?"]]],
    ["total", "Total et meilleurs clients", "Un map/reduce sur la map orders.",
      [["n", "Nombre de clients", { type: "number", min: "1" }]], [
        ["Total", () => command("total"), true], ["Meilleurs clients", () => command("top", [f.n || "5"])]]],
    ["where", "Lire sur le primaire", "La tâche part là où se trouve la clé.",
      [["map", "Map"], ["key", "Clé"]], [["Localiser", () => command("where", [f.map, f.key]), true]]],
    ["nodes", "Une tâche par membre", null, [["nodesMap", "Map (facultative)"]], [
      ["Lancer", () => command("nodes", f.nodesMap ? [f.nodesMap] : []), true]]],
  ], "Commencer par remplir les données de démo, puis lancer un calcul."),
    h("p", { class: "note" }, "Les classes de la console sont rangées dans le cluster avant chaque commande. Les tâches tournent sur les membres de données, ",
      lite ? "pas sur ce nœud lite, qui ne fait que les soumettre." : "ce nœud compris."));
}

// Operator token and trusted origins stay in the local console process.
let closeLogs = () => {};
function viewLogs() {
  const level = h("select", {}, ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"].map(l => h("option", {}, l)));
  const member = h("input", { placeholder: "Préfixe de l’UUID", maxlength: 64, pattern: "[a-zA-Z0-9_\\-]+" });
  const domain = h("input", { placeholder: "partition", maxlength: 64, pattern: "[a-zA-Z0-9_\\-]+" });
  const history = h("input", { type: "checkbox" });
  const before = h("input", { type: "datetime-local", step: "0.001", disabled: true });
  const live = h("input", { type: "checkbox" });
  const status = h("p", { class: "note", role: "status" });
  const output = h("pre", { class: "log-lines", tabindex: 0 });
  let timer, request;
  function cancel() {
    clearTimeout(timer);
    request?.abort();
  }
  async function refresh() {
    cancel();
    if (document.hidden || !form.reportValidity()) return;
    const words = ["log", "tail", "--once", "--level", level.value];
    if (member.value) words.push("--member", member.value);
    if (history.checked) {
      words.push("--history");
      if (before.value) words.push("--before", new Date(before.value).getTime());
    }
    if (domain.value) words.push("--", domain.value);
    request = new AbortController();
    const { signal } = request;
    status.className = "note";
    status.setAttribute("role", "status");
    status.textContent = "Lecture en cours…";
    try {
      const result = await run(words, signal);
      if (signal.aborted) return;
      if (result.code) throw Object.assign(new Error(result.errors), { code: result.code });
      output.textContent = result.output || "Aucune ligne disponible.";
      status.textContent = "Actualisé à " + new Date().toLocaleTimeString() + " · 100 lignes maximum par membre";
      if (live.checked) timer = setTimeout(refresh, 3000);
    } catch (error) {
      if (signal.aborted) return;
      output.textContent = "";
      status.className = "error";
      status.setAttribute("role", "alert");
      status.textContent = requestMessage(error);
      live.checked = false;
    }
  }
  const form = h("form", { class: "flow-form", onsubmit: e => { e.preventDefault(); refresh(); } },
    h("label", {}, "Niveau minimum", level), h("label", {}, "Membre", member),
    h("label", {}, "Domaine", domain), h("label", {}, "Avant", before),
    h("label", { class: "check" }, history, "Historique des alertes"),
    h("label", { class: "check" }, live, "Actualiser toutes les 3 s"),
    h("button", { type: "submit", class: "main" }, "Actualiser"));
  history.onchange = () => {
    live.disabled = history.checked;
    before.disabled = !history.checked;
    if (history.checked) live.checked = false;
    cancel();
    output.textContent = status.textContent = "";
  };
  live.onchange = () => live.checked ? refresh() : cancel();
  const visibility = () => {
    if (document.hidden) cancel();
    else if (live.checked) refresh();
  };
  document.addEventListener("visibilitychange", visibility);
  closeLogs = () => {
    cancel();
    document.removeEventListener("visibilitychange", visibility);
    closeLogs = () => {};
  };
  refresh();
  return page(null, form, status, output);
}

// ---------------------------------------------------------------- terminal

/** The drawer under the page: open or closed, it keeps its screen while the views change. */
function renderTerminal() {
  const t = state.terminal;
  const drawer = document.getElementById("terminal");
  drawer.hidden = !t.open;
  document.getElementById("terminal-toggle").setAttribute("aria-pressed", String(t.open));
  if (!t.open) return;
  const screen = h("div", { class: "screen", id: "screen" },
    t.lines.length === 0 ? h("div", { class: "muted" },
      "Les commandes du shell, avec la même sortie : help, use <map>, put, get, info, fill… ",
      "Cette session est celle de la page ; le shell du terminal garde la sienne.") : null,
    t.lines.map(l => h("div", { class: l.kind }, l.text)));
  const input = h("input", { id: "term-input", autocomplete: "off", spellcheck: "false", disabled: t.busy || state.quit,
    "aria-label": "Commande", onkeydown: terminalKey });
  drawer.replaceChildren(
    h("div", { class: "toolbar" }, h("strong", {}, "Terminal"), h("span", { class: "note" }, "Historique : ↑ ↓"), h("span", { class: "grow" }),
      h("button", { type: "button", class: "link", onclick: () => { t.lines = []; renderTerminal(); } }, "Effacer l’écran"),
      h("button", { type: "button", class: "dismiss", "aria-label": "Fermer le terminal", onclick: toggleTerminal }, icon("x"))),
    screen, h("div", { class: "line" }, h("span", { class: "prompt" }, t.prompt), input));
  screen.scrollTop = screen.scrollHeight;
  if (!input.disabled) input.focus();
}

function toggleTerminal() {
  state.terminal.open = !state.terminal.open;
  renderTerminal();
  if (!state.terminal.open) document.getElementById("terminal-toggle").focus();
}
document.getElementById("terminal-toggle").onclick = toggleTerminal;

async function terminalKey(e) {
  const t = state.terminal;
  const input = e.target;
  if (e.key === "ArrowUp" || e.key === "ArrowDown") {
    e.preventDefault();
    t.index = Math.max(0, Math.min(t.history.length, t.index + (e.key === "ArrowUp" ? -1 : 1)));
    input.value = t.history[t.index] ?? "";
    return;
  }
  if (e.key !== "Enter") return;
  const line = input.value;
  t.lines.push({ kind: "cmd", text: t.prompt + line });
  if (line.trim()) {
    if (t.history[t.history.length - 1] !== line) t.history.push(line);
    t.busy = true;
    renderTerminal();
    try {
      const r = await api("/api/run", { method: "POST", body: new URLSearchParams({ line }) });
      if (r.output) t.lines.push({ kind: "out", text: r.output });
      if (r.errors) t.lines.push({ kind: "err", text: r.errors });
      t.prompt = r.prompt;
      if (r.finished) stopped();
    } catch (err) {
      t.lines.push({ kind: "err", text: err.message });
    }
    t.busy = false;
  }
  t.index = t.history.length;
  renderTerminal();
}

// ---------------------------------------------------------------- live view and quitting

let events = null;

// The issuer and SWIM answer different questions. Never infer authorization from a
// matching name, endpoint, last contact or membership attribute.
let trustSnapshot, readingTrust = false;
function currentTrust() {
  if (!trustSnapshot || state.quit) return null;
  if (trustSnapshot.status === "OK" && performance.now() - trustSnapshot.received > 15000)
    return { status: "UNAVAILABLE", source: trustSnapshot.source };
  return trustSnapshot;
}

function trustedNodesExpiry() {
  const snapshot = currentTrust();
  if (snapshot?.status !== "OK") return null;
  const dates = snapshot.nodes.filter(n => n.decision === "APPROVED" && n.expiresAt > 0).map(n => n.expiresAt);
  return dates.length ? Math.min(...dates) : null;
}

async function refreshTrustedNodes() {
  if (readingTrust || state.quit || trustSnapshot?.status === "UNCONFIGURED") return;
  readingTrust = true;
  try {
    const snapshot = await api("/api/trusted-nodes", { cache: "no-store", signal: AbortSignal.timeout(5000) });
    trustSnapshot = { ...snapshot, received: performance.now(), time: Date.now() };
  } catch {
    trustSnapshot = { status: "UNAVAILABLE" };
  } finally {
    readingTrust = false;
  }
  if (!state.quit && route().view === "trust") render();
}

function trustedNodesPanel() {
  const snapshot = currentTrust();
  const messages = {
    UNCONFIGURED: "Aucune autorité configurée sur cette console.",
    DENIED: "Consultation refusée. Vérifiez le droit de lecture de cette identité auprès de l’autorité.",
    UNAVAILABLE: "Autorité indisponible. Autorisations et échéances inconnues."
  };
  const labels = { APPROVED: "Approuvé", REVOKED: "Révoqué", QUARANTINED: "En quarantaine",
    INVITED: "Invité", PENDING: "En attente", EXPIRED: "Invitation expirée" };
  const localDate = time => new Date(time).toLocaleString("fr-FR");
  const section = h("section", { id: "trusted-nodes" }, h("h2", {}, "Nœuds autorisés"),
    snapshot?.source && h("p", { class: "muted" }, "Autorité · " + snapshot.source));
  if (snapshot?.status !== "OK") {
    section.append(h("p", { role: "status" }, snapshot ? messages[snapshot.status] : "Lecture du registre…"));
    return section;
  }
  const peers = new Map(state.info.members.map(m => [m.uuid, m]));
  const now = Date.now();
  function certificate(expiry) {
    if (!expiry) return "Non délivré";
    const days = Math.ceil((expiry - now) / 86400000);
    const urgency = days <= 0 ? "Expiré" : days <= 30 ? "Échéance ≤ 30 j" : null;
    return [urgency && h("span", { class: "badge " + (days <= 0 ? "bad" : "warn") }, urgency),
      " " + localDate(expiry)];
  }
  section.append(h("p", { class: "note" }, "Registre lu le " + localDate(snapshot.time) +
    ". La décision administrative, la présence SWIM par identifiant et la validité du certificat sont indépendantes."),
    dataTable(["Identité", "Décision", "État vu d’ici", "Fin de validité du certificat"], snapshot.nodes.map(node => {
        const peer = peers.get(node.id);
        return h("tr", {}, h("td", {}, node.id), h("td", {}, labels[node.decision]),
          h("td", {}, !state.live || state.infoError ? "Inconnu" : peer ? stateBadge(peer.state) : "Non observé"),
          h("td", {}, certificate(node.expiresAt)));
      })));
  return section;
}

function connect() {
  events = new EventSource(withToken("/api/events"));
  events.addEventListener("open", () => { state.live = true; renderHeader(); });
  // EventSource does not expose the HTTP status. Probe a small authenticated resource.
  let checking = false;
  events.addEventListener("error", async () => {
    if (state.quit || checking) return;
    state.live = false;
    state.infoError = "Connexion interrompue";
    liveUpdate();
    checking = true;
    try {
      await api("/api/observatory/views", { cache: "no-store", signal: AbortSignal.timeout(5000) });
    } catch (error) {
      if (error.expired && !state.live) stopped(true);
    } finally {
      checking = false;
    }
  });
  events.addEventListener("info", e => {
    const first = !state.info;
    state.info = JSON.parse(e.data);
    state.infoError = null;
    state.live = true;
    observatory.record(state.info);
    liveUpdate();
    if (first) sampleLocal();
  });
  events.addEventListener("apps", e => {
    state.apps = JSON.parse(e.data);
    if (route().view === "apps") render();
  });
}

/** The console left the cluster or no longer accepts this session. */
function stopped(expired = false) {
  if (state.quit) return;
  state.quit = true;
  state.expired = expired;
  state.map?.explorer.close();
  state.live = false;
  if (events) events.close();
  document.getElementById("quit").disabled = true;
  if (state.terminal.open) renderTerminal();
  if (expired) {
    // Keep editors and forms readable so the user can copy unsaved work.
    state.infoError = null;
    document.querySelector(".column").prepend(h("div", { class: "notice", role: "alert" }, EXPIRED));
    liveUpdate();
    return;
  }
  document.body.append(h("div", { class: "overlay" }, h("div", { class: "panel" },
    h("h2", {}, "Console arrêtée"),
    h("p", {}, "Le nœud a quitté le cluster. Cette page peut être fermée."))));
  renderHeader();
}

document.getElementById("quit").addEventListener("click", async () => {
  if (!confirm("Quitter la console ? Le nœud quitte le cluster et le shell du terminal s'arrête aussi.")) return;
  try { await api("/api/quit", { method: "POST" }); } catch (err) { /* already gone */ }
  stopped();
});
let pollingJobs = false;
const datasetRequest = api;
async function refreshJobs() {
  if (pollingJobs || state.quit || !["datasets", "tasks"].includes(route().view)) return;
  pollingJobs = true;
  const tasks = computeMonitor.refresh();
  try {
    state.datasets = await runJson(["dataset", "jobs"], [], [], AbortSignal.timeout(10000));
    state.datasetsError = null;
  } catch (err) {
    state.datasetsError = requestMessage(err);
  } finally {
    await tasks;
    pollingJobs = false;
  }
  if (["datasets", "tasks"].includes(route().view)) render();
}

async function refreshDurable() {
  const { view } = route(), monitor = { batches: durableBatches, workflows: workflowMonitor }[view];
  if (state.quit || !monitor) return;
  await monitor.refresh();
  if (route().view === view) render();
}

window.addEventListener("hashchange", () => {
  if (route().view !== "datasets") clearJobLookup();
  render();
  refreshJobs();
  refreshDurable();
  rolling.refresh();
});
async function sampleLocal() {
  if (!state.info || !state.live || state.quit || state.infoError) return;
  await observatory.sample(api);
  if (!state.quit && (["cluster", "cp", "events"].includes(route().view) || document.querySelector(".inspector"))) render();
}
setInterval(sampleLocal, 2000);
setInterval(refreshJobs, 2000);
setInterval(refreshDurable, 2000);
setInterval(refreshTrustedNodes, 5000);
refreshTrustedNodes();
render();
refreshJobs();
refreshDurable();
connect();
rolling.refresh();

installedViews.discover(api);
setInterval(() => { if (!state.quit && !document.hidden) installedViews.discover(api); }, 30000);
