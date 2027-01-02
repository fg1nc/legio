// Legio web console. Plain JavaScript, no dependency: reads the node's JSON API and renders it, with
// the helpers and the cluster and partition views of common.js (legio-reports), loaded first.
// Read-only. Views below; #partitions[/<member>], #maps[/<map>], #files[/<tree>[/<path>]], #datasets[/<job>] and
// #tasks[/<job>], #batches[/<batch>], #workflows[/<workflow>[/<step>]] take arguments.
"use strict";

const POLL_MS = 2000;
const VIEWS = ["cluster", "members", "network", "flux", "cp", "partitions", "balance", "transfers",
  "maps", "files", "datasets", "tasks", "batches", "workflows", "streams", "events", "about"];

const state = {
  live: true,
  info: null,          // last /info, completed with maps
  maps: null,          // last /api/maps, once the search or the key follower needed the names
  infoError: null,
  selectedPartition: null,
  entries: { map: null },
  files: { trees: null, tree: null, path: "", listing: null, error: null, stats: null },
  datasets: null,      // last /api/datasets/jobs
  datasetsError: null,
};

// ---------------------------------------------------------------- routing

const selectPartition = id => { state.selectedPartition = id; render(); };

function render() {
  const { view, args } = route();
  if (view !== "maps" || args[0]) state.mapOverview = null;
  if (state.entries.map && (view !== "maps" || args[0] !== state.entries.map)) {
    state.entries.explorer.close();
    state.entries = { map: null };
  }
  const info = state.info;
  // What the node's description is enough to draw, once it is there.
  const cluster = { cluster: () => observatory.overview(info),
    partitions: () => partitionsView(info, state.selectedPartition, selectPartition, args[0]),
    balance: () => balanceView(info, state.selectedPartition, selectPartition),
    transfers: () => transfersView(info, state.selectedPartition, selectPartition) }[view];
  observatory.mount(cluster ? info ? cluster() : loading(state.infoError)
    : { cp: cpMonitor.view, maps: viewMaps, files: viewFiles, datasets: viewDatasets, tasks: viewTasks, batches: viewBatches, workflows: viewWorkflows, streams: streamMonitor.view }[view]?.(args)
      ?? observatory.extra(view, networkView));
  renderHeader();
}

function renderHeader() {
  const info = state.info;
  const cluster = document.getElementById("cluster-name");
  cluster.textContent = cluster.title = info ? info.cluster : state.infoError ? "indisponible" : "…";
  renderNodeSwitcher(info);
  const live = document.getElementById("live");
  live.classList.toggle("off", !!state.infoError);
  document.getElementById("live-label").textContent = !state.live ? "En pause" : state.infoError ? "Interrompu" : "En direct";
  observatory.header();
  const local = info && info.members.find(m => m.uuid === info.localMember);
  live.title = (local ? `Servi par ${memberLabel(local)}, mis à jour à ${observatory.updated()}. ` : "")
    + (state.live ? "Cliquer pour mettre en pause." : "Cliquer pour reprendre.");
}

/**
 * The node switcher under the name of the cluster: this node, then every member with a console. Hidden when no other
 * member has one. Rebuilt only when the list changes, so that polling never closes it while open.
 */
function renderNodeSwitcher(info) {
  const select = document.getElementById("nodes");
  const local = info && info.members.find(m => m.local);
  const others = info ? info.members.map(m => ({ m, url: consoleUrl(m) })).filter(o => o.url) : [];
  const key = local ? JSON.stringify([info.cluster, local.uuid, others.map(o => [o.m.host, o.m.port, o.url])]) : "";
  if (select.dataset.key === key) return;
  select.dataset.key = key;
  select.hidden = !local || others.length === 0;
  if (select.hidden) { select.replaceChildren(); return; }
  select.replaceChildren(
    h("option", { value: "", selected: true }, memberLabel(local)),
    ...others.map(o => h("option", { value: o.url }, `${o.m.host}:${o.m.port}${o.m.lite ? " · lite" : ""}`)));
  select.onchange = () => {
    if (select.value) location.href = consoleHref(select.value);
  };
}

const networkView = createNetworkView(getJson, () => { if (route().view === "network") render(); });

// ---------------------------------------------------------------- maps view

function viewMaps([name]) {
  if (!name) return mapOverview(getJson);
  if (state.entries.map !== name) openMap(name);
  const e = state.entries;
  return mapPage(name, e.stats, [
    h("button", { type: "button", onclick: () => { e.explorer.load(); loadStats(); } }, "Actualiser"),
    h("button", { type: "button", id: "read-key", onclick: () => { e.side = true; render(); e.key.focus(); } }, "Lire une clé")],
    e.explorer, e.side && e.aside);
}

/** The explorer and the detail of a map: the same elements until another one is opened. */
function openMap(name) {
  const e = state.entries = { map: name, stats: null, side: false };
  e.explorer = createMapExplorer((offset, size, filter, signal) =>
    getJson(`/api/maps/${encodeURIComponent(name)}/entries?offset=${offset}&limit=${size}&q=${encodeURIComponent(filter)}`,
      { signal, cache: "no-store" }), entry => {
    if (!entry.encrypted) e.key.value = entry.key;
    e.side = true;
    render();
  }, true);
  e.key = h("input", { id: "exact-key", type: "text", "aria-label": "Clé exacte", placeholder: "Clé exacte" });
  const type = h("select", { id: "key-type", "aria-label": "Type de la clé" }, ["string", "long", "int", "uuid"].map(t => h("option", { value: t }, t)));
  const result = h("div", { role: "status" });
  let reading = 0;
  const read = async event => {
    event.preventDefault();
    const current = ++reading;
    result.replaceChildren("Lecture…");
    try {
      const x = await getJson(`/api/maps/${encodeURIComponent(name)}/entry?key=${encodeURIComponent(e.key.value)}&type=${type.value}`);
      if (current === reading) result.replaceChildren(h("pre", {}, x.encrypted ? "chiffré" : x.error ? x.error : x.value));
    } catch (err) { if (current === reading) result.replaceChildren(h("p", { class: "error" }, requestMessage(err))); }
  };
  e.aside = sidePanel("Entrée", () => { e.side = false; e.explorer.unselect(); render(); }, e.explorer.detail,
    h("form", { onsubmit: read }, h("h3", {}, "Lire une clé"),
      h("div", { class: "toolbar" }, e.key, type, h("button", { type: "submit" }, "Lire")),
      h("p", { class: "note" }, "Lue sur le primaire de la clé, compte comme une lecture.")), result);
  e.explorer.load();
  loadStats();
}

/** Fetches the selected map's statistics without rendering: the poll decides when to redraw. */
async function fetchStats() {
  const name = state.entries.map;
  if (!name) return;
  try {
    const data = await getJson(`/api/maps/${encodeURIComponent(name)}`);
    if (state.entries.map === name) state.entries.stats = data.stats;
  } catch (err) { /* the entries call shows the error */ }
}

async function loadStats() {
  await fetchStats();
  if (route().view === "maps") render();
}

// ---------------------------------------------------------------- files view

function viewFiles(args) {
  const tree = args[0] || null;
  const path = args.slice(1).join("/");
  const f = state.files;
  if (f.tree !== tree || f.path !== path) {
    const sameTree = f.tree === tree;
    state.files = { ...f, tree, path, listing: null, error: null, stats: sameTree ? f.stats : null };
    if (tree) loadListing();
    if (tree && !sameTree) loadTreeStats();
  }
  if (!tree) {
    return page(null, f.trees === null ? h("div", { class: "empty" }, "Chargement…")
      : f.trees.length === 0 ? h("div", { class: "empty" }, "Aucune arborescence")
      : dataTable(["Arborescence"], f.trees.map(t => h("tr", {}, h("td", {},
        h("a", { href: "#files/" + encodeURIComponent(t) }, icon("folder"), " ", t))))));
  }
  const segments = path ? path.split("/") : [];
  const href = n => "#files/" + [tree, ...segments.slice(0, n)].map(encodeURIComponent).join("/");
  const crumbs = h("div", { class: "crumbs" }, h("a", { href: "#files" }, "Arborescences"),
    [tree, ...segments].map((s, i) => [h("span", { class: "sep" }, "/"), h("a", { href: href(i), class: "mono" }, s)]));
  let body;
  if (f.error) body = h("div", { class: "empty error" }, f.error);
  else if (!f.listing) body = h("div", { class: "empty" }, "Chargement…");
  else if (f.listing.entries.length === 0) body = h("div", { class: "empty" }, "Répertoire vide");
  else body = dataTable(["Nom", ">Taille", "Modifié", ""], f.listing.entries.map(e => h("tr", {},
    h("td", {}, e.directory
      ? h("a", { href: "#files/" + [tree, ...e.path.split("/")].map(encodeURIComponent).join("/") }, icon("folder"), " ", e.name + "/")
      : [icon("box"), " ", e.name]),
    h("td", { class: "num" }, e.directory ? "" : bytes(e.size)),
    h("td", { class: "muted" }, new Date(e.modified).toLocaleString("fr-FR")),
    h("td", { class: "num" }, e.directory ? "" : h("a", {
      href: `/api/files/${encodeURIComponent(tree)}/download?path=${encodeURIComponent(e.path)}`, download: e.name,
    }, "Télécharger")))));
  const s = f.stats;
  return page(h("button", { type: "button", onclick: () => { loadListing(); loadTreeStats(); } }, "Actualiser"),
    crumbs,
    s && facts([["Blocs stockés", num(s.storedBlocks), `${num(s.fileBlocks)} positions de 4 Mio, toutes versions`],
      ["Partagés", num(s.sharedBlocks)],
      ["Déduplication", `× ${s.deduplicationRatio.toFixed(2).replace(".", ",")}`, "Positions par bloc stocké"],
      ["À supprimer", num(s.pendingGenerations), "Copies retirées, pas encore effacées"]]),
    body);
}

async function loadTrees() {
  try { state.files.trees = (await getJson("/api/files")).trees; }
  catch (err) { state.files.trees = []; state.files.error = requestMessage(err); }
  if (route().view === "files") render();
}

async function loadListing() {
  const { tree, path } = state.files;
  try {
    const data = await getJson(`/api/files/${encodeURIComponent(tree)}?path=${encodeURIComponent(path)}`);
    if (state.files.tree === tree && state.files.path === path) { state.files.listing = data; state.files.error = null; }
  } catch (err) {
    if (state.files.tree === tree && state.files.path === path) state.files.error = requestMessage(err);
  }
  render();
}

async function loadTreeStats() {
  const { tree } = state.files;
  try {
    const data = await getJson(`/api/files/${encodeURIComponent(tree)}/stats`);
    if (state.files.tree === tree) state.files.stats = data.stats;
  } catch (err) { /* the listing shows the error */ }
  if (route().view === "files") render();
}

// ---------------------------------------------------------------- polling

/** The names of the maps, which /info?shared=true leaves out. Keeps the last ones when they cannot be read. */
async function loadMaps() {
  try { state.maps = (await getJson("/api/maps?shared=true")).maps; } catch (err) { state.maps ??= []; }
  if (state.info) state.info.maps = state.maps;
}

async function refreshInfo() {
  try {
    const info = await getJson("/info?shared=true", { signal: AbortSignal.timeout(10000) });
    if (!state.live) return;
    info.maps = state.maps || [];
    state.info = info;
    state.infoError = null;
    observatory.record(info);
    await observatory.sample(getJson);
  }
  catch (err) { state.infoError = requestMessage(err); }
}

const datasetRequest = getJson;
async function refreshDatasets() {
  const tasks = computeMonitor.refresh();
  try { state.datasets = await getJson("/api/datasets/jobs", { signal: AbortSignal.timeout(10000) }); state.datasetsError = null; }
  catch (err) { state.datasetsError = requestMessage(err); }
  await tasks;
}

let ticking = false;
async function tick() {
  if (ticking) return;
  ticking = true;
  try {
    const { view } = route();
    await refreshInfo();
    if (view === "maps" && route().args[0]) await fetchStats();
    if (view === "flux" && state.maps === null) await loadMaps();
    if (view === "files" && state.files.trees === null) await loadTrees();
    if (view === "datasets" || view === "tasks") await refreshDatasets();
    if (view === "batches") await durableBatches.refresh();
    if (view === "workflows") await workflowMonitor.refresh();
    if (view === "streams" && route().view === view) await streamMonitor.refresh();
    render();
  } finally {
    ticking = false;
  }
}

let timer = null;
function setLive(on) {
  state.live = on;
  const button = document.getElementById("live");
  button.classList.toggle("on", on);
  document.getElementById("live-label").textContent = on ? "En direct" : "En pause";
  if (on) tick();
  else if (["cp", "flux"].includes(route().view)) render();
  clearInterval(timer);
  timer = on ? setInterval(tick, POLL_MS) : null;
}

document.getElementById("live").addEventListener("click", () => setLive(!state.live));
// Back from another member's console: the switcher shows this node again.
window.addEventListener("pageshow", () => { document.getElementById("nodes").value = ""; });
window.addEventListener("hashchange", () => {
  const { view } = route();
  if (view !== "datasets") clearJobLookup();
  if (view === "flux") loadMaps().then(render);
  if (view === "files") loadTrees();
  if (view === "batches") durableBatches.refresh().then(render);
  if (view === "workflows") workflowMonitor.refresh().then(render);
  if (view === "streams") {
    streamMonitor.refresh().then(() => { if (route().view === view) render(); });
  } else streamMonitor.close();
  if (view === "tasks" || view === "datasets" && !state.datasets) refreshDatasets().then(render);
  render();
});

render();
setLive(true);

installedViews.discover(getJson);
setInterval(() => { if (!document.hidden) installedViews.discover(getJson); }, 30000);
