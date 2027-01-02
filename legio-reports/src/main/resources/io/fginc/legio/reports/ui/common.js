// Shared by the web console of legio-server (read-only, /ui/app.js) and the local page of
// legio-console (legio-console --ui, /ui/console.js): sections and routes, element builder,
// formatting, badges, members, partitions, maps and jobs. Plain JavaScript, no dependency.
// Each page declares VIEWS, the routes it serves: a section only shows the tabs found there.
"use strict";

// ---------------------------------------------------------------- sections

/** The menu: a title, then its tabs as [route, label]. One tab only shows no tab bar. */
const SECTIONS = [
  ["Accueil", [["cluster", "Accueil"]]],
  ["Membres", [["members", "Liste"], ["network", "Liaisons"], ["flux", "Flux"], ["cp", "Consensus"],
    ["maintenance", "Redémarrage"], ["trust", "Nœuds autorisés"]]],
  ["Partitions", [["partitions", "Grille"], ["balance", "Équilibre"], ["transfers", "Transferts"]]],
  ["Données", [["maps", "Maps"], ["files", "Fichiers"], ["structures", "Structures"]]],
  ["Calculs", [["datasets", "Exécutions"], ["jobs", "Détachés"], ["tasks", "Tâches"], ["batches", "Lots"], ["streams", "Flux continus"], ["sql", "SQL Studio"], ["compute", "Lancer"], ["apps", "Applications"]]],
  ["Workflows", [["workflows", "Workflows"]]],
  ["Journal", [["events", "Journal"], ["logs", "Journaux des membres"]]],
];
const sectionOf = view => SECTIONS.find(([, tabs]) => tabs.some(([v]) => v === view));

function route() {
  const parts = location.hash.replace(/^#/, "").split("/").map(decodeURIComponent);
  const view = VIEWS.includes(parts[0]) ? parts[0] : "cluster";
  return { view, args: parts.slice(1) };
}

/** The title of the section, its tabs and the actions of the current view, on one line. */
function pageHead(actions) {
  const { view } = route();
  const [title, all] = sectionOf(view);
  const tabs = all.filter(([v]) => VIEWS.includes(v));
  return h("header", { class: "head" }, h("h1", {}, title),
    tabs.length > 1 && h("nav", { class: "tabs", "aria-label": title }, tabs.map(([v, label]) =>
      h("a", { id: "tab-" + v, href: "#" + v, "aria-current": v === view && "page" }, label))),
    h("div", { class: "acts" }, actions));
}

const page = (actions, ...content) => h("div", { class: "page" }, pageHead(actions), content);

/** Marks the section of the current view in the menu. */
function markSection() {
  const { view } = route();
  // "À propos" belongs to no section.
  const [, tabs] = sectionOf(view) ?? [null, [[view]]];
  for (const a of document.querySelectorAll("#tabs a, #release")) {
    if (tabs.some(([v]) => a.hash === "#" + v)) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  }
}

// Colors --m1 to --m12 of theme.css, each with the text color readable on it (--m1-ink).
const MEMBER_COLORS = 12;

// ---------------------------------------------------------------- helpers

/** Builds an element: h("td", {class: "num"}, "12", child...). Text is never parsed as HTML. */
function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "style") el.style.cssText = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat(Infinity)) {
    if (c === undefined || c === null || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}

/** What an element without an id is, to find it again once redrawn: data-key, else its link or its name, and its row. */
function landmark(el) {
  const row = el.closest("tr, li");
  return [el.localName, el.closest("aside") ? "aside" : "", row ? row.id || row.firstElementChild?.textContent : "",
    el === row ? "" : el.getAttribute("data-key") ?? el.getAttribute("href") ?? el.getAttribute("aria-label") ?? el.textContent].join("\n");
}

/**
 * The focus of the keyboard around a redraw: call it before root is redrawn, then call the function it returns. The element in
 * use is found again by its id, else by its landmark and its rank among equal ones. A button whose text changes needs an id or
 * a data-key. When nothing surely replaces the element, nothing is focused: a key never acts on another row.
 */
function heldFocus(root) {
  const held = document.activeElement;
  if (!held || held === root || !root.contains(held)) return () => {};
  const caret = held.matches("input:not([type]), [type=search]") && held.selectionStart;
  const mark = !held.id && landmark(held);
  const alike = () => [...root.querySelectorAll(held.localName)].filter(el => !el.id && landmark(el) === mark);
  const before = mark ? alike() : [];
  return () => {
    if (document.activeElement === held) return;
    let next;
    if (held.id) next = root.querySelector("#" + CSS.escape(held.id));
    else {
      const after = alike();
      if (after.length === before.length || held.hasAttribute("href")) next = after[Math.min(before.indexOf(held), after.length - 1)];
    }
    next?.focus({ preventScroll: true });
    if (typeof caret === "number") next?.setSelectionRange?.(caret, caret);
  };
}

/**
 * The element to show in place of shown: next, a new version of the same page or panel. When the field in use, found by its
 * id, is at the same place in both, shown stays and takes everything around the field from next. The field never leaves the
 * document: it keeps its focus, its caret, an accent being composed and its open list. Its listeners stay too: they must read
 * the state of the page when they run, not the values it was drawn with.
 */
function graft(shown, next) {
  const field = document.activeElement;
  if (!shown || !next || shown === next || !shown.contains(field) || !field.id
    || !field.matches("input:not([type=checkbox]), select, textarea")) return next;
  const twin = next.querySelector("#" + CSS.escape(field.id));
  const path = [];
  for (let a = field, b = twin; ; a = a.parentNode, b = b.parentNode) {
    if (!b || a.localName !== b.localName || (a === shown) !== (b === next)) return next;
    path.push([a, b]);
    if (a === shown) break;
  }
  const value = twin.value;
  path.forEach(([a, b], i) => {
    for (const name of a.getAttributeNames()) if (!b.hasAttribute(name)) a.removeAttribute(name);
    for (const name of b.getAttributeNames()) {
      if (a.getAttribute(name) !== b.getAttribute(name)) a.setAttribute(name, b.getAttribute(name));
    }
    if (!i) return;
    const [kept, replaced] = path[i - 1];
    for (const child of [...a.childNodes]) if (child !== kept) child.remove();
    const children = [...b.childNodes], at = children.indexOf(replaced);
    kept.before(...children.slice(0, at));
    kept.after(...children.slice(at + 1));
  });
  if (field.localName === "select") {
    // An open list is left alone while its choices are the same.
    if (field.innerHTML !== twin.innerHTML) {
      field.replaceChildren(...twin.childNodes);
      field.value = value;
    }
  } else if (field.value !== value) {
    const caret = field.selectionStart;
    field.value = value;
    if (typeof caret === "number") field.setSelectionRange(caret, caret);
  }
  return shown;
}

/** Keep the diagnostic on the error for callers, but show a reason in the language of the page. */
function requestMessage({ status, name, expired, message, code }) {
  if (expired) return message;
  if (code && /LEGIO_TOKEN_FILE|operator token/i.test(message))
    return "Accès refusé. Indiquez le fichier du jeton opérateur dans LEGIO_TOKEN_FILE au démarrage de la console.";
  if (status === 401 || status === 403 || code === 4) return "Accès refusé. Vérifiez vos droits.";
  if (name === "TimeoutError" || status === 408 || status === 504) return "Délai de réponse dépassé.";
  if (status === 404) return "Ressource introuvable.";
  if (status === 429) return "Trop de requêtes. Patientez avant de réessayer.";
  if (status >= 500) return `Erreur du serveur (HTTP ${status}).`;
  if (status >= 400) return `Requête refusée (HTTP ${status}). Vérifiez les paramètres.`;
  if (name === "TypeError") return "Nœud injoignable. Vérifiez la connexion.";
  if (name === "SyntaxError") return "Réponse illisible du serveur.";
  if (code === 3) return "Échec de la communication avec le serveur.";
  return "Lecture impossible.";
}

/** The JSON of an answer; a refusal is thrown with the message of the server and its status. */
async function getJson(url, init) {
  const res = await fetch(url, { ...init, headers: { Accept: "application/json" } });
  let body = null;
  try { body = await res.json(); } catch (e) { if (res.ok && res.status !== 204) throw e; }
  if (!res.ok) throw Object.assign(new Error((body && body.error) || `${res.status} ${res.statusText}`), { status: res.status });
  return body;
}

const nf = new Intl.NumberFormat("fr-FR");
const num = n => (n === null || n === undefined ? "?" : nf.format(n));

function bytes(n) {
  if (n === null || n === undefined) return "?";
  const units = ["o", "Kio", "Mio", "Gio", "Tio"];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return (i === 0 ? nf.format(v) : v.toFixed(1).replace(".", ",")) + " " + units[i];
}

/** A measure to three significant digits: 13.363 gives 13,4 and 1234.5 gives 1 235. */
const measure = n => (n === null || n === undefined ? "?" : nf.format(Math.abs(n) >= 100 ? Math.round(n) : +n.toPrecision(3)));

const plural = (n, one, many) => num(n) + " " + (n > 1 ? many : one);

const shortId = uuid => (uuid || "").slice(0, 8);

/**
 * The part of a job id that tells it from its neighbours. An id of LegioNode.nextId() starts with its time in 16
 * digits, 12 of milliseconds then 4 of order: its first digits are the same for every job of the minute.
 */
function shortJobId(id) {
  const [, millis, order] = /^[0-9a-f]{6}([0-9a-f]{6})([0-9a-f]{4})-/.exec(id || "") ?? [];
  return millis ? millis + (order === "0000" ? "" : "." + parseInt(order, 16)) : shortId(id);
}

/** The SWIM state in plain words, its name in the tooltip. */
function stateBadge(s) {
  const [cls, text] = { ALIVE: ["ok", "Actif"], SUSPECT: ["warn", "Suspect"], DEAD: ["bad", "Inactif"],
    LEFT: ["", "Parti"] }[s] ?? ["", s];
  return h("span", { class: "badge " + cls, title: "État SWIM : " + s }, text);
}

const icon = name => h("i", { class: "oi oi-" + name, "aria-hidden": "true" });

/** A scrolling table. A header starting with ">" is a column of numbers. */
function dataTable(headers, rows, cls = "") {
  return h("div", { class: "table-scroll " + cls }, h("table", {},
    h("thead", {}, h("tr", {}, headers.map(t => h("th", { scope: "col", class: t[0] === ">" ? "num" : null },
      t.replace(">", ""))))), h("tbody", {}, rows)));
}

/** Settings and totals on one line, as [label, value, tooltip]; empty entries are left out. */
function facts(items) {
  return h("div", { class: "conf" }, items.filter(Boolean).map(([label, value, title]) =>
    h("div", { title }, h("span", {}, label), " ", value)));
}

const bar = (value, max, color) => h("div", { class: "bar" },
  h("i", { style: `width:${max ? 100 * value / max : 0}%;` + (color ? `background:${color}` : "") }));

/** Shows the columns left out of the main tables, for every table that has some. */
function columnsButton() {
  return h("button", { id: "all-columns", type: "button", "aria-pressed": String(!!state.allColumns),
    onclick: () => { state.allColumns = !state.allColumns; render(); } },
    state.allColumns ? "Colonnes essentielles" : "Toutes les colonnes");
}

/** The detail on the right: a title, a way to close it, then its content. */
function sidePanel(title, close, ...content) {
  return h("aside", { class: "side", "aria-label": "Détail" },
    h("div", { class: "side-head" }, h("h2", {}, title), observatory.dismiss(close)), content);
}

/** zone/rack/hôte d'un membre, « - » pour un niveau non déclaré ; « - » seul sans topologie. */
function topologyText(t) {
  if (!t || (!t.zone && !t.rack && !t.host)) return "-";
  return [t.zone, t.rack, t.host].map(v => v || "-").join("/");
}

/** Placement of the copies over the declared topology, as an entry of facts(). */
function placementFact(p) {
  if (!p || (!p.topologyAware && (p.undeclared || []).length === 0)) return ["Placement", "sans zone déclarée"];
  const spread = `${plural(p.zones, "zone", "zones")} · ${plural(p.hosts, "hôte", "hôtes")}`;
  if (p.undeclared.length > 0) {
    return ["Placement", h("span", { class: "badge warn" }, `zones ignorées · ${plural(p.undeclared.length, "membre", "membres")} sans topologie`), spread];
  }
  return p.degradedPartitions > 0
    ? ["Placement", h("span", { class: "badge warn" }, `dégradé · ${plural(p.degradedPartitions, "partition", "partitions")}`),
      `Deux copies sur un même hôte ou une même zone · ${spread}`]
    : ["Placement", "respecté sur " + spread];
}

/** Split-brain protection: maps given a minimum cluster size, as this node sees them. */
function quorumFact(quorums) {
  if (quorums.length === 0) return ["Quorum", "aucune map protégée"];
  const missing = quorums.filter(q => !q.present).length;
  return ["Quorum", h("span", { class: "badge " + (missing ? "bad" : "ok") },
    missing ? `manquant · ${num(missing)}` : "présent"), quorumDetail(quorums)];
}

function quorumDetail(quorums) {
  return quorums.map(q => `${q.maps} : ${num(q.dataMembers)}/${num(q.minClusterSize)} (${q.on})`).join(" · ");
}

/** Members by uuid, with a stable color per data member (sorted by address). */
function memberIndex(info) {
  const byId = new Map();
  const data = info.members.filter(m => !m.lite)
    .sort((a, b) => (a.host + ":" + a.port).localeCompare(b.host + ":" + b.port, "en", { numeric: true }));
  data.forEach((m, i) => {
    const color = `--m${i % MEMBER_COLORS + 1}`;
    byId.set(m.uuid, { ...m, color: `var(${color})`, ink: `var(${color}-ink)` });
  });
  info.members.filter(m => m.lite).forEach(m => byId.set(m.uuid, { ...m, color: "var(--off)", ink: "var(--panel)" }));
  return byId;
}

/** The storage role is independent of the launcher, even for legio-console --data. */
function memberRoleIcon(m) {
  const title = m.lite ? "Lite · Ne stocke aucune partition" : "Data · Peut héberger des partitions et leurs copies";
  return h("i", { class: "oi member-role " + (m.lite ? "oi-feather" : "oi-database"),
    title, role: "img", "aria-label": m.lite ? "Lite" : "Data", style: m.color && `color:${m.color}` });
}

function memberLabel(m) {
  if (!m) return "?";
  const host = m.host.includes(":") && !m.host.startsWith("[") ? `[${m.host}]` : m.host;
  return `${host}:${m.port}`;
}

function memberRef(members, uuid) {
  const m = members.get(uuid);
  return h("span", { title: uuid }, h("span", { class: "swatch", style: `background:${m ? m.color : "var(--off)"}` }),
    memberLabel(m), " ", h("span", { class: "muted mono" }, shortId(uuid)));
}

/** Launcher metadata is descriptive only. Both role and HTTP availability are independent. */
function memberType(m) {
  const type = m.attributes?.["legio.type"];
  if (type === "Console" || type === "Server") return type;
  return h("span", { title: "Lanceur non déclaré · application embarquée ou ancienne version" }, "Embedded");
}

// A console shell with --ui serves a page but has no server management API.
const URL_ATTRIBUTE = 'http.url';
const CONSOLE_ATTRIBUTE = 'legio.console.url';

function isLoopback(host) {
  return host === "localhost" || host === "[::1]" || host === "::1" || /^127\.\d+\.\d+\.\d+$/.test(host);
}

/** Only link live peers and HTTP(S) destinations. A loopback page belongs to its own machine. */
function consoleUrl(m) {
  if (m.local || (m.state !== "ALIVE" && m.state !== "SUSPECT")) return null;
  const page = m.attributes?.[CONSOLE_ATTRIBUTE];
  const url = page || m.attributes?.[URL_ATTRIBUTE];
  if (!url) return null;
  try {
    const u = new URL(url);
    if (u.protocol !== "http:" && u.protocol !== "https:") return null;
    if (page && (u.username || u.password || u.search || u.hash)) return null;
    if (page && isLoopback(u.hostname) && (!isLoopback(location.hostname) || !isLoopback(m.host))) return null;
    // A cross-site navigation needs a first hop on the console for its Strict session cookie.
    if (page && (u.hostname !== location.hostname || u.protocol !== location.protocol)) u.search = "?from=member";
    return u.href;
  } catch (e) { return null; }
}

/** The same view on another member's console. */
const consoleHref = url => url + location.hash;

/** Beside an address: "ce nœud", or a link to that member's own console when it can be opened. */
function memberPage(m) {
  if (m.local) return h("span", { class: "muted" }, "ce nœud");
  const url = consoleUrl(m);
  if (url) return h("a", { class: "console", href: consoleHref(url), title: `Ouvrir la console de ce membre (${url})` }, "Ouvrir");
  if (m.attributes?.["legio.type"] === "Console" && (m.state === "ALIVE" || m.state === "SUSPECT")) {
    const title = m.attributes[CONSOLE_ATTRIBUTE] ? "Vérifiez l’adresse d’écoute de la console sur sa machine."
      : "Pour ouvrir une page web, lancez legio-console --ui sur ce membre.";
    return h("span", { class: "muted", title }, "Web indisponible");
  }
  return null;
}

const memberRole = m => m.lite ? "lite" : m.attributes?.["legio.maintenance"] ? "maintenance" : "données";

// ---------------------------------------------------------------- members

/** The off-heap limit of the members, when they share one: ", limite X par membre". */
function offHeapLimit(members) {
  const limits = new Set(members.filter(m => m.storage && m.storage.offHeap).map(m => m.storage.offHeap.maxBytes));
  if (limits.size !== 1) return "";
  const limit = [...limits][0];
  return limit === null ? ", sans limite" : `, limite ${bytes(limit)} par membre`;
}

/** Sums over the data members that answered; partial when info.complete is false. */
function clusterTotals(info) {
  return info.members.filter(m => !m.lite && m.storage).reduce((t, m) => {
    t.entries += m.storage.entries; t.bytes += m.storage.bytes;
    t.blocks += m.storage.blocks; t.blockBytes += m.storage.blockBytes;
    if (m.storage.offHeap) {
      t.offHeapMembers++;
      t.offHeapUsed += m.storage.offHeap.usedBytes; t.offHeapReserved += m.storage.offHeap.reservedBytes;
    }
    return t;
  }, { entries: 0, bytes: 0, blocks: 0, blockBytes: 0, offHeapMembers: 0, offHeapUsed: 0, offHeapReserved: 0 });
}

/**
 * One line per member; a click opens its detail. full adds the copies, the entries and the link to
 * the member's console, all adds the remaining columns.
 */
function membersTable(list, members, { full, all, selected, onSelect }) {
  const most = Math.max(...list.map(m => m.primaries));
  const stored = (m, read, format = num) => h("td", { class: "num" }, m.lite ? "—" : m.storage ? format(read(m.storage)) : "?");
  const rows = list.map(m => h("tr", { class: "go" + (m.uuid === selected ? " selected" : ""), onclick: e => {
    if (!e.target.closest("a")) onSelect(m.uuid);
  } },
    h("td", { class: "who" }, h("button", { id: "member-" + m.uuid, type: "button", class: "name", title: m.uuid,
      "aria-expanded": String(m.uuid === selected) }, memberRoleIcon(members.get(m.uuid)), memberLabel(m)),
      h("span", { class: "muted mono" }, shortId(m.uuid)), full && h("small", {}, memberType(m), " · ", memberRole(m)), full && memberPage(m)),
    h("td", {}, stateBadge(m.state)),
    h("td", {}, m.lite ? "—" : h("div", { class: "barcell" }, h("span", {}, num(m.primaries)),
      bar(m.primaries, most, members.get(m.uuid).color))),
    full && [h("td", { class: "num" }, m.lite ? "—" : num(m.backups)), stored(m, s => s.entries)],
    stored(m, s => s.bytes, bytes),
    all && [h("td", { class: "mono" }, shortId(m.uuid)), h("td", { class: "mono" }, topologyText(m.topology)),
      h("td", { class: "num" }, num(m.incarnation)), stored(m, s => s.backupEntries), stored(m, s => s.backupBytes, bytes),
      stored(m, s => s.blocks), stored(m, s => s.blockBytes, bytes)]));
  return dataTable(["Membre", "État", "Partitions primaires", ...(full ? [">Copies", ">Entrées"] : []), ">Volume",
    ...(all ? ["Identifiant", "Topologie", ">Incarnation", ">Entrées copies", ">Volume copies", ">Blocs", ">Volume blocs"] : [])],
    rows, full ? "roster member-table" : "roster");
}

/** Every member, then the settings of the cluster on one line. */
function membersView(info, selected, onSelect) {
  const totals = clusterTotals(info);
  const reserved = info.reservedMembers || [];
  return page(columnsButton(),
    !info.complete && h("div", { class: "notice" },
      "Le stockage d’un membre au moins est inconnu (il n’a pas répondu à temps) : les totaux sont partiels."),
    membersTable(info.members, memberIndex(info), { full: true, all: state.allColumns, selected, onSelect }),
    facts([
      ["Copies de secours", num(info.backupCount) + " par partition"],
      quorumFact(info.quorums || []),
      placementFact(info.placement),
      ["Membres réservés", reserved.join(", ") || "aucun"],
      totals.blocks > 0 && ["Blocs de fichiers", num(totals.blocks) + " · " + bytes(totals.blockBytes), "Copies comprises"],
      totals.offHeapMembers > 0 && ["Hors tas", bytes(totals.offHeapUsed),
        `${bytes(totals.offHeapReserved)} de mémoire native réservée sur ${plural(totals.offHeapMembers, "membre", "membres")}`
          + offHeapLimit(info.members)],
    ]));
}

// ---------------------------------------------------------------- partitions view

// Only the most recent counters survive a refresh. Rate is an observation interval,
// never a delta across a restart, change of owner, missing report or long pause.
let partitionSample;
function primaryLoads(info, previous, now) {
  const members = new Map(), partitions = new Map();
  const source = JSON.stringify([info.cluster, info.localMember, info.members.find(m => m.local)?.generation]);
  const elapsed = previous?.source === source ? (now - previous.now) / 1000 : null;
  const seconds = elapsed > 0 && elapsed <= 6.5 ? elapsed : null;
  for (const m of info.members) {
    if (m.lite || m.state !== "ALIVE") continue;
    members.set(m.uuid, { member: m, primaries: m.primaries,
      bytes: m.storage ? 0 : null, rate: m.storage && seconds ? 0 : null });
  }
  for (const p of info.partitions) {
    const owner = p.replicas[0], row = members.get(owner);
    if (!row) continue;
    const generation = row.member.generation, before = previous?.partitions.get(p.id);
    const operations = p.load?.operations, size = p.load?.bytes;
    const comparable = seconds && before && before.owner === owner && before.generation === generation &&
      before.epoch === p.epoch && before.operations != null && operations != null && operations >= before.operations;
    const rate = comparable ? (operations - before.operations) / seconds : null;
    partitions.set(p.id, { id: p.id, owner, generation, epoch: p.epoch, operations, bytes: size, rate });
    // Suppress a partial sum instead of comparing an under-reported member with complete ones.
    row.bytes = row.bytes == null || size == null ? null : row.bytes + size;
    row.rate = row.rate == null || rate == null ? null : row.rate + rate;
  }
  function distribution(rows, field) {
    const measured = [...rows.values()].filter(r => r[field] != null);
    const mean = measured.length ? measured.reduce((sum, r) => sum + r[field], 0) / measured.length : null;
    const peak = measured.reduce((best, r) => !best || best[field] < r[field] ? r : best, null);
    return { mean, peak, count: measured.length };
  }
  const byMember = {}, byPartition = {};
  for (const field of ["primaries", "bytes", "rate"]) byMember[field] = distribution(members, field);
  for (const field of ["bytes", "rate"]) byPartition[field] = distribution(partitions, field);
  return { now, source, seconds, members, partitions, byMember, byPartition };
}

function loadValue(field, n) {
  return n == null ? "—" : field === "bytes" ? bytes(n) : field === "rate" ? measure(n) + " op/s" : num(n);
}

function loadRatio(value, mean, threshold) {
  if (value == null || !mean) return null;
  const ratio = value / mean;
  return h("span", { class: "badge " + (ratio >= threshold ? "warn" : ""), title: "Rapport à la moyenne" },
    num(Math.round(ratio * 100) / 100) + " ×");
}

const loadLabels = { primaries: "Partitions primaires", bytes: "Volume des maps", rate: "Activité des maps" };

/**
 * Three comparisons of the active data members: bars around the mean, the largest gap, then up to
 * three partitions far above theirs. members gives the colors; onSelect(id) opens a partition.
 */
function loadOverview(sample, members, onSelect) {
  if (!sample) return null;
  const shown = 12;
  function column(field) {
    const { mean, peak, count } = sample.byMember[field];
    const group = sample.byPartition[field];
    const max = peak?.[field] || 1;
    const rows = [...sample.members.values()];
    // Beyond a dozen members, the most loaded ones.
    const list = rows.length <= shown ? rows : rows.toSorted((a, b) => (b[field] ?? -1) - (a[field] ?? -1)).slice(0, shown);
    const hot = group?.mean > 0 ? [...sample.partitions.values()].filter(p => p[field] >= 3 * group.mean)
      .sort((a, b) => b[field] - a[field]).slice(0, 3) : [];
    return h("section", {}, h("h2", {}, loadLabels[field], " ", loadRatio(peak?.[field], mean, 1.5)),
      h("p", { class: "note" }, "Moyenne ", loadValue(field, mean == null ? mean : Math.round(mean * 10) / 10),
        count < sample.members.size && " · " + num(count) + "/" + num(sample.members.size) + " membres mesurés",
        group && group.count < sample.partitions.size && " · " + num(group.count) + "/" + num(sample.partitions.size) + " partitions"),
      list.map(r => h("div", { class: "load-row" },
        h("a", { href: "#partitions/" + encodeURIComponent(r.member.uuid), title: "Voir ses partitions" }, memberLabel(r.member)),
        h("div", { class: "track" }, bar(r[field] ?? 0, max * 1.1, members?.get(r.member.uuid)?.color),
          mean > 0 && h("u", { style: `left:${100 * mean / max / 1.1}%` })),
        h("span", { class: "num" }, loadValue(field, r[field])))),
      rows.length > shown && h("p", { class: "note" }, "Les " + shown + " plus chargés sur " + num(rows.length) + "."),
      hot.length > 0 && h("div", { class: "hot-partitions" }, "Partitions chargées ", hot.map(p => h("button", {
        type: "button", "data-key": field + "-" + p.id, title: loadValue(field, p[field]) + " · " + memberLabel(sample.members.get(p.owner).member),
        onclick: () => onSelect(p.id) }, "#" + p.id, " · ", loadValue(field, p[field])))));
  }
  return h("div", { class: "load-overview" }, Object.keys(loadLabels).map(column));
}

function balanceView(info, selected, onSelect) {
  const members = memberIndex(info), sample = partitionSample;
  const active = [...sample?.partitions.values() ?? []].filter(p => p.rate > 0).sort((a, b) => b.rate - a.rate).slice(0, 5);
  return [page(null,
    loadOverview(sample, members, onSelect),
    active.length > 0 && h("section", {}, h("h2", {}, "Partitions les plus actives"),
      dataTable(["Partition", "Membre", ">Activité", ">Volume"], active.map(p => partitionRow(p.id, selected, onSelect,
        h("td", {}, memberRef(members, p.owner)), h("td", { class: "num" }, loadValue("rate", p.rate)),
        h("td", { class: "num" }, loadValue("bytes", p.bytes)))))),
    h("p", { class: "note" }, "Membres de données actifs, hors copies. Le trait marque la moyenne, à surveiller dès 1,5 fois. ",
      "Une partition est signalée dès 3 fois la sienne. ",
      sample?.seconds ? "Activité sur " + num(Math.round(sample.seconds * 10) / 10) + " s." : "Activité en attente de deux relevés.")),
    partitionPanel(info, members, selected, onSelect)];
}

function partitionRow(id, selected, onSelect, ...cells) {
  return h("tr", { class: "go" + (id === selected ? " selected" : ""), onclick: () => onSelect(id) },
    h("td", {}, h("button", { type: "button", class: "name", id: "row-" + id }, "#" + id)), cells);
}

/** Copies on their way, including those still synchronizing. */
function transfersView(info, selected, onSelect) {
  const members = memberIndex(info), shown = 100;
  const { moving } = partitionGrid(info, members, "", new URLSearchParams());
  const byId = new Map(info.partitions.map(p => [p.id, p]));
  const rows = [...moving].slice(0, shown).map(([id, targets]) => partitionRow(id, selected, onSelect,
    h("td", {}, byId.get(id)?.replicas[0] ? memberRef(members, byId.get(id).replicas[0]) : "aucun"),
    h("td", {}, [...targets].map(t => h("div", {}, memberRef(members, t)))),
    h("td", { class: "num" }, loadValue("bytes", byId.get(id)?.load?.bytes))));
  return [page(null, !rows.length
    ? h("div", { class: "empty" }, "Aucun transfert en cours", info.redundancy === "SAFE" ? ". Toutes les copies sont en place." : ".")
    : [dataTable(["Partition", "Primaire", "Nouvelle copie sur", ">Volume"], rows),
      moving.size > shown && h("p", { class: "note" }, num(shown) + " premiers transferts sur " + num(moving.size) + ".")]),
    partitionPanel(info, members, selected, onSelect)];
}

function memberLoad(sample, member) {
  const row = sample?.members.get(member);
  if (!row) return null;
  return h("section", {}, h("h3", { title: "Comparée à la moyenne des membres de données actifs" }, "Répartition"),
    h("dl", {}, Object.entries(loadLabels).map(([field, label]) => [
      h("dt", {}, label), h("dd", {}, loadValue(field, row[field]), " ",
        loadRatio(row[field], sample.byMember[field].mean, 1.5))])),
    h("a", { href: "#balance" }, "Comparer les membres"));
}

// A fragment keeps filters across refreshes and supports Back from the incident timeline.
function partitionLink(member, params) {
  return "#partitions/" + encodeURIComponent(member || "") + "/" + encodeURIComponent(params.toString());
}

function partitionGrid(info, members, member, params) {
  const moving = new Map(), risk = new Set(), unknown = [];
  const event = params.has("changed") ? new Set(params.get("changed").split(",").map(Number)) : null;
  const number = params.get("id");
  function transfer(id, target) {
    if (!moving.has(id)) moving.set(id, new Set());
    moving.get(id).add(target);
  }
  for (const t of info.migrations) transfer(t.partition, t.target);
  for (const p of info.partitions) {
    const copies = new Map((p.copies || []).map(c => [c.member, c.state]));
    for (const [id, state] of copies) if (state === "SYNCING") transfer(p.id, id);
    const available = p.replicas.filter(id => {
      const m = members.get(id);
      return m?.state === "ALIVE" && (!m.storage || copies.get(id) === "ACTIVE");
    });
    if (available.length < info.backupCount + 1) risk.add(p.id);
    else if (available.some(id => !members.get(id).storage)) unknown.push(p.id);
  }
  // A local snapshot does not poll peers. In a cluster poll nonresponders instead
  // count as missing copies. Only infer the latter when the collector total agrees.
  if (risk.size + unknown.length === info.partitionsAtRisk) for (const id of unknown) risk.add(id);
  const scope = info.partitions.filter(p => (!member || p.replicas.includes(member))
    && (!event || event.has(p.id)) && (!number || p.id === Number(number)));
  const visible = scope.filter(p => (!params.has("risk") || risk.has(p.id))
    && (!params.has("moving") || moving.has(p.id)));
  return { visible, scope, moving, risk, event };
}

/** The index that an arrow, Home or End reaches from a cell of a grid of count cells; undefined for another key. */
function gridMove(key, index, count, columns) {
  const to = { ArrowLeft: index - 1, ArrowRight: index + 1, ArrowUp: index - columns, ArrowDown: index + columns,
    Home: 0, End: count - 1 }[key];
  if (to === undefined) return;
  // The last row may be shorter than the one above.
  if (key === "ArrowDown" && to >= count && Math.floor(index / columns) < Math.floor((count - 1) / columns)) return count - 1;
  return to < 0 || to >= count ? index : to;
}

// The grid is one stop of the Tab key: this partition, the last one used or selected.
const partitionStop = { id: null, selected: null };

function moveInGrid(e) {
  if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
  const grid = e.currentTarget, cells = [...grid.children];
  const columns = getComputedStyle(grid).gridTemplateColumns.split(" ").length;
  const to = gridMove(e.key, cells.indexOf(e.target), cells.length, columns);
  if (to === undefined) return;
  e.preventDefault();
  cells[to].focus();
}

/** The cell that takes the focus becomes the only stop. */
function stopInGrid(e) {
  e.currentTarget.querySelector("[tabindex='0']")?.setAttribute("tabindex", "-1");
  e.target.setAttribute("tabindex", "0");
  partitionStop.id = Number(e.target.id.slice("partition-".length));
}

/** The partition grid, colored by primary; onSelect(id) when a cell is clicked. */
function partitionsView(info, selected, onSelect, member) {
  const members = memberIndex(info);
  const params = new URLSearchParams(route().args[1]);
  const { visible, scope, moving, risk, event } = partitionGrid(info, members, member, params);
  function filter(key, value) {
    if (value) params.set(key, value);
    else params.delete(key);
    location.hash = partitionLink(member, params);
  }
  const chip = (id, pressed, onclick, ...label) =>
    h("button", { id, type: "button", class: "chip", "aria-pressed": String(pressed), onclick }, label);
  const toggle = (key, label, set) => chip("filter-" + key, params.has(key), () => filter(key, !params.has(key)),
    label, h("span", { class: "muted" }, num(scope.filter(p => set.has(p.id)).length)));
  if (!visible.some(p => p.id === selected)) selected = null;
  if (selected !== partitionStop.selected) {
    partitionStop.selected = selected;
    partitionStop.id = selected ?? partitionStop.id;
  }
  const stop = (visible.find(p => p.id === partitionStop.id) ?? visible[0])?.id;
  const cells = visible.map(p => {
    const primary = p.replicas[0];
    const cls = ["cell", primary ? "" : "none", risk.has(p.id) ? "risk" : "", moving.has(p.id) ? "moving" : "",
      selected === p.id ? "selected" : ""].join(" ");
    const tip = `Partition ${p.id}\nPrimaire : ${primary ? memberLabel(members.get(primary)) : "aucun"}`
      + `\nCopies : ${p.replicas.slice(1).map(r => memberLabel(members.get(r))).join(", ") || "aucune"}`
      + "\nVolume primaire : " + loadValue("bytes", p.load?.bytes)
      + (risk.has(p.id) ? "\nCopie manquante" : "")
      + (moving.has(p.id) ? "\nEn transfert" : "");
    return h("button", { id: "partition-" + p.id, type: "button", tabindex: p.id === stop ? "0" : "-1", "aria-label": tip,
      class: cls, title: tip, style: primary ? `background-color:${members.get(primary)?.color ?? "var(--off)"};`
        + `color:${members.get(primary)?.ink ?? "var(--panel)"}` : null,
      onclick: () => onSelect(selected === p.id ? null : p.id) }, state.partitionNumbers && p.id);
  });

  return [page(null,
    h("div", { class: "toolbar" },
      h("div", { class: "chips" },
        [...members.values()].filter(m => !m.lite).map(m => chip("owner-" + m.uuid, member === m.uuid,
          () => { location.hash = partitionLink(member === m.uuid ? "" : m.uuid, params); },
          h("span", { class: "swatch", style: `background:${m.color}` }), memberLabel(m),
          h("span", { class: "muted" }, num(m.primaries)))),
        member && !members.has(member) && chip("owner-gone", true, () => { location.hash = partitionLink("", params); }, "Membre absent"),
        toggle("risk", "Sans copie", risk), toggle("moving", "En transfert", moving),
        event && chip("filter-changed", true, () => filter("changed", null),
          "Changement de primaire", h("span", { class: "muted" }, num(event.size)), "×")),
      h("span", { class: "grow" }),
      h("input", { id: "partition-id", inputmode: "numeric", placeholder: "Nº de partition",
        "aria-label": "Numéro de partition", value: params.get("id") || "",
        oninput: e => {
          // This field stays while the filters around it change (see graft): read them now.
          const [member, query] = route().args, params = new URLSearchParams(query);
          const value = e.target.value.replace(/\D/g, "");
          if (value) params.set("id", value);
          else params.delete("id");
          window.history.replaceState(null, "", partitionLink(member, params));
          render();
        } }),
      h("label", { class: "check" }, h("input", { id: "partition-numbers", type: "checkbox", checked: state.partitionNumbers,
        onchange: e => { state.partitionNumbers = e.target.checked; render(); } }), "Numéros")),
    cells.length ? h("div", { class: "pgrid" + (state.partitionNumbers ? " numbers" : ""), role: "group",
      "aria-label": "Partitions, flèches pour changer de case", onkeydown: moveInGrid, onfocusin: stopInGrid }, cells)
      : h("div", { class: "empty" }, "Aucune partition ne correspond aux filtres."),
    h("p", { class: "note", role: "status" },
      visible.length === info.partitions.length ? num(visible.length) + " partitions, une case chacune. "
        : [num(visible.length), " sur ", num(info.partitions.length), " partitions. "],
      "La couleur indique le membre qui porte la partition primaire. ",
      risk.size > 0 && "Bord rouge : copie manquante. ", moving.size > 0 && "Hachures : copie en cours. ",
      event && "Partitions de l’événement, dans leur état actuel. ",
      !info.complete && "Vue partielle : certaines copies sont inconnues. ",
      (member || params.size > 0) && h("a", { href: "#partitions" }, "Tout afficher"))),
    partitionPanel(info, members, selected, onSelect)];
}

function partitionPanel(info, members, id, onSelect) {
  const p = info.partitions.find(x => x.id === id);
  if (!p) return null;
  const { moving, risk } = partitionGrid(info, members, "", new URLSearchParams());
  const extra = Object.entries(p).filter(([k]) => !["id", "replicas", "epoch", "copies", "load"].includes(k));
  const states = new Map((p.copies || []).map(c => [c.member, c.state]));
  const copyState = id => states.has(id) && h("div", { class: "muted" }, { ACTIVE: "à jour", SYNCING: "en synchronisation" }[states.get(id)] ?? states.get(id));
  const field = (name, ...value) => [h("dt", {}, name), h("dd", {}, value)];
  return sidePanel(["Partition #" + id, " ", moving.has(id) ? h("span", { class: "badge warn" }, "Copie en cours")
    : risk.has(id) ? h("span", { class: "badge bad" }, "Copie manquante") : h("span", { class: "badge ok" }, "Complète")],
    () => onSelect(null),
    h("dl", {},
      field("Primaire", p.replicas[0] ? [memberRef(members, p.replicas[0]), copyState(p.replicas[0])] : "aucun"),
      field("Copies", p.replicas.length > 1
        ? p.replicas.slice(1).map(r => h("div", {}, memberRef(members, r), copyState(r))) : "aucune"),
      moving.has(id) && field("Transfert", [...moving.get(id)].map(r => h("div", {}, "vers ", memberRef(members, r)))),
      ["bytes", "rate"].map(key => {
        const value = partitionSample?.partitions.get(id)?.[key];
        return field(loadLabels[key], loadValue(key, value), " ", loadRatio(value, partitionSample?.byPartition[key].mean, 3));
      }),
      field("Époque", p.epoch !== undefined ? String(p.epoch) : "inconnue"),
      extra.map(([k, v]) => field(k, typeof v === "object" ? JSON.stringify(v) : String(v)))));
}

function loading(error) {
  return page(null, h("div", { class: "empty" }, error ? h("span", { class: "error", role: "alert" }, error) : "Chargement…"));
}

// ---------------------------------------------------------------- map comparison

/** A bounded snapshot on navigation, paging and explicit refresh only. */
function mapOverview(request, opener) {
  function load(group, offset) {
    const next = state.mapOverview = { group, offset };
    request("/api/maps?shared=true&details=overview&group=" + group + "&offset=" + offset)
      .then(data => { next.data = data; }, error => { next.error = requestMessage(error); })
      .finally(() => { if (next === state.mapOverview && route().view === "maps") render(); });
  }
  if (!state.mapOverview) load("apps", 0);
  const { group, offset, data, error } = state.mapOverview;
  const total = data?.[group];
  const action = (label, tab, start, disabled = false) => h("button", {
    type: "button", disabled, onclick: () => { load(tab, start); render(); }
  }, label);
  const value = (n, format = num) => n == null ? "—" : format(n);
  function cache(c) {
    if (c === undefined) return "—";
    if (c === null) return "Désactivé";
    const reads = c.hits + c.misses;
    return reads ? num(Math.round(1000 * c.hits / reads) / 10) + " % · " + num(reads) + " lectures" : "Aucune lecture";
  }
  const ttl = t => !t ? "—" : t === "PT0S" ? "Aucun" : t.slice(2).toLowerCase().replace(/([hms])/g, " $1 ").trim();
  const all = state.allColumns;
  const view = page([columnsButton(), action("Actualiser", group, offset, !data && !error)],
    h("div", { class: "toolbar" }, data && h("div", { class: "seg" },
      [["apps", "Applicatives"], ["system", "Internes"]].map(([key, label]) => h("button", { type: "button", "data-key": key,
        "aria-pressed": String(group === key), onclick: () => { if (group !== key) { load(key, 0); render(); } } },
        label, " ", h("span", { class: "muted" }, num(data[key]))))),
      h("span", { class: "grow" }), opener),
    error ? h("p", { class: "error" }, error) : !data ? h("div", { class: "empty" }, "Chargement…") : [
      !data.complete && h("div", { class: "notice" }, "Vue partielle. Des membres manquent à l’appel."),
      !data.maps.length ? h("div", { class: "empty" }, "Aucune map sur cette page") :
        dataTable(["Nom", ">Entrées", ">Volume", ">Lectures", ">Écritures",
          ...(all ? [">Mémoire estimée", "Durée de vie", "Cache local"] : [])],
          data.maps.map(m => h("tr", {},
            h("td", { class: "mono" }, group === "system" ? m.name : h("a", { href: "#maps/" + encodeURIComponent(m.name) }, m.name)),
            [value(m.entries), value(m.bytes, bytes), value(m.reads), value(m.writes)].map(
              text => h("td", { class: "num" }, text)),
            all && [h("td", { class: "num" }, value(m.memoryBytes, bytes)), h("td", {}, ttl(m.ttl)), h("td", {}, cache(m.cache))]))),
      (offset > 0 || total > data.limit) && h("div", { class: "toolbar" },
        action("Précédent", group, Math.max(0, offset - data.limit), offset === 0),
        "Page " + num(1 + Math.floor(offset / data.limit)),
        action("Suivant", group, offset + data.limit, offset + data.limit >= total)),
      h("p", { class: "note" }, "Relevé à l’ouverture de la page. Volume des primaires, activité cumulée des membres.",
        all && " Mémoire avec copies. Durée de vie et cache : réglages de ce nœud.", " — indisponible.")
    ]);
  view.classList.add("map-overview");
  return view;
}

/**
 * One map: its totals, its entries, and the detail on the right when side is open. The page is built once per explorer and
 * stays in place, with the filter being typed: only the totals change.
 */
function mapPage(name, stats, actions, explorer, aside, options) {
  const s = stats;
  const reads = s && s.hits + s.misses;
  const totals = !s ? h("div", { hidden: true }) : facts([
      ["Entrées", num(s.entries), num(s.backupEntries) + " en copies"],
      ["Mémoire", bytes(s.memoryBytes)],
      ["Lectures", num(reads) + (reads ? `, ${Math.round(s.hitRatio * 100)} % trouvées` : "")],
      ["Écritures", num(s.puts)], ["Suppressions", num(s.removals)],
      s.expirations > 0 && ["Expirations", num(s.expirations), "Durée de vie ou inactivité"],
      s.evictions > 0 && ["Évictions", num(s.evictions), "Taille maximale atteinte"],
      s.processorRuns > 0 && ["Traitements", num(s.processorRuns), "Entry processors"],
      s.listeners > 0 && ["Écouteurs", num(s.listeners), num(s.events) + " événements envoyés"]]);
  explorer.totals?.replaceWith(totals);
  explorer.totals = totals;
  if (!explorer.page) {
    explorer.page = page(actions,
      h("div", { class: "crumbs" }, h("a", { href: "#maps" }, "Maps"), h("span", { class: "sep" }, "/"), h("h2", { class: "mono" }, name), options),
      totals, explorer.panel);
    explorer.page.classList.add("map-panel");
  }
  return [explorer.page, aside];
}

// ---------------------------------------------------------------- datasets

function jobBadge(status) {
  const cls = { RUNNING: "warn", SUCCEEDED: "ok", FAILED: "bad" }[status] ?? "";
  const text = { RUNNING: "En cours", SUCCEEDED: "Réussi", FAILED: "Échoué", CANCELLED: "Annulé" }[status] ?? status;
  return h("span", { class: "badge " + cls }, text);
}

const time = iso => new Date(iso).toLocaleTimeString("fr-FR");

function duration(from, to) {
  const s = Math.max(0, (new Date(to) - new Date(from)) / 1000);
  if (s < 1) return elapsed(s * 1000000);
  const total = Math.round(s);
  if (total < 60) return s.toFixed(1).replace(".", ",") + " s";
  const days = Math.floor(total / 86400), hours = Math.floor(total / 3600) % 24;
  const minutes = Math.floor(total / 60) % 60, seconds = total % 60;
  return [days && days + " j", hours && hours + " h", minutes && minutes + " min", seconds && seconds + " s"]
    .filter(Boolean).join(" ");
}

/** Done partitions out of all: a bar while some are missing, their number once all are done. */
function progress(done, total) {
  if (total && done === total) return h("span", { class: "muted" }, `${num(done)}/${num(total)}`);
  const pct = total ? Math.floor(100 * done / total) : 0;
  return h("div", { class: "progress", title: `${num(done)}/${num(total)}` },
    h("div", { class: "bar", style: `width:${pct}%` }), h("span", {}, `${num(done)}/${num(total)} · ${pct} %`));
}

function clearJobLookup() {
  clearTimeout(state.jobLookup?.timer);
  state.jobLookup = null;
  state.jobSearch = "";
}

function jobSearch(id) {
  const input = h("input", { type: "search", id: "job-id", placeholder: "Identifiant du calcul", maxlength: 256,
    "aria-label": "Identifiant du calcul", value: state.jobSearch ?? id,
    oninput: e => { state.jobSearch = e.target.value; } });
  return h("form", { class: "toolbar job-search", onsubmit: e => {
    e.preventDefault();
    const text = input.value.trim();
    location.hash = text ? "#datasets/" + encodeURIComponent(text) : "#datasets";
  } }, input, h("button", { type: "submit" }, "Ouvrir"));
}

function jobResult(action) {
  if (!action) return null;
  const labels = { NOT_RETAINED: "Résultat non conservé ou identifiant inconnu", EXPIRED: "Résultat expiré",
    RUNNING: "Action en cours", COMMITTING: "Validation en cours", CANCELLED: "Action annulée",
    SUCCEEDED: "Action réussie", FAILED: "Échec de l’action" };
  return h("div", { class: "job-result", "aria-live": "polite" },
    h("strong", {}, labels[action.status]),
    action.expires && h("span", { class: "muted" }, " · Expiration " + new Date(action.expires).toLocaleString("fr-FR")),
    action.result != null && h("pre", { style: "white-space:pre-wrap;overflow-wrap:anywhere" }, action.result),
    action.outputMap && h("p", {}, "Map de sortie · ", action.outputMap),
    action.error && h("p", { class: "error" }, action.error));
}

/** The action and the stage diagnostics have independent permissions and retention. */
function jobLookup(id, attempts, request) {
  const refresh = () => { if (entry === state.jobLookup && route().view === "datasets") render(); };
  async function result() {
    clearTimeout(entry.timer);
    entry.action = entry.error = null;
    entry.loading = true;
    refresh();
    try {
      const action = await request("/api/datasets/result?id=" + encodeURIComponent(id), { cache: "no-store" });
      if (state.jobLookup !== entry) return;
      entry.action = action;
      if (action.expires && action.status !== "EXPIRED") {
        const expire = () => { entry.action = { status: "EXPIRED" }; refresh(); };
        const left = Date.parse(action.expires) - Date.now();
        if (left > 0) entry.timer = setTimeout(expire, left);
        else expire();
      }
    } catch (e) {
      entry.error = e.status === 403 ? "Ce membre ne peut pas lire le résultat." : requestMessage(e);
    } finally { entry.loading = false; refresh(); }
  }
  async function events() {
    entry.events = null;
    try {
      const data = await request("/api/observatory/history", { cache: "no-store", signal: AbortSignal.timeout(5000) });
      entry.events = data.events;
    } catch { entry.events = false; }
    refresh();
  }
  let entry = state.jobLookup;
  if (entry?.id !== id) {
    clearJobLookup();
    state.jobSearch = id;
    entry = state.jobLookup = { id };
    if (attempts.length) events();
  }
  const start = Math.min(...attempts.map(j => Date.parse(j.submitted)));
  const end = Math.max(...attempts.map(j => j.status === "RUNNING" ? Date.now() : Date.parse(j.updated)));
  const matches = entry.events && entry.events.filter(e => e.time >= start && e.time <= end);
  return h("section", { class: "job-action" },
    h("div", { class: "toolbar" },
      h("button", { type: "button", class: "read-result", disabled: entry.loading, onclick: result },
        entry.loading ? "Chargement…" : "Consulter le résultat")),
    entry.error && h("p", { class: "error" }, entry.error), jobResult(entry.action),
    attempts.length > 0 && h("div", { class: "job-events" },
      h("div", { class: "toolbar" }, h("strong", {}, "Événements pendant le calcul"),
        h("button", { type: "button", onclick: events }, "Actualiser")),
      entry.events === false ? "Historique indisponible sur ce membre." : !matches ? "Chargement…" :
        !matches.length ? "Aucun événement conservé sur cette période." :
          matches.map(e => h("p", {}, time(e.time), " · ", e.title, " · ", e.detail))));
}

/** The jobs, one line each; with an identifier, the steps of its attempts and its result. */
function viewDatasets(args) {
  const d = state.datasets;
  if (!d || state.datasetsError) return loading(state.datasetsError);
  const target = args[0] || "";
  const id = d.jobs.find(j => j.id === target)?.actionId || target;
  if (!id && state.jobLookup) clearJobLookup();
  const search = jobSearch(id);
  if (id) return jobPage(d.jobs.filter(j => (j.actionId || j.id) === id), id, search);
  const failed = d.jobs.filter(j => j.status === "FAILED").length;
  const rows = d.jobs.map(j => {
    const done = j.stages.reduce((n, s) => n + s.done, 0), tasks = j.stages.reduce((n, s) => n + s.tasks, 0);
    const last = j.stages.at(-1), href = "#datasets/" + encodeURIComponent(j.actionId || j.id);
    return h("tr", { class: "go", onclick: e => { if (!e.target.closest("a")) location.hash = href; } },
      h("td", { class: "job-name" }, h("a", { class: "mono", href, title: j.id }, shortJobId(j.id)),
        " ", h("span", { class: "muted" }, last && (last.explanation || last.description))),
      h("td", {}, jobBadge(j.status)),
      h("td", {}, progress(done, tasks)),
      h("td", {}, time(j.submitted)),
      h("td", { class: "num" }, duration(j.submitted, j.status === "RUNNING" ? new Date() : j.updated)));
  });
  return page(null, h("div", { class: "toolbar" }, search),
    rows.length ? dataTable(["Calcul", "État", "Avancement", "Lancé", ">Durée"], rows)
      : h("div", { class: "empty" }, "Aucun job en cours ni terminé depuis 10 minutes."),
    h("p", { class: "note" }, "Les calculs terminés restent visibles 10 minutes.",
      failed > 0 && [" ", h("span", { class: "error" }, num(failed) + " en échec.")]));
}

function jobPage(jobs, id, search) {
  const members = state.info ? memberIndex(state.info) : new Map();
  // A local console can receive the first snapshot before its cluster event.
  for (const job of jobs) for (const stage of job.stages) for (const m of stage.doneBy) {
    if (!members.has(m.uuid)) members.set(m.uuid, { ...m, color: "var(--off)" });
  }
  return [page(h("a", { class: "button", href: "#tasks/" + encodeURIComponent(id) }, "Voir les tâches"),
    h("div", { class: "toolbar" }, h("div", { class: "crumbs" }, h("a", { href: "#datasets" }, "Exécutions"),
      h("span", { class: "sep" }, "/"), h("h2", { class: "mono" }, id)), h("span", { class: "grow" }), search),
    !jobs.length && h("div", { class: "empty" }, "Étapes inconnues ou expirées."),
    jobs.map(j => h("section", { class: "job" },
      h("div", { class: "toolbar" }, jobBadge(j.status), h("span", {}, "Lancé à ", time(j.submitted), ", ",
        j.status === "RUNNING" ? `depuis ${duration(j.submitted, new Date())}` : `terminé en ${duration(j.submitted, j.updated)}`),
        h("span", { class: "muted" }, "par "), memberRef(members, j.submitter),
        h("span", { class: "muted" }, "coordonné par "), memberRef(members, j.coordinator)),
      j.error && h("p", { class: "error" }, j.error),
      stageGraph(j), stageTable(j, members))),
    jobLookup(id, jobs, datasetRequest)),
    stagePanel(jobs)];
}

function stagePanel(jobs) {
  const stage = jobs.find(j => j.id === state.selectedStage?.job)?.stages.find(s => s.id === state.selectedStage.id);
  if (!stage) return null;
  return sidePanel("Étape #" + stage.id, () => { state.selectedStage = null; render(); },
    h("p", {}, stage.explanation || stage.description),
    h("dl", {}, h("dt", {}, "Durée"), h("dd", {}, elapsed(stage.durationMicros)),
      h("dt", {}, "Tâches"), h("dd", {}, num(stage.done) + " / " + num(stage.tasks)),
      h("dt", {}, "Redistribué"), h("dd", {}, stage.shuffleBytes == null ? "—" : bytes(stage.shuffleBytes)),
      h("dt", {}, "Reçu d’autres membres"), h("dd", {}, stage.receivedBytes == null ? "—" : bytes(stage.receivedBytes)),
      h("dt", {}, "Relances"), h("dd", {}, stage.retries ?? "—")),
    stage.slowest?.length > 0 && h("section", {}, h("h3", {}, "Partitions les plus lentes"), stage.slowest.map(t =>
      h("a", { href: "#partitions", onclick: () => { state.selectedPartition = t.partition; } }, slowTask(t)))));
}

/** The latest tasks of every data member, or those of one job. */
function viewTasks([id = ""]) {
  const members = state.info ? memberIndex(state.info) : new Map();
  const jobs = (state.datasets?.jobs ?? []).filter(j => (j.actionId || j.id) === id);
  return [page(null, computeMonitor.view(members, id, jobs)), computeMonitor.panel(members)];
}

/** The durable batches, with the detail of one. */
function viewBatches([id]) {
  return page(null, durableBatches.view(state.info ? memberIndex(state.info) : new Map(), id));
}

/** The durable workflows, the steps of one, or two compared. */
const viewWorkflows = args => workflowMonitor.view(args);

function elapsed(micros) {
  if (micros == null) return "—";
  if (micros < 1000) return `${num(micros)} µs`;
  return micros < 1000000 ? `${num(Math.round(micros / 100) / 10)} ms` : `${num(Math.round(micros / 10000) / 100)} s`;
}

// Every arrow follows actual shuffle dependencies, including both branches of a join.
// Links move to a row in this job without changing the route or reloading the page.
function stageGraph(job) {
  const edges = job.stages.filter(s => s.parents?.length);
  function node(id) {
    const s = job.stages[id];
    return h("button", { type: "button", "data-key": "stage-" + id, title: s.explanation || s.description,
      onclick: () => {
        state.selectedStage = { job: job.id, id };
        render();
        const row = document.querySelector(".stage-table tr.selected");
        row.focus();
        row.scrollIntoView({ block: "center" });
      } }, `#${id} · ${elapsed(s.durationMicros)}`);
  }
  return h("div", { class: "stage-graph", role: "group", "aria-label": "Graphe des étapes" },
    edges.length ? edges.map(s => h("span", { class: "stage-edge" }, s.parents.map(node), " → ", node(s.id)))
      : job.stages.map(s => node(s.id)));
}

function slowTask(t) {
  const group = t.partitionCount > 1 ? ` + ${num(t.partitionCount - 1)} autres` : "";
  const split = t.pieces > 1 ? ` · fragment ${t.piece + 1}/${t.pieces}` : "";
  return h("div", { title: `Tâche #${t.unit}` }, `P${t.partition}${group}${split} · ${elapsed(t.durationMicros)}`);
}

function stageTable(job, members) {
  const longest = job.stages.reduce((max, s) => Math.max(max, s.durationMicros || 0), 0);
  const pick = s => { state.selectedStage = { job: job.id, id: s.id }; render(); };
  return dataTable(["Étape", "Plan expliqué", "Avancement", ">Durée", ">Redistribué", "Partitions les plus lentes", ">Relances", "Faite par"],
    job.stages.map(s => h("tr", { tabindex: "-1", onclick: () => pick(s),
      class: "go" + (state.selectedStage?.job === job.id && state.selectedStage.id === s.id ? " selected" : "") },
      h("td", {}, `#${s.id}`),
      h("td", { class: "mono" }, s.explanation || s.description),
      h("td", {}, progress(s.done, s.tasks)),
      h("td", { class: "num" }, h("span", { class: longest && s.durationMicros === longest ? "badge warn" : "" }, elapsed(s.durationMicros))),
      h("td", { class: "num" }, s.shuffleBytes == null ? "—" : bytes(s.shuffleBytes)),
      h("td", {}, s.slowest?.length ? s.slowest.map(slowTask) : "—"),
      h("td", { class: "num" }, s.retries ? h("span", { class: "badge warn" }, num(s.retries)) : s.retries ?? "—"),
      h("td", {}, s.doneBy.length === 0 ? "—"
        : s.doneBy.map(m => h("div", {}, memberRef(members, m.uuid), " ",
          h("span", { class: "muted" }, num(m.tasks))))))), "stage-table");
}

// A trusted module is shipped by the local host, never by a cluster peer or an external URL.
// The list of the host says which views are installed. One that is installed but does not answer keeps its tab and its
// module: the page says why and asks again every 30 seconds. Only a view that is no longer installed, or whose available()
// answers no, loses its tab.
const installedViews = (() => {
  const base = "/api/observatory/views", NAME = /^[a-z][a-z0-9-]{0,47}$/;
  const LIMIT = 10000, SILENT = "Aucune réponse en 10 s.";
  // active: route to { item, ready: it answered once, failure: why it does not answer now, denied: refused, not only silent,
  // shell: the element shown, shown: the failure written there, blank: the empty page }.
  const loaded = new Map(), active = new Map();
  let checking = false, settled = false, revision = 0, ask;

  /** The answer, or an error after ten seconds: a silent service does not hold back the other views. */
  function inTime(answer) {
    let timer;
    return Promise.race([answer, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(SILENT)), LIMIT);
    })]).finally(() => clearTimeout(timer));
  }

  /** The module of a view and why its service does not answer; null when there is nothing to show. */
  async function load(id, request) {
    if (!NAME.test(id)) return null;
    const prefix = base + "/" + id + "/";
    if (!loaded.has(id)) {
      const module = await inTime(import(prefix + "view.js"));
      const scoped = (path, options) => request(prefix + path, options);
      const item = module.create({ request: scoped, h, num, page });
      if (!item || typeof item.title !== "string" || !item.title || typeof item.view !== "function" ||
          !SECTIONS.some(([, tabs]) => tabs[0][0] === item.section)) return null;
      loaded.set(id, item);
    }
    const item = loaded.get(id);
    try { return !item.available || await inTime(item.available()) ? { item } : null; }
    catch (error) { return { item, error: error ?? new Error() }; }
  }

  function reason(error) {
    const { status, expired, message } = error;
    if (expired || message === SILENT) return message;
    if (!status || !message || message.startsWith(status + " ")) return requestMessage(error);
    if (status === 401 || status === 403) return `Accès refusé (${message}). Vérifiez vos droits.`;
    return `Son service ne répond pas (${message}).`;
  }

  async function discover(request) {
    if (checking) return;
    checking = true;
    ask = request;
    try {
      const next = new Map();
      try {
        const manifest = await inTime(request(base));
        const ids = manifest?.version === 1 && Array.isArray(manifest.views) ? manifest.views : [];
        const found = await Promise.all(ids.map(id => load(id, request).catch(() => null)));
        found.forEach((view, i) => { if (view) next.set("view-" + ids[i], view); });
      } catch (error) {
        // 404: this host has no views. Any other failure says nothing about what is installed.
        if (error?.status !== 404) for (const [key, { item }] of active) next.set(key, { item, error: error ?? new Error() });
      }
      const previous = revision;
      for (const [key, { item }] of active) {
        if (next.has(key)) continue;
        const tabs = sectionOf(key)[1];
        tabs.splice(tabs.findIndex(([v]) => v === key), 1);
        VIEWS.splice(VIEWS.indexOf(key), 1);
        active.delete(key);
        revision++;
        try { item.dispose?.(); } catch { /* One extension cannot keep the others visible. */ }
        if (location.hash.split("/")[0] === "#" + key) location.replace("#" + item.section);
      }
      for (const [key, { item, error }] of next) {
        if (!active.has(key)) {
          active.set(key, { item });
          VIEWS.push(key);
          sectionOf(item.section)[1].push([key, item.title]);
          revision++;
        }
        const entry = active.get(key), failure = error && reason(error);
        if (entry.failure !== failure) revision++;
        entry.failure = failure;
        entry.denied = [401, 403].includes(error?.status);
        if (!error) entry.ready = true;
      }
      const first = !settled;
      settled = true;
      if (revision !== previous || first && route().view === "about") render();
    } finally { checking = false; }
  }

  /** What an installed view draws; an empty page before its first answer and after a refusal, when what was read leaves the page. */
  function content(entry) {
    if (!entry.ready || entry.denied) {
      if (entry.blank?.revision !== revision) entry.blank = { revision, element: page(null) };
      return entry.blank.element;
    }
    try {
      const element = entry.item.view();
      if (element instanceof Node) return element;
    } catch { /* Keep the rest of the interface usable. */ }
    return page(null, !entry.failure && h("p", { class: "notice" }, "Vue indisponible."));
  }

  async function retry(e) {
    e.target.disabled = true;
    await discover(ask);
    const button = document.getElementById("retry-view");
    if (!button) return;
    button.disabled = false;
    button.focus();
  }

  /** What the view draws, under the reason why its service does not answer: the same element as long as the view keeps its own. */
  function view(key) {
    const entry = active.get(key), { item, failure } = entry;
    const element = content(entry);
    if (entry.shell?.lastElementChild !== element) {
      entry.shell = h("div", { class: "installed" }, element);
      entry.shown = undefined;
    }
    if (entry.shown !== failure) {
      if (entry.shown) entry.shell.firstElementChild.remove();
      if (failure) entry.shell.prepend(h("div", { class: "notice", role: "alert" },
        h("strong", {}, item.title + " indisponible."), " ", failure, " Nouvel essai toutes les 30 s. ",
        h("button", { type: "button", id: "retry-view", class: "link", onclick: retry }, "Réessayer")));
      entry.shown = failure;
    }
    return entry.shell;
  }

  /**
   * What the first view that names an edition says of it, for the page "À propos" and the foot of the menu; null without
   * one. The picture stays on this host, under the path of its view.
   */
  function edition() {
    for (const [key, { item }] of active) {
      let about;
      try { about = item.about?.(); } catch { /* This view names nothing. */ }
      if (typeof about?.name !== "string" || typeof about.version !== "string") continue;
      const pairs = list => (Array.isArray(list) ? list : []).filter(p => Array.isArray(p) && p.every(v => typeof v === "string"));
      return { name: about.name, version: about.version, built: about.built, facts: pairs(about.facts),
        links: pairs(about.links).filter(([, href]) => /^(https:\/\/|#)/.test(href)),
        image: NAME.test(about.image) ? base + "/" + key.replace("view-", "") + "/" + about.image : undefined };
    }
    return null;
  }

  return { discover, view, edition, settled: () => settled, has: key => active.has(key), revision: () => String(revision) };
})();
