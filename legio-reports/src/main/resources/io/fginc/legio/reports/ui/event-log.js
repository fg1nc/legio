// The events screen: histogram, filters and one line per event, newest first.
// view() keeps a single element across refreshes, so the scroll position, the open lines and a text
// selection survive new events. Filters live in the fragment: #events/<encoded query string>, with
// q (text), level and source (comma-separated), span (minutes), from and to (ms since the epoch).
"use strict";

/** Events kept by the service and by a tab. Same value as IncidentHistory.EVENTS. */
const EVENT_LIMIT = 500;

const EVENT_LEVELS = { bad: "Erreur", warn: "Attention", ok: "Rétabli", info: "Info" };
const EVENT_SOURCES = { members: "Membres", partitions: "Partitions", redundancy: "Redondance",
  transfers: "Transferts", raft: "Raft", alerts: "Alertes", collection: "Collecte", other: "Autre" };

/** Level and source of an event, from its title and the state it ends in. */
function eventKind({ title, detail }) {
  const target = String(detail ?? "").split(" → ").at(-1);
  const level = states => states[target] ?? "info";
  if (title.startsWith("Raft · "))
    return { source: "raft", level: target.startsWith("aucun leader") ? "warn" : "info" };
  switch (title) {
    case "Membre détecté":
    case "Nouvelle génération": return { source: "members", level: "info" };
    case "Membre absent de la vue": return { source: "members", level: "warn" };
    case "État du membre": return { source: "members", level: level({ DEAD: "bad", SUSPECT: "warn", ALIVE: "ok" }) };
    case "Changement de primaire": return { source: "partitions", level: "info" };
    case "Redondance":
      return { source: "redundancy", level: level({ NO_DATA_MEMBER: "bad", AT_RISK: "warn", SAFE: "ok" }) };
    case "Transferts en cours":
    case "Transferts observés (vue partielle)": return { source: "transfers", level: "info" };
    case "Alerte": return { source: "alerts", level: "bad" };
    case "Retour à la normale": return { source: "alerts", level: "ok" };
    case "Collecte interrompue": return { source: "collection", level: "warn" };
    case "Reprise de la collecte": return { source: "collection", level: "ok" };
    case "Début de la collecte":
    case "Début de l’observation": return { source: "collection", level: "info" };
    default: return { source: "other", level: "info" };
  }
}

const foldText = text => String(text).normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();

/** Gives each event its key, kind and searchable text. The key uses the service time when there is one. */
function indexEvents(events) {
  const seen = new Map();
  // From the oldest, so that a repeated line keeps its key when a newer one arrives.
  return events.toReversed().map(e => {
    const base = [e.at ?? e.time, e.title, e.detail, e.member ?? ""].join("|");
    const n = seen.get(base) ?? 0;
    seen.set(base, n + 1);
    const kind = eventKind(e);
    return { ...e, ...kind, key: base + "|" + n, text: foldText([e.title, e.detail, e.member ?? "",
      EVENT_LEVELS[kind.level], EVENT_SOURCES[kind.source]].join(" ")) };
  }).reverse();
}

/** Applies the filters, leaving out those named in except: "level" for its counters, "range" for the histogram. */
function filterEvents(rows, f, now, except = "") {
  const words = foldText(f.q).split(/\s+/).filter(Boolean);
  return rows.filter(e => (!f.span || e.time >= now - f.span * 60000)
    && (except === "range" || (f.from == null || e.time >= f.from) && (f.to == null || e.time < f.to))
    && (except === "level" || !f.level.size || f.level.has(e.level))
    && (!f.source || e.source === f.source)
    && words.every(w => e.text.includes(w)));
}

/** Buckets aligned on round times, at most max of them, counting the events of each level. */
function eventBuckets(rows, start, end, max = 72) {
  const steps = [5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 21600, 43200, 86400];
  const step = 1000 * (steps.find(s => (end - start) / (s * 1000) <= max - 1) ?? Math.ceil((end - start) / 86400000 / (max - 1)) * 86400);
  const first = Math.floor(start / step) * step;
  const buckets = Array.from({ length: Math.floor((end - first) / step) + 1 }, (_, i) =>
    ({ from: first + i * step, to: first + (i + 1) * step, total: 0, bad: 0, warn: 0, ok: 0, info: 0 }));
  for (const e of rows) {
    const b = buckets[Math.floor((e.time - first) / step)];
    if (b) { b[e.level]++; b.total++; }
  }
  return buckets;
}

/** One line of the exported text file. */
function eventLine(e) {
  return [new Date(e.time).toISOString(), EVENT_LEVELS[e.level].toUpperCase().padEnd(9),
    EVENT_SOURCES[e.source].padEnd(10), e.title + (e.detail ? " · " + e.detail : ""),
    e.member && "member=" + e.member, e.partitions?.length && "partitions=" + e.partitions.join(",")]
    .filter(Boolean).join("  ");
}

const eventLog = (() => {
  const PARTS = ["bad", "warn", "ok", "info"];
  const SPANS = [[15, "15 min"], [60, "1 h"], [0, "Tout"]];
  const clock = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  const short = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit" });
  const dayName = new Intl.DateTimeFormat("fr-FR", { weekday: "long", day: "numeric", month: "long", year: "numeric" });
  const plural = (n, one, many) => num(n) + " " + (n > 1 ? many : one);

  let filters, fragment, context, rows = [], shown = [], buckets = [];
  // While the reader is further down, lines newer than ceiling wait behind the "new events" button.
  let ceiling = Infinity, known = null, cache = new Map(), marked = "";
  const open = new Set();

  function read(text) {
    const p = new URLSearchParams(text || "");
    const at = name => /^\d+$/.test(p.get(name) ?? "") ? Number(p.get(name)) : null;
    filters = { q: p.get("q") || "", level: new Set((p.get("level") || "").split(",").filter(l => EVENT_LEVELS[l])),
      source: EVENT_SOURCES[p.get("source")] ? p.get("source") : "", span: at("span") || 0, from: at("from"), to: at("to") };
  }

  function change(next) {
    Object.assign(filters, next);
    const p = new URLSearchParams();
    if (filters.q) p.set("q", filters.q);
    if (filters.level.size) p.set("level", [...filters.level].join(","));
    for (const name of ["source", "span", "from", "to"]) if (filters[name]) p.set(name, filters[name]);
    fragment = p.toString();
    window.history.replaceState(null, "", "#events" + (fragment ? "/" + encodeURIComponent(fragment) : ""));
    ceiling = Infinity;
    ui.scroll.scrollTop = 0;
    refresh();
  }

  const active = () => !!(filters.q || filters.level.size || filters.source || filters.span || filters.from != null || filters.to != null);
  const reset = () => { ui.search.value = ""; change({ q: "", level: new Set(), source: "", span: 0, from: null, to: null }); };

  // ------------------------------------------------------------ fixed parts

  const ui = {};
  function build() {
    ui.search = h("input", { type: "search", id: "log-search", placeholder: "Filtrer : membre, partition, SAFE…",
      "aria-label": "Filtrer les événements", autocomplete: "off", spellcheck: "false",
      oninput: e => change({ q: e.target.value }) });
    ui.levels = Object.entries(EVENT_LEVELS).map(([level, label]) => {
      const count = h("span", { class: "count" });
      const button = h("button", { type: "button", class: "log-level " + level, onclick: () => {
        const next = new Set(filters.level);
        if (!next.delete(level)) next.add(level);
        change({ level: next });
      } }, h("i", { class: "log-dot", "aria-hidden": "true" }), label, count);
      return { level, button, count };
    });
    ui.source = h("select", { id: "log-source", "aria-label": "Source", onchange: e => change({ source: e.target.value }) },
      h("option", { value: "" }, "Toutes les sources"),
      Object.entries(EVENT_SOURCES).map(([value, label]) => h("option", { value }, label)));
    ui.spans = SPANS.map(([span, label]) => ({ span, button: h("button", { type: "button",
      onclick: () => change({ span, from: null, to: null }) }, label) }));
    ui.range = h("button", { type: "button", class: "log-range", title: "Retirer la plage horaire",
      onclick: () => change({ from: null, to: null }) });
    ui.clear = h("button", { type: "button", class: "log-clear", onclick: reset }, "Effacer les filtres");
    ui.bars = h("div", { class: "log-bars", role: "img" });
    ui.axis = h("div", { class: "log-axis", "aria-hidden": "true" });
    ui.tip = h("span", { class: "log-tip" });
    ui.body = h("tbody");
    ui.empty = h("div", { class: "log-empty" });
    ui.fresh = h("button", { type: "button", class: "log-fresh", hidden: true, onclick: () => {
      ceiling = Infinity;
      ui.scroll.scrollTop = 0;
      refresh();
    } });
    ui.scroll = h("div", { class: "log-scroll", tabindex: "0", role: "region", "aria-label": "Journal des événements",
      onscroll: () => {
        const top = ui.scroll.scrollTop < 8;
        if (!top && ceiling === Infinity) ceiling = shown[0]?.time ?? Infinity;
        else if (top && ceiling !== Infinity) { ceiling = Infinity; refresh(); }
      } },
      h("table", {}, h("thead", {}, h("tr", {}, ["Heure", "Niveau", "Source", "Événement", ""].map((label, i) =>
        h("th", { scope: "col" }, label || h("span", { class: "sr" }, "Détail"))))), ui.body), ui.empty);
    ui.count = h("span", { role: "status" });
    ui.archive = h("span");
    ui.export = h("button", { type: "button", onclick: save,
      title: "Lignes affichées, avec les adresses des membres" }, "Exporter");
    brush();
    return h("section", { class: "event-log" },
      pageHead([ui.export, observatory.archiveLink("diagnostic")]),
      h("div", { class: "log-chart" }, h("div", { class: "log-chart-head" }, ui.tip, ui.range,
        h("div", { class: "seg", role: "group", "aria-label": "Période" }, ui.spans.map(s => s.button))), ui.bars, ui.axis),
      h("div", { class: "log-filters" }, h("div", { class: "log-search" }, icon("search"), ui.search),
        h("div", { class: "log-levels", role: "group", "aria-label": "Niveaux" }, ui.levels.map(l => l.button)),
        ui.source, ui.clear),
      h("div", { class: "log-frame" }, ui.fresh, ui.scroll),
      h("footer", {}, ui.count, ui.archive));
  }

  // ------------------------------------------------------------ histogram

  /** A click selects one bar, a drag selects several. */
  function brush() {
    let anchor = null;
    const index = e => {
      const box = ui.bars.getBoundingClientRect();
      return Math.max(0, Math.min(buckets.length - 1, Math.floor((e.clientX - box.left) / box.width * buckets.length)));
    };
    const between = (a, b) => [Math.min(a, b), Math.max(a, b)];
    const mark = (a, b) => [...ui.bars.children].forEach((bar, i) => bar.classList.toggle("out", i < a || i > b));
    ui.bars.onpointerdown = e => {
      if (e.button) return;
      anchor = index(e);
      ui.bars.setPointerCapture(e.pointerId);
      mark(anchor, anchor);
    };
    ui.bars.onpointermove = e => {
      const i = index(e);
      if (anchor !== null) mark(...between(anchor, i));
      const b = buckets[i];
      if (b) ui.tip.textContent = clock.format(b.from) + " – " + clock.format(b.to) + " · " + (b.total
        ? PARTS.filter(l => b[l]).map(l => num(b[l]) + " " + EVENT_LEVELS[l].toLowerCase()).join(", ") : "aucun événement");
    };
    ui.bars.onpointerup = e => {
      if (anchor === null) return;
      const [a, b] = between(anchor, index(e));
      anchor = null;
      change({ from: buckets[a].from, to: buckets[b].to });
    };
    ui.bars.onpointercancel = () => { anchor = null; refresh(); };
    ui.bars.onpointerleave = () => { if (anchor === null) caption(); };
    ui.brushing = () => anchor !== null;
  }

  function caption() {
    const step = buckets.length ? (buckets[0].to - buckets[0].from) / 1000 : 0;
    ui.tip.textContent = "Événements par " + (step < 60 ? step + " s" : step < 3600 ? step / 60 + " min" : step / 3600 + " h")
      + " · glissez pour choisir une plage";
  }

  function histogram(now) {
    if (ui.brushing()) return;
    const counted = filterEvents(rows, filters, now, "range");
    const oldest = filters.span ? now - filters.span * 60000 : Math.min(now - 300000, rows.at(-1)?.time ?? now);
    buckets = eventBuckets(counted, oldest, now);
    const peak = Math.max(1, ...buckets.map(b => b.total));
    ui.bars.replaceChildren(...buckets.map(b => h("div", {
      class: filters.from != null && b.to <= filters.from || filters.to != null && b.from >= filters.to ? "out" : null
    }, PARTS.filter(l => b[l]).map(l => h("i", { class: l, style: `height:${100 * b[l] / peak}%` })))));
    ui.bars.setAttribute("aria-label", plural(counted.length, "événement", "événements") + " entre "
      + clock.format(buckets[0].from) + " et " + clock.format(now));
    const last = buckets.at(-1).to, first = buckets[0].from;
    // Whole minutes at least, and room for the label at both ends.
    const every = 60000 * ([1, 2, 5, 10, 15, 30, 60, 120, 360, 720, 1440].find(m => (last - first) / (m * 60000) <= 8) ?? 2880);
    const ticks = [];
    for (let t = Math.ceil(first / every) * every; t < last; t += every) {
      const x = 100 * (t - first) / (last - first);
      if (x >= 2 && x <= 98) ticks.push(h("span", { style: `left:${x}%` }, short.format(t)));
    }
    ui.axis.replaceChildren(...ticks);
    if (!ui.bars.matches(":hover")) caption();
  }

  // ------------------------------------------------------------ lines

  function highlight(text) {
    const words = filters.q.split(/\s+/).filter(Boolean).map(w => w.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
    if (!words.length) return text;
    return String(text).split(new RegExp("(" + words.join("|") + ")", "gi"))
      .map((part, i) => i % 2 ? h("mark", {}, part) : part);
  }

  function toggle(e) {
    if (!open.delete(e.key)) open.add(e.key);
    const line = cache.get(e.key);
    line.button.setAttribute("aria-expanded", open.has(e.key));
    line.row.classList.toggle("open", open.has(e.key));
    refresh();
  }

  function line(e, fresh) {
    const expanded = open.has(e.key);
    const button = h("button", { type: "button", class: "log-more", "aria-expanded": String(expanded),
      "aria-label": "Détail de l’événement " + e.title, onclick: () => toggle(e) }, icon("chevron-right"));
    const row = h("tr", { class: "log-line " + e.level + (fresh ? " fresh" : "") + (expanded ? " open" : ""), onclick: event => {
      if (!event.target.closest("a, button") && !String(getSelection())) toggle(e);
    } }, h("td", {}, h("time", { datetime: new Date(e.time).toISOString() }, clock.format(e.time))),
      h("td", {}, h("span", { class: "log-tag " + e.level }, h("i", { class: "log-dot", "aria-hidden": "true" }), EVENT_LEVELS[e.level])),
      h("td", { class: "log-source" }, EVENT_SOURCES[e.source]),
      h("td", { class: "log-message" }, h("b", {}, highlight(e.title)), h("span", {}, highlight(e.detail ?? ""))),
      h("td", {}, button));
    return { row, button };
  }

  function detail(e) {
    const known = e.member && context.hasMember(e.member);
    const near = 60000;
    return h("tr", { class: "log-detail " + e.level }, h("td", { colspan: 5 }, h("dl", {},
      h("dt", {}, "Horodatage"), h("dd", {}, new Date(e.time).toLocaleString("fr-FR", { dateStyle: "full", timeStyle: "medium" })),
      e.member && [h("dt", {}, "Membre"), h("dd", { class: "mono" }, e.member, !known && " · absent de la vue actuelle")],
      e.partitions?.length && [h("dt", {}, plural(e.partitions.length, "partition", "partitions")),
        h("dd", { class: "log-partitions mono" }, e.partitions.map(id => h("span", {}, "#" + id)))]),
      h("div", { class: "log-actions" },
        e.partitions?.length && h("a", { class: "button", href: partitionLink("", new URLSearchParams({ changed: e.partitions.join(",") })) },
          "Voir ces partitions"),
        known && h("a", { class: "button", href: "#members", onclick: () => context.openMember(e.member) }, "Ouvrir la fiche du membre"),
        e.member && h("button", { type: "button", onclick: () => { ui.search.value = e.member; change({ q: e.member }); } }, "Filtrer sur ce membre"),
        h("button", { type: "button", onclick: () => {
          ui.search.value = "";
          change({ q: "", level: new Set(), source: "", span: 0, from: e.time - near, to: e.time + near });
        } }, "Tout voir à ± 1 min"),
        navigator.clipboard && h("button", { type: "button", onclick: async event => {
          const button = event.currentTarget;
          try { await navigator.clipboard.writeText(eventLine(e)); button.textContent = "Copié"; }
          catch { button.textContent = "Copie refusée"; }
        } }, "Copier la ligne"))));
  }

  /** Puts the lines in place, moving only what changed. */
  function lines() {
    const next = new Map(), wanted = [];
    let day;
    for (const e of shown) {
      const name = dayName.format(e.time);
      if (name !== day) {
        day = name;
        const row = cache.get(name)?.row ?? h("tr", { class: "log-day" }, h("th", { colspan: 5, scope: "colgroup" }, name));
        next.set(name, { row });
        wanted.push(row);
      }
      const item = cache.get(e.key) ?? line(e, known && !known.has(e.key));
      next.set(e.key, item);
      wanted.push(item.row);
      if (open.has(e.key)) wanted.push(item.detail ??= detail(e));
    }
    cache = next;
    const keep = new Set(wanted);
    for (const row of [...ui.body.children]) if (!keep.has(row)) row.remove();
    wanted.forEach((row, i) => { if (ui.body.children[i] !== row) ui.body.insertBefore(row, ui.body.children[i] ?? null); });
  }

  function refresh() {
    const now = Date.now();
    rows = indexEvents(context.events);
    const matching = filterEvents(rows, filters, now);
    shown = matching.filter(e => e.time <= ceiling);
    const waiting = matching.length - shown.length;
    if (marked !== filters.q) { cache.clear(); marked = filters.q; }
    const keys = new Set(rows.map(e => e.key));
    for (const key of open) if (!keys.has(key)) open.delete(key);
    lines();
    known = keys;

    ui.fresh.hidden = !waiting;
    ui.fresh.textContent = "↑ " + plural(waiting, "nouvel événement", "nouveaux événements");
    const counted = filterEvents(rows, filters, now, "level");
    for (const { level, button, count } of ui.levels) {
      const n = counted.filter(e => e.level === level).length;
      count.textContent = num(n);
      button.setAttribute("aria-pressed", filters.level.has(level));
      button.classList.toggle("none", !n);
    }
    for (const { span, button } of ui.spans) button.setAttribute("aria-pressed", filters.span === span);
    ui.source.value = filters.source;
    ui.range.hidden = filters.from == null && filters.to == null;
    ui.range.textContent = (filters.from == null ? "…" : clock.format(filters.from)) + " – "
      + (filters.to == null ? "…" : clock.format(filters.to)) + " ×";
    ui.clear.hidden = !active();
    ui.export.disabled = !shown.length;
    ui.empty.hidden = !!shown.length;
    ui.empty.textContent = rows.length ? "Aucun événement ne correspond aux filtres." : "Aucun événement observé pour l’instant.";
    const text = (active() ? num(matching.length) + " sur " : "") + plural(rows.length, "événement", "événements")
      + (rows.length >= EVENT_LIMIT ? " · les plus anciens sont effacés" : "");
    if (ui.count.textContent !== text) ui.count.textContent = text;
    ui.archive.textContent = context.status ?? "";
    histogram(now);
  }

  function save() {
    const url = URL.createObjectURL(new Blob([shown.map(eventLine).join("\n") + "\n"], { type: "text/plain;charset=utf-8" }));
    h("a", { href: url, download: "legio-evenements-" + new Date().toISOString().slice(0, 19).replace(/:/g, "") + ".log" }).click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
  }

  document.addEventListener("keydown", e => {
    if (e.key !== "/" || e.ctrlKey || e.metaKey || e.altKey || !ui.root?.isConnected || document.querySelector("dialog[open]")
        || e.target.matches("input, textarea, select")) return;
    e.preventDefault();
    ui.search.focus();
  });

  /**
   * The screen, always the same element.
   * next.events: newest first; next.status: where they come from; next.hasMember(uuid), next.openMember(uuid).
   */
  function view(next, args) {
    context = next;
    ui.root ??= build();
    if (!!ui.root.querySelector("#tab-audit") !== VIEWS.includes("audit")) {
      ui.root.querySelector(".head").replaceWith(pageHead([ui.export, observatory.archiveLink("diagnostic")]));
    }
    const text = args || "";
    if (fragment !== text) {
      fragment = text;
      read(text);
      ui.search.value = filters.q;
    }
    // Leaving the screen loses its scroll position: start again from the newest line.
    if (!ui.root.isConnected) { ceiling = Infinity; known = null; }
    refresh();
    return ui.root;
  }
  return { view };
})();

// Optional read-only archive in the existing Journal section. The host owns authentication.
const auditSearch = (() => {
  const base = "/api/observatory/journal/";
  let root, active, checking = false;

  async function discover(request) {
    if (checking) return;
    checking = true;
    let enabled = false;
    try {
      const info = await request(base + "capabilities");
      enabled = info.version === 1 && info.capabilities?.includes("audit.search") === true;
    } catch { /* The local journal remains available without a search service. */ }
    finally { checking = false; }
    const index = VIEWS.indexOf("audit");
    if (enabled === (index >= 0)) return;
    if (enabled) VIEWS.push("audit");
    else {
      VIEWS.splice(index, 1);
      active?.abort();
      root = null;
      if (location.hash === "#audit") location.replace("#events");
    }
    if (["events", "logs", "audit"].includes(route().view)) render();
  }

  function view(request) {
    if (root?.isConnected) return root;
    const field = (name, label, placeholder, type = "search") => h("label", {}, label,
      h("input", { type, name, placeholder, autocomplete: "off" }));
    const result = h("select", { name: "result" },
      [["", "Tous"], ["accepted", "Accepté"], ["refused", "Refusé"], ["error", "Erreur"]]
        .map(([value, text]) => h("option", { value }, text)));
    const form = h("form", { class: "toolbar audit-search", onsubmit: e => { e.preventDefault(); search(); } },
      field("actor", "Acteur", "Nom exact"), field("action", "Action", "data.map.*"),
      field("member", "Membre", "Identifiant exact"), h("label", {}, "Résultat", result),
      field("since", "Du", "", "datetime-local"), field("until", "Au (exclu)", "", "datetime-local"),
      h("button", { type: "submit" }, "Rechercher"),
      h("button", { type: "button", onclick: () => { form.reset(); search(); } }, "Effacer"));
    const status = h("span", { class: "muted", role: "status" });
    const output = h("div", { class: "table-scroll" });
    const more = h("button", { type: "button", hidden: true, onclick: () => search(true) }, "Page suivante");
    let filters, before;
    async function search(next = false) {
      active?.abort();
      const controller = active = new AbortController();
      more.hidden = true;
      status.textContent = "Recherche…";
      output.replaceChildren();
      if (!next) {
        filters = new URLSearchParams();
        for (const [k, v] of new FormData(form)) if (v.trim())
          filters.set(k, ["since", "until"].includes(k) ? new Date(v).toISOString() : v.trim());
      }
      const params = new URLSearchParams(filters);
      if (next) params.set("before", before);
      try {
        const data = await request(base + "events?" + params, { signal: controller.signal });
        if (controller.signal.aborted) return;
        before = data.nextBefore;
        more.hidden = !before;
        const rows = data.events;
        status.textContent = rows.length ? num(rows.length) + " résultat(s) sur cette page" :
          before ? "Aucune correspondance sur cette page. Poursuivez la recherche." : "Aucun événement trouvé.";
        if (!rows.length) return;
        output.replaceChildren(h("table", {}, h("thead", {}, h("tr", {},
          ["Heure locale", "Acteur", "Action", "Résultat", "HTTP", "Membre", "N°"].map(s => h("th", {}, s)))),
          h("tbody", {}, rows.map(e => h("tr", {},
            h("td", {}, new Date(e.time).toLocaleString("fr-FR")),
            h("td", {}, e.actor), h("td", {}, h("code", {}, e.action)),
            h("td", {}, { accepted: "Accepté", refused: "Refusé", error: "Erreur" }[e.result] ?? e.result),
            h("td", {}, e.status || "—"), h("td", {}, h("button", { type: "button", title: e.member,
              onclick: () => { form.elements.namedItem("member").value = e.member; search(); } }, e.member.slice(0, 12))),
            h("td", { title: e.journal }, e.number))))));
      } catch {
        if (!controller.signal.aborted) status.textContent = "Recherche indisponible. Vérifiez les filtres et vos droits.";
      }
    }
    root = page(null, form, h("div", { class: "toolbar" }, status, more), output);
    search();
    return root;
  }
  return { view, discover };
})();
