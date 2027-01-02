// CP Monitor. Read only the service's bounded snapshots. Opening another tab never polls Raft.
"use strict";
const cpMonitor = (() => {
  let sample, source, timeline = [], received = 0;
  function reset(identity) {
    source = identity;
    sample = undefined;
    timeline = [];
  }

  async function refresh(request, identity) {
    if (!["cp", "events"].includes(route().view)) return;
    try {
      const reading = await request("/api/observatory/cp", { cache: "no-store", signal: AbortSignal.timeout(2000) });
      if (identity !== source || !state.live || state.quit) return;
      if (JSON.stringify(reading.identity) !== identity) throw new Error("Source changed");
      const offset = Date.now() - reading.now;
      timeline = reading.events.map(e => ({ ...e, at: e.time, time: e.time + offset }));
      received = performance.now();
      sample = reading;
    } catch {
      if (identity === source) sample = null;
    }
  }

  // The initial history may also contain Raft events. Replace only that subset once the
  // service's current retained list has arrived, leaving all browser observations intact.
  function merge(events) {
    if (!timeline.length) return events;
    return events.filter(e => !e.title.startsWith("Raft · ")).concat(timeline)
      .sort((a,b) => b.time - a.time).slice(0, EVENT_LIMIT);
  }

  const badge = (text, tone = "") => h("span", { class: "badge " + tone }, text);
  const none = text => h("p", { class: "note" }, text);
  const roles = { LEADER: "Leader", FOLLOWER: "Suiveur", CANDIDATE: "Candidat", PRE_CANDIDATE: "Pré-candidat", FAILED: "En échec" };
  const address = (g, id) => g.voters.find(v => v.uuid === id)?.address || id;
  const cell = (value, cls) => h("td", { class: cls }, value);
  const index = value => cell(value == null ? "—" : num(value), "num");

  function group(g) {
    // The page of a server reads its own copy only: without the leader here, nothing measures the quorum.
    const elsewhere = !sample.clusterScope && g.observed && !g.voters.some(v => v.role === "LEADER");
    const contact = g.contact === "RECENT" ? badge("Majorité contactée", "ok")
      : g.contact === "LOST" ? badge("Contact majoritaire perdu", "bad") : badge(elsewhere ? "Quorum mesuré par le leader" : "Quorum inconnu");
    const leader = !g.observed ? "Source indisponible"
      : (g.leader ? "Leader " + address(g, g.leader) : "Aucun leader observé") + ", mandat " + num(g.term);
    // A voter that follows another leader or term than the group is worth a word, the others are not.
    const apart = v => g.observed && v.role && !["FAILED", "NONE"].includes(v.role) && (v.term !== g.term || v.leader !== g.leader)
      && h("small", { class: "muted" }, " mandat ", num(v.term), v.leader ? ", suit " + address(g, v.leader) : ", sans leader");
    const table = g.voters.length ? dataTable(["Votant", "Rôle", ">Validé", ">Appliqué"], g.voters.map(v => h("tr", {},
      cell(h("span", { title: v.uuid }, v.address)),
      cell([badge(roles[v.role] ?? v.role ?? (sample.clusterScope ? "Indisponible" : "Non interrogé"), v.role === "LEADER" ? "ok" : v.role === "FAILED" ? "bad"
        : v.role?.endsWith("CANDIDATE") ? "warn" : ""), apart(v)]),
      index(v.commit), index(v.applied)))) : none("Liste des votants indisponible ou groupe en formation.");
    table.querySelector("table")?.setAttribute("aria-label", "Votants · " + g.name);
    return h("section", { class: "cp-group" },
      h("div", { class: "toolbar" }, h("h2", {}, g.name), contact, h("span", { class: "grow" }), h("span", { class: "muted" }, leader)),
      table);
  }

  function locks(g) {
    if (!g || !(g.held >= 0)) return none(sample.clusterScope
      ? "État des verrous indisponible. Le leader de cp-structures doit confirmer un contact récent avec la majorité."
      : "Seul le leader de cp-structures connaît les verrous. Ouvrez sa page ou legio-console.");
    if (!g.held) return none("Aucun verrou détenu au dernier relevé du leader.");
    return [g.held > g.locks.length && none(num(g.locks.length) + " premiers verrous sur " + num(g.held)),
      dataTable(["Verrou", ">Acquisitions imbriquées", ">En attente"],
        g.locks.map(l => h("tr", {}, cell(l.name, "mono"), cell(num(l.holds), "num"), cell(num(l.waiting), "num"))))];
  }

  function view() {
    const shell = (...content) => {
      const view = page(h("a", { class: "button", href: "#events/source%3Draft" }, "Voir les élections"), ...content);
      view.classList.add("cp-monitor");
      return view;
    };
    if (!state.live || state.infoError || state.quit) return shell(none("Collecte interrompue. État actuel indisponible."));
    if (sample === undefined) return shell(none("Chargement des groupes…"));
    if (!sample?.data || performance.now() - received + sample.now - sample.sampledAt > 13000)
      return shell(none("Relevé CP indisponible ou périmé."));
    const data = sample.data;
    return shell(
      !data.sources && h("div", { class: "empty" }, "Aucun membre CP détecté dans cette vue. Vérifiez la configuration LEGIO_CP_MEMBERS et la découverte."),
      data.received < data.sources && h("div", { class: "notice" }, "Couverture partielle. Certaines sources CP sont indisponibles ou hors de la limite des 32 sondes."),
      data.groups.map(group),
      data.groups.length > 0 && h("section", {}, h("h2", {}, "Verrous détenus"), locks(data.groups.find(g => g.name === "cp-structures"))),
      none([sample.clusterScope ? "Vue du cluster" : "Vue de ce nœud ; ouvrez legio-console pour interroger tous les votants", " · ",
        num(data.received), "/", num(data.sources), " sources · relevé à ", new Date(sample.sampledAt).toLocaleTimeString("fr-FR"),
        ". Le dernier contact du leader avec la majorité ne garantit pas la disponibilité actuelle du groupe."]));
  }
  return { view, refresh, reset, merge };
})();
