// The durable batches of the cluster: what is on disk, and what a stop would cost now.
// Both web applications supply their own authenticated request.
"use strict";
const durableBatches = (() => {
  let snapshot, error, first = 0, refreshing = false;
  const pageSize = 20;
  const ended = b => ["SUCCEEDED", "EXPIRED", "FAILED", "CANCELLED"].includes(b.state);
  const plural = (n, one, many) => num(n) + " " + (n > 1 ? many : one);

  async function refresh() {
    if (refreshing) return;
    refreshing = true;
    try {
      snapshot = await datasetRequest("/api/observatory/batches",
        { cache: "no-store", signal: AbortSignal.timeout(4000) });
      error = false;
    } catch { error = true; }
    finally { refreshing = false; }
  }

  function state(b) {
    const [cls, text] = { RUNNING: ["ok", b.saved === b.count ? "Écriture des résultats" : "En cours"],
      PAUSED: ["", "En pause"], WAITING: ["", "En attente"], SUSPENDED: ["", "En attente"], SUCCEEDED: ["ok", "Terminé"], EXPIRED: ["ok", "Terminé"],
      FAILED: ["bad", "Échoué"], CANCELLED: ["", "Arrêté"] }[b.state] ?? ["", b.state];
    return h("span", { class: "badge " + cls }, text);
  }

  function margin(name) {
    const [cls, text] = { PROTECTED: ["ok", "Protégé"], NO_MARGIN: ["warn", "Sans marge"],
      WAITING: ["bad", "En attente"] }[name];
    return h("span", { class: "badge " + cls }, text);
  }

  function ago(millis) {
    if (!millis) return "—";
    const s = Math.max(0, Math.round((Date.now() - millis) / 1000));
    if (s < 60) return `il y a ${s} s`;
    if (s < 3600) return `il y a ${Math.floor(s / 60)} min`;
    if (s < 86400) return `il y a ${Math.floor(s / 3600)} h`;
    return new Date(millis).toLocaleString("fr-FR");
  }

  /** Why the batches have no margin, or null when one machine can stop. */
  function warning(p, members) {
    if (p.margin === "PROTECTED") return null;
    const names = p.absent.map(id => members.has(id) ? `${id} (${memberLabel(members.get(id))})` : id).join(" et ");
    const cause = p.absent.length > 1 ? `Les machines ${names} ne répondent plus.`
      : p.absent.length ? `La machine ${names} ne répond plus.`
      : p.incomplete ? `${plural(p.incomplete, "partition n’a", "partitions n’ont")} pas encore toutes leurs copies.`
      : p.machines < 2 ? "Une seule machine garde des données." : "Le cluster n’a pas de machine en réserve.";
    const effect = p.margin === "WAITING"
      ? " Les lots attendent qu’assez de machines soient là pour enregistrer."
      : " Les lots continuent. Si une autre machine s’arrête, ils se mettent en attente.";
    return h("div", { class: "notice" }, h("b", {}, cause), effect, " Aucun résultat enregistré n’est perdu.");
  }

  function row(b, p, selected) {
    const href = "#batches/" + encodeURIComponent(b.id);
    return h("tr", { class: "go" + (selected ? " selected" : ""), onclick: () => { location.hash = href; } },
      h("td", {}, h("a", { class: "name mono", href }, b.id)), h("td", {}, state(b)),
      h("td", {}, progress(b.saved, b.count)),
      h("td", { class: "num" }, ago(b.savedAt)), h("td", { class: "num" }, num(b.failed)),
      h("td", {}, ended(b) ? "—" : margin(p.margin)));
  }

  function detail(b, p, members) {
    const field = (name, value, warn) => [h("dt", {}, name), h("dd", { class: warn && "at-risk" }, value)];
    const known = b.unsaved >= 0;
    const unsaved = Math.max(0, b.unsaved);
    const left = Math.max(0, b.count - b.saved - unsaved);
    const share = n => `width:${100 * n / b.count}%`;
    return h("section", { class: "durable-batch" },
      h("div", { class: "crumbs" }, h("h2", { class: "mono" }, b.id), state(b),
        h("span", { class: "muted" }, b.owner && ["sur ", memberRef(members, b.owner), ", "], "tentative ", num(b.attempt))),
      h("div", { class: "stack" }, h("i", { class: "saved", style: share(b.saved) }),
        h("i", { class: "unsaved", style: share(unsaved) })),
      h("div", { class: "stack-key" },
        h("span", {}, h("i", { class: "saved" }), h("b", {}, num(b.saved)), " enregistrés sur deux disques"),
        h("span", {}, h("i", { class: "unsaved" }), h("b", {}, known ? num(unsaved) : "?"), " calculés, pas encore enregistrés"),
        h("span", {}, h("i", {}), h("b", {}, num(left)), " à calculer")),
      !ended(b) && h("p", { class: "risk" }, h("b", {}, "Si tout s’arrête maintenant : "),
        !known ? "indices à recalculer inconnus, le membre qui calcule ne répond pas"
          : unsaved ? plural(unsaved, "indice à recalculer", "indices à recalculer") : "rien à recalculer",
        ", aucun résultat enregistré perdu."),
      h("div", { class: "columns" },
        h("dl", {},
          field("Indices en échec", b.failed ? num(b.failed) + ", gardés avec leur erreur" : "0"),
          field("Indices recalculés", b.redone ? num(b.redone) + " au plus, après une interruption" : "0"),
          field("Écrits dans " + b.output, b.written < 0 ? "?"
            : b.saved < b.count ? "0, après le dernier indice" : `${num(b.written)} sur ${num(b.count)}`)),
        h("dl", {},
          field("Copies sur disque", p.incomplete
            ? `${plural(p.incomplete, "partition incomplète", "partitions incomplètes")}` : `${p.copies} sur ${p.copies}`, p.incomplete),
          field("Votants présents", `${p.voters - p.absent.length} sur ${p.voters}`, p.absent.length),
          field("Panne supportée", { PROTECTED: "1 machine", NO_MARGIN: "aucune de plus",
            WAITING: "trop de machines absentes" }[p.margin], p.margin !== "PROTECTED"))));
  }

  /** @param id the batch to detail, or nothing for the first one at work */
  function view(members, id) {
    if (!snapshot) return h("div", { class: "empty" }, error ? "Suivi des lots indisponible." : "Chargement…");
    // The batches at work first, then the most recent.
    const rows = [...snapshot.batches].sort((a, b) => ended(a) - ended(b) || b.savedAt - a.savedAt || a.id.localeCompare(b.id));
    if (!rows.length) return h("div", { class: "empty" }, "Aucun lot durable.");
    const p = snapshot.protection;
    first = first < rows.length ? first : 0;
    const selected = id ? rows.find(b => b.id === id) : rows[0];
    const move = by => () => { first += by; render(); };
    return [
      error && h("div", { class: "notice" }, "Le suivi ne répond plus : ces chiffres sont les derniers reçus."),
      rows.some(b => !ended(b)) && warning(p, members),
      h("section", {},
        dataTable(["Lot", "État", "Résultats enregistrés", ">Dernier enregistrement", ">Indices en échec", "Protection"],
          rows.slice(first, first + pageSize).map(b => row(b, p, b === selected))),
        rows.length > pageSize && h("div", { class: "toolbar pager" },
          h("button", { type: "button", disabled: !first, onclick: move(-pageSize) }, "Précédent"),
          h("span", {}, num(first + 1), " à ", num(Math.min(first + pageSize, rows.length)), " sur ", num(rows.length)),
          h("button", { type: "button", disabled: first + pageSize >= rows.length, onclick: move(pageSize) }, "Suivant"))),
      selected ? detail(selected, p, members) : h("div", { class: "empty" }, "Le lot ", id, " n’existe pas ou plus."),
    ];
  }
  return { refresh, view };
})();
