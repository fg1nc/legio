// The tasks of the data members, one snapshot per refresh. Both web applications supply their own authenticated request.
"use strict";
const computeMonitor = (() => {
  let snapshot, error, requestId = 0, offset = 0, selection = "", index = 0, routeId = "", picked;
  const pageSize = 20;
  let batchPage = 0;
  const labels = { BATCH: "Lot", CALL: "Appel", BROADCAST: "Diffusion", KEY_OWNER: "Propriétaire de clé",
    AGGREGATE: "Agrégation", DATASET: "Dataset", SERVICE: "Service", JOB: "Job", CRON: "Planifié" };

  async function refresh() {
    const id = ++requestId;
    try {
      const result = await datasetRequest("/api/observatory/compute?offset=" + offset,
        { cache: "no-store", signal: AbortSignal.timeout(4000) });
      if (id !== requestId) return;
      snapshot = result;
      error = false;
    } catch {
      if (id === requestId) error = true;
    }
  }

  function browse(next) {
    offset = next;
    batchPage = 0;
    index = 0;
    snapshot = null;
    render();
    refresh().then(() => { if (route().view === "tasks") render(); });
  }

  function nanos(n) {
    if (n == null) return "—";
    return n < 1000 ? num(n) + " ns" : elapsed(Math.round(n / 1000));
  }
  const volume = n => n == null ? "—" : bytes(n);
  function total(rows, field, format) {
    const measured = rows.filter(t => t[field] != null);
    if (!measured.length) return "—";
    return format(measured.reduce((sum, t) => sum + t[field], 0)) +
      (measured.length === rows.length ? "" : " (" + measured.length + "/" + rows.length + ")");
  }

  const keyOf = t => t.caller + "/" + t.generation + "/" + t.task + "/" + t.attempt + "/" + t.worker;
  const all = () => snapshot ? snapshot.workers.flatMap(w => w.tasks.map(t => ({ ...t, worker: w.uuid }))) : [];
  const status = t => t.state === "CANCELLED" ? h("span", { class: "badge" }, "annulé") : jobBadge(t.state);

  function taskRow(t, members) {
    const label = t.kind === "DATASET" ? shortId(t.job) : t.job.split("/").slice(1).join("/") || t.job;
    const key = keyOf(t);
    return h("tr", { class: "go" + (key === picked ? " selected" : ""), onclick: e => {
      if (e.target.closest(".filter")) return;
      picked = picked === key ? null : key;
      render();
    } },
      h("td", {}, h("button", { type: "button", class: "name mono" }, "#" + t.task),
        t.stage >= 0 && h("span", { class: "muted" }, " Étape " + t.stage)),
      h("td", {}, h("button", { type: "button", class: "link filter", title: "Isoler les tâches de " + t.job, onclick: () => {
        selection = t.job; index = 0; render();
      } }, labels[t.kind] || t.kind, " · ", label.length > 32 ? label.slice(0, 30) + "…" : label)),
      h("td", {}, memberRef(members, t.worker)),
      h("td", {}, status(t)),
      h("td", {}, time(t.start)),
      h("td", { class: "num" }, nanos(t.durationNanos)));
  }

  /** The detail of the selected task; null without one. */
  function panel(members) {
    const t = picked && all().find(row => keyOf(row) === picked);
    if (!t) return null;
    const field = (name, ...value) => [h("dt", {}, name), h("dd", {}, value)];
    return sidePanel("Tâche #" + t.task, () => { picked = null; render(); },
      h("dl", {}, field("État", status(t)), field("Calcul", h("span", { class: "mono" }, t.job)),
        t.stage >= 0 && field("Étape", t.stage),
        field("Exécutée par", memberRef(members, t.worker)),
        field("Demandée par", members.has(t.caller) ? memberRef(members, t.caller) : shortId(t.caller)),
        field("Tentative", t.attempt), field("Début", time(t.start)), field("Durée", nanos(t.durationNanos)),
        field("CPU", nanos(t.cpuNanos)), field("Tas alloué", volume(t.allocatedBytes)),
        field("Résultat", volume(t.resultBytes))),
      t.error && h("p", { class: "error" }, t.error),
      (t.cpuNanos == null || t.allocatedBytes == null) && h("p", { class: "note" },
        "Pour mesurer le CPU et la mémoire, démarrez les exécuteurs avec -Dlegio.compute.profile=true."),
      t.kind === "DATASET" && h("a", { class: "button", href: "#datasets/" + encodeURIComponent(t.job) }, "Voir les étapes"));
  }

  function batchView(workers, members) {
    const rows = workers.flatMap(w => (w.batches || []).filter(b => !selection || b.job === selection)
      .map(b => ({ ...b, worker: w.uuid })));
    const missing = workers.filter(w => w.batchAvailable === false);
    if (!rows.length && !missing.length) return null;
    batchPage = Math.min(batchPage, Math.max(0, Math.ceil(rows.length / pageSize) - 1));
    const first = batchPage * pageSize;
    return h("section", { class: "batch-progress" },
      h("h3", {}, "Lots par membre"),
      missing.length > 0 && h("p", { class: "notice" }, "Compteurs indisponibles pour ",
        missing.map(w => memberRef(members, w.uuid))),
      rows.length > 0 && dataTable(["Lot", "Membre", ">Indices traités", ">Indices/s", ">Erreurs par index"],
        rows.slice(first, first + pageSize).map(b => h("tr", {},
          h("td", {}, h("button", { type: "button", class: "link", title: b.job,
            onclick: () => { selection = b.job; index = 0; render(); } }, shortId(b.job))),
          h("td", {}, memberRef(members, b.worker)),
          h("td", { class: "num" }, BigInt(b.indices).toLocaleString("fr-FR")),
          h("td", { class: "num" }, b.indicesPerSecond == null ? "—" : num(Math.round(b.indicesPerSecond))),
          h("td", { class: "num" }, BigInt(b.errors).toLocaleString("fr-FR"))))),
      rows.length > 0 && h("p", { class: "note" }, "Débit moyen pendant le calcul des paquets réussis. ",
        "Les indices en erreur sont inclus. Sélectionnez un lot pour isoler ses membres."),
      rows.length > pageSize && h("div", { class: "toolbar pager" },
        h("button", { type: "button", disabled: !first, onclick: () => { batchPage--; render(); } }, "Précédent"),
        h("span", {}, num(first + 1), " à ", num(Math.min(first + pageSize, rows.length)), " sur ", num(rows.length)),
        h("button", { type: "button", disabled: first + pageSize >= rows.length,
          onclick: () => { batchPage++; render(); } }, "Suivant")));
  }

  function view(members, id, jobs) {
    if (routeId !== id) { routeId = id; selection = ""; index = 0; picked = null; }
    if (error || !snapshot) return h("div", { class: "empty" }, error ? "Relevé des tâches indisponible." : "Chargement…");
    const { workers, total: count } = snapshot;
    const absent = workers.filter(w => !w.available);
    const ids = new Set([id, ...jobs.map(j => j.id)]);
    const rows = all().filter(t => (!id || (t.kind === "DATASET" && ids.has(t.job))) &&
        (!selection || t.job === selection))
      .sort((a, b) => Number(b.state === "RUNNING") - Number(a.state === "RUNNING") || b.start - a.start);
    index = Math.min(index, Math.max(0, Math.ceil(rows.length / pageSize) - 1));
    const first = index * pageSize;
    const end = offset + workers.length;
    return h("section", { class: "compute-monitor" },
      absent.length > 0 && h("div", { class: "notice" }, "Sans réponse : ", absent.map(w => memberRef(members, w.uuid))),
      (id || selection) && h("div", { class: "toolbar" }, h("span", { class: "mono" }, selection || id),
        id && !selection ? h("a", { href: "#tasks" }, "Toutes les tâches")
          : h("button", { type: "button", class: "link", onclick: () => { selection = ""; index = 0; render(); } }, "Effacer le filtre")),
      !id && batchView(workers, members),
      rows.length ? dataTable(["Tâche", "Calcul", "Exécutée par", "État", "Début", ">Durée"],
        rows.slice(first, first + pageSize).map(t => taskRow(t, members))) :
        h("div", { class: "empty" }, "Aucune tâche conservée sur ces membres."),
      h("div", { class: "toolbar pager" },
        h("span", { class: "note" }, num(rows.length), " tâches · CPU ", total(rows, "cpuNanos", nanos),
          " · Tas alloué ", total(rows, "allocatedBytes", volume)),
        h("span", { class: "grow" }),
        rows.length > pageSize && [
          h("button", { type: "button", disabled: index === 0, onclick: () => { index--; render(); } }, "Précédent"),
          h("span", {}, num(first + 1), " à ", num(Math.min(rows.length, first + pageSize)), " sur ", num(rows.length)),
          h("button", { type: "button", disabled: first + pageSize >= rows.length, onclick: () => { index++; render(); } }, "Suivant")]),
      h("p", { class: "note" }, "64 tâches au plus par membre, terminées depuis 10 minutes au plus. ",
        num(workers.length - absent.length), "/", num(count), " membres couverts. ",
        offset > 0 && h("button", { type: "button", class: "link", onclick: () => browse(Math.max(0, offset - 16)) }, "Membres précédents"), " ",
        end < count && h("button", { type: "button", class: "link", onclick: () => browse(end) }, "Membres suivants")));
  }
  return { refresh, view, panel };
})();
