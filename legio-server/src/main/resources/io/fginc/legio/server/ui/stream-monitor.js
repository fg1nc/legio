// Stream counters belong to the serving member. A CDC cursor belongs to a logical partition.
// Keep the subscription in this tab only, never in the fragment, a query string or storage.
"use strict";
const streamMonitor = (() => {
  const path = "/api/observatory/streams";
  let sample, delta, cursor, selection, draft = ["", "", "", "0"], revision = 0;

  async function read(url, body) {
    try {
      return await getJson(url, { method: body ? "POST" : "GET", body, cache: "no-store",
        signal: AbortSignal.timeout(6000) });
    } catch {
      return null;
    }
  }

  async function refresh() {
    const current = ++revision;
    const [next, result] = await Promise.all([read(path),
      selection && read(path + "/cursor", selection.join("\n"))]);
    if (revision !== current) return;
    const before = sample?.local?.backpressureMs;
    const after = next?.local?.backpressureMs;
    delta = next?.generation != null && sample?.generation === next.generation && sample.member === next.member &&
      Number.isSafeInteger(before) && Number.isSafeInteger(after) && after >= before ? after - before : null;
    sample = next;
    cursor = result;
  }

  function close() {
    ++revision;
    sample = delta = cursor = selection = undefined;
    draft = ["", "", "", "0"];
  }

  function counters() {
    if (sample === undefined) return h("p", { class: "muted" }, "Lecture des compteurs…");
    if (!sample) return h("p", { class: "error" }, "Compteurs du membre indisponibles.");
    const s = sample.local;
    if (!s) return h("p", { class: "notice" }, "Le moteur de flux est désactivé sur ce membre.");
    return [
      facts([["Membre", shortId(sample.member), sample.member], ["Sous-tâches actives", num(s.subtasks)],
        ["Contre-pression cumulée", num(s.backpressureMs) + " ms"],
        ["Depuis la mesure précédente", delta == null ? "—" : "+" + num(delta) + " ms"]]),
      facts([["Entrées du moteur", num(s.elementsIn)], ["Sorties du moteur", num(s.elementsOut)],
        ["Éléments tardifs écartés", num(s.lateElements)]]),
      h("p", { class: "note" }, "Cumuls du membre depuis son démarrage. Les entrées et sorties mesurent les échanges entre sous-tâches. Un flux sans échange peut afficher zéro. " +
        "La contre-pression additionne les temps d’attente des sous-tâches quand l’aval ralentit, même si elles attendent en parallèle.")];
  }

  function choose() {
    const inputs = ["Map", "Abonné", "Capacité par partition", "Partition"].map((label, i) =>
      h("label", {}, label, " ", h("input", { id: "stream-" + i, type: i < 2 ? "text" : "number", min: [null, null, 2, 0][i],
        required: true, value: draft[i], oninput: event => { draft[i] = event.target.value; } })));
    return h("form", { class: "toolbar", autocomplete: "off", onsubmit: event => {
      event.preventDefault();
      const target = selection = draft.slice();
      cursor = undefined;
      render();
      refresh().then(() => { if (selection === target && route().view === "streams") render(); });
    } }, inputs, h("button", { class: "main", type: "submit" }, "Mesurer le retard"));
  }

  function position() {
    if (cursor === undefined) return h("p", { class: "muted" }, "Lecture de la position…");
    if (!cursor) return h("p", { class: "notice" },
      "Retard inconnu. Vérifiez la capture, la capacité et la partition demandées.");
    const ok = cursor.status === "available" && cursor.lagRecords != null;
    const expired = cursor.status === "expired";
    return [
      facts([["Retard", ok ? num(BigInt(cursor.lagRecords)) + " enreg." : "inconnu"],
        ["Prochaine lecture", num(BigInt(cursor.next))], ["Début conservé", num(BigInt(cursor.oldest))],
        ["Fin exclue", num(BigInt(cursor.end))]]),
      !ok && h("p", { class: "notice" }, expired
        ? "Position expirée. Le journal ne conserve plus tous les enregistrements à lire."
        : "Journal discontinu. La position dépasse la fin du journal.")];
  }

  function view() {
    return page(null,
      h("section", {}, h("h2", {}, "Flux de ce membre"), counters()),
      h("section", {}, h("h2", {}, "Retard CDC par partition"),
        h("p", { class: "note" }, "Indiquez la capacité de la capture. Le retard inclut les marqueurs du journal. " +
          "Sans position enregistrée pour ce nom, la mesure part du dernier instantané. Elle ne confirme pas la présence d’un abonné."),
        !selection ? choose() : [
          h("div", { class: "toolbar" }, facts([["Map", selection[0]], ["Abonné", selection[1]],
            ["Capacité", selection[2]], ["Partition", selection[3]]]),
            h("button", { type: "button", onclick: () => { ++revision; selection = undefined; render(); } }, "Modifier")),
          position()]));
  }

  return { view, refresh, close };
})();
