// The approving tab is the only driver. Reading a plan never starts or resumes it.
"use strict";
const rolling = (() => {
  let snapshot, owner, busy = false, fault, cancelling = false, reading = false;
  // Counts the requests: only the answer of the latest one is shown.
  let latest = 0;
  function paint() {
    if (route().view === "maintenance") render();
  }

  async function request(action) {
    // A read never holds back a command: a click during one must not be lost.
    if (busy || cancelling || state.quit) return;
    const turn = ++latest;
    if (action) busy = true;
    else reading = true;
    const id = snapshot?.id;
    try {
      const result = await api(action ? "/api/rolling?" + new URLSearchParams({ action, id: id || "" }) : "/api/rolling",
        action ? { method: "POST", headers: action === "advance" ? { "X-Legio-Rolling-Step": snapshot.ticket } : {} }
          : { cache: "no-store" });
      if (turn !== latest) return;
      snapshot = result;
      if (action === "start") owner = id;
      if (!snapshot.active || owner !== snapshot.id) owner = null;
      fault = null;
    } catch (error) {
      if (turn !== latest) return;
      // No automatic retry of any command, even when only the response was lost.
      owner = null;
      fault = error.message;
    } finally {
      if (action) busy = false;
      else reading = false;
      paint();
    }
  }

  async function pause() {
    if (cancelling || !snapshot?.active) return;
    latest++;
    owner = null;
    cancelling = true;
    paint();
    try {
      snapshot = await api("/api/rolling?" + new URLSearchParams({ action: "pause", id: snapshot.id }), { method: "POST" });
      fault = null;
    } catch (error) {
      fault = error.message;
    } finally {
      cancelling = false;
      paint();
    }
  }

  function refresh() {
    if (owner && (!state.live || state.infoError || state.quit)) {
      owner = null;
      if (!state.quit) void pause();
    } else if (owner) void request("advance");
    else if (route().view === "maintenance" && !fault && !reading) void request();
  }
  setInterval(refresh, 1000);

  function start() {
    const order = snapshot.servers.map(s => s.address + " · " + s.uuid + "@" + s.generation).join("\n");
    if (confirm("Redémarrer les serveurs de " + state.info.cluster + " dans cet ordre ?\n\n" + order +
        "\n\nChaque serveur sera évacué puis réintégré. Gardez cet onglet ouvert.")) void request("start");
  }

  function view() {
    const info = state.info;
    const lite = info?.members.find(m => m.uuid === info.localMember)?.lite;
    const locked = !lite || !state.live || !!state.infoError || busy || cancelling;
    const { phase, active, servers = [], completed = 0, detail } = snapshot || {};
    const plan = phase === "PLAN", paused = phase === "PAUSED";
    const title = { DRAIN: "Vérification", WAIT_READY: "Évacuation", WAIT_RETURN: "Redémarrage", VERIFY: "Réintégration" };
    const table = dataTable(["Ordre", "Serveur", "Génération", "État"], servers.map((s, i) => {
        const done = i < completed, current = i === completed && (active || paused);
        return h("tr", {}, h("td", {}, String(i + 1)), h("td", { title: s.uuid }, s.address, " · ", shortId(s.uuid)),
          h("td", {}, s.generation), h("td", {}, h("span", { class: "badge " + (done ? "ok" : current ? "warn" : "plain") },
            done ? "Réintégré" : current ? title[phase] || "Suspendu" : "En attente")));
      }));
    return page(null, h("section", { class: "rolling" },
      h("h2", {}, "Redémarrage progressif"),
      h("p", { class: "note" }, "Un serveur à la fois. Chaque réintégration attend le retour à SAFE et la confirmation de toutes les copies."),
      h("div", { class: "toolbar" },
        active ? h("button", { id: "rolling-pause", disabled: cancelling, onclick: pause },
          cancelling ? "Suspension…" : "Suspendre après la commande en cours") :
          [h("button", { id: "rolling-plan", class: plan ? null : "main", disabled: locked, onclick: () => request("plan") },
            plan ? "Actualiser le plan" : "Préparer le plan"),
          plan && !fault && h("button", { id: "rolling-start", class: "main", disabled: locked, onclick: start }, "Redémarrer progressivement")],
        fault && h("button", { onclick: () => request(), disabled: busy }, "Relire l’état"),
        servers.length > 0 && [h("progress", { value: completed, max: servers.length, "aria-label": "Serveurs réintégrés" }),
          h("strong", {}, completed + " / " + servers.length + " réintégrés")]),
      fault && h("p", { role: "alert", class: "error" }, fault),
      info && !lite && h("p", { class: "notice" }, "Ouvrez une console lite pour piloter cette opération."),
      detail && h("p", { role: "status", class: paused ? "notice" : "" }, paused && "Séquence suspendue. ", detail),
      servers.length > 0 && table,
      h("p", { class: "note" }, active ? owner ?
        "Gardez cet onglet ouvert. Une interruption du suivi suspend la séquence." :
        "Suivi de la séquence. Seul l’onglet qui a confirmé le plan peut la faire avancer." :
        paused ? "Contrôlez le serveur concerné et terminez sa maintenance avant de préparer un nouveau plan complet." :
        "Chaque serveur doit être lancé avec --supervise et disposer d’une URL autorisée. Préparer le plan ne modifie aucun serveur.")));
  }

  return { view, refresh };
})();
