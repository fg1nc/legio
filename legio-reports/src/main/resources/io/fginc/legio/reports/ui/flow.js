// The key and the link meters are independent. Never attribute all TCP bytes to one key.
"use strict";

function keyDeltas(before, after) {
  const changes = new Map();
  if (!before || before.partition !== after.partition) return changes;
  for (const sample of after.samples) {
    const old = before.samples.find(s => s.uuid === sample.uuid && s.generation === sample.generation
      && s.series === sample.series);
    if (!old || before.replicas.indexOf(sample.uuid) !== after.replicas.indexOf(sample.uuid)) continue;
    const reads = sample.reads - old.reads, writes = sample.writes - old.writes, backups = sample.backups - old.backups;
    if (Math.min(reads, writes, backups) >= 0) changes.set(sample.uuid, { reads, writes, backups });
  }
  return changes;
}

function flowRates(before, after) {
  function delta(a, b) {
    // A confirmed absence of an outbound connection on both readings contributes no bytes.
    if (a?.connection === 0 && b?.connection === 0) return { sent: 0, received: 0 };
    return linkInterval(a, b);
  }
  const f = delta(before?.forward, after?.forward), r = delta(before?.reverse, after?.reverse);
  if (!f || !r) return null;
  return { out: f.sent + r.received, back: r.sent + f.received };
}

// Draw each branch directly from its source. Straight tracks carry the moving dots.
// Narrow screens stack the source above the destinations.
function connectFlow(box) {
  const svg = box.querySelector("svg");
  if (!svg || !box.isConnected) return;
  const start = box.firstElementChild.getBoundingClientRect();
  const bounds = box.getBoundingClientRect();
  svg.replaceChildren();
  for (const end of box.querySelectorAll(".flow-track, .flow-copy[data-role=backup]")) {
    const dest = end.getBoundingClientRect();
    const x = start.right - bounds.left - box.clientLeft;
    const y = start.top + start.height / 2 - bounds.top - box.clientTop;
    const u = dest.left - bounds.left - box.clientLeft;
    const v = dest.top + dest.height / 2 - bounds.top - box.clientTop;
    if (u <= x) continue;
    const path = document.createElementNS(svg.namespaceURI, "path");
    const mid = (x + u) / 2;
    path.setAttribute("d", `M${x},${y} C${mid},${y} ${mid},${v} ${u},${v}`);
    if (end.classList.contains("active")) path.setAttribute("class", "accepted");
    svg.append(path);
  }
}

function flowLayer() {
  const layer = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  layer.setAttribute("aria-hidden", "true");
  return layer;
}

const flowCount = (n, word) => num(n) + " " + word + (n > 1 ? "s" : "");
let flowSession;
function flowView(info, request) {
  const identity = JSON.stringify([info.cluster, info.localMember, info.members.find(m => m.local)?.generation]);
  if (flowSession?.identity !== identity) {
    flowSession?.close();
    flowSession = createFlow(identity, request);
  }
  return flowSession.view(info);
}

window.addEventListener("hashchange", () => {
  if (route().view !== "flux") {
    flowSession?.close();
    flowSession = null;
  }
});

function createFlow(identity, request) {
  let info, members, target, previous, current, running, timer, error, source, promotion, offset = 0;
  let invalid = false, signature;
  const layout = new ResizeObserver(entries => entries.forEach(e => connectFlow(e.target)));
  let links = new Map(), changes = new Map(), events = [], last = 0;
  const list = h("datalist", { id: "flow-maps" });
  const map = h("input", { id: "flow-map", list: list.id, maxlength: 256, required: true,
    placeholder: "orders", autocomplete: "off" });
  const key = h("input", { id: "flow-key", required: true, maxlength: 4096, placeholder: "A-42", autocomplete: "off" });
  const type = h("select", { id: "flow-type" }, ["string", "int", "long", "uuid"].map(t =>
    h("option", { value: t }, { string: "Texte", int: "Entier", long: "Long", uuid: "UUID" }[t])));
  const follow = h("button", { class: "main", id: "flow-follow" }, icon("activity"), "Suivre");
  const stop = h("button", { type: "button", id: "flow-stop", hidden: true, onclick: () => track(null) }, "Arrêter");
  const result = h("div", { class: "flow-result", "aria-live": "polite" });
  const graph = h("div", { class: "flow-graph" });
  const picker = h("select", { id: "flow-source", "aria-label": "Membre de référence",
    onchange: () => { source = picker.value; offset = 0; restart(); } });
  const paging = h("div", { class: "toolbar" });
  const log = h("div", { class: "flow-events" });
  const status = h("small", { class: "muted" });
  const form = h("form", { class: "flow-form", onsubmit: e => {
    e.preventDefault();
    track({ map: map.value, type: type.value, key: key.value });
  } }, h("label", {}, "Map", map), list, h("label", {}, "Type de clé", type), h("label", {}, "Clé", key), follow, stop);
  const root = page(null,
    h("section", { class: "flow-watch" }, h("h2", {}, "Suivre une clé"), form, result),
    h("section", {}, h("div", { class: "toolbar" }, h("h2", {}, "Trafic TCP"), picker, h("span", { class: "grow" }), status, paging),
      graph, h("p", { class: "note" }, "Débits entre membres, tous échanges terminés confondus, y compris les mesures. ",
        "Les points indiquent le sens et l’intensité du trafic. Un tiret indique une mesure indisponible.")),
    log);

  const live = () => state.live && !state.infoError && !state.quit && !document.hidden;
  function cancel() {
    clearTimeout(timer);
    running?.abort();
    running = null;
    links.clear();
    previous = null;
    changes.clear();
    last = 0;
  }
  function restart() {
    cancel();
    draw();
    if (live()) sample();
  }
  function visibility() {
    if (document.hidden) { cancel(); draw(); }
    else if (route().view === "flux") restart();
  }
  document.addEventListener("visibilitychange", visibility);
  function close() {
    document.removeEventListener("visibilitychange", visibility);
    layout.disconnect();
    cancel();
  }

  function track(next) {
    target = next;
    current = error = source = promotion = null;
    invalid = false;
    events = [];
    offset = 0;
    stop.hidden = !next;
    if (!next) key.value = "";
    restart();
  }

  function note(text) {
    events.unshift({ time: new Date().toLocaleTimeString("fr-FR"), text });
    events.length = Math.min(8, events.length);
  }

  function record(data) {
    const [primary] = data.replicas;
    if (current && current.replicas[0] !== primary) {
      promotion = new Date().toLocaleTimeString("fr-FR") + " · Primaire " + label(current.replicas[0]) + " → " + label(primary);
      note("Changement de primaire · " + label(primary));
      offset = 0;
    } else if (current && JSON.stringify(current.replicas) !== JSON.stringify(data.replicas)) {
      note("Nouvelle répartition des copies · partition " + data.partition);
    }
    changes = keyDeltas(previous, data);
    current = previous = data;
    const counts = changes.get(primary);
    if (counts?.reads) note("Lectures · " + num(counts.reads) + " sur " + label(primary));
    if (counts?.writes) note("Écritures · " + num(counts.writes) + " sur " + label(primary));
    for (const id of data.replicas.slice(1)) {
      const n = changes.get(id)?.backups;
      if (n) note("Réplication · " + flowCount(n, "message") + " sur " + label(id));
    }
  }

  const label = id => members.has(id) ? memberLabel(members.get(id)) : shortId(id) || "Aucun";
  const pairId = (a, b) => new URLSearchParams({ from: a.uuid, fg: a.generation, to: b.uuid, tg: b.generation }).toString();
  function selection() {
    const all = [...members.values()].filter(m => m.state === "ALIVE");
    if (!all.some(m => m.uuid === source)) source = null;
    const focus = all.find(m => m.uuid === (source || current?.replicas[0] || info.localMember))
      || all.find(m => m.local) || all[0];
    const priority = new Set(current?.replicas);
    const peers = all.filter(m => m !== focus).sort((a, b) =>
      Number(priority.has(b.uuid)) - Number(priority.has(a.uuid)));
    if (offset >= peers.length) offset = 0;
    return { all, focus, peers, shown: peers.slice(offset, offset + 3) };
  }

  async function sample() {
    if (running || !live() || route().view !== "flux") return;
    const controller = running = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 2800);
    const init = { signal: controller.signal, cache: "no-store" };
    const { focus, shown } = selection();
    const next = new Map();
    const rounds = shown.map(async peer => {
      const id = pairId(focus, peer);
      try {
        const pair = await request("/api/observatory/link?" + id, init);
        next.set(id, { pair, rates: flowRates(links.get(id)?.pair, pair) });
      } catch { next.set(id, { failed: true }); }
    });
    if (target && !invalid) rounds.push((async () => {
      try {
        const data = await request("/api/observatory/key", { ...init, method: "POST",
          body: [target.type, target.map, target.key].join("\n") });
        if (running === controller && live()) {
          error = null;
          record(data);
        }
      } catch (e) {
        if (running !== controller) return;
        invalid = /Invalid map|too large/i.test(e.message);
        error = invalid ? "Vérifiez la map, le type et la taille de la clé. Les maps chiffrées sont exclues."
          : "Suivi momentanément indisponible. Nouvelle tentative automatique.";
        previous = null;
        changes.clear();
      }
    })());
    await Promise.all(rounds);
    clearTimeout(timeout);
    if (running !== controller) return;
    running = null;
    if (!live()) { cancel(); draw(); return; }
    links = next;
    last = Date.now();
    draw();
    timer = setTimeout(sample, 2000);
  }

  function placement() {
    if (!target) return h("p", { class: "note" }, "Retrouvez le primaire et les copies d’une clé sans lire sa valeur, puis observez les opérations à venir.");
    if (error) return h("p", { class: "error" }, error);
    if (!current) return h("p", { class: "muted" }, live() ? "Recherche du placement…" : "Suivi suspendu");
    const { partition, replicas, samples } = current;
    const p = info.partitions.find(p => p.id === partition);
    const valid = p && JSON.stringify(p.replicas) === JSON.stringify(replicas);
    if (!valid) return h("p", { class: "muted" }, "Placement en cours de mise à jour…");
    const copies = replicas.map((id, i) => {
      const sample = samples.find(s => s.uuid === id && s.generation === members.get(id)?.generation);
      const delta = sample && live() && changes.get(id);
      const hit = i ? delta?.backups : delta?.writes || delta?.reads;
      const role = i ? "Secours " + i : "Primaire";
      const copy = p.copies?.find(c => c.member === id)?.state;
      const activity = !sample ? "Mesure indisponible" : !delta ? "En attente de mesure"
        : i ? flowCount(delta.backups, "réplication") : flowCount(delta.reads, "lecture") + " · " + flowCount(delta.writes, "écriture");
      return h("div", { class: "flow-copy" + (hit ? " active" : ""), "data-role": i ? "backup" : "primary" },
        h("span", { class: "badge " + (i ? "" : "ok") }, role), h("strong", {}, label(id)),
        h("small", {}, activity), copy && copy !== "ACTIVE" && h("span", { class: "badge warn" }, copy));
    });
    return [h("div", { class: "toolbar" }, h("strong", { class: "mono" }, target.map + " / " + target.key),
      h("a", { href: "#partitions", onclick: () => { state.selectedPartition = partition; } }, "Partition #" + partition),
      replicas.length <= info.backupCount && h("span", { class: "badge warn" }, "Redondance incomplète")),
      promotion && h("div", { class: "flow-promotion" }, promotion),
      copies.length ? h("div", { class: "flow-placement" }, copies[0],
        copies.length > 1 && [h("div", { class: "flow-backups" }, copies.slice(1)), flowLayer()]) : "Aucun membre de données",
      h("p", { class: "note" }, "Placement prévu, même si la clé est absente. Opérations depuis le relevé précédent, hors lectures en cache. ",
        "Une réplication correspond à un message accepté, reprises comprises.")];
  }

  function lane(rate, reverse) {
    const density = rate > 0 ? Math.min(9, 1 + Math.floor(Math.log2(1 + rate / 128))) : 0;
    return h("div", { class: "flow-lane" + (reverse ? " reverse" : "") },
      h("span", {}, reverse ? "← " : "→ ", rate == null ? "—" : bytes(Math.round(rate)) + "/s"),
      h("div", { class: "flow-track", "aria-hidden": "true" },
        Array.from({ length: density }, (_, i) => h("i", { style: "--delay:" + (-2 * i / density) + "s" }))));
  }

  function card(m) {
    return h("div", { class: "flow-node", style: "--member:" + m.color },
      h("div", {}, memberRoleIcon(m), " ", m.lite ? "Lite" : "Données", m.local ? " · ici" : ""),
      h("strong", {}, memberLabel(m)), h("small", { class: "mono muted" }, shortId(m.uuid)));
  }

  function draw() {
    const { all, focus, peers, shown } = selection(), refocus = heldFocus(root);
    follow.disabled = !live();
    layout.disconnect();
    result.replaceChildren(...[placement()].flat().filter(Boolean));
    const placementBox = result.querySelector(".flow-placement");
    if (placementBox) layout.observe(placementBox);
    const options = JSON.stringify([all.map(m => [m.uuid, memberLabel(m)]), !!target]);
    if (picker.dataset.options !== options) {
      picker.dataset.options = options;
      picker.replaceChildren(h("option", { value: "" }, target ? "Suivre le primaire" : "Membre local"),
        ...all.map(m => h("option", { value: m.uuid }, memberLabel(m))));
    }
    picker.value = source || "";
    const fresh = live() && last && Date.now() - last < 8000;
    status.textContent = !live() ? "Suspendu" : fresh ? "Relevé à " + new Date(last).toLocaleTimeString("fr-FR") : "Collecte…";
    function move(step) { offset += step; restart(); }
    paging.replaceChildren();
    if (peers.length > 3) paging.append(h("button", { disabled: !offset, onclick: () => move(-3) }, "Précédent"),
      h("span", {}, (offset + 1) + "–" + (offset + shown.length) + " / " + peers.length),
      h("button", { disabled: offset + 3 >= peers.length, onclick: () => move(3) }, "Suivant"));
    graph.replaceChildren();
    if (!shown.length) graph.append(h("p", { class: "empty" }, "Deux membres actifs sont nécessaires pour observer le trafic TCP."));
    else {
      graph.append(card(focus));
      const rows = shown.map(peer => {
        const link = links.get(pairId(focus, peer));
        const rates = fresh && link?.rates;
        return h("div", { class: "flow-row" },
          h("div", { class: "flow-lanes" }, lane(rates?.out, false), lane(rates?.back, true),
            !rates && h("small", { class: "muted" }, !live() ? "Suspendu" : link?.failed ? "Indisponible" : "Mesure en attente")),
          card(peer));
      });
      graph.append(h("div", { class: "flow-peers" }, rows), flowLayer());
      layout.observe(graph);
    }
    log.replaceChildren();
    if (target) log.append(h("h2", {}, "Activité de la clé"),
      ...(events.length ? events.map(e => h("div", {}, h("time", { class: "mono muted" }, e.time), e.text))
        : [h("p", { class: "muted" }, "Aucune opération observée depuis le début du suivi.")]));
    refocus();
  }

  function view(snapshot) {
    info = snapshot;
    members = memberIndex(info);
    const names = info.maps.filter(m => !m.name.startsWith("__legio")).slice(0, 100).map(m => m.name);
    if (JSON.stringify(names) !== list.dataset.names) {
      list.replaceChildren(...names.map(name => h("option", { value: name })));
      list.dataset.names = JSON.stringify(names);
    }
    if (!live()) cancel();
    const next = JSON.stringify([live(), info.backupCount, info.members.map(m => [m.uuid, m.generation, m.state, m.host, m.port]),
      current && info.partitions.find(p => p.id === current.partition)?.copies]);
    if (signature !== next) {
      signature = next;
      draw();
    }
    if (live() && !running && !last) sample();
    return root;
  }
  return { identity, view, close };
}
