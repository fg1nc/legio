// The same local view on both consoles. Rendering a new /info snapshot never sends a ping.
"use strict";

/** Count placements, not data transfers. Ignore partitions where both members are backups. */
function backupPartners(info, source = info.localMember) {
  const counts = new Map();
  for (const { replicas } of info.partitions) {
    const [primary, ...backups] = replicas;
    for (const backup of backups) {
      if (primary !== source && backup !== source) continue;
      const peer = primary === source ? backup : primary;
      if (!counts.has(peer)) counts.set(peer, { here: 0, there: 0 });
      counts.get(peer)[backup === source ? "here" : "there"]++;
    }
  }
  return counts;
}

/** Draw from the local node only. Measure after layout so wrapping and narrow screens work too. */
function drawNetwork(graph) {
  const layer = graph.querySelector("svg");
  const box = graph.getBoundingClientRect();
  const local = graph.querySelector(".net-local").getBoundingClientRect();
  layer.replaceChildren();
  const peers = graph.querySelectorAll(".net-peer");
  for (const [index, node] of peers.entries()) {
    const peer = node.getBoundingClientRect();
    const below = peer.left < local.right && peer.right > local.left;
    const left = peer.left < local.left;
    const x = (below ? local.left + 7 + (peers.length - index - 1) * 3 : left ? local.left : local.right) - box.left;
    const y = (below ? local.bottom : local.top + local.height / 2) - box.top;
    const endX = (left ? peer.right : peer.left) - box.left;
    const endY = peer.top + peer.height / 2 - box.top;
    const mid = (x + endX) / 2;
    const path = document.createElementNS(layer.namespaceURI, "path");
    path.setAttribute("class", node.dataset.link);
    path.setAttribute("d", below
      ? `M${x},${y} V${endY - 12} Q${x},${endY} ${x + 12},${endY} H${endX}`
      : `M${x},${y} C${mid},${y} ${mid},${endY} ${endX},${endY}`);
    layer.append(path);
  }
}

function probeLabel(result) {
  if (result.status === "REACHABLE") {
    const ms = result.elapsedMicros < 1 ? "< 0,001" : num(result.elapsedMicros / 1000);
    return `Réponse en ${ms} ms`;
  }
  return { TIMEOUT: "Délai dépassé", NO_ACK: "Sans confirmation",
    MEMBER_CHANGED: "Membre modifié" }[result.status] || "Échec";
}

function createNetworkView(request, refresh) {
  const inspect = createLinkInspector(request, refresh);
  const size = 8;
  const observer = new ResizeObserver(entries => {
    for (const { target } of entries) if (target.isConnected) drawNetwork(target);
  });
  const results = new Map();
  let source, offset = 0, busy = false, error = "";

  async function check(targets) {
    if (busy) return;
    busy = true;
    error = "";
    const origin = source;
    targets.forEach(m => results.delete(m.uuid));
    refresh();
    try {
      const ids = targets.map(m => encodeURIComponent(m.uuid)).join(",");
      const report = await request("/api/network?peers=" + ids, { method: "POST" });
      if (origin !== source) return;
      if (JSON.stringify([report.localMember, report.generation]) !== origin) {
        error = "Le nœud local a changé. Actualisez la vue.";
        return;
      }
      for (const peer of report.peers) {
        results.set(peer.uuid, { ...peer, started: report.started });
      }
      // Clear this round even when polling is paused. Never schedule a second probe.
      setTimeout(() => {
        for (const [id, r] of results) if (r.started === report.started) results.delete(id);
        refresh();
      }, 60000);
    } catch (e) {
      error = "Test direct indisponible. Réessayez après actualisation.";
    } finally {
      busy = false;
      refresh();
    }
  }

  return function networkView(info, members) {
    observer.disconnect();
    const local = members.get(info.localMember);
    if (!local) return loading(null);
    const current = JSON.stringify([local.uuid, local.generation]);
    if (source !== current) {
      source = current;
      offset = 0;
      results.clear();
      error = "";
    }
    const peers = info.members.filter(m => !m.local).map(m => members.get(m.uuid));
    const eligible = m => m.state === "ALIVE" || m.state === "SUSPECT";
    for (const [id, result] of results) {
      const member = members.get(id);
      if (!member || !eligible(member) || member.generation !== result.generation) results.delete(id);
    }
    const partners = backupPartners(info);
    offset = Math.min(offset, Math.max(0, Math.ceil(peers.length / size) - 1) * size);
    const shown = peers.slice(offset, offset + size);
    const targets = shown.filter(eligible);

    function node(m) {
      const r = results.get(m.uuid);
      const link = !r ? "unknown" : r.status === "REACHABLE" ? "reachable" : "failed";
      const location = topologyText(m.topology);
      const copies = partners.get(m.uuid);
      const url = consoleUrl(m);
      const address = memberLabel(m);
      return h("div", { class: "net-node " + (m.local ? "net-local" : "net-peer"), "data-link": link },
        h("div", { class: "net-heading" },
          memberRoleIcon(m),
          h("strong", { class: "mono", title: m.uuid }, url
            ? h("a", { class: "console", href: consoleHref(url), title: `Voir depuis ${address} (${url})` }, address)
            : address), stateBadge(m.state)),
        h("div", { class: "net-meta" }, m.local ? h("b", {}, "Ce nœud") : null,
          h("span", {}, memberType(m), m.lite ? " · Lite" : " · Données"), location === "-" ? null : h("span", { title: "Zone / rack / hôte" }, location)),
        copies ? h("div", { class: "net-copies" },
          `Copies de secours · ${num(copies.here)} ici · ${num(copies.there)} chez ce pair`) : null,
        inspect.badge?.(m.uuid),
        m.local ? null : h("div", { class: "net-result " + link },
          r ? probeLabel(r) + " · " + time(r.started)
            : !eligible(m) ? "Hors service" : busy ? "Test en cours…" : ""));
    }

    const details = inspect(info, members);
    const layer = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    layer.setAttribute("aria-hidden", "true");
    const split = Math.floor(shown.length / 2);
    const graph = h("div", { class: "net-graph" + (split ? "" : " compact") }, layer, node(local),
      split ? h("div", { class: "net-left" }, shown.slice(0, split).map(node)) : null,
      shown.length ? h("div", { class: "net-right" }, shown.slice(split).map(node))
        : h("div", { class: "muted" }, "Ce nœud ne voit aucun autre membre."));
    observer.observe(graph);

    const change = step => { offset += step * size; error = ""; refresh(); };
    return page([
      peers.length > size ? [
        h("button", { id: "net-prev", type: "button", disabled: busy || !offset, onclick: () => change(-1), "aria-label": "Pairs précédents" }, "‹"),
        h("span", { class: "muted" }, `${offset + 1} à ${offset + shown.length} sur ${num(peers.length)}`),
        h("button", { id: "net-next", type: "button", disabled: busy || offset + size >= peers.length,
          onclick: () => change(1), "aria-label": "Pairs suivants" }, "›")] : null,
      shown.length ? h("button", { id: "net-check", type: "button", class: "main", disabled: busy || !targets.length, onclick: () => check(targets),
        title: "Un ping direct depuis ce nœud vers chaque pair actif ou suspect affiché" },
        busy ? "Test en cours…" : "Tester les liaisons") : null],
      error ? h("div", { class: "notice", role: "alert" }, error) : null,
      h("section", { class: "network", "aria-label": "Topologie réseau" }, graph,
        shown.length ? h("div", { class: "net-key" },
          h("span", { class: "unknown" }, "Connu, non testé"),
          h("span", { class: "reachable" }, "Réponse directe"),
          h("span", { class: "failed" }, "Test échoué"),
          h("span", {}, "Vue depuis ce nœud, résultats visibles une minute")) : null),
      details);
  };
}

// A rate needs two observations of the same connection. Never average member-level averages.
function linkInterval(previous, current) {
  if (!previous || !current?.connection || previous.connection !== current.connection) return null;
  const seconds = (current.sampleMs - previous.sampleMs) / 1000;
  if (seconds <= 0 || seconds > 8) return null;
  const count = current.requests - previous.requests;
  const sent = current.sent - previous.sent, received = current.received - previous.received;
  const us = current.micros - previous.micros;
  if (Math.min(count, sent, received, us) < 0) return null;
  return { sent: sent / seconds, received: received / seconds, rtt: count ? us / count / 1000 : null, seconds };
}

function createLinkInspector(request, refresh) {
  let left, right, identity, reading, pending, timer, last = -Infinity, enabled = false;

  function reset() {
    clearTimeout(timer);
    pending?.abort();
    pending = reading = null;
    last = -Infinity;
  }

  window.addEventListener("hashchange", () => {
    if (route().view !== "network") {
      enabled = false;
      reset();
    }
  });

  async function sample(query) {
    const controller = pending = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 2500);
    last = performance.now();
    try {
      const pair = await request("/api/observatory/link?" + query, { signal: controller.signal, cache: "no-store" });
      if (pending !== controller) return;
      const forward = linkInterval(reading?.forward, pair.forward);
      const reverse = linkInterval(reading?.reverse, pair.reverse);
      reading = { ...pair, rates: { forward, reverse }, time: Date.now() };
    } catch {
      if (pending === controller) reading = { failed: true };
    } finally {
      clearTimeout(timeout);
      if (pending === controller) {
        last = performance.now();
        pending = null;
        clearTimeout(timer);
        timer = setTimeout(refresh, 2000);
        refresh();
      }
    }
  }

  return function inspect(info, members) {
    const list = [...members.values()].filter(m => m.state === "ALIVE");
    inspect.badge = null;
    if (list.length < 2) {
      reset();
      enabled = false;
      return h("p", { class: "muted" }, "Deux membres actifs sont nécessaires pour observer une liaison.");
    }
    const a = list.find(m => m.uuid === left) || list.find(m => m.local) || list[0];
    const b = list.find(m => m.uuid === right && m !== a) || list.find(m => m !== a);
    // Do not silently resume monitoring another pair after a departure or a restart.
    const key = JSON.stringify([info.cluster, info.localMember, a.uuid, a.generation, b.uuid, b.generation]);
    if (key !== identity) {
      reset();
      if (identity) enabled = false;
      identity = key;
    }
    left = a.uuid;
    right = b.uuid;
    const live = state.live && !state.infoError && !state.quit;
    if (enabled && live && !pending && performance.now() - last >= 1900) {
      sample(new URLSearchParams({ from: left, fg: a.generation, to: right, tg: b.generation }));
    }
    inspect.badge = id => {
      if (!enabled || !live || !reading?.rates || Date.now() - reading.time >= 8000 || (id !== left && id !== right)) return null;
      const forward = id === left;
      const sent = reading.rates[forward ? "forward" : "reverse"];
      const replies = reading.rates[forward ? "reverse" : "forward"];
      const other = memberLabel(forward ? b : a);
      return h("div", { class: "net-flow" }, "Vers ", other, " · ",
        sent && replies ? bytes(sent.sent + replies.received) + "/s" : "débit incomplet",
        sent?.rtt != null ? " · " + num(sent.rtt) + " ms" : "");
    };
    function selector(first) {
      const selected = first ? left : right;
      return h("select", { id: first ? "net-from" : "net-to",
        "aria-label": first ? "Premier membre" : "Second membre",
        onchange: e => {
          if (first) { if (right === e.target.value) right = left; left = e.target.value; }
          else { if (left === e.target.value) left = right; right = e.target.value; }
          refresh();
        } }, list.map(m => h("option", { value: m.uuid, selected: m.uuid === selected }, memberLabel(m))));
    }
    function row(name, from, to) {
      const s = reading?.[name];
      const label = h("th", { scope: "row", class: "mono" }, memberLabel(from) + " → " + memberLabel(to));
      if (!s?.connection) return h("tr", {}, label, h("td", { colspan: 5, class: "muted" },
        s ? "Aucune connexion sortante" : "Mesure indisponible"));
      const rates = reading.rates[name];
      const rate = value => value == null ? "—" : bytes(value) + "/s";
      const rtt = rates?.rtt == null ? "—" : num(rates.rtt) + " ms";
      const age = s.ageMs < 0 ? "Aucune" : num(Math.floor((s.ageMs + Math.max(0, Date.now() - reading.time)) / 1000)) + " s";
      return h("tr", {}, label,
        h("td", {}, bytes(s.sent), " · ", rate(rates?.sent)),
        h("td", {}, bytes(s.received), " · ", rate(rates?.received)),
        h("td", {}, num(s.requests)), h("td", {}, rtt), h("td", {}, age));
    }
    return h("section", { class: "net-inspector" },
      h("div", { class: "toolbar" }, h("h2", {}, "Échanges entre deux membres"),
        selector(true), "↔", selector(false),
        h("button", { id: "net-inspect", disabled: !live && !enabled, onclick: () => {
          enabled = !enabled;
          if (!enabled) { clearTimeout(timer); pending?.abort(); pending = null; }
          else reset();
          refresh();
        } }, enabled ? "Suspendre" : "Observer la liaison")),
      reading?.failed ? h("p", { role: "status" }, "Relevé indisponible") : reading ? [
        dataTable(["Requêtes", "Envoi · débit", "Réponses · débit", "Échanges", "Aller-retour moyen", "Dernière réponse"],
          [row("forward", a, b), row("reverse", b, a)]),
        h("p", { class: "note" }, enabled && live && Date.now() - reading.time < 8000 ? "Relevé à " : "Dernier relevé à ",
          new Date(reading.time).toLocaleTimeString("fr-FR"), " · volumes depuis la connexion · débits et délais entre deux relevés · — sans mesure.")
      ] : h("p", { class: "note" }, pending ? "Collecte en cours…" :
        "Débit et temps de réponse des échanges terminés, traitement distant compris. Aucun ping n’est lancé entre eux."));
  };
}
