// What both pages share around their views: home, member detail, search, theme, alerts, diagnosis.
// Merge this tab’s live observations with the bounded history of the same service generation.
"use strict";

const observatory = (() => {
  const alerts = operationalAlerts();
  const fmt = new Intl.DateTimeFormat("fr-FR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  const clock = t => fmt.format(t);
  const measures = { heap: "Mémoire JVM", transfers: "Transferts en cours" };
  const httpMetrics = { rate: ["Débit", "op/s"], errorRate: ["Erreurs", "err/s"],
    p50Ms: ["p50", "ms"], p95Ms: ["p95", "ms"], p99Ms: ["p99", "ms"] };
  const server = !!document.getElementById("nodes");
  const traffic = mapTrafficChart(server);
  const history = [], events = [];
  // The member shown on the right, the view it was opened on and the tab of its detail.
  let selected = null, selectedOn, tab = "summary", jvm;
  let minutes = 10, metric, runtime, previous, lastUpdate, source, collecting = false;

  let archiveStatus;
  async function restore(origin, boundary) {
    archiveStatus = "Chargement de l’historique…";
    try {
      const request = server ? getJson : api;
      const data = await request("/api/observatory/history", { cache: "no-store", signal: AbortSignal.timeout(5000) });
      if (source !== origin) return;
      if (JSON.stringify(data.identity) !== origin) throw new Error("Source changed");
      // Align service times with this tab. Do not mix in observations already made here.
      const offset = Date.now() - data.now;
      const earlier = data.samples.filter(p => p.t + offset < boundary).map(({ t, transfers, metrics }) =>
        ({ t: t + offset, transfers, heap: metrics.heapUsed, latency: metrics.p99Ms, read: metrics.read, write: metrics.write }));
      history.unshift(...earlier);
      events.push(...data.events.filter(e => e.time + offset < boundary).map(e => ({ ...e, at: e.time, time: e.time + offset })));
      events.length = Math.min(events.length, EVENT_LIMIT);
      archiveStatus = earlier.length ? num(earlier.length) + " relevés récupérés sur ce service." : "Aucun relevé antérieur.";
    } catch {
      if (source !== origin) return;
      archiveStatus = "Historique indisponible. Seules les observations de cet onglet sont visibles.";
    }
    if (state.live && !state.quit && ["cluster", "events"].includes(route().view)) render();
  }

  function record(info) {
    partitionSample = primaryLoads(info, partitionSample, performance.now() - (info.ageMillis || 0));
    const now = Date.now();
    const members = new Map(info.members.map(m => [m.uuid, m]));
    const identity = JSON.stringify([info.cluster, info.localMember, members.get(info.localMember)?.generation]);
    if (source !== identity) {
      previous = runtime = jvm = undefined;
      selected = null;
      events.length = history.length = 0;
      traffic.reset();
      diagnosis = undefined;
      source = identity;
      cpMonitor.reset(identity);
      restore(identity, now);
    }
    function note(title, detail, member, partitions) {
      events.unshift({ title, detail, member, partitions, time: now });
      if (events.length > EVENT_LIMIT) events.pop();
    }
    if (previous) {
      const before = previous.members;
      for (const [id, m] of members) {
        const old = before.get(id);
        if (!old) note("Membre détecté", memberLabel(m), id);
        else if (old.generation !== m.generation) note("Nouvelle génération", memberLabel(m), id);
        else if (old.state !== m.state) note("État du membre", memberLabel(m) + " · " + old.state + " → " + m.state, id);
      }
      for (const [id, m] of before) if (!members.has(id)) note("Membre absent de la vue", memberLabel(m), id);
      if (previous.redundancy !== info.redundancy) note("Redondance", previous.redundancy + " → " + info.redundancy);
      if (previous.transfers !== info.migrations.length) note("Transferts en cours", num(info.migrations.length));
      const moved = info.partitions.filter(p => previous.owners.get(p.id) !== p.replicas[0]).map(p => p.id);
      if (moved.length) note("Changement de primaire", num(moved.length) + " partition(s)", null, moved);
    } else note("Début de l’observation", info.cluster);
    previous = { members, redundancy: info.redundancy, transfers: info.migrations.length,
      owners: new Map(info.partitions.map(p => [p.id, p.replicas[0]])) };
    alerts.reset(info, identity);
    lastUpdate = now;
  }

  // One selected member, independent of cluster size. Never follow an advertised HTTP URL.
  async function sampleJvm(request) {
    if (!selected || route().view !== selectedOn || state.infoError || !state.info) return null;
    const id = selected;
    const m = state.info.members.find(peer => peer.uuid === id);
    if (!m || !alive(m)) return null;
    const url = "/api/observatory/jvm?member=" + encodeURIComponent(id) + "&generation=" + m.generation;
    try {
      const reading = await request(url, { cache: "no-store", signal: AbortSignal.timeout(1500) });
      return reading.uuid === id && reading.generation === m.generation
        ? { ...reading, received: performance.now() } : null;
    } catch { return null; }
  }

  function readingFor(m) {
    if (!state.live || state.infoError || !alive(m) || jvm?.uuid !== m.uuid || jvm.generation !== m.generation
        || performance.now() - jvm.received > 6500) return null;
    return jvm;
  }

  async function sample(request) {
    if (collecting) return;
    collecting = true;
    const origin = source;
    try {
      const cp = cpMonitor.refresh(request, origin);
      const member = sampleJvm(request);
      const trafficSample = traffic.collect(request);
      let next = null;
      try { next = await request("/api/observatory", { cache: "no-store", signal: AbortSignal.timeout(5000) }); }
      catch { /* Missing measurements are gaps, including on an older server. */ }
      const trafficData = await trafficSample;
      const observation = await member;
      await cp;
      if (!state.live || state.quit || origin !== source || !state.info) return;
      const t = Date.now();
      runtime = next;
      jvm = observation;
      history.push({ t, traffic: traffic.record(trafficData), heap: next?.heapUsed, latency: next?.p99Ms,
        read: server ? next?.read : null, write: server ? next?.write : null,
        transfers: state.infoError ? null : state.info.migrations.length });
      // Drop old portions in batches, never scan an unbounded history.
      if (history.length > 43200) history.splice(0, 300);
      const expiry = !state.infoError && typeof trustedNodesExpiry === "function" ? trustedNodesExpiry() : null;
      alerts.update(state.infoError ? null : state.info, state.infoError ? null : next, t, events, expiry);
      diagnosis = undefined;
    } finally { collecting = false; }
  }

  // A new canvas replaces the old one on refresh. Observe only connected charts.
  const sizing = new ResizeObserver(entries => {
    for (const { target } of entries) if (target.isConnected) paint(target);
  });
  const painters = new WeakMap();
  function paint(canvas) {
    const w = canvas.clientWidth, height = canvas.clientHeight;
    if (!w || !height) return;
    const scale = window.devicePixelRatio || 1;
    canvas.width = Math.round(w * scale);
    canvas.height = Math.round(height * scale);
    const c = canvas.getContext("2d");
    c.scale(scale, scale);
    const styles = getComputedStyle(canvas);
    painters.get(canvas)(c, w, height, name => styles.getPropertyValue("--" + name).trim());
  }
  function canvasView(label, draw, cls) {
    const canvas = h("canvas", { class: cls, role: "img", "aria-label": label });
    painters.set(canvas, draw);
    sizing.observe(canvas);
    return canvas;
  }

  // With an area, also fills between each unbroken segment and the base line.
  function plot(c, points, x, y, color, width, area) {
    if (area) {
      c.fillStyle = area.color;
      let run = [];
      const fill = () => {
        if (run.length > 1) {
          c.beginPath();
          c.moveTo(x(run[0]), area.base);
          for (const p of run) c.lineTo(x(p), y(p));
          c.lineTo(x(run.at(-1)), area.base);
          c.fill();
        }
        run = [];
      };
      for (const p of points) {
        if (p.value == null || run.length && p.t - run.at(-1).t > 6500) fill();
        if (p.value != null) run.push(p);
      }
      fill();
    }
    c.strokeStyle = color;
    c.lineWidth = width;
    c.lineJoin = "round";
    c.beginPath();
    let prev;
    for (const p of points) {
      if (p.value == null) { prev = null; continue; }
      if (prev && p.t - prev.t <= 6500) c.lineTo(x(p), y(p));
      else {
        c.moveTo(x(p), y(p));
        c.lineTo(x(p) + 0.6, y(p));
      }
      prev = p;
    }
    c.stroke();
  }

  function chart() {
    const series = traffic.local() ? runtime : traffic.current();
    const key = metric || (series?.read?.p99Ms != null ? "read.p99Ms" :
      series?.write?.p99Ms != null ? "write.p99Ms" : "heap");
    const [op, stat] = key.split(".");
    const http = stat && httpMetrics[stat];
    const trafficKey = traffic.key();
    const latency = http?.[1] === "ms";
    const method = op === "read" ? "GET" : "PUT et DELETE";
    const end = history.at(-1)?.t ?? Date.now();
    // Grow the axis with the recorded interval rather than implying an empty past.
    const start = Math.max(end - minutes * 60000, Math.min(end - 10000, history[0]?.t ?? end));
    const points = [];
    let peak;
    for (let i = history.length - 1; i >= 0 && history[i].t >= start; i--) {
      const sample = history[i];
      const reading = http && !traffic.local() ? (sample.traffic?.key === trafficKey ? sample.traffic.data : null) : sample;
      const p = { t: sample.t, value: http ? reading?.[op]?.[stat] : sample[key] };
      points.push(p);
      if (p.value != null && (!peak || peak.value < p.value)) peak = p;
    }
    points.reverse();
    const markers = events.filter(e => e.time >= start && e.time <= end && e.title !== "Début de l’observation");
    const format = v => v == null ? "—" : key === "heap" ? bytes(v)
      : (latency && v > 0 && v < .001 ? "< 0,001" : num(v)) + (http ? " " + http[1] : "");
    const current = http && !series ? null : points.at(-1)?.value;
    const title = http ? (op === "read" ? "Lectures" : "Écritures") + " · " + http[0] : measures[key];
    const label = title + " · " + format(current) + (peak ? " · maximum " + format(peak.value) + " à " + clock(peak.t) : "");
    const latest = series?.[op];
    const scope = http ? (traffic.local() ? method + " HTTP locaux · " : "") + (latest ?
      "30 s · " + num(latency ? latest.samples : latest.count) + (latency ? (traffic.local() ? " mesures, max. 1 024" : " mesures · estimation") : " appels · " + num(latest.errors) + " erreurs")
      : "mesure indisponible") : key === "heap" ? "JVM du nœud consulté" : "Vue du cluster";
    const chart = canvasView(label, (c, w, height, color) => {
      const left = key === "heap" ? 78 : 57, right = w - 23, bottom = height - 31;
      const max = key === "transfers" ? Math.max(5, 5 * Math.ceil((peak?.value || 0) / 5))
        : Math.max(peak?.value * 1.12 || 0, latency ? 0.01 : 1);
      const x = p => left + (p.t - start) / (end - start) * (right - left);
      const y = p => bottom - p.value / max * (bottom - 14);
      c.font = "12px " + color("sans");
      c.fillStyle = color("muted");
      c.strokeStyle = color("line");
      c.textAlign = "right";
      for (let i = 0; i <= 5; i++) {
        const value = max * i / 5, pos = y({ value });
        if (key !== "transfers") c.fillText(format(value), left - 9, pos + 4, left - 10);
        else c.fillText(num(value), left - 9, pos + 4);
        c.beginPath(); c.moveTo(left, pos); c.lineTo(right, pos); c.stroke();
      }
      c.textAlign = "center";
      const seconds = end - start < 600000;
      const steps = w < 480 ? 2 : w < 690 ? 4 : seconds ? 6 : 10;
      for (let i = 0; i <= steps; i++) {
        const t = start + (end - start) * i / steps;
        c.fillText(seconds ? clock(t) : clock(t).slice(0, 5), Math.min(w - 28, x({ t })), bottom + 22);
      }
      // Share the same axis as the metric. Missing values never join two segments.
      if (markers.length) {
        c.save();
        c.strokeStyle = color("warn");
        c.setLineDash([3, 5]);
        for (const e of markers) {
          const at = x({ t: e.time });
          c.beginPath(); c.moveTo(at, 14); c.lineTo(at, bottom); c.stroke();
        }
        c.restore();
      }
      plot(c, points, x, y, color("accent"), 2.4, { color: color("tint"), base: bottom });
      if (current != null) {
        c.fillStyle = color("accent");
        c.beginPath(); c.arc(right, y({ value: current }), 4, 0, 2 * Math.PI); c.fill();
      }
      if (peak && peak.value > 0) {
        c.fillStyle = color("accent");
        c.beginPath(); c.arc(x(peak), y(peak), 4, 0, 2 * Math.PI); c.fill();
        c.font = "600 12px " + color("sans");
        c.fillText(format(peak.value) + " · " + clock(peak.t), Math.max(left + 62, Math.min(right - 62, x(peak))), y(peak) - 12);
      }
    }, "trend");
    const detail = h("output", {}, scope);
    chart.onpointermove = e => {
      if (!points.length) return;
      const left = key === "heap" ? 78 : 57;
      const t = start + (end - start) * (e.offsetX - left) / (chart.clientWidth - left - 23);
      const marker = markers.find(event => Math.abs(event.time - t) < 6 * (end - start) / Math.max(1, chart.clientWidth - left - 23));
      if (marker) {
        detail.textContent = clock(marker.time) + " · " + marker.title + " · " + marker.detail;
        return;
      }
      const nearest = points.reduce((a, b) => Math.abs(a.t - t) < Math.abs(b.t - t) ? a : b);
      detail.textContent = Math.abs(nearest.t - t) < 4000 ? clock(nearest.t) + " · " + format(nearest.value) : "Pas de mesure à cette heure";
    };
    chart.onpointerleave = () => { detail.textContent = scope; };
    return h("section", { class: "chart" },
      h("div", { class: "toolbar" },
        h("select", { "aria-label": "Mesure", id: "measure", onchange: e => { metric = e.target.value; render(); } },
          Object.keys(measures).map(k => h("option", { value: k, selected: key === k }, measures[k])),
          ["read", "write"].map(operation => {
            const group = operation === "read" ? "Lectures" : "Écritures";
            return h("optgroup", { label: group }, Object.entries(httpMetrics).map(([field, [name]]) => {
              const value = operation + "." + field;
              return h("option", { value, selected: key === value }, group + " · " + name);
            }));
          })),
        h("div", { class: "seg", role: "group", "aria-label": "Période" }, [10, 60, 1440].map(n => h("button", {
          id: "range-" + n, type: "button", "aria-pressed": String(n === minutes), onclick: () => { minutes = n; render(); }
        }, n === 10 ? "10 min" : n === 60 ? "1 h" : "24 h"))),
        h("span", { class: "grow" }), http && traffic.toggle()),
      http && traffic.controls(history),
      h("div", { class: "plot" }, chart, !peak && h("div", { class: "chart-empty" },
        latency && latest ? "Aucun appel terminé sans erreur sur cette période" : "Mesure indisponible")),
      h("p", { class: "note scope" }, h("b", {}, format(current)), " ", detail,
        !!markers.length && [" · ", h("a", { href: "#events" }, "pointillés : " + num(markers.length) + " événement(s)")]));
  }

  const alive = m => m.state === "ALIVE";

  /** Opens the detail of a member on the current view, or closes it when it is already open. */
  function choose(id) {
    selected = id === selected && selectedOn === route().view ? null : id;
    selectedOn = route().view;
    render();
    // Do not wait for the next round to read this member's JVM.
    if (selected && state.live && !state.infoError) {
      sampleJvm(server ? getJson : api).then(reading => {
        if (reading?.uuid !== selected) return;
        jvm = reading;
        render();
      });
    }
  }

  function closeInspector() {
    const row = selected;
    selected = null;
    render();
    document.getElementById("member-" + row)?.focus();
  }

  /** With whom a member shares its copies: the ones it holds, the ones it entrusts. */
  function copiesTable(info, m) {
    const members = memberIndex(info);
    const peers = [...backupPartners(info, m.uuid)].filter(([id]) => members.has(id))
      .sort(([, a], [, b]) => b.here + b.there - a.here - a.there);
    if (!peers.length) return h("p", { class: "note" }, "Aucune copie partagée dans cette vue.");
    return [h("p", { class: "note" }, "Avec qui ce membre partage ses copies."),
      dataTable(["Membre", ">Chez lui", ">Ici"], peers.map(([id, count]) => h("tr", {},
        h("td", {}, h("button", { type: "button", class: "link", onclick: () => choose(id) },
          h("span", { class: "swatch", style: `background:${members.get(id).color}` }), memberLabel(members.get(id)))),
        h("td", { class: "num" }, num(count.there)), h("td", { class: "num" }, num(count.here)))))];
  }

  let pendingMaintenance, maintenanceFeedback;
  /** The heap typed for one server: the panel is drawn again at each update. */
  let nextHeap = {};

  function drainEstimate(plan) {
    return h("div", { class: "drain-estimate", role: "status" },
      h("strong", {}, plan.feasible ? "Retrait possible" : "Retrait refusé"),
      h("small", {}, " · ", clock(plan.checkedAt)),
      plan.reason && h("p", { class: "error" }, plan.reason),
      plan.destinations.map(d => h("p", { title: d.uuid },
        h("b", {}, d.address), " · ", bytes(d.liveBytes), h("br"),
        "Nouvelles copies ", num(d.copies), " · Primaires repris ", num(d.primaries),
        (d.blockBytes || d.nativeBytes) > 0 && h("small", {}, h("br"),
          "Blocs ", bytes(d.blockBytes), " · Hors tas ", bytes(d.nativeBytes)))),
      h("small", {}, "Estimation sans réservation. Les contrôles seront répétés au démarrage du retrait."));
  }

  function maintenancePanel(m) {
    const report = m.attributes?.["legio.maintenance"];
    const control = !server && !m.lite && m.state === "ALIVE" && m.attributes?.["legio.type"] === "Server";
    if (!report && !control) return null;
    const [phase, remaining, size, checked, blocks, reason] = (report || "").split("|");
    const key = m.uuid + "@" + m.generation;
    const live = () => alive(m) && state.live && !state.infoError && !state.quit;
    const ready = () => live() && phase === "READY" && Math.abs(Date.now() - Number(checked)) < 10000;
    const supervised = m.attributes?.["legio.supervised"] === "true";
    const label = ready() ? "Prêt à arrêter" :
      phase === "BLOCKED" ? "En attente" : phase === "DRAINING" ? "Évacuation en cours" : "À revérifier";
    const feedback = maintenanceFeedback?.key === key &&
      (!maintenanceFeedback.action || maintenanceFeedback.exiting || maintenanceFeedback.phase === phase)
      ? maintenanceFeedback : null;
    const disabled = !live() || !!pendingMaintenance || feedback?.exiting;
    async function preview() {
      if (disabled || pendingMaintenance || report || !live()) return;
      pendingMaintenance = key;
      maintenanceFeedback = { key, text: "Calcul du placement…" };
      render();
      try {
        const plan = await runJson("maintenance", ["preview", m.uuid, String(m.generation)]);
        if (plan?.uuid !== m.uuid || plan.generation !== m.generation || !Array.isArray(plan.destinations))
          throw new Error("Simulation indisponible pour cette génération.");
        maintenanceFeedback = { key, action: "preview", phase, plan };
      } catch (error) {
        maintenanceFeedback = { key, text: error.message };
      } finally {
        pendingMaintenance = null;
        render();
      }
    }
    const heapMax = Number(m.attributes?.["legio.heap"]), heapRefused = m.attributes?.["legio.heap.refused"];
    async function apply(action, title, warning, success) {
      const exit = action === "stop" || action === "restart";
      if (disabled || pendingMaintenance || (exit && !ready())) return;
      const heap = action === "restart" && nextHeap.key === key ? nextHeap.size.trim().toLowerCase() : "";
      if (heap && !/^[1-9][0-9]*[mg]$/.test(heap)) {
        maintenanceFeedback = { key, text: "Mémoire Java invalide. Exemples : 512m, 8g." };
        render();
        return;
      }
      if (!confirm(title + " · " + memberLabel(m) + " ?\n" + key + "\n" + warning +
          (heap ? "\nMémoire Java : " + heap + (heapMax ? " au lieu de " + bytes(heapMax) : "") : ""))) return;
      // The confirmation dialog can stay open longer than the observation is valid.
      const latest = state.info?.members.find(peer => peer.uuid === m.uuid);
      if (!live() || !latest || !alive(latest) || latest.generation !== m.generation ||
          (exit && (!ready() || latest.attributes?.["legio.maintenance"] !== report))) {
        maintenanceFeedback = { key, text: "État à revérifier. Consultez le dernier contrôle avant de réessayer." };
        render();
        return;
      }
      pendingMaintenance = key;
      maintenanceFeedback = { key, text: "Vérification en cours…" };
      render();
      try {
        const result = await run(command("maintenance", [action, m.uuid, String(m.generation), ...(heap ? ["--heap=" + heap] : [])]));
        maintenanceFeedback = result.code ? { key, text: result.errors || result.output } :
          { key, action, phase, exiting: exit, text: success };
      } catch (error) {
        maintenanceFeedback = { key, text: error.message };
      } finally {
        pendingMaintenance = null;
        render();
      }
    }
    function button(id, action, title, warning, success, unavailable = false) {
      return h("button", { id, type: "button", class: id === "maintenance-action" ? "main" : null, disabled: disabled || unavailable, onclick: () => apply(action, title, warning, success) }, title);
    }
    const actions = control && h("div", { class: "maintenance-actions" },
      !report && h("button", { id: "maintenance-preview", disabled, onclick: preview }, "Simuler le retrait"),
      report ? button("maintenance-action", "resume", "Réintégrer le nœud",
        "Le placement normal reprendra.", "Réintégration demandée.") :
        button("maintenance-action", "start", "Mettre en maintenance",
          "Les copies seront transférées. Le serveur restera démarré.", "Maintenance demandée."),
      ready() && [
        supervised && h("label", { class: "maintenance-heap" }, "Mémoire Java ",
          h("input", { id: "maintenance-heap", size: 8, disabled, autocomplete: "off", spellcheck: "false",
            placeholder: heapMax ? "inchangée" : "8g", value: nextHeap.key === key ? nextHeap.size : "",
            oninput: e => { nextHeap = { key, size: e.target.value }; } }),
          h("small", {}, heapMax ? "Actuelle : " + bytes(heapMax) + ". Exemple : 8g" : "Exemple : 8g")),
        button("maintenance-restart", "restart", "Redémarrer",
          "La JVM redémarrera en maintenance. Il faudra réintégrer le nœud.", "Redémarrage demandé.", !supervised),
        button("maintenance-stop", "stop", "Arrêter",
          "Le serveur s’arrêtera. Legio ne le relancera pas automatiquement.", "Arrêt demandé."),
        !supervised && h("small", {}, "Redémarrer nécessite un serveur lancé avec --supervise.")]);
    // Expire the buttons even if the event stream stalls without disconnecting.
    if (actions && ready()) setTimeout(() => {
      if (actions.isConnected && !ready()) render();
    }, Number(checked) + 10001 - Date.now());
    return h("section", { class: "maintenance" },
      !report && h("p", { class: "note" }, "Vider ce serveur avant de l’arrêter. Il reste démarré pendant le transfert."),
      report && [h("strong", {}, label),
        h("p", {}, remaining + " partitions restantes · " + blocks + " blocs (" + bytes(Number(size)) + ")"),
        Number.isFinite(Number(checked)) && h("small", {}, "Vérification à " + clock(Number(checked))),
        reason && h("p", { class: "muted" }, reason)],
      heapRefused && h("p", { class: "error", role: "alert" },
        "Le serveur n’a pas démarré avec " + heapRefused + " de mémoire Java. L’ancienne taille est rétablie."),
      actions, control && h("p", { class: "note" }, "Pour tous les serveurs à la suite, voir ",
        h("a", { href: "#maintenance" }, "Redémarrage"), "."), feedback?.plan ? drainEstimate(feedback.plan) : feedback && h("p", { role: "status" }, feedback.text));
  }

  function resources(m) {
    const reading = readingFor(m), data = m.storage;
    const metric = (v, unit = "") => v == null ? "—" : num(v) + unit;
    const field = (name, value) => [h("dt", {}, name), h("dd", {}, value)];
    const resource = (label, value, max, text) => h("div", { class: "resource" }, h("span", {}, label),
      h("b", {}, text), value != null && h("progress", { "aria-label": label, max, value }));
    return h("section", { class: "jvm" }, reading ? [
      resource("CPU", reading.cpuPercent, 100, metric(reading.cpuPercent, " %")),
      resource("Tas JVM", reading.heapUsed, reading.heapMax, bytes(reading.heapUsed) + " sur " + bytes(reading.heapMax)),
      h("dl", {}, field("Tampons directs", reading.directBytes == null ? "—" : bytes(reading.directBytes)),
        field("Threads plateforme", metric(reading.threads)), field("Cycles GC", metric(reading.collections)),
        field("Temps GC cumulé", metric(reading.collectionMs, " ms")),
        field("Durée de marche", reading.uptimeMs == null ? "—" : duration(0, reading.uptimeMs)),
        field("Java", reading.javaVersion),
        data?.offHeap && field("Maps hors tas", bytes(data.offHeap.usedBytes) + " sur " + bytes(data.offHeap.reservedBytes) + " réservés")),
      h("p", { class: "note" }, "JVM ", memberLabel(m), ", relevé à ", clock(reading.sampledAt), ".")]
      : h("p", { class: "note" }, alive(m) ? "Mesure JVM indisponible pour l’instant." : "Aucune mesure : le membre ne répond plus."));
  }

  function summary(info, m) {
    const field = (name, value) => [h("dt", {}, name), h("dd", {}, value)];
    const incoming = info.migrations.filter(t => t.target === m.uuid).length;
    return [h("dl", {}, field("Lanceur", memberType(m)), field("Rôle", memberRole(m)),
      field("Identifiant", h("span", { class: "mono" }, m.uuid)),
      topologyText(m.topology) !== "-" && field("Topologie", topologyText(m.topology)),
      field("Incarnation", num(m.incarnation)),
      !m.lite && [field("Copies de secours", num(m.backups)), m.storage && field("Entrées", num(m.storage.entries)),
        incoming > 0 && field("Transferts entrants", num(incoming))]),
    !m.lite && memberLoad(partitionSample, m.uuid),
    h("div", { class: "toolbar" },
      m.lite ? h("a", { class: "button", href: "#network" }, "Ses liaisons")
        : h("a", { class: "button", href: "#partitions/" + encodeURIComponent(m.uuid) }, "Ses partitions"),
      h("a", { class: "button", href: "#events/" + encodeURIComponent("q=" + encodeURIComponent(m.uuid)) }, "Ses événements"))];
  }

  /** The detail of the selected member, on the view it was opened on; null otherwise. */
  function inspector() {
    if (selectedOn !== route().view) selected = null;
    const info = state.info, m = selected && info?.members.find(peer => peer.uuid === selected);
    if (!m) return null;
    const maintenance = maintenancePanel(m);
    const tabs = [["summary", "Résumé", () => summary(info, m)], ["resources", "Ressources", () => resources(m)],
      !m.lite && ["copies", "Copies", () => copiesTable(info, m)],
      maintenance && ["maintenance", "Maintenance", () => maintenance]].filter(Boolean);
    const current = tabs.find(([id]) => id === tab) ?? tabs[0];
    return h("aside", { class: "inspector", "aria-label": "Détail du membre", "data-key": m.uuid + current[0] },
      h("div", { class: "side-head" }, h("h2", { title: m.uuid }, memberLabel(m), " ", stateBadge(m.state)), memberPage(m),
        h("button", { id: "close-detail", type: "button", class: "dismiss", "aria-label": "Fermer le détail", onclick: closeInspector }, icon("x"))),
      h("div", { class: "tabs", role: "group", "aria-label": "Rubriques" }, tabs.map(([id, label]) => h("button", {
        id: "detail-" + id, type: "button", "aria-pressed": String(id === current[0]),
        onclick: () => { tab = id; render(); } }, label))),
      current[2]());
  }

  // One explicit snapshot per observing process. Selecting a peer never forwards credentials or
  // a command to its advertised address, and it does not change the scope of local checks.
  let diagnosis;
  const checks = {
    network: ["Réseau", "observateur", "Vérifier la découverte et les ports des pairs."],
    copies: ["Copies", "cluster", "Contrôler les transferts et le nombre de membres de données."],
    storage: ["Stockage", "observateur", "Vérifier les volumes et la reprise de la persistance."],
    memory: ["Mémoire hors tas", "cluster", "Comparer la consommation des membres à leur limite."],
    configuration: ["Configuration", "observateur", "Vérifier les quorums et les domaines de placement."]
  };
  function guide(name, title) {
    return h("a", { href: "/ui/doctor.html#" + name,
      target: "_blank", rel: "noopener noreferrer" }, title);
  }

  async function diagnose() {
    if (server || diagnosis?.pending || !state.live || state.quit) return;
    const job = diagnosis = { pending: true };
    render();
    try {
      // A degraded or incomplete report has a nonzero exit code but still carries useful checks.
      const result = await run(["doctor", "--json"]);
      const report = JSON.parse(result.output);
      if (["OK", "INCOMPLETE", "DEGRADED"].includes(report.status) && Object.keys(checks).every(key =>
        ["OK", "DEGRADED", "UNAVAILABLE"].includes(report.checks?.[key]?.status))) job.report = report;
    } catch { /* Do not surface raw transport errors or partial command output. */ }
    if (diagnosis !== job) return;
    job.time = clock(Date.now());
    job.pending = false;
    render();
  }

  const archiveLink = id => h("a", { id, class: "button", download: "legio-diagnostic.zip", href: "/api/observatory/diagnostic.zip",
    title: "Télécharger le dernier relevé pseudonymisé. Rien n’est envoyé à l’extérieur." }, "Archive (.zip)");

  let doctor;
  const doctorButton = () => h("button", { id: "open-doctor", type: "button", onclick: () => {
    doctor = h("dialog", { class: "doctor", "aria-label": "Diagnostic du cluster", onclose: e => { e.target.remove(); doctor = null; } });
    document.body.append(doctor);
    refreshDoctor();
    doctor.showModal();
  } }, "Diagnostic");

  function refreshDoctor() {
    const info = state.info;
    if (!doctor || !info) return;
    const focus = doctor.contains(document.activeElement) && document.activeElement.id;
    const observer = info.members.find(peer => peer.uuid === info.localMember);
    const report = diagnosis?.report;
    const labels = { OK: "Sain", INCOMPLETE: "Incomplet", DEGRADED: "Dégradé", UNAVAILABLE: "Indisponible" };
    const finding = ([key, [title, scope, advice]]) => {
      const result = report.checks[key];
      return h("li", { "data-check": key },
        h("strong", {}, title), h("span", { class: "muted" }, scope),
        h("span", { class: "badge " + (result.status === "OK" ? "ok" : "warn") }, labels[result.status]),
        h("small", {}, result.message, " ",
          result.status !== "OK" && guide(result.status === "UNAVAILABLE" ? "incomplete" : key,
            result.status === "UNAVAILABLE" ? "Vérifier les droits et la collecte." : advice)));
    };
    const hint = key => guide(key, checks[key][0] + " · " + checks[key][2]);
    const away = info.members.filter(m => ["SUSPECT", "DEAD"].includes(m.state));
    doctor.replaceChildren(...[
      h("h2", {}, "Diagnostic du cluster"),
      h("small", {}, "Vu par ", observer ? memberLabel(observer) : shortId(info.localMember),
        ". Les contrôles marqués « observateur » ne concernent que ce nœud."),
      !info.complete && h("p", {}, "Vue incomplète : réessayer avant de conclure sur les copies ou la mémoire."),
      away.length > 0 && h("p", {}, away.map(m => memberLabel(m) + " (" + m.state + ")").join(", "), ". ", hint("network")),
      info.redundancy !== "SAFE" && h("p", {}, "Redondance " + info.redundancy + ". ", hint("copies")),
      (info.placement?.degradedPartitions > 0 || info.placement?.undeclared?.length ||
        info.quorums?.some(q => !q.present)) && h("p", {}, hint("configuration")),
      server && h("p", {}, "Ce serveur est en lecture seule. Depuis un terminal :",
        h("code", {}, "legio --server " + location.origin + " doctor --json")),
      diagnosis?.time && h("div", { role: "status" },
        h("p", {}, "Relevé à " + diagnosis.time + " · ",
          h("strong", {}, report ? labels[report.status] : "Incomplet · collecte indisponible")),
        report && h("ul", {}, Object.entries(checks).map(finding))),
      guide("overview", "Comprendre les cinq contrôles"),
      h("footer", {}, archiveLink("doctor-archive"), h("span", { class: "grow" }),
        h("button", { id: "close-doctor", type: "button", onclick: () => doctor.close() }, "Fermer"),
        !server && h("button", { id: "run-doctor", type: "button", class: "main", disabled: !state.live || state.quit || diagnosis?.pending,
          onclick: diagnose }, diagnosis?.pending ? "Collecte…" : "Lancer les contrôles"))].filter(Boolean));
    if (focus) document.getElementById(focus)?.focus();
  }

  const several = (n, one, many) => num(n) + " " + (n > 1 ? many : one);

  /** The state of the cluster as one sentence, the most serious problem first. */
  function health(info) {
    if (state.infoError) return ["off", "Connexion perdue", "Dernier état connu à " + clock(lastUpdate) + "."];
    const dead = info.members.filter(m => m.state === "DEAD"), suspect = info.members.filter(m => m.state === "SUSPECT");
    const names = list => list.slice(0, 3).map(memberLabel).join(", ") + (list.length > 3 ? " et " + num(list.length - 3) + " autres" : "");
    const missing = [info.partitionsAtRisk > 0 && several(info.partitionsAtRisk, "partition", "partitions"),
      info.blocksAtRisk > 0 && several(info.blocksAtRisk, "bloc de fichiers", "blocs de fichiers")].filter(Boolean).join(" et ");
    const copies = missing ? missing + (info.partitionsAtRisk + info.blocksAtRisk > 1 ? " attendent" : " attend") + " une copie." : "";
    if (info.redundancy === "NO_DATA_MEMBER") return ["bad", "Aucun membre de données", "Le cluster ne peut rien stocker."];
    if (dead.length) return ["bad", dead.length > 1 ? num(dead.length) + " membres ne répondent plus" : "Un membre ne répond plus",
      names(dead) + ". " + (copies || "Toutes les copies sont en place."), dead[0]];
    const quorum = (info.quorums || []).filter(q => !q.present);
    if (quorum.length) return ["bad", "Quorum manquant", quorumDetail(quorum)];
    if (suspect.length) return ["warn", suspect.length > 1 ? num(suspect.length) + " membres tardent à répondre" : "Un membre tarde à répondre",
      names(suspect) + ". " + copies, suspect[0]];
    if (info.redundancy !== "SAFE") return ["warn", "Des copies manquent", copies];
    if (!info.complete) return ["warn", "Vue partielle", "Certains membres n’ont pas répondu, les volumes sont incomplets."];
    if (info.migrations.length) return ["ok", "Rééquilibrage en cours", "Toutes les données ont leur copie de secours."];
    return ["ok", "Tout va bien", info.backupCount ? "Toutes les données ont leur copie de secours." : "Aucune copie de secours n’est configurée."];
  }

  function overview(info) {
    const [tone, title, text, member] = health(info);
    const totals = clusterTotals(info), risk = info.partitionsAtRisk;
    const fact = (value, label, href, bad) => h("a", { href, class: bad ? "bad" : null }, h("b", {}, value), h("span", {}, label));
    const latest = indexEvents(cpMonitor.merge(events)).slice(0, 5);
    return h("div", { class: "page overview" },
      h("header", { class: "health " + tone }, h("span", { class: "mark" }, icon(tone === "ok" ? "check" : "activity")),
        h("div", {}, h("h1", {}, title), h("p", { class: "muted" }, text)),
        h("div", { class: "acts" }, member && h("button", { id: "open-member", type: "button", class: "main", onclick: () => choose(member.uuid) }, "Voir le membre"),
          risk > 0 && h("a", { class: "button", href: partitionLink("", new URLSearchParams({ risk: "true" })) }, "Voir les partitions"),
          doctorButton())),
      h("div", { class: "kpis" },
        fact(num(info.members.filter(alive).length) + " / " + num(info.members.length), "membres actifs", "#members"),
        fact(num(risk), risk > 1 ? "partitions sans copie" : "partition sans copie",
          risk ? partitionLink("", new URLSearchParams({ risk: "true" })) : "#partitions", risk > 0),
        fact(num(info.migrations.length), "transferts en cours", "#transfers"),
        fact(num(totals.entries), "entrées, " + bytes(totals.bytes) + (info.complete ? "" : " (partiel)"), "#maps")),
      h("div", { class: "two" }, chart(),
        h("section", {}, h("div", { class: "toolbar" }, h("h2", {}, "Derniers événements"), h("span", { class: "grow" }),
          h("a", { href: "#events" }, "Tout le journal")),
          h("ul", { class: "latest" }, latest.map(e => h("li", { class: e.level, title: clock(e.time) },
            h("time", {}, clock(e.time).slice(0, 5)), h("i", { class: "log-dot", role: "img", "aria-label": EVENT_LEVELS[e.level] }),
            h("span", {}, e.title, " ", h("span", { class: "muted" }, e.detail))))))),
      h("section", {}, h("h2", {}, "Répartition des données"),
        membersTable(info.members.filter(m => !m.lite), memberIndex(info), { selected, onSelect: choose })));
  }

  function extra(view, network) {
    if (installedViews.has(view)) return installedViews.view(view);
    const info = state.info;
    if (!info) return loading(state.infoError);
    if (view === "members") return membersView(info, selected, choose);
    if (view === "flux") return flowView(info, server ? getJson : api);
    if (view === "network") return network(info, memberIndex(info));
    return eventLog.view({ events: cpMonitor.merge(events), status: archiveStatus,
      hasMember: id => previous?.members.has(id), openMember: id => { selected = id; selectedOn = "members"; } }, route().args[0]);
  }

  function dismiss(action) {
    return h("button", { type: "button", class: "dismiss", "aria-label": "Fermer le détail", onclick: action }, icon("x"));
  }

  window.addEventListener("hashchange", () => document.getElementById("view").scrollTo(0, 0));

  /**
   * Shows a view and its detail on the right: an element, or [element, aside]. Without an aside, the
   * selected member's. An element already in place is left alone, with its focus and scroll position, and so is the
   * field in use when the view is drawn again (see graft).
   */
  function mount(view) {
    let [content, own] = [view].flat();
    let panel = own || inspector();
    const main = document.getElementById("view"), body = document.getElementById("body");
    const old = body.querySelector(":scope > aside");
    const active = document.activeElement;
    const focus = body.contains(active) && active.id, caret = focus && active.matches("input:not([type]), [type=search]") && active.selectionStart;
    const top = main.scrollTop, scrolls = [...main.querySelectorAll(".table-scroll")].map(el => el.scrollLeft);
    if (content.parentNode !== main) for (const canvas of main.querySelectorAll("canvas")) sizing.unobserve(canvas);
    content = graft(main.lastElementChild, content);
    panel = graft(old, panel);
    const kept = content.parentNode === main;
    for (const child of [...main.childNodes]) if (child !== content) child.remove();
    if (state.info && state.infoError) main.prepend(h("div", { class: "notice", role: "alert" },
      "Données figées depuis " + clock(lastUpdate) + " · " + state.infoError));
    if (!kept) main.append(content);
    main.querySelectorAll(".table-scroll").forEach((el, i) => { el.scrollLeft = scrolls[i] || 0; });
    main.scrollTop = top;
    if (panel !== old) {
      const asideTop = old && old.dataset.key === panel?.dataset.key ? old.scrollTop : 0;
      old?.remove();
      if (panel) { body.append(panel); panel.scrollTop = asideTop; }
    }
    if (focus && document.activeElement !== active) {
      const next = document.getElementById(focus);
      next?.focus({ preventScroll: true });
      if (typeof caret === "number") next?.setSelectionRange?.(caret, caret);
    }
    markSection();
    refreshDoctor();
  }

  function header() {
    if (!state.live || state.infoError) alerts.update(null, null, Date.now(), events);
    document.getElementById("release").textContent = state.info ? "v" + state.info.version : "";
    const shown = document.getElementById("alerts"), next = alerts.button();
    if (shown.textContent !== next.textContent || shown.disabled !== next.disabled) shown.replaceWith(next);
  }

  const finder = document.getElementById("finder");
  const input = finder.querySelector("input");
  function search() {
    const q = input.value.toLocaleLowerCase().trim();
    const matches = [];
    function add(label, href, action) {
      if (matches.length >= 50 || !label.toLocaleLowerCase().includes(q)) return;
      matches.push(h("a", { href, onclick: () => { finder.close(); action?.(); if (location.hash === href) render(); } }, label));
    }
    for (const [title, tabs] of SECTIONS) for (const [view, label] of tabs) {
      if (VIEWS.includes(view)) add(title === label ? title : title + " › " + label, "#" + view);
    }
    if (state.info && q) {
      for (const m of state.info.members) add("Membre " + m.uuid + " · " + memberLabel(m), "#members", () => { selected = m.uuid; selectedOn = "members"; });
      for (const m of state.info.maps) if (!m.name.startsWith("__legio")) add("Map " + m.name, "#maps/" + encodeURIComponent(m.name));
      for (const p of state.info.partitions) {
        add("Partition #" + p.id, "#partitions", () => { state.selectedPartition = p.id; });
        if (matches.length >= 50) break;
      }
    }
    document.getElementById("matches").replaceChildren(...(matches.length ? matches : ["Aucun résultat"]));
  }

  function openSearch() {
    input.value = "";
    search();
    finder.showModal();
    if (server) loadMaps().then(search);
  }
  input.oninput = search;
  input.onkeydown = e => { if (e.key === "Enter") finder.querySelector("a")?.click(); };
  document.getElementById("find").onclick = openSearch;
  document.addEventListener("keydown", e => {
    if (state.quit || document.querySelector("dialog[open]")) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") { e.preventDefault(); openSearch(); }
    else if (e.key === "Escape" && document.querySelector(".inspector")) closeInspector();
    else if (e.key === "Escape" && !e.target.matches("input,textarea,select")) document.querySelector(".dismiss")?.click();
  });

  if (!navigator.platform.startsWith("Mac")) document.querySelector("#find kbd").textContent = "Ctrl K";
  const theme = document.getElementById("theme");
  const system = matchMedia("(prefers-color-scheme: dark)");
  function applyTheme(mode) {
    const dark = mode === "dark" || (!mode && system.matches);
    document.documentElement.dataset.theme = dark ? "dark" : "light";
    theme.title = dark ? "Passer au thème clair" : "Passer au thème sombre";
    theme.replaceChildren(icon(dark ? "sun" : "moon"));
    document.querySelectorAll("canvas").forEach(c => { if (painters.has(c)) paint(c); });
  }
  let preference;
  try { preference = localStorage.getItem("legio-theme"); } catch { /* Optional storage. */ }
  applyTheme(preference);
  system.onchange = () => { if (!preference) applyTheme(); };
  theme.onclick = () => {
    preference = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    applyTheme(preference);
    try { localStorage.setItem("legio-theme", preference); } catch { /* Private mode. */ }
  };
  return { overview, extra, record, sample, mount, header, dismiss, archiveLink, updated: () => lastUpdate ? clock(lastUpdate) : "—" };
})();

// One state per rule. Losing the source breaks a pending interval and cannot resolve an incident.
function alertStep(old, exceeded, now, delay) {
  const active = old?.active ?? false;
  const last = old?.last;
  if (exceeded == null) return { active, status: active ? "Alerte · mesure absente" : "Sans mesure" };
  if (!exceeded) return { active: false, last: now, status: "Normal", change: active ? "Retour à la normale" : null };
  const since = last != null && now >= last && now - last <= 6500 ? old.since ?? now : now;
  const firing = active || now - since >= delay;
  return { active: firing, since, last: now, status: firing ? "Alerte" : "En observation",
    change: firing && !active ? "Alerte" : null };
}

function operationalAlerts() {
  const fields = [
    ["heap", "Tas JVM du service (%)", 85, 1, 100],
    ["risk", "Partitions et blocs à risque", 1, 1, 1000000000],
    ["latency", "Lectures HTTP du service · p99 (ms)", 100, 1, 3600000],
    ["expiry", "Certificat approuvé · jours restants", 30, 0, 3650],
    ["seconds", "Durée du dépassement (s)", 10, 0, 86400]
  ];
  const rules = fields.slice(0, -1);
  let identity, storageKey, settings, states = {}, dialog, status, message;
  function reset(info, source) {
    if (identity === source) return;
    dialog?.close();
    identity = source;
    states = {};
    storageKey = "legio.alerts.v1." + JSON.stringify([info.cluster, info.localMember]);
    let stored;
    try { stored = JSON.parse(localStorage.getItem(storageKey)); } catch { /* Private session. */ }
    settings = {};
    for (const [key, , fallback, min, max] of fields) {
      const n = stored?.[key];
      settings[key] = Number.isInteger(n) && n >= min && n <= max ? n : fallback;
    }
  }
  function show() {
    if (!dialog?.open) return;
    status.replaceChildren(...rules.map(([key, label]) => {
      const item = states[key];
      return h("div", {}, label, h("strong", { class: item?.active ? "badge bad" : "muted" },
        item?.status ?? "Sans mesure"));
    }));
  }
  function update(info, metrics, now, events, expiry) {
    if (!settings) return;
    const p99 = metrics?.read?.p99Ms ?? metrics?.p99Ms;
    const risk = info?.partitionsAtRisk + info?.blocksAtRisk;
    const exceeded = {
      heap: metrics?.heapMax > 0 && Number.isFinite(metrics.heapUsed)
        ? metrics.heapUsed * 100 >= settings.heap * metrics.heapMax : null,
      risk: info?.redundancy === "NO_DATA_MEMBER" ? true :
        info?.complete && Number.isFinite(risk) ? risk >= settings.risk : null,
      latency: Number.isFinite(p99) ? p99 >= settings.latency : null,
      expiry: Number.isFinite(expiry) ? expiry - now <= settings.expiry * 86400000 : null
    };
    for (const [key, label] of rules) {
      const item = states[key] = alertStep(states[key], exceeded[key], now, settings.seconds * 1000);
      if (item.change) {
        events.unshift({ title: item.change, detail: label, time: now });
        if (events.length > EVENT_LIMIT) events.pop();
      }
    }
    show();
  }
  function open() {
    const form = h("form", {}, h("h2", { id: "alert-title" }, "Alertes d’exploitation"),
      status = h("div", { class: "alert-status", "aria-live": "polite" }),
      h("p", { class: "muted" }, "Surveillance dans cet onglet en direct. Les certificats nécessitent un relevé du registre. Seuils inclus, durée commune."),
      fields.map(([key, label, , min, max]) => h("label", {}, label,
        h("input", { type: "number", name: key, min, max, required: true, value: settings[key] }))),
      message = h("p", { role: "status" }),
      h("footer", {}, h("button", { type: "button", onclick: () => dialog.close() }, "Fermer"),
        h("button", { type: "submit" }, "Appliquer")));
    form.onsubmit = e => {
      e.preventDefault();
      const values = new FormData(form);
      for (const [key] of fields) settings[key] = Number(values.get(key));
      for (const item of Object.values(states)) delete item.since;
      try {
        localStorage.setItem(storageKey, JSON.stringify(settings));
        message.textContent = "Seuils enregistrés dans ce navigateur.";
      } catch {
        message.textContent = "Seuils appliqués à cet onglet uniquement.";
      }
    };
    dialog = h("dialog", { id: "alert-settings", "aria-labelledby": "alert-title",
      onclose: e => e.target.remove() }, form);
    document.body.append(dialog);
    dialog.showModal();
    show();
  }
  function button() {
    const n = rules.filter(([key]) => states[key]?.active).length;
    const missing = rules.filter(([key]) => states[key]?.last == null).length;
    const label = "Alertes" + (n ? " · " + n : "") + (missing ? " · " + missing + " sans mesure" : "");
    return h("button", { id: "alerts", type: "button", disabled: !settings, onclick: open, title: label, "aria-haspopup": "dialog" },
      icon("activity"), h("span", { class: "sr" }, label), n > 0 && h("span", { class: "badge bad", "aria-hidden": "true" }, num(n)));
  }
  return { reset, update, button };
}

// Retain only the selected series in the chart history. Holding the full membership
// report in every point would grow browser memory with cluster size and tab uptime.
function mapTrafficChart(server) {
  let report, received, target = "", origin = "all", expanded = false;
  const identity = m => JSON.stringify([m.uuid, m.generation]);
  const key = () => JSON.stringify([target, origin]);
  const local = () => origin === "local";
  const live = () => state.live && !state.infoError && report && performance.now() - received < 6500;
  const members = () => state.info.members.filter(m => ["ALIVE", "SUSPECT"].includes(m.state));
  const sources = { all: "Java + HTTP", java: "Java direct", http: "HTTP" };
  if (server) sources.local = "HTTP du service";

  async function collect(request) {
    if (local() || route().view !== "cluster" || state.infoError) return null;
    try {
      return await request("/api/observatory/traffic", { cache: "no-store", signal: AbortSignal.timeout(2000) });
    } catch { return null; }
  }

  function current() {
    if (!live()) return null;
    const source = target ? report.members.find(m => identity(m) === target) : report.cluster;
    return source?.[origin];
  }

  function point() {
    return { key: key(), data: current() };
  }

  function record(data) {
    report = data;
    received = performance.now();
    return point();
  }

  /** Says which calls are measured and opens the two filters. */
  function toggle() {
    const who = !target ? "tout le cluster" : members().filter(m => identity(m) === target).map(memberLabel)[0] ?? "membre parti";
    return h("button", { id: "traffic-filter", type: "button", class: "link", "aria-expanded": String(expanded),
      title: "Choisir l’origine des appels et le membre appelant",
      onclick: () => { expanded = !expanded; render(); } }, sources[origin] + (local() ? "" : ", " + who));
  }

  function controls(history) {
    function apply() {
      if (history.length) history.at(-1).traffic = point();
      render();
    }
    const available = members();
    const missing = live() ? report.members.filter(m => m.status !== "ok") : [];
    const names = new Map(available.map(m => [identity(m), memberLabel(m)]));
    if (!expanded && !missing.length) return null;
    return h("div", { class: "toolbar traffic-scope" }, expanded && [
      h("select", { id: "traffic-source", "aria-label": "Origine des appels", onchange: e => {
        origin = e.target.value;
        if (local()) target = "";
        apply();
      } }, Object.entries(sources).map(([id, name]) => h("option", { value: id, selected: origin === id }, name))),
      !local() && h("select", { id: "traffic-member", "aria-label": "Membre appelant", onchange: e => {
        target = e.target.value;
        apply();
      } }, h("option", { value: "", selected: !target }, "Tout le cluster"),
        target && !names.has(target) && h("option", { value: target, selected: true }, "Membre parti"),
        available.map(m => h("option", { value: identity(m), selected: target === identity(m) }, memberLabel(m))))],
      !local() && expanded && h("span", { class: "muted" }, live()
        ? report.covered + "/" + report.expected + " membres mesurés" : "Collecte indisponible"),
      !local() && !!missing.length && h("div", { class: "traffic-missing", role: "status" },
        "Couverture partielle · ", missing.map(m => (names.get(identity(m)) || shortId(m.uuid))
          + (m.status === "stale" ? " (périmé ou horloge décalée)" : " (indisponible)")).join(", ")));
  }

  return { collect, record, controls, toggle, current, local, key, reset() { report = null; target = ""; } };
}
