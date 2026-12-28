package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/// Bounded observations owned by one web service. Only an observer polls other members.
/// The regular server uses its local view to avoid a cluster-wide poll per server.
public final class IncidentHistory implements AutoCloseable {
    public static final String PATH = "/api/observatory/history";
    public static final String CP_PATH = "/api/observatory/cp";
    private final boolean cpPeers;
    private CpMonitor cp = new CpMonitor();
    private String cpData;
    private long cpTime;
    static final int CAPACITY = 720;
    static final int EVENTS = 500;
    private static final long GAP_MS = 6500;
    private final ArrayDeque<String> samples = new ArrayDeque<>();
    private final ArrayDeque<Event> events = new ArrayDeque<>();
    private final Observatory metrics;
    private Map<String, Peer> peers;
    private Map<Integer, String> owners;
    private String identity;
    private String redundancy;
    private int transfers;
    private SupportBundle.View view;
    private long last;

    synchronized SupportBundle.Snapshot diagnostic() {
        return new SupportBundle.Snapshot(view, java.util.List.copyOf(events), interrupted);
    }

    private boolean interrupted;
    private Thread collector;

    private record Peer(long generation, String state, String address) {}

    record Event(long time, String title, String detail, String member, List<Integer> partitions) {
        String json() {
            var json = new Json()
                    .object()
                    .field("time", time)
                    .field("title", title)
                    .field("detail", detail)
                    .field("member", member);
            if (!partitions.isEmpty()) {
                json.name("partitions").array();
                partitions.forEach(json::value);
                json.end();
            }
            return json.end().toString();
        }
    }

    /// Creates a collector. Start it only once the web service is listening.
    public IncidentHistory(Observatory metrics) {
        this(metrics, false);
    }

    /// @param metrics local HTTP statistics
    /// @param cpPeers true for a standalone console, including a console storing data
    public IncidentHistory(Observatory metrics, boolean cpPeers) {
        this.cpPeers = cpPeers;
        this.metrics = metrics;
    }

    /// Starts a single sampler, independent of the number of open pages.
    public synchronized void start(LegioNode node) {
        if (collector != null) throw new IllegalStateException("Collector already started");
        collector = Thread.ofVirtual().name("legio-incident-history").start(() -> {
            boolean first = true;
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    try {
                        ClusterInfo info = !first && node.localMember().lite()
                                ? node.clusterInfo().get()
                                : node.info();
                        record(info, System.currentTimeMillis());
                        first = false;
                        try {
                            var snapshot = node.cp().observe(cpPeers).get();
                            recordCp(snapshot, System.currentTimeMillis());
                        } catch (RuntimeException | ExecutionException unavailable) {
                            recordCp(null, System.currentTimeMillis());
                        }
                    } catch (RuntimeException | ExecutionException unavailable) {
                        gap(System.currentTimeMillis());
                    }
                    Thread.sleep(Duration.ofSeconds(5));
                } catch (InterruptedException stopped) {
                    return;
                }
            }
        });
    }

    @Override
    public synchronized void close() {
        if (collector != null) collector.interrupt();
    }

    private void note(long t, String title, String detail, String member) {
        note(t, title, detail, member, List.of());
    }

    private void note(long t, String title, String detail, String member, List<Integer> partitions) {
        if (events.size() == EVENTS) events.removeLast();
        events.addFirst(new Event(t, title, detail, member, partitions));
    }

    synchronized void gap(long t) {
        if (!interrupted) note(t, "Collecte interrompue", "Relevé indisponible", null);
        cpData = null;
        interrupted = true;
    }

    synchronized void record(ClusterInfo info, long t) {
        long generation = info.members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow()
                .generation();
        String id = new Json()
                .array()
                .value(info.clusterName())
                .value(info.localMember().uuid())
                .value(generation)
                .end()
                .toString();
        if (!id.equals(identity) || t < last) {
            samples.clear();
            events.clear();
            identity = id;
            cp = new CpMonitor();
            cpData = null;
            peers = null;
            interrupted = false;
            note(t, "Début de la collecte", info.clusterName(), null);
        }
        if (peers != null && t - last > GAP_MS) gap(last + GAP_MS);
        if (interrupted) note(t, "Reprise de la collecte", "Intervalle sans relevé", null);
        interrupted = false;
        Map<String, Peer> next = new HashMap<>();
        for (MemberInfo item : info.members()) {
            Member m = item.member();
            Peer peer = new Peer(item.generation(), item.state().name(), m.host() + ":" + m.port());
            next.put(m.uuid(), peer);
            if (peers == null) continue;
            Peer old = peers.get(m.uuid());
            if (old == null) note(t, "Membre détecté", peer.address(), m.uuid());
            else if (old.generation() != peer.generation()) note(t, "Nouvelle génération", peer.address(), m.uuid());
            else if (!old.state().equals(peer.state()))
                note(t, "État du membre", peer.address() + " · " + old.state() + " → " + peer.state(), m.uuid());
        }
        Map<Integer, String> primaries = new HashMap<>();
        for (var p : info.partitions())
            primaries.put(p.id(), p.primary().map(Member::uuid).orElse(""));
        int count = info.migrations().size();
        String health = info.complete() ? info.redundancy().name() : null;
        if (peers != null) {
            peers.forEach((uuid, peer) -> {
                if (!next.containsKey(uuid)) note(t, "Membre absent de la vue", peer.address(), uuid);
            });
            var moved = primaries.entrySet().stream()
                    .filter(e -> !e.getValue().equals(owners.get(e.getKey())))
                    .map(Map.Entry::getKey)
                    .sorted()
                    .toList();
            if (!moved.isEmpty()) {
                String first =
                        moved.stream().limit(8).map(n -> "#" + n).collect(java.util.stream.Collectors.joining(", "));
                note(
                        t,
                        "Changement de primaire",
                        moved.size() + " partition(s) · " + first + (moved.size() > 8 ? "…" : ""),
                        null,
                        moved);
            }
            if (count != transfers)
                note(
                        t,
                        info.complete() ? "Transferts en cours" : "Transferts observés (vue partielle)",
                        Integer.toString(count),
                        null);
            if (health != null && redundancy != null && !health.equals(redundancy))
                note(t, "Redondance", redundancy + " → " + health, null);
        }
        peers = next;
        owners = primaries;
        transfers = count;
        redundancy = health;
        view = new SupportBundle.View(info, t);
        last = t;
        if (samples.size() == CAPACITY) samples.removeFirst();
        samples.addLast("{\"t\":" + t + ",\"transfers\":" + (info.complete() ? Integer.toString(count) : "null")
                + ",\"metrics\":" + metrics.snapshot() + "}");
    }

    synchronized void recordCp(CpSnapshot snapshot, long t) {
        cpTime = t;
        cpData = snapshot == null ? null : cp.record(snapshot, (title, detail) -> note(t, title, detail, null));
    }

    synchronized String cpSnapshot(long now) {
        String data = now < cpTime || now - cpTime > 2 * GAP_MS ? null : cpData;
        return "{\"identity\":" + identity + ",\"now\":" + now + ",\"sampledAt\":" + cpTime
                + ",\"clusterScope\":" + cpPeers + ",\"data\":" + data + ",\"events\":["
                + events.stream()
                        .filter(e -> e.title().startsWith("Raft · "))
                        .map(Event::json)
                        .collect(java.util.stream.Collectors.joining(","))
                + "]}";
    }

    synchronized String snapshot() {
        return "{\"identity\":" + identity + ",\"now\":" + System.currentTimeMillis() + ",\"samples\":["
                + String.join(",", samples) + "],\"events\":["
                + events.stream().map(Event::json).collect(java.util.stream.Collectors.joining(",")) + "]}";
    }

    /// Serves the local history behind the same access checks as the live measurements.
    public void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        if (!PATH.equals(path) && !CP_PATH.equals(path)) {
            exchange.sendResponseHeaders(404, -1);
        } else if (!exchange.getRequestMethod().equals("GET")) {
            exchange.getResponseHeaders().set("Allow", "GET");
            exchange.sendResponseHeaders(405, -1);
        } else {
            var bytes = (CP_PATH.equals(path) ? cpSnapshot(System.currentTimeMillis()) : snapshot())
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
