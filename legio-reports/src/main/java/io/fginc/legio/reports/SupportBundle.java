package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MemberInfo;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/// Produces a local support bundle from the existing observation. Does not contact any members.
/// Only numeric counters, booleans, fixed categories and archive-local aliases may be exported.
public final class SupportBundle {
    public static final String PATH = "/api/observatory/diagnostic.zip";
    private static final int MEMBERS = 256;
    static final int MAX_BYTES = 256 * 1024;
    private final IncidentHistory history;
    private final AtomicBoolean busy = new AtomicBoolean();

    /// Shares a sampler with the events view. Install behind the service's operator checks.
    public SupportBundle(IncidentHistory history) {
        this.history = history;
    }

    private record Node(
            String id, boolean local, boolean lite, MemberInfo.State state, int primaries, int backups, Long bytes) {
        Node(MemberInfo m) {
            this(
                    m.member().uuid(),
                    m.local(),
                    m.member().lite(),
                    m.state(),
                    m.primaries(),
                    m.backups(),
                    m.storage().map(MemberInfo.Storage::bytes).orElse(null));
        }
    }

    // Never hold the underlying snapshot, user attributes, map names or URLs between samples.
    record View(
            long time,
            int partitions,
            int backups,
            boolean complete,
            String redundancy,
            int atRisk,
            long blocksAtRisk,
            int transfers,
            int members,
            List<Node> nodes) {
        View(ClusterInfo info, long time) {
            this(
                    time,
                    info.partitionCount(),
                    info.backupCount(),
                    info.complete(),
                    info.redundancy().name(),
                    info.partitionsAtRisk(),
                    info.blocksAtRisk(),
                    info.migrations().size(),
                    info.members().size(),
                    info.members().stream().limit(MEMBERS).map(Node::new).toList());
        }
    }

    record Snapshot(View view, List<IncidentHistory.Event> events, boolean interrupted) {}

    private static String alias(Map<String, String> aliases, String id) {
        return id == null ? null : aliases.computeIfAbsent(id, ignored -> "n" + (aliases.size() + 1));
    }

    private static String category(String title) {
        return switch (title) {
            case "Début de la collecte" -> "START";
            case "Collecte interrompue" -> "GAP";
            case "Reprise de la collecte" -> "RESUME";
            case "Membre détecté" -> "JOIN";
            case "Nouvelle génération" -> "RESTART";
            case "État du membre" -> "STATE";
            case "Membre absent de la vue" -> "MISSING";
            case "Changement de primaire" -> "PRIMARY";
            case "Transferts en cours", "Transferts observés (vue partielle)" -> "TRANSFERS";
            case "Redondance" -> "REDUNDANCY";
            default -> "OTHER";
        };
    }

    byte[] archive(long start) throws IOException {
        Snapshot snapshot = history.diagnostic();
        View view = snapshot.view();
        if (view == null) return null;
        Map<String, String> aliases = new HashMap<>();
        var config = new Json()
                .object()
                .field("schema", 1)
                .field("sampleTimeMs", view.time())
                .field("interrupted", snapshot.interrupted())
                .field("partitions", view.partitions())
                .field("backupCount", view.backups())
                .end();
        var topology = new Json()
                .object()
                .field("complete", view.complete())
                .field("memberCount", view.members())
                .field("truncated", view.members() > MEMBERS)
                .field("observedTransfers", view.transfers())
                .field("redundancy", view.complete() ? view.redundancy() : null);
        if (view.complete())
            topology.field("partitionsAtRisk", view.atRisk()).field("blocksAtRisk", view.blocksAtRisk());
        topology.name("members").array();
        for (Node n : view.nodes()) {
            topology.object()
                    .field("id", alias(aliases, n.id()))
                    .field("observer", n.local())
                    .field("lite", n.lite())
                    .field("state", n.state().name())
                    .field("primaries", n.primaries())
                    .field("backups", n.backups())
                    .name("primaryBytes");
            if (n.bytes() == null) topology.nullValue();
            else topology.value(n.bytes().longValue());
            topology.end();
        }
        topology.end().end();
        var events = new Json().array();
        for (var e : snapshot.events()) {
            events.object()
                    .field("timeMs", e.time())
                    .field("category", category(e.title()))
                    .field("member", alias(aliases, e.member()))
                    .end();
        }
        events.end();
        Runtime runtime = Runtime.getRuntime();
        var metrics = new Json()
                .object()
                .field("timeMs", System.currentTimeMillis())
                .field("heapUsed", runtime.totalMemory() - runtime.freeMemory())
                .field("heapMax", runtime.maxMemory())
                .field("processors", runtime.availableProcessors())
                .end();
        var bytes = new ByteArrayOutputStream();
        int remaining = MAX_BYTES;
        try (var zip = new ZipOutputStream(bytes)) {
            for (var entry : Map.of(
                            "configuration.json",
                            config,
                            "topology.json",
                            topology,
                            "events.json",
                            events,
                            "observer.json",
                            metrics)
                    .entrySet()) {
                byte[] content = entry.getValue().toString().getBytes(StandardCharsets.UTF_8);
                remaining -= content.length;
                if (remaining < 0 || System.nanoTime() - start > TimeUnit.SECONDS.toNanos(2)) return null;
                zip.putNextEntry(new ZipEntry(entry.getKey()));
                zip.write(content);
                zip.closeEntry();
            }
        }
        if (bytes.size() > MAX_BYTES || System.nanoTime() - start > TimeUnit.SECONDS.toNanos(2)) return null;
        return bytes.toByteArray();
    }

    /// Sends one attachment at a time. Returns 503 until the first sample or when over budget.
    public void handle(HttpExchange exchange) throws IOException {
        var headers = exchange.getResponseHeaders();
        headers.set("Cache-Control", "no-store");
        if (!PATH.equals(exchange.getRequestURI().getRawPath())) {
            exchange.sendResponseHeaders(404, -1);
        } else if (!exchange.getRequestMethod().equals("GET")) {
            headers.set("Allow", "GET");
            exchange.sendResponseHeaders(405, -1);
        } else if (!busy.compareAndSet(false, true)) {
            exchange.sendResponseHeaders(429, -1);
        } else {
            try {
                byte[] bytes = archive(System.nanoTime());
                if (bytes == null) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                headers.set("Content-Type", "application/zip");
                headers.set("Content-Disposition", "attachment; filename=legio-diagnostic.zip");
                exchange.sendResponseHeaders(200, bytes.length);
                try (var out = exchange.getResponseBody()) {
                    out.write(bytes);
                }
            } finally {
                busy.set(false);
            }
        }
    }
}
