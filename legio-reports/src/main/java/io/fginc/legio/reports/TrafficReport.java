package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapTraffic;
import io.fginc.legio.MapTraffic.Histogram;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/// On-demand, operator-only map traffic. Browsers share a single collection per web service.
/// Samples from replaced processes, stale clocks or missing respondents never enter a percentile.
public final class TrafficReport implements HttpHandler {
    /// Read-only endpoint on either web service.
    public static final String PATH = Observatory.PATH + "/traffic";
    private static final int LIMIT = 64;
    private static final long FRESH_MS = 5000;
    private final LegioNode node;
    private long sampled;
    private int cursor;
    private byte[] cached;
    private Map<String, Long> generations = Map.of();

    /// @param node observer whose local membership view defines the scope of the report
    public TrafficReport(LegioNode node) {
        this.node = node;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getResponseHeaders();
            headers.set("Cache-Control", "no-store");
            if (!PATH.equals(exchange.getRequestURI().getRawPath())) {
                exchange.sendResponseHeaders(404, -1);
            } else if (!"GET".equals(exchange.getRequestMethod())) {
                headers.set("Allow", "GET");
                exchange.sendResponseHeaders(405, -1);
            } else if (exchange.getRequestURI().getRawQuery() != null) {
                exchange.sendResponseHeaders(400, -1);
            } else {
                byte[] body = sample();
                headers.set("Content-Type", "application/json; charset=utf-8");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        }
    }

    private synchronized byte[] sample() {
        var before = node.memberGenerations();
        if (cached != null && generations.equals(before) && System.nanoTime() - sampled < 2_000_000_000L) return cached;
        var answers = new HashMap<String, MapTraffic>();
        var members = List.copyOf(before.keySet());
        // Bound in-flight RPCs and the wait for all batches together. Resume at
        // the next batch if a slow group prevented the last pass from finishing.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1200);
        int remaining = members.size();
        while (remaining > 0 && deadline - System.nanoTime() > 0) {
            var pending = new HashMap<String, CompletableFuture<MapTraffic>>();
            int batch = Math.min(LIMIT, remaining);
            for (int i = 0; i < batch; i++) {
                cursor %= members.size();
                String uuid = members.get(cursor++);
                pending.put(uuid, node.mapTraffic(uuid, before.get(uuid)).exceptionally(error -> null));
            }
            CompletableFuture.allOf(pending.values().toArray(CompletableFuture[]::new))
                    .completeOnTimeout(null, Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)
                    .join();
            pending.forEach((id, request) -> answers.put(id, request.getNow(null)));
            remaining -= batch;
        }
        generations = node.memberGenerations();
        cached = json(generations, answers, System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8);
        sampled = System.nanoTime();
        return cached;
    }

    static String json(Map<String, Long> generations, Map<String, MapTraffic> answers, long now) {
        var json = new Json()
                .object()
                .field("windowSeconds", MapTraffic.SECONDS)
                .field("now", now)
                .field("expected", generations.size())
                .name("members")
                .array();
        List<MapTraffic> fresh = new ArrayList<>();
        generations.forEach((id, generation) -> {
            var sample = answers.get(id);
            json.object().field("uuid", id).field("generation", generation);
            if (sample == null || !sample.uuid().equals(id) || sample.generation() != generation) {
                json.field("status", "missing");
            } else if (sample.sampledAt() < now - FRESH_MS || sample.sampledAt() > now + FRESH_MS) {
                json.field("status", "stale").field("sampledAt", sample.sampledAt());
            } else {
                fresh.add(sample);
                json.field("status", "ok").field("sampledAt", sample.sampledAt());
                series(json, sample.javaReads(), sample.javaWrites(), sample.httpReads(), sample.httpWrites());
            }
            json.end();
        });
        json.end().field("covered", fresh.size()).name("cluster");
        if (fresh.isEmpty()) json.nullValue();
        else {
            json.object();
            series(
                    json,
                    Histogram.merge(fresh.stream().map(MapTraffic::javaReads).toList()),
                    Histogram.merge(fresh.stream().map(MapTraffic::javaWrites).toList()),
                    Histogram.merge(fresh.stream().map(MapTraffic::httpReads).toList()),
                    Histogram.merge(fresh.stream().map(MapTraffic::httpWrites).toList()));
            json.end();
        }
        return json.end().toString();
    }

    private static void series(
            Json json, Histogram javaReads, Histogram javaWrites, Histogram httpReads, Histogram httpWrites) {
        pair(json.name("java"), javaReads, javaWrites);
        pair(json.name("http"), httpReads, httpWrites);
        pair(
                json.name("all"),
                Histogram.merge(List.of(javaReads, httpReads)),
                Histogram.merge(List.of(javaWrites, httpWrites)));
    }

    private static void pair(Json json, Histogram reads, Histogram writes) {
        values(json.object().name("read"), reads);
        values(json.name("write"), writes);
        json.end();
    }

    private static void values(Json json, Histogram distribution) {
        long samples = distribution.samples();
        long count = samples + distribution.errors();
        json.object()
                .field("count", count)
                .field("errors", distribution.errors())
                .field("rate", (double) count / MapTraffic.SECONDS)
                .field("errorRate", (double) distribution.errors() / MapTraffic.SECONDS)
                .field("samples", samples)
                .field("p50Ms", distribution.percentileMs(50))
                .field("p95Ms", distribution.percentileMs(95))
                .field("p99Ms", distribution.percentileMs(99))
                .end();
    }
}
