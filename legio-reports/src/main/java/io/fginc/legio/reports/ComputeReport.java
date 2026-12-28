package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskActivity;
import io.fginc.legio.compute.protocol.BatchProgress;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.spi.ServiceDirectory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/// Read-only worker telemetry for the two Observatory web applications. Members are selected
/// from the observer's own view. Never dispatch a user task or retrieve its serialized result.
public final class ComputeReport implements HttpHandler {
    /// Operator endpoint on the server and authenticated console.
    public static final String PATH = Observatory.PATH + "/compute";
    private static final int PAGE = 16;
    private final LegioNode node;
    private int cachedOffset;
    private long cachedAt;
    private String cached;

    /// @param node local observer, including lite members
    public ComputeReport(LegioNode node) {
        this.node = node;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        var uri = exchange.getRequestURI();
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        var query = uri.getRawQuery();
        if (!PATH.equals(uri.getRawPath())) {
            send(exchange, 404, "{\"error\":\"Not found\"}");
        } else if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            send(exchange, 405, "{\"error\":\"Expected GET\"}");
        } else if (query != null && !query.matches("offset=[0-9]{1,8}")) {
            send(exchange, 400, "{\"error\":\"Invalid offset\"}");
        } else {
            try {
                int offset = query == null ? 0 : Integer.parseInt(query.substring("offset=".length()));
                String body = snapshot(offset);
                if (body == null) send(exchange, 429, "{\"error\":\"Sampling limit reached\"}");
                else send(exchange, 200, body);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                send(exchange, 503, "{\"error\":\"Interrupted\"}");
            }
        }
    }

    // One bounded fan-out at a time. Share simultaneous refreshes across tabs.
    private synchronized String snapshot(int offset) throws InterruptedException {
        if (cached != null && System.nanoTime() - cachedAt < TimeUnit.MILLISECONDS.toNanos(500)) {
            return cachedOffset == offset ? cached : null;
        }
        var directory = node.serviceDirectory();
        var targets = directory.targets(Compute.WORKER).stream()
                .collect(Collectors.toMap(ServiceDirectory.Target::uuid, Function.identity()));
        var workers = node.members().stream()
                .filter(m -> !m.lite() || targets.containsKey(m.uuid()))
                .toList();
        var page = workers.stream().skip(offset).limit(PAGE).toList();
        var samples = page.stream()
                .map(worker -> node.executor().activity(worker).exceptionally(failure -> null))
                .toList();
        var batches = page.stream()
                .map(worker -> {
                    var target = targets.get(worker.uuid());
                    return target == null
                            ? CompletableFuture.<List<BatchProgress.Sample>>completedFuture(List.of())
                            : BatchProgress.read(directory, target).exceptionally(failure -> null);
                })
                .toList();
        try {
            CompletableFuture.allOf(
                            Stream.concat(samples.stream(), batches.stream()).toArray(CompletableFuture[]::new))
                    .get(2, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException partial) {
            // Report each unavailable peer independently so one broken link cannot hide healthy peers.
        }
        var json = new Json()
                .object()
                .field("total", workers.size())
                .field("offset", offset)
                .name("workers")
                .array();
        for (int i = 0; i < page.size(); i++) {
            worker(
                    json,
                    page.get(i),
                    samples.get(i).getNow(null),
                    batches.get(i).getNow(null));
        }
        cached = json.end().end().toString();
        cachedAt = System.nanoTime();
        cachedOffset = offset;
        return cached;
    }

    private static void worker(Json json, Member member, List<TaskActivity> tasks, List<BatchProgress.Sample> batches) {
        json.object()
                .field("uuid", member.uuid())
                .field("available", tasks != null)
                .field("batchAvailable", batches != null)
                .name("batches")
                .array();
        if (batches != null) {
            for (var batch : batches) {
                json.object()
                        .field("job", batch.job())
                        .field("indices", Long.toString(batch.indices()))
                        .field("errors", Long.toString(batch.errors()));
                if (batch.executionNanos() == 0) json.name("indicesPerSecond").nullValue();
                else json.field("indicesPerSecond", batch.indices() * 1e9 / batch.executionNanos());
                json.end();
            }
        }
        json.end().name("tasks").array();
        if (tasks != null) {
            for (var t : tasks) {
                // Attempts and generations may be 64-bit random numbers. Preserve them in JavaScript.
                json.object()
                        .field("job", t.job())
                        .field("kind", t.kind())
                        .field("stage", t.stage())
                        .field("attempt", Long.toString(t.attempt()))
                        .field("caller", t.caller())
                        .field("generation", Long.toString(t.generation()))
                        .field("task", Long.toString(t.task()))
                        .field("start", t.startedMillis())
                        .field("durationNanos", t.durationNanos())
                        .field("state", t.state())
                        .field("error", t.error());
                measurement(json, "cpuNanos", t.cpuNanos());
                measurement(json, "allocatedBytes", t.allocatedBytes());
                measurement(json, "resultBytes", t.resultBytes());
                json.end();
            }
        }
        json.end().end();
    }

    private static void measurement(Json json, String name, long value) {
        if (value < 0) json.name(name).nullValue();
        else json.field(name, value);
    }

    private static void send(HttpExchange exchange, int status, String body) throws IOException {
        byte[] response = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        try (exchange) {
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        }
    }
}
