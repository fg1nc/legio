package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.compute.protocol.BatchStatus;
import io.fginc.legio.operations.DetachedBatches.DurableProgress;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/// Progress and protection of the durable batches of the cluster, for the operator pages. Whatever the
/// grants on each batch, an operator sees its name and its counts, never a value nor an error text.
public final class DurableReport implements HttpHandler {
    public static final String PATH = Observatory.PATH + "/batches";

    private final LegioNode node;
    private long cachedAt;
    private String cached;

    /// @param node local observer, including lite members
    public DurableReport(LegioNode node) {
        this.node = node;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        if (!PATH.equals(exchange.getRequestURI().getRawPath())) {
            send(exchange, 404, "{\"error\":\"Not found\"}");
        } else if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            send(exchange, 405, "{\"error\":\"Expected GET\"}");
        } else {
            try {
                send(exchange, 200, snapshot());
            } catch (ExecutionException | TimeoutException silent) {
                send(exchange, 503, "{\"error\":\"No member answers\"}");
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                send(exchange, 503, "{\"error\":\"Interrupted\"}");
            }
        }
    }

    // One question at a time to the members, shared between the pages open.
    private synchronized String snapshot() throws InterruptedException, ExecutionException, TimeoutException {
        if (cached == null || System.nanoTime() - cachedAt >= TimeUnit.MILLISECONDS.toNanos(500)) {
            cached = json(BatchStatus.read(node.serviceDirectory(), null).get(3, TimeUnit.SECONDS));
            cachedAt = System.nanoTime();
        }
        return cached;
    }

    private static String json(List<DurableProgress> batches) {
        var json = new Json().object().name("batches").array();
        for (var batch : batches) {
            json.object()
                    .field("id", batch.id())
                    .field("state", batch.state())
                    .field("owner", batch.owner())
                    .field("attempt", batch.attempt())
                    .field("count", batch.end() - batch.start())
                    .field("saved", batch.saved())
                    .field("unsaved", batch.unsaved())
                    .field("failed", batch.failed())
                    .field("redone", batch.redone())
                    .field("written", batch.written())
                    .field("savedAt", batch.savedAt())
                    .field("output", batch.output())
                    .end();
        }
        json.end();
        // The same for every batch: it is the state of the cluster.
        if (!batches.isEmpty()) {
            var safety = batches.getFirst().protection();
            json.name("protection")
                    .object()
                    .field("margin", safety.margin().name())
                    .field("copies", safety.copies())
                    .field("incomplete", safety.incomplete())
                    .field("voters", safety.voters())
                    .field("machines", safety.machines())
                    .name("absent")
                    .array();
            for (String voter : safety.absent()) json.value(voter);
            json.end().end();
        }
        return json.end().toString();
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
