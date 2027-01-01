package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/// The workflows of the cluster and the history of one of them, for the operator pages.
///
/// `GET` [#PATH] gives the list, and `?id=` one workflow. A member with the workflow service writes the JSON, so
/// this module and its launchers need nothing of it. An operator sees names, times and counts, and
/// the file of a workflow described in one, with its parameters. Never the data nor an error text.
public final class WorkflowReport implements HttpHandler {
    public static final String PATH = Observatory.PATH + "/workflows";

    /// As `WorkflowProvider` declares them.
    private static final Capability SERVICE = new Capability("workflow", 1);

    private static final String LIST = "workflow-list-v1";
    private static final String HISTORY = "workflow-history-v1";

    /// The list asks one question to the voters per workflow.
    private static final long KEPT_MILLIS = 2_000;
    private static final long PATIENCE_SECONDS = 5;

    private final LegioNode node;
    private String cachedId;
    private long cachedAt;
    private String cached;

    /// @param node local observer, including lite members
    public WorkflowReport(LegioNode node) {
        this.node = node;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        var uri = exchange.getRequestURI();
        String query = uri.getRawQuery();
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        if (!PATH.equals(uri.getRawPath())) {
            send(exchange, 404, "{\"error\":\"Not found\"}");
        } else if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            send(exchange, 405, "{\"error\":\"Expected GET\"}");
        } else if (query != null && !query.matches("id=[A-Za-z0-9_-]{1,100}")) {
            send(exchange, 400, "{\"error\":\"Invalid workflow identifier\"}");
        } else {
            try {
                String answer = answer(query == null ? "" : query.substring("id=".length()));
                if (answer.isEmpty()) send(exchange, 404, "{\"error\":\"Unknown workflow\"}");
                else send(exchange, 200, answer);
            } catch (ExecutionException | TimeoutException silent) {
                send(exchange, 503, "{\"error\":\"No member answers\"}");
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                send(exchange, 503, "{\"error\":\"Interrupted\"}");
            }
        }
    }

    // One question at a time to the members, shared between the pages open.
    private synchronized String answer(String id) throws InterruptedException, ExecutionException, TimeoutException {
        if (!id.equals(cachedId) || System.nanoTime() - cachedAt >= TimeUnit.MILLISECONDS.toNanos(KEPT_MILLIS)) {
            var directory = node.serviceDirectory();
            var targets = directory.targets(SERVICE);
            if (targets.isEmpty()) {
                cached = id.isEmpty() ? "{\"total\":0,\"workflows\":[]}" : "";
            } else {
                byte[] payload = id.getBytes(StandardCharsets.UTF_8);
                byte[] json = first(directory, targets, 0, id.isEmpty() ? LIST : HISTORY, payload)
                        .get(PATIENCE_SECONDS, TimeUnit.SECONDS);
                cached = new String(json, StandardCharsets.UTF_8);
            }
            cachedId = id;
            cachedAt = System.nanoTime();
        }
        return cached;
    }

    private static CompletableFuture<byte[]> first(
            ServiceDirectory directory, List<Target> targets, int index, String operation, byte[] payload) {
        var answer = directory.request(targets.get(index), operation, payload);
        return index + 1 == targets.size()
                ? answer
                : answer.exceptionallyCompose(silent -> first(directory, targets, index + 1, operation, payload));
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
