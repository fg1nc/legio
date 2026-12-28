package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.JvmInfo;
import io.fginc.legio.LegioNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/// Operator-only, single-member JVM observations over the cluster transport.
/// No HTTP request leaves the console. The caller cannot supply a URL.
public final class JvmReport implements HttpHandler {
    /// The same path on the embedded console and the server.
    public static final String PATH = Observatory.PATH + "/jvm";
    private static final Pattern QUERY = Pattern.compile("member=([A-Za-z0-9._-]{1,253})&generation=([0-9]{1,19})");
    private static final int LIMIT = 8;
    private final LegioNode legio;
    private long window = System.nanoTime();
    private int requests;
    private int active;

    /// @param legio observer that resolves member identities from its own cluster
    public JvmReport(LegioNode legio) {
        this.legio = legio;
    }

    private synchronized boolean acquire() {
        long now = System.nanoTime();
        if (now - window >= TimeUnit.SECONDS.toNanos(1)) {
            window = now;
            requests = 0;
        }
        if (requests >= LIMIT || active >= LIMIT) return false;
        requests++;
        active++;
        return true;
    }

    private synchronized void release() {
        active--;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        var query = ex.getRequestURI().getRawQuery();
        var match = QUERY.matcher(query == null ? "" : query);
        if (!PATH.equals(ex.getRequestURI().getRawPath())) {
            error(ex, 404, "Not found");
        } else if (!"GET".equals(ex.getRequestMethod())) {
            ex.getResponseHeaders().set("Allow", "GET");
            error(ex, 405, "Expected GET");
        } else if (!match.matches()) {
            error(ex, 400, "Expected member and generation");
        } else if (!acquire()) {
            error(ex, 429, "JVM sampling limit reached");
        } else {
            JvmInfo info;
            try {
                info = legio.jvmInfo(match.group(1), Long.parseLong(match.group(2)))
                        .get();
            } catch (NumberFormatException invalid) {
                error(ex, 400, "Invalid generation");
                return;
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                error(ex, 503, "Interrupted");
                return;
            } catch (ExecutionException | RuntimeException unavailable) {
                error(ex, 503, "Member JVM unavailable");
                return;
            } finally {
                release();
            }
            send(ex, 200, json(info));
        }
    }

    static Json json(JvmInfo info) {
        var json = new Json()
                .object()
                .field("uuid", info.uuid())
                .field("generation", info.generation())
                .field("sampledAt", info.sampledAt())
                .field("javaVersion", info.javaVersion());
        measurement(json, "uptimeMs", info.uptimeMs());
        measurement(json, "cpuPercent", info.cpuPercent());
        measurement(json, "heapUsed", info.heapUsed());
        measurement(json, "heapMax", info.heapMax());
        measurement(json, "directBytes", info.directBytes());
        measurement(json, "threads", info.threads());
        measurement(json, "collections", info.collections());
        measurement(json, "collectionMs", info.collectionMs());
        return json.end();
    }

    private static void measurement(Json json, String name, long value) {
        json.name(name);
        if (value < 0) json.nullValue();
        else json.value(value);
    }

    private static void error(HttpExchange ex, int code, String message) throws IOException {
        send(ex, code, new Json().object().field("error", message).end());
    }

    private static void send(HttpExchange ex, int code, Json report) throws IOException {
        byte[] bytes = report.toString().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        try (ex) {
            ex.sendResponseHeaders(code, bytes.length);
            ex.getResponseBody().write(bytes);
        }
    }
}
