package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/** Fixed read-only loopback adapter. The browser never supplies a destination or receives a service credential. */
public final class JournalSearch {
    public static final String CAPABILITIES = "/api/observatory/journal/capabilities";
    public static final String EVENTS = "/api/observatory/journal/events";
    private final String origin;
    private final Path tokenFile;

    private static class Client {
        static final HttpClient HTTP = HttpClient.newBuilder()
                .proxy(HttpClient.Builder.NO_PROXY)
                .connectTimeout(Duration.ofSeconds(2))
                .build();
    }

    public JournalSearch() {
        this(System.getenv());
    }

    JournalSearch(Map<String, String> env) {
        var port = env.getOrDefault("LEGIO_JOURNAL_PORT", "");
        var file = env.getOrDefault("LEGIO_JOURNAL_TOKEN_FILE", "");
        boolean active = port.matches("[1-9][0-9]{0,4}") && Integer.parseInt(port) <= 65535 && !file.isBlank();
        origin = active ? "http://127.0.0.1:" + port : null;
        tokenFile = active ? Path.of(file) : null;
    }
    /** The host must authorize the local session or operator before dispatch. */
    public void handle(HttpExchange ex) throws IOException {
        var headers = ex.getResponseHeaders();
        headers.set("Cache-Control", "no-store");
        headers.set("X-Content-Type-Options", "nosniff");
        if (!"GET".equals(ex.getRequestMethod())) {
            ex.sendResponseHeaders(405, -1);
            return;
        }
        var uri = ex.getRequestURI();
        boolean discovery = CAPABILITIES.equals(uri.getRawPath());
        if (!discovery && !EVENTS.equals(uri.getRawPath())) {
            ex.sendResponseHeaders(404, -1);
            return;
        }
        String query = uri.getRawQuery();
        if (query != null && (discovery || query.length() > 4096)) {
            ex.sendResponseHeaders(400, -1);
            return;
        }
        if (origin == null) {
            if (discovery)
                respond(ex, "{\"version\":1,\"capabilities\":[]}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            else ex.sendResponseHeaders(404, -1);
            return;
        }
        HttpResponse<byte[]> reply;
        try {
            String token = Files.readString(tokenFile).strip();
            if (!token.matches("[A-Za-z0-9._~+/=-]{32,}")) throw new IOException("Invalid token");
            var url =
                    origin + (discovery ? "/v1/capabilities" : "/v1/audit/events" + (query == null ? "" : "?" + query));
            var request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(8))
                    .header("Authorization", "Bearer " + token)
                    .build();
            reply = Client.HTTP.send(
                    request,
                    HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofByteArray(), 8 * 1024 * 1024));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            ex.sendResponseHeaders(503, -1);
            return;
        } catch (IOException | IllegalArgumentException e) {
            ex.sendResponseHeaders(503, -1);
            return;
        }
        if (reply.statusCode() != 200) {
            ex.sendResponseHeaders(
                    switch (reply.statusCode()) {
                        case 400 -> 400;
                        case 401, 403 -> 403;
                        default -> 503;
                    },
                    -1);
            return;
        }
        respond(ex, reply.body());
    }

    private static void respond(HttpExchange ex, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(200, body.length);
        ex.getResponseBody().write(body);
        ex.getResponseBody().close();
    }
}
