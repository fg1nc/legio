package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JournalSearchTest {
    @Test
    void proxiesOnlyKnownReadsAndKeepsCredentialsLocal(@TempDir Path temp) throws Exception {
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        var backend = HttpServer.create(loopback, 0);
        var host = HttpServer.create(loopback, 0);
        var seen = new AtomicReference<String>();
        try {
            backend.createContext("/", ex -> {
                try (ex) {
                    seen.set(ex.getRequestURI() + " " + ex.getRequestHeaders().getFirst("Authorization"));
                    byte[] body = "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(200, body.length);
                    ex.getResponseBody().write(body);
                }
            });
            backend.start();
            Path token = Files.writeString(temp.resolve("key"), "a".repeat(32));
            var bridge = new JournalSearch(Map.of(
                    "LEGIO_JOURNAL_PORT",
                    "" + backend.getAddress().getPort(),
                    "LEGIO_JOURNAL_TOKEN_FILE",
                    token.toString()));
            host.createContext("/", bridge::handle);
            host.start();
            String base = "http://127.0.0.1:" + host.getAddress().getPort();
            try (var client = HttpClient.newHttpClient()) {
                var req = HttpRequest.newBuilder(URI.create(base + JournalSearch.EVENTS + "?actor=Jean%20Luc"))
                        .header("Authorization", "Bearer browser")
                        .build();
                var reply = client.send(req, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, reply.statusCode());
                assertEquals("{}", reply.body());
                assertEquals("/v1/audit/events?actor=Jean%20Luc Bearer " + "a".repeat(32), seen.get());
                assertEquals(
                        "no-store", reply.headers().firstValue("Cache-Control").orElseThrow());
                Files.writeString(token, "b".repeat(32));
                client.send(
                        HttpRequest.newBuilder(URI.create(base + JournalSearch.CAPABILITIES))
                                .build(),
                        HttpResponse.BodyHandlers.discarding());
                assertEquals("/v1/capabilities Bearer " + "b".repeat(32), seen.get());
                seen.set(null);
                assertEquals(
                        404,
                        client.send(
                                        HttpRequest.newBuilder(URI.create(base + JournalSearch.EVENTS + "/extra"))
                                                .build(),
                                        HttpResponse.BodyHandlers.discarding())
                                .statusCode());
                assertEquals(
                        405,
                        client.send(
                                        HttpRequest.newBuilder(req.uri())
                                                .DELETE()
                                                .build(),
                                        HttpResponse.BodyHandlers.discarding())
                                .statusCode());
                assertNull(seen.get());
            }
        } finally {
            host.stop(0);
            backend.stop(0);
        }
    }
}
