package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class MapProtocolTest {
    @Test
    void losingTheAnswerNeverReplaysTheMutation() throws Exception {
        var calls = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            try (ex) {
                ex.getRequestBody().readAllBytes();
                calls.incrementAndGet();
                // Simulate a server that committed the update, then lost the connection.
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            var map = client.map("cities");
            var lost = assertThrows(UnknownOutcomeException.class, () -> map.put("FR", "Paris"));
            assertEquals("cities", lost.map());
            assertEquals(1, calls.get());
            assertThrows(UnknownOutcomeException.class, () -> map.remove("FR"));
            assertEquals(2, calls.get());
            assertThrows(UnknownOutcomeException.class, () -> map.putAll(java.util.Map.of("FR", "Paris")));
            assertThrows(UnknownOutcomeException.class, () -> map.removeAll(java.util.Set.of("FR")));
            assertThrows(UnknownOutcomeException.class, () -> map.replace("FR", "A", "B"));
            assertThrows(UnknownOutcomeException.class, () -> map.remove("FR", "B"));
            assertEquals(6, calls.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void unknownResourceIsNotAMissingEntryAndAnOldPutCannotClaimCreation() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            try (ex) {
                if (ex.getRequestMethod().equals("PUT")) {
                    ex.sendResponseHeaders(204, -1);
                } else {
                    byte[] data = "{\"error\":\"unknown_resource\"}".getBytes(StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(404, data.length);
                    ex.getResponseBody().write(data);
                }
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            var map = client.map("cities");
            var error = assertThrows(LegioException.class, () -> map.get("FR"));
            assertEquals(
                    404,
                    assertInstanceOf(HttpStatusException.class, error.getCause())
                            .statusCode());
            assertThrows(UnknownOutcomeException.class, () -> map.put("FR", "Paris"));
        } finally {
            server.stop(0);
        }
    }
}
