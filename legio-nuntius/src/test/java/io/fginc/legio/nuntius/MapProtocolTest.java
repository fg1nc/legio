package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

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
    void onlyAnUnavailableServerWroteNothing() throws Exception {
        var answer = new AtomicReference<>("");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            try (ex) {
                ex.getRequestBody().readAllBytes();
                byte[] data = answer.get().substring(4).getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(Integer.parseInt(answer.get().substring(0, 3)), data.length);
                ex.getResponseBody().write(data);
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()))) {
            var map = client.map("cities");
            List<Executable> writes = List.of(
                    () -> map.put("FR", "Paris"),
                    () -> map.putIfAbsent("FR", "Paris"),
                    () -> map.remove("FR", "Paris"));
            answer.set("503 {\"error\":\"unavailable\"}\n");
            for (var write : writes)
                assertFalse(assertThrows(LegioException.class, write) instanceof UnknownOutcomeException);
            for (String unsure : List.of(
                    "503 {\"error\":\"unknown_outcome\"}\n",
                    "500 {\"error\":\"internal_error\"}\n",
                    "503 Service Unavailable",
                    "502 {\"error\":\"unavailable\"}\n")) {
                answer.set(unsure);
                for (var write : writes) assertThrows(UnknownOutcomeException.class, write, unsure);
            }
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
