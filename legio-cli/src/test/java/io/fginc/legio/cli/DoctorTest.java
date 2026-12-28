package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class DoctorTest {
    private static final String INFO = """
            {"cluster":"secret-name","complete":true,"backupCount":1,"redundancy":"SAFE",
             "partitionsAtRisk":0,"blocksAtRisk":0,
             "members":[{"state":"ALIVE","storage":{"offHeap":{"usedBytes":90,"maxBytes":100}},
                         "attributes":{"password":"secret-value"}},
                        {"state":"ALIVE","storage":{"offHeap":{"usedBytes":98,"maxBytes":null}}},
                        {"state":"LEFT","storage":null}]}
            """;
    private static final String METRICS = """
            {"ready":true,"aliveMembers":2,"suspectMembers":0,"bytes":123,"backupBytes":5,
             "persistencePhase":0,"lostPartitions":0,"quorumMissing":0,"degradedPartitions":0,"undeclaredMembers":0}
            """;

    @Test
    void onlyReadsTwoDocumentsAndNeverEchoesAttributesOrHttpFailures() throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        Doctor result = run(exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
            if (exchange.getRequestURI().getPath().equals("/info")) reply(exchange, 200, INFO);
            else reply(exchange, 403, "secret-error Bearer secret-token");
        });
        assertEquals(
                List.of("GET /cluster/metrics?format=json", "GET /info"),
                requests.stream().sorted().toList());
        assertEquals(ExitCode.AUTH, result.code());
        assertTrue(result.render(false).contains("access denied"));
        assertTrue(result.render(false).contains("memory DEGRADED"));
        assertFalse(result.render(false).contains("secret"));
        assertFalse(result.render(true).contains("secret"));
        var json = JsonParser.parseString(result.render(true)).getAsJsonObject();
        assertEquals("INCOMPLETE", json.get("status").getAsString());
        var checks = json.getAsJsonObject("checks");
        assertEquals(5, checks.size());
        assertEquals(
                "UNAVAILABLE", checks.getAsJsonObject("network").get("status").getAsString());
        assertEquals("OK", checks.getAsJsonObject("copies").get("status").getAsString());
        assertEquals("DEGRADED", checks.getAsJsonObject("memory").get("status").getAsString());
    }

    @Test
    void distinguishesMissingRepliesFromConfirmedProblems() throws Exception {
        String partial = INFO.replace("true", "false").replace("SAFE", "AT_RISK");
        String degraded = METRICS.replace("Members\":0", "Members\":1")
                .replace("lostPartitions\":0", "lostPartitions\":2")
                .replace("quorumMissing\":0", "quorumMissing\":1");
        Doctor result = documents(partial, degraded);
        assertEquals(ExitCode.SERVER, result.code());
        String text = result.render(false);
        assertTrue(text.contains("copies UNAVAILABLE"), text);
        assertTrue(text.contains("memory UNAVAILABLE"), text);
        assertTrue(text.contains("network DEGRADED"), text);
        assertTrue(text.contains("storage DEGRADED"), text);
        assertTrue(text.contains("configuration DEGRADED"), text);
    }

    @Test
    void aMalformedDocumentAndAnInvalidCountDoNotHideOtherMeasurements() throws Exception {
        Doctor result = documents(INFO + "secret", METRICS.replace("123", "\"secret\""));
        assertEquals(ExitCode.SERVER, result.code());
        String text = result.render(false);
        assertTrue(text.contains("copies UNAVAILABLE"), text);
        assertTrue(text.contains("storage UNAVAILABLE"), text);
        assertTrue(text.contains("network OK"), text);
        assertTrue(text.contains("configuration OK"), text);
        assertFalse(text.contains("secret"));
    }

    @Test
    void slowResponseBodyDoesNotBlockTheOtherCheckOrClientShutdown() {
        var release = new CountDownLatch(1);
        try {
            Doctor result = assertTimeoutPreemptively(
                    Duration.ofSeconds(4),
                    () -> run(exchange -> {
                        if (exchange.getRequestURI().getPath().equals("/info")) {
                            exchange.sendResponseHeaders(200, 100);
                            try {
                                release.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException stopped) {
                                Thread.currentThread().interrupt();
                            }
                        } else reply(exchange, 200, METRICS);
                    }));
            assertEquals(ExitCode.SERVER, result.code());
            assertTrue(result.render(false).contains("copies UNAVAILABLE timeout"));
            assertTrue(result.render(false).contains("storage OK"));
        } finally {
            release.countDown();
        }
    }

    private static Doctor documents(String info, String metrics) throws Exception {
        return run(exchange ->
                reply(exchange, 200, exchange.getRequestURI().getPath().equals("/info") ? info : metrics));
    }

    private static Doctor run(com.sun.net.httpserver.HttpHandler handler) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var handlers = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(handlers);
        server.createContext("/", exchange -> {
            try (exchange) {
                handler.handle(exchange);
            }
        });
        server.start();
        try (var client = new HttpBackend(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "secret-token")) {
            return Doctor.collect(client, Duration.ofSeconds(2));
        } finally {
            server.stop(0);
            handlers.shutdownNow();
        }
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
