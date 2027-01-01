package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ClientApiTest {
    private static final String PATH = "/v1/maps/cities/entries/";
    private LegioNode node;
    private HttpApi api;
    private final HttpClient client = HttpClient.newHttpClient();

    @BeforeAll
    void start() throws Exception {
        int port = TestPorts.one();
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("client-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .build());
        api = HttpApi.local(node);
    }

    @AfterAll
    void stop() {
        client.close();
        if (api != null) api.close();
        if (node != null) node.close();
    }

    @Test
    void malformedBatchesAndInvalidPagesAreRejectedBeforeMutation() throws Exception {
        String base = "/map-ops/batches/";
        for (String invalid : List.of("YQ:MQ\nYQ:Mg", "YQ:MQ\nYg:/", "YQ:MQ\nYg:_w", "YQ:MQ\nYg:MQ==", "YQ:MQ\n")) {
            assertEquals(400, request("POST", base + "putAll", invalid).statusCode());
        }
        var encoded = java.util.Base64.getUrlEncoder().withoutPadding();
        String tooMany = java.util.stream.IntStream.rangeClosed(0, io.fginc.legio.api.LegioMap.MAX_ENTRIES)
                .mapToObj(i -> encoded.encodeToString(Integer.toString(i).getBytes(StandardCharsets.UTF_8)) + ":")
                .collect(java.util.stream.Collectors.joining("\n"));
        assertEquals(400, request("POST", base + "putAll", tooMany).statusCode());
        for (String query : List.of("", "?limit=0", "?limit=65", "?limit=x", "?limit=-1"))
            assertEquals(400, request("POST", base + "page" + query, "").statusCode());
        assertEquals(
                413,
                request("POST", base + "putAll", "YQ:" + encoded.encodeToString(new byte[ClientApi.MAX_BYTES + 1]))
                        .statusCode());
        assertEquals(
                414,
                request(
                                "POST",
                                base + "putAll",
                                encoded.encodeToString("k"
                                                .repeat(HttpKeyLimit.DEFAULT_BYTES + 1)
                                                .getBytes(StandardCharsets.UTF_8))
                                        + ":")
                        .statusCode());
        assertEquals(0, node.map("batches").size());
    }

    @Test
    void roundTripUsesTheExactKeyAndValue() throws Exception {
        String path = "/v1/maps/%C3%A9%2Fa/entries/%25C3%25A9+%20%2F%3F";
        String value = "\uFEFFParis\n東京\r\n";
        var put = request("PUT", path, value);
        assertEquals(201, put.statusCode());
        assertEquals("", put.body());
        assertEquals(value, node.memberMap("é/a").get("%C3%A9+ /?"));
        var get = request("GET", path, "");
        assertEquals(200, get.statusCode());
        assertEquals(value, get.body());
        assertEquals(
                "text/plain; charset=utf-8",
                get.headers().firstValue("Content-Type").orElseThrow());
        assertEquals("no-store", get.headers().firstValue("Cache-Control").orElseThrow());
        var deleted = request("DELETE", path, "");
        assertEquals(200, deleted.statusCode());
        assertEquals(value, deleted.body());
        assertEquals(404, request("DELETE", path, "").statusCode());
        assertEquals(404, request("GET", path, "").statusCode());
    }

    @Test
    void distinguishesEmptyFromMissing() throws Exception {
        assertEquals(201, request("PUT", PATH + "empty", "").statusCode());
        var get = request("GET", PATH + "empty", "");
        assertEquals(200, get.statusCode());
        assertEquals("", get.body());
    }

    @Test
    void rejectsBadPathsWithoutWriting() throws Exception {
        for (String path : List.of(
                PATH,
                PATH + "%00",
                PATH + "%C0%AF",
                PATH + "%2e%2e",
                PATH + "query?ttl=1",
                "/v1/maps/%5F_legio.files/entries/k",
                "/v1/maps//entries/k")) {
            assertEquals(400, request("PUT", path, "bad").statusCode(), path);
        }
        assertNull(node.memberMap("cities").get("query"));
        assertEquals(404, request("GET", PATH + "a/b", "").statusCode());
        var post = request("POST", PATH + "k", "value");
        assertEquals(405, post.statusCode());
        assertEquals("GET, PUT, DELETE", post.headers().firstValue("Allow").orElseThrow());
    }

    @Test
    void limitsBytesAndRejectsMalformedUtf8() throws Exception {
        String key = PATH + "bounded";
        String max = "é".repeat(ClientApi.MAX_BYTES / 2);
        assertEquals(201, request("PUT", key, max).statusCode());
        assertEquals(413, request("PUT", key, max + "!").statusCode());
        assertEquals(400, send("PUT", key, new byte[] {(byte) 0xC0}).statusCode());
        assertEquals(max, request("GET", key, "").body());
    }

    @Test
    void aNonStringValueIsNotSilentlyStringified() throws Exception {
        node.memberMap("cities").put("other", 123);
        assertEquals(409, request("GET", PATH + "other", "").statusCode());
    }

    @Test
    void aClientThatDisconnectsHalfwayThroughAPutLeavesTheOldValue() throws Exception {
        String path = PATH + "truncated";
        assertEquals(201, request("PUT", path, "before").statusCode());
        try (var socket = new Socket("127.0.0.1", api.port())) {
            socket.setSoTimeout(10_000);
            String put = "PUT " + path + " HTTP/1.1\r\nHost: 127.0.0.1:" + api.port()
                    + "\r\nContent-Length: 6\r\nConnection: close\r\n\r\npar";
            socket.getOutputStream().write(put.getBytes(StandardCharsets.US_ASCII));
            socket.shutdownOutput();
            // Wait for the server to finish handling the incomplete request.
            String reply = new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            assertFalse(reply.startsWith("HTTP/1.1 2"), reply);
        }
        assertEquals("before", request("GET", path, "").body());
    }

    @Test
    void aReconnectedClientCanReadAnUnacknowledgedWriteOnlyWithItsOwnRights() throws Exception {
        String reader = "reader-0123456789abcdef";
        String writer = "writer-0123456789abcdef";
        try (var secured = HttpApi.local(node, "reader:" + reader + ":read=cities\nwriter:" + writer + ":rw=cities")) {
            String origin = "http://127.0.0.1:" + secured.port();
            String path = PATH + "unanswered";
            try (var socket = new Socket("127.0.0.1", secured.port())) {
                String put = "PUT " + path + " HTTP/1.1\r\nHost: 127.0.0.1:" + secured.port()
                        + "\r\nAuthorization: Bearer " + writer + "\r\nContent-Length: 4\r\n\r\nLyon";
                socket.getOutputStream().write(put.getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (node.memberMap("cities").get("unanswered") == null && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals("Lyon", node.memberMap("cities").get("unanswered"));
                // Drop the connection without reading any response.
            }
            String url = origin + path;
            assertEquals(401, as("invalid-token-0123456789", "GET", url));
            assertEquals(403, as(reader, "PUT", url));
            assertEquals(403, as(reader, "DELETE", url));
            var get = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .header("Authorization", "Bearer " + reader)
                    .build();
            var response = client.send(get, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            assertEquals("Lyon", response.body());
            assertEquals(200, as(writer, "DELETE", url));
            assertEquals(404, as(reader, "GET", url));
        }
    }

    @Test
    void authorizeTheExactDecodedNameBeforeAccess() throws Exception {
        try (var secured =
                HttpApi.local(node, "reader:token1-0123456789abcdef:read=a/b\nwriter:token2-0123456789abcdef:rw=a/b")) {
            var path = "http://127.0.0.1:" + secured.port() + "/v1/maps/a%2Fb/entries/k";
            assertEquals(403, as("token1-0123456789abcdef", "PUT", path));
            assertEquals(201, as("token2-0123456789abcdef", "PUT", path));
            assertEquals("value", node.memberMap("a/b").get("k"));
            assertEquals(200, as("token1-0123456789abcdef", "GET", path));
            assertEquals(403, as("token1-0123456789abcdef", "DELETE", path));
            for (String other : List.of("a", "a%252Fb", "a+b", "a%20b")) {
                assertEquals(403, as("token2-0123456789abcdef", "PUT", path.replace("a%2Fb", other)));
                assertEquals(403, as("token1-0123456789abcdef", "GET", path.replace("a%2Fb", other)));
            }
            assertEquals(200, as("token2-0123456789abcdef", "DELETE", path));
        }
    }

    @Test
    void consoleMutationsRejectNonStringsWithoutChangingTheEntry() throws Exception {
        String path = "/maps/metrics/sample";
        var map = node.<String, Object>memberMap("metrics");
        for (String method : List.of("PUT", "DELETE")) {
            for (String suffix : List.of("", "?ttl=0", "?ttl=60")) {
                map.put("sample", 42);
                var response = request(method, path + suffix, "changed");
                assertEquals(409, response.statusCode(), method + suffix);
                assertEquals(42, map.get("sample"));
            }
        }
        assertEquals(409, request("GET", path, "").statusCode());
    }

    @Test
    void conditionalAndReplicatedRoutesRejectNonStringsWithoutChangingTheEntry() throws Exception {
        var map = node.<String, Object>memberMap("metrics2");
        map.put("sample", 42);
        assertEquals(
                409,
                request("PUT", "/map-ops/metrics2/replace/sample", "changed").statusCode());
        assertEquals(42, map.get("sample"));
        var absent = request("PUT", "/map-ops/metrics2/putIfAbsent/sample", "changed");
        assertEquals("false\n", absent.body(), "putIfAbsent never changes a present value");
        assertEquals(42, map.get("sample"));

        var replicated = node.<String, Object>memberReplicatedMap("metrics3");
        for (String method : List.of("PUT", "DELETE")) {
            replicated.put("sample", 42);
            assertEquals(
                    409,
                    request(method, "/replicated/metrics3/entries/sample", "changed")
                            .statusCode(),
                    method);
            assertEquals(42, replicated.get("sample"), method);
        }
    }

    @Test
    void theLimitsOfAnEntryAreMandatoryHeaders() throws Exception {
        String ttl = "X-Legio-Ttl-Millis", idle = "X-Legio-Max-Idle-Millis";
        String base = "/map-ops/limits-of-entries/";
        for (String route : List.of("setTtl/k", "putMaxIdle/k", "putIfAbsentMaxIdle/k")) {
            assertEquals(400, put(base + route).statusCode(), route);
            for (String invalid : List.of("-1", "1.5", "soon", ""))
                assertEquals(400, put(base + route, ttl, invalid, idle, "1").statusCode(), route + " " + invalid);
            assertEquals(400, put(base + route, ttl, "1", ttl, "1", idle, "1").statusCode(), route);
        }
        for (String route : List.of("putMaxIdle/k", "putIfAbsentMaxIdle/k")) {
            assertEquals(400, put(base + route, ttl, "1").statusCode(), route);
            assertEquals(400, put(base + route, ttl, "1", idle, "-1").statusCode(), route);
        }
        var map = node.map("limits-of-entries");
        assertFalse(map.containsKey("k"));
        assertEquals("false\n", put(base + "setTtl/k", ttl, "0").body());
        var created = put(base + "putMaxIdle/k", ttl, "0", idle, "0");
        assertEquals(201, created.statusCode());
        assertEquals("", created.body());
        var replaced = put(base + "putMaxIdle/k", ttl, "0", idle, "0");
        assertEquals(200, replaced.statusCode());
        assertEquals("value\n", replaced.body());
        assertEquals(
                "false\n",
                put(base + "putIfAbsentMaxIdle/k", ttl, "0", idle, "0").body());
        assertEquals("true\n", put(base + "setTtl/k", ttl, "0").body());
        assertEquals("value", map.get("k"));
        // The replicated maps have no such routes.
        assertEquals(
                405, put("/replicated/limits-of-entries/setTtl/k", ttl, "0").statusCode());
    }

    @Test
    void theRoutesOfTheStoreCheckTheirArguments() throws Exception {
        String ttl = "X-Legio-Ttl-Millis", base = "/map-ops/evicted/";
        var map = node.map("evicted");
        map.put("k", "held");
        for (String query : List.of("", "?replace=", "?replace=yes", "?replace=TRUE"))
            assertEquals(400, request("POST", base + "loadKeys" + query, "aw:").statusCode(), query);
        assertEquals(
                503, request("POST", base + "loadKeys?replace=true", "aw:").statusCode(), "this map has no database");
        for (String invalid : List.of("-1", "1.5", "soon", ""))
            assertEquals(400, put(base + "putTransient/k", ttl, invalid).statusCode(), invalid);
        assertEquals("held", map.get("k"));
        assertEquals("", put(base + "putTransient/k").body());
        assertEquals("value", map.get("k"));
        assertEquals("true\n", request("DELETE", base + "evict/k", "").body());
        assertEquals("false\n", request("DELETE", base + "evict/k", "").body());
        assertEquals(200, put(base + "putTransient/k", ttl, "60000").statusCode());
        assertEquals(405, request("PUT", base + "evict/k", "").statusCode());
        assertEquals(405, request("PUT", base + "evictAll", "").statusCode());
        assertEquals(405, request("DELETE", base + "flush", "").statusCode());
        assertEquals(1, map.size());
        assertEquals(200, request("POST", base + "flush", "").statusCode());
        assertEquals(200, request("DELETE", base + "evictAll", "").statusCode());
        assertEquals(0, map.size());
        // The replicated maps have no such routes.
        for (String route : List.of(
                "DELETE evict/k",
                "DELETE evictAll",
                "PUT putTransient/k",
                "POST flush",
                "POST loadKeys?replace=true")) {
            String[] parts = route.split(" ");
            assertEquals(
                    405,
                    request(parts[0], "/replicated/evicted/" + parts[1], "").statusCode(),
                    route);
        }
    }

    private HttpResponse<String> put(String path, String... headers) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .PUT(HttpRequest.BodyPublishers.ofString("value"));
        for (int i = 0; i < headers.length; i += 2) request.header(headers[i], headers[i + 1]);
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @Test
    void aValueOfAClassUnknownToTheServerIsAConflictNotAnOutage() throws Exception {
        Object unknown = recordOfAnotherApplication();
        var map = node.<String, Object>memberMap("foreign");
        var replicated = node.<String, Object>memberReplicatedMap("foreign");
        map.put("sample", unknown);
        replicated.put("sample", unknown);
        String stored = map.describe("sample").orElseThrow().value();
        for (String route : List.of(
                "PUT /maps/foreign/sample",
                "PUT /maps/foreign/sample?ttl=60",
                "DELETE /maps/foreign/sample",
                "PUT /map-ops/foreign/replace/sample",
                "PUT /replicated/foreign/entries/sample",
                "DELETE /replicated/foreign/entries/sample")) {
            String[] parts = route.split(" ");
            var response = request(parts[0], parts[1], "changed");
            assertEquals(409, response.statusCode(), route);
            assertEquals("{\"error\":\"not_a_string\"}\n", response.body(), route);
            assertEquals(stored, map.describe("sample").orElseThrow().value(), route);
            assertThrows(
                    io.fginc.legio.api.LegioException.class,
                    () -> replicated.get("sample"),
                    "still unreadable: " + route);
        }
    }

    /** A record whose class this JVM's class loaders do not have, as written by another application. */
    private static Object recordOfAnotherApplication() throws Exception {
        java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("legio-foreign");
        java.nio.file.Path source = dir.resolve("ForeignReading.java");
        java.nio.file.Files.writeString(source, "public record ForeignReading(int celsius) {}");
        var compiler = javax.tools.ToolProvider.getSystemJavaCompiler();
        assertEquals(0, compiler.run(null, null, null, "-d", dir.toString(), source.toString()));
        var loader = new java.net.URLClassLoader(new java.net.URL[] {dir.toUri().toURL()}, null);
        return loader.loadClass("ForeignReading").getConstructor(int.class).newInstance(21);
    }

    @Test
    void pollHonoursMillisecondsAndAcceptsOnlyOneTimeout() throws Exception {
        String base = "/structures/queue/durations/";
        String poll = base + "poll?capacity=2&format=json&";
        for (String option : List.of("timeoutMillis=100", "waitMillis=100")) {
            long start = System.nanoTime();
            assertEquals(204, request("POST", poll + option, "").statusCode());
            assertTrue(System.nanoTime() - start >= Duration.ofMillis(100).toNanos(), option);
        }
        assertEquals(
                200,
                request("POST", base + "offerWait?capacity=2&timeoutMillis=0", "kept")
                        .statusCode());
        for (String invalid : List.of(
                "timeout=1",
                "timeoutMillis=300001",
                "timeoutMillis=-1",
                "timeoutMillis=",
                "waitMillis=0&wait=0",
                "timeoutMillis=0&wait=0",
                "waitMillis=0&timeoutMillis=0",
                "timeoutMillis=0&%74imeoutMillis=1")) {
            assertEquals(400, request("POST", poll + invalid, "").statusCode(), invalid);
        }
        assertEquals("\"kept\"\n", request("POST", poll + "wait=0", "").body());
    }

    @Test
    void invalidDurationsFailBeforeAnyWriteOrWait() throws Exception {
        for (String invalid : List.of("ttlMs=1", "ttl=1&ttl=2", "timeoutMillis=1")) {
            assertEquals(400, request("PUT", "/maps/timed/k?" + invalid, "bad").statusCode(), invalid);
        }
        assertEquals(
                400,
                request("PUT", "/map-ops/timed/putTransient/k?ttl=1", "bad").statusCode());
        assertNull(node.memberMap("timed").get("k"));
        for (String invalid : List.of("timeout=1", "waitMillis=1", "timeoutMillis=1&timeoutMillis=2")) {
            assertEquals(
                    400,
                    request("POST", "/structures/queue/invalid/offerWait?" + invalid, "bad")
                            .statusCode(),
                    invalid);
            assertEquals(
                    400,
                    request("GET", "/structures/ringbuffer/invalid/read?ringCapacity=2&" + invalid, "")
                            .statusCode(),
                    invalid);
        }
        assertEquals(204, request("POST", "/structures/queue/invalid/poll", "").statusCode());
    }

    @Test
    void consoleMutationsReturnThePreviousStringAndPreserveCreationAndMissingStatuses() throws Exception {
        String path = "/maps/text/sample";
        assertEquals(201, request("PUT", path, "before").statusCode());
        var replaced = request("PUT", path + "?ttl=60", "after");
        assertEquals(200, replaced.statusCode());
        assertEquals("before\n", replaced.body());
        var removed = request("DELETE", path, "");
        assertEquals(200, removed.statusCode());
        assertEquals("after\n", removed.body());
        assertEquals(404, request("DELETE", path, "").statusCode());
    }

    @Test
    void consistencyIsPerRequestAndNeverSilentlyDowngraded() throws Exception {
        for (String path : List.of("/maps/m/k", "/v1/maps/m/entries/k")) {
            var uri = URI.create("http://127.0.0.1:" + api.port() + path);
            for (String level : List.of("ALL", "QUORUM", "unknown", "ONE")) {
                var response = client.send(
                        HttpRequest.newBuilder(uri)
                                .timeout(Duration.ofSeconds(5))
                                .header("X-Legio-Consistency", level)
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.discarding());
                assertEquals(
                        switch (level) {
                            case "unknown" -> 400;
                            case "ONE" -> 404;
                            default -> 503;
                        },
                        response.statusCode());
                if (!level.equals("unknown"))
                    assertEquals(
                            level,
                            response.headers().firstValue("X-Legio-Consistency").orElseThrow());
            }
            assertEquals(404, request("GET", path, "").statusCode());
        }
    }

    private int as(String token, String method, String url) throws Exception {
        return client.send(
                        HttpRequest.newBuilder(URI.create(url))
                                .timeout(Duration.ofSeconds(10))
                                .header("Authorization", "Bearer " + token)
                                .method(
                                        method,
                                        method.equals("PUT")
                                                ? HttpRequest.BodyPublishers.ofString("value")
                                                : HttpRequest.BodyPublishers.noBody())
                                .build(),
                        HttpResponse.BodyHandlers.discarding())
                .statusCode();
    }

    private HttpResponse<String> request(String method, String path, String body) throws Exception {
        return send(method, path, body.getBytes(StandardCharsets.UTF_8));
    }

    private HttpResponse<String> send(String method, String path, byte[] body) throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                        .timeout(Duration.ofSeconds(15))
                        .method(method, HttpRequest.BodyPublishers.ofByteArray(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
}
