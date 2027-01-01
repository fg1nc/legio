package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.reports.Json;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HttpApiTest {

    private static LegioNode legio;

    @BeforeAll
    static void startNode() throws Exception {
        int port = TestPorts.one();
        legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("http-api-test-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
        // Before any API publishes its URL, the first incarnation comes from the reference of the detached jobs.
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(20).toNanos();
        while (self().incarnation() == 0) {
            assertTrue(System.nanoTime() < deadline, "the reference was never published");
            Thread.sleep(20);
        }
    }

    private static MemberInfo self() {
        return legio.info().members().getFirst();
    }

    @AfterAll
    static void stopNode() {
        if (legio != null) {
            legio.shutdown();
        }
    }

    @Test
    void evenLoopbackNeedsAnOperatorForMaintenance() throws Exception {
        try (var api = HttpApi.local(legio);
                var client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(
                            URI.create(api.url() + "cluster/maintenance?key=wrong%401&value=start"))
                    .PUT(HttpRequest.BodyPublishers.noBody())
                    .build();
            assertEquals(
                    403,
                    client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode());
        }
    }

    @Test
    void aQueryAnswersOnePageAndNamesTheNext() throws Exception {
        var map = legio.<String, String>memberMap("query-pages");
        var all = new java.util.HashMap<String, String>();
        for (int i = 0; i < 2_500; i++) all.put("k" + i, "v" + i);
        map.putAll(all);
        try (var api = HttpApi.local(legio, "reader:reader-token-0123456789:read=query-pages");
                var client = HttpClient.newHttpClient()) {
            var seen = new java.util.HashSet<String>();
            int pages = 0;
            String cursor = null;
            do {
                var response = client.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port()
                                        + "/map-ops/query-pages/query?format=text&select=__key&where=*"
                                        + (cursor == null ? "" : "&cursor=" + cursor)))
                                .header("Authorization", "Bearer reader-token-0123456789")
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode(), response.body());
                var rows = response.body().strip().lines().toList();
                assertTrue(
                        rows.size() <= io.fginc.legio.reports.QueryReports.DEFAULT_LIMIT,
                        "rows in a page: " + rows.size());
                for (String row : rows) assertTrue(seen.add(row), "twice: " + row);
                cursor = response.headers().firstValue(HttpApi.NEXT_CURSOR).orElse(null);
                pages++;
            } while (cursor != null);
            assertEquals(all.size(), seen.size());
            assertEquals(3, pages);
            var small = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port()
                                    + "/map-ops/query-pages/query?select=__key&where=*&limit=99999"))
                            .header("Authorization", "Bearer reader-token-0123456789")
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, small.statusCode());
            assertEquals(
                    all.size(),
                    small.body().split("__key").length - 1,
                    "a limit above the cap is the cap, here the whole map");
        }
    }

    @Test
    void concurrentPollsConsumeTheStringOnlyOnceAndLeaveTheIncompatibleHead() throws Exception {
        var queue = legio.<Object>memberQueue("mixed");
        queue.add("first");
        queue.add(42);
        queue.add("last");
        try (var api = HttpApi.local(legio);
                var client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + api.port() + "/structures/queue/mixed/poll?wait=1"))
                    .timeout(java.time.Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            var a = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
            var b = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
            var responses = java.util.List.of(a.get(), b.get());
            assertEquals(
                    java.util.List.of(200, 409),
                    responses.stream().map(HttpResponse::statusCode).sorted().toList());
            for (var response : responses) {
                if (response.statusCode() == 200) assertEquals("first\n", response.body());
            }
            assertEquals(
                    409,
                    client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals(42, queue.poll());
            assertEquals("last", queue.poll());
            assertTrue(queue.isEmpty());
        }
    }

    @Test
    void oneNodeWithAMissingBackupIsNotSafe() throws Exception {
        int port = TestPorts.one();
        try (var isolated = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("probe-" + System.nanoTime())
                        .bindAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .persistIdentity(false)
                        .build());
                var api = HttpApi.local(isolated)) {
            var client = HttpClient.newHttpClient();
            for (int seconds : new int[] {0, 1, 301}) {
                var request = HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + api.port() + "/health/safe/" + seconds))
                        .timeout(java.time.Duration.ofSeconds(5))
                        .build();
                assertEquals(
                        seconds == 1 ? 503 : 400,
                        client.send(request, HttpResponse.BodyHandlers.ofString())
                                .statusCode());
            }
        }
    }

    @Test
    void persistenceReportsItsPhaseAndRefusesAnUnneededAcceptance() throws Exception {
        try (var api = HttpApi.local(legio)) {
            var client = HttpClient.newHttpClient();
            var base = "http://127.0.0.1:" + api.port() + "/cluster/persistence";
            var get =
                    client.send(HttpRequest.newBuilder(URI.create(base)).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, get.statusCode());
            assertTrue(get.body().contains("\"phase\":\"NONE\""), get.body());
            var accept = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/accept-loss"))
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, accept.statusCode());
            assertTrue(get.body().contains("\"journal\":null"), get.body());
            var backup = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/backup?name=b"))
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(409, backup.statusCode(), "no backup directory");
        }
    }

    @Test
    void backsThePersistentMapsUpAndRestoresThemByName(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        int port;
        try (ServerSocket free = bindAnyPort()) {
            port = free.getLocalPort();
        }
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("backup-" + System.nanoTime())
                        .bindAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .banner(false)
                        .persistIdentity(false)
                        .persistentMaps("orders")
                        .persistenceDir(dir.resolve("maps"))
                        .backupDir(dir.resolve("backups"))
                        .build());
                var api = HttpApi.local(node)) {
            java.util.Map<Integer, String> orders = node.memberMap("orders");
            for (int i = 0; i < 10; i++) {
                orders.put(i, "v" + i);
            }
            var client = HttpClient.newHttpClient();
            var base = "http://127.0.0.1:" + api.port() + "/cluster/persistence";
            java.util.function.Function<String, HttpResponse<String>> post = path -> {
                try {
                    return client.send(
                            HttpRequest.newBuilder(URI.create(base + path))
                                    .POST(HttpRequest.BodyPublishers.noBody())
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            };
            var backup = post.apply("/backup?name=nightly");
            assertEquals(200, backup.statusCode(), backup.body());
            assertTrue(backup.body().contains("\"entries\":10"), backup.body());
            assertTrue(backup.body().contains("\"maps\":[\"orders\"]"), backup.body());
            assertEquals(409, post.apply("/backup?name=nightly").statusCode(), "the directory is taken");
            assertEquals(400, post.apply("/backup?name=..").statusCode());
            assertEquals(400, post.apply("/restore").statusCode());
            assertEquals(409, post.apply("/restore?name=absent").statusCode());
            var unnamed = post.apply("/backup");
            assertEquals(200, unnamed.statusCode(), unnamed.body());
            assertTrue(unnamed.body().contains("\"name\":\"backup-"), unnamed.body());

            orders.clear();
            var restore = post.apply("/restore?name=nightly");
            assertEquals(200, restore.statusCode(), restore.body());
            var info =
                    client.send(HttpRequest.newBuilder(URI.create(base)).build(), HttpResponse.BodyHandlers.ofString());
            assertTrue(info.body().contains("\"journal\":{\"logBytes\":"), info.body());
        }
    }

    @Test
    void aPortInUseIsSkippedWhenThePortWasNotConfigured() throws Exception {
        try (ServerSocket taken = bindAnyPort()) {
            HttpApi api = HttpApi.start(legio, taken.getLocalPort(), true, true);
            try {
                assertTrue(api.port() > taken.getLocalPort());
                HttpResponse<String> live = HttpClient.newHttpClient()
                        .send(
                                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/health/live"))
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                assertEquals(200, live.statusCode());
            } finally {
                api.stop();
            }
        }
    }

    @Test
    void aConfiguredPortInUseFailsWithAMessageNamingTheVariable() throws Exception {
        try (ServerSocket taken = bindAnyPort()) {
            BindException e =
                    assertThrows(BindException.class, () -> HttpApi.start(legio, taken.getLocalPort(), false, true));
            assertTrue(e.getMessage().contains("LEGIO_HTTP_PORT"), e.getMessage());
            assertTrue(e.getMessage().contains(String.valueOf(taken.getLocalPort())), e.getMessage());
        }
    }

    @Test
    void infoIsJsonByDefaultAndATableAsText() throws Exception {
        legio.memberMap("info-test").put("k", "v");
        HttpApi api = HttpApi.start(legio, 0, false, true);
        try {
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> json = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/info"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, json.statusCode());
            assertEquals(
                    "application/json; charset=utf-8",
                    json.headers().firstValue("Content-Type").orElseThrow());
            String body = json.body().strip();
            String self = legio.localMember().uuid();
            assertTrue(body.startsWith("{\"cluster\":\"http-api-test-"), body);
            assertTrue(
                    body.contains("\"partitionCount\":271,\"backupCount\":1,\"localMember\":\"" + self + "\""), body);
            assertTrue(body.contains("\"redundancy\":\"AT_RISK\",\"partitionsAtRisk\":271,\"blocksAtRisk\":0,"), body);
            // The incarnation counts what the member published: its reference, then the URL of each API.
            assertTrue(
                    body.contains("\"local\":true,\"state\":\"ALIVE\",\"generation\":"
                            + self().generation()
                            + ",\"incarnation\":" + self().incarnation() + ",\"primaries\":271,\"backups\":0,"
                            + "\"storage\":{\"entries\":1,"),
                    body);
            assertTrue(
                    body.contains("\"attributes\":{\"http.url\":\"" + api.url()
                            + "\"},\"topology\":{\"zone\":\"\",\"rack\":\"\",\"host\":\"\"}}"),
                    body);
            assertTrue(
                    body.contains("\"placement\":{\"topologyAware\":false,\"degraded\":false,\"zones\":0,"
                            + "\"racks\":0,\"hosts\":0,\"degradedPartitions\":0,\"undeclared\":[]}"),
                    body);
            assertTrue(body.contains("{\"name\":\"info-test\",\"entries\":1,\"bytes\":"), body);
            assertTrue(
                    body.contains("{\"id\":270,\"replicas\":[\"" + self + "\"],\"epoch\":1,\"copies\":[{\"member\":\""
                            + self + "\",\"state\":\"ACTIVE\"}],\"load\":{\"bytes\":"),
                    body);
            assertTrue(body.endsWith("]}"), body);

            HttpResponse<String> text = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/info?format=text"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, text.statusCode());
            assertTrue(text.body().startsWith("Cluster 'http-api-test-"), text.body());
            assertTrue(text.body().contains("info-test"), text.body());
        } finally {
            api.stop();
        }
    }

    @Test
    void datasetJobsAreListedWithTheirStages() throws Exception {
        long count = Datasets.on(legio)
                .range(0, 1_000, 4)
                .toKeyed(n -> n % 10, n -> 1)
                .reduceByKey(Integer::sum)
                .count();
        assertEquals(10L, count);
        HttpApi api = HttpApi.start(legio, 0, false, true);
        try {
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> jobs = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/api/datasets/jobs"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, jobs.statusCode());
            assertEquals("no-store", jobs.headers().firstValue("Cache-Control").orElseThrow());
            String body = jobs.body();
            String self = legio.localMember().uuid();
            assertTrue(body.startsWith("{\"jobs\":[{\"id\":\""), body);
            assertTrue(
                    body.contains(
                            "\"submitter\":\"" + self + "\",\"coordinator\":\"" + self + "\",\"status\":\"SUCCEEDED\""),
                    body);
            assertTrue(body.contains("\"description\":\"4 slices → shuffle 0"), body);
            assertTrue(body.contains("\"partitions\":4,\"tasks\":4,\"done\":4,\"doneBy\":[{\"uuid\":\"" + self), body);
            assertTrue(body.contains("\"error\":null"), body);
            HttpResponse<String> other = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/api/datasets/other"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(404, other.statusCode());
        } finally {
            api.stop();
        }
    }

    @Test
    void jsonStringsAreEscaped() {
        assertEquals("\"a\\\"b\\\\c\\n\\u0001\u00e9\"", Json.quote("a\"b\\c\n\u0001\u00e9"));
    }

    private static ServerSocket bindAnyPort() throws Exception {
        ServerSocket socket = new ServerSocket();
        socket.bind(new InetSocketAddress(0));
        return socket;
    }

    @Test
    void recentLogsRequireAnOperatorEvenOnLoopback(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        var files = new LogFiles(dir, 100000);
        var logs = new RecentLogs(4096, files);
        RecentLogsTest.log(logs, ch.qos.logback.classic.Level.WARN, "warning");
        RecentLogsTest.log(logs, ch.qos.logback.classic.Level.INFO, "context");
        logs.stop(); // Drain the writer before serving this fixed snapshot.
        String token = "operator-0123456789abcdef";
        String clientToken = "reader-0123456789abcdef";
        var auth = HttpSecurity.fromEnvironment(java.util.Map.of(
                "LEGIO_HTTP_TOKEN", token, "LEGIO_HTTP_CLIENTS", "desk:" + clientToken + ":read=prices"));
        for (var security : java.util.List.of(HttpSecurity.NONE, auth)) {
            try (var api = HttpApi.start(
                            legio,
                            null,
                            0,
                            false,
                            false,
                            security,
                            null,
                            new HttpKeyLimit(512),
                            null,
                            io.fginc.legio.reports.WebTheme.DEFAULT,
                            HttpApi.NO_TELEMETRY,
                            logs,
                            DurableBatchesApi.DEFAULT_OBJECTS);
                    var http = HttpClient.newHttpClient()) {
                var request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + api.port() + "/cluster/logs/recent?level=warn&domain=partition"));
                var body = HttpResponse.BodyHandlers.ofString();
                assertEquals(
                        security == auth ? 401 : 403,
                        http.send(request.build(), body).statusCode());
                if (security == auth) {
                    assertEquals(
                            403,
                            http.send(
                                            request.setHeader("Authorization", "Bearer " + clientToken)
                                                    .build(),
                                            body)
                                    .statusCode());
                    var response = http.send(
                            request.setHeader("Authorization", "Bearer " + token)
                                    .build(),
                            body);
                    assertEquals(200, response.statusCode());
                    assertTrue(response.body().contains("warning"));
                    request.uri(URI.create("http://127.0.0.1:" + api.port() + "/cluster/logs/recent?before=1235"));
                    var history = http.send(request.build(), body);
                    assertEquals(200, history.statusCode());
                    assertTrue(history.body().contains("warning"));
                    assertFalse(history.body().contains("context"));
                    request.setHeader("Authorization", "Bearer " + clientToken);
                    assertEquals(403, http.send(request.build(), body).statusCode());
                    assertEquals(2, response.body().lines().count());
                }
            }
        }
    }
}
