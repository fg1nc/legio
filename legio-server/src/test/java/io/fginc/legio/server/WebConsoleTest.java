package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.reports.Json;
import io.fginc.legio.reports.NetworkProbe;
import io.fginc.legio.spi.KeyProvider;
import java.io.ByteArrayInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The web console and its JSON API on a node without the application's keys ({@code served}), next
 * to a node that holds them and writes ({@code writer}), as in a real deployment where the
 * application embeds Legio and {@code legio-server} nodes only store.
 */
class WebConsoleTest {

    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    private static LegioNode writer;
    private static LegioNode served;
    private static HttpApi api;
    private static byte[] report;

    record Order(long id, String city) {}

    @BeforeAll
    static void startCluster() throws Exception {
        int[] ports = TestPorts.free(2);
        SecureRandom random = new SecureRandom();
        byte[] key = new byte[32];
        byte[] hmac = new byte[32];
        random.nextBytes(key);
        random.nextBytes(hmac);
        String cluster = "web-console-test-" + System.nanoTime();
        writer = LegioNode.start(node(cluster, ports[0], ports)
                .keyProvider(KeyProvider.builder()
                        .key("k1", key)
                        .current("k1")
                        .hmacKey(hmac)
                        .build())
                .map("secrets", MapConfig.builder().encrypted(true).build())
                .build());
        served = LegioNode.start(node(cluster, ports[1], ports).build());
        await(() -> writer.members().size() == 2 && served.members().size() == 2 && served.isReady());

        LegioMap<String, Order> orders = writer.memberMap("orders");
        for (int i = 0; i < 120; i++) {
            orders.put(String.format("ORD-%03d", i), new Order(i, i % 2 == 0 ? "Lyon" : "Nantes"));
        }
        LegioMap<Long, String> numbers = writer.memberMap("numbers");
        numbers.put(7L, "sept");
        writer.<String, String>memberMap("secrets").put("api-token", "very secret");

        LegioFiles docs = LegioFiles.on(writer, "docs");
        docs.createDirectories("rapports/2026");
        report = new byte[300_000];
        new Random(103).nextBytes(report);
        docs.write("rapports/2026/bilan été.bin", new ByteArrayInputStream(report));
        docs.write("rapports/2026/bilan copie.bin", new ByteArrayInputStream(report));
        docs.write("lisez-moi.txt", new ByteArrayInputStream("bonjour".getBytes(StandardCharsets.UTF_8)));

        api = HttpApi.start(served, 0, false, true);
    }

    @AfterAll
    static void stopCluster() {
        if (api != null) {
            api.stop();
        }
        if (served != null) {
            served.shutdown();
        }
        if (writer != null) {
            writer.shutdown();
        }
    }

    @Test
    void observeTypedKeyWithoutReadingOrEchoingIt() throws Exception {
        String body = "long\nnumbers\n71892345";
        var first = observeKey(body);
        assertEquals(200, first.statusCode(), first.body());
        assertEquals("no-store", first.headers().firstValue("Cache-Control").orElseThrow());
        assertEquals(2, count(first.body(), "\"reads\":0"));
        var map = writer.<Long, String>memberMap("numbers");
        assertTrue(first.body().contains("\"partition\":" + map.partitionOf(71892345L) + ","));
        map.put(71892345L, "private-value");
        map.get(71892345L);
        map.get(2L);
        writer.memberMap("numbers").get("71892345");
        var second = observeKey(body).body();
        map.remove(71892345L);
        assertFalse(second.contains("71892345"));
        assertFalse(second.contains("numbers"));
        assertFalse(second.contains("private-value"));
        assertEquals(1, count(second, "\"reads\":1,\"writes\":1,\"backups\":0"));
        assertEquals(1, count(second, "\"reads\":0,\"writes\":0,\"backups\":1"));
        assertEquals(405, get(NetworkProbe.KEY).statusCode());
        assertEquals(400, observeKey("int\nnumbers\ninvalid").statusCode());
        assertEquals(413, observeKey("x".repeat(4097)).statusCode());
        assertThrows(IllegalArgumentException.class, () -> writer.keyActivity("secrets", "api-token"));
        assertThrows(IllegalArgumentException.class, () -> writer.keyActivity("__legio.private", "id"));
    }

    private static HttpResponse<String> observeKey(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + NetworkProbe.KEY))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .timeout(Duration.ofSeconds(5))
                .build();
        return CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void observatoryMeasuresBothHttpLookupsWithoutExposingTheirData() throws Exception {
        writer.<String, String>memberMap("cities").put("Lyon", "France");
        assertTrue(get("/api/observatory").body().contains("\"p99Ms\":null"));
        assertEquals(200, get("/maps/cities/Lyon").statusCode());
        assertEquals(404, get("/v1/maps/cities/entries/absent").statusCode());
        var snapshot = get("/api/observatory");
        assertEquals(200, snapshot.statusCode());
        assertEquals("no-store", snapshot.headers().firstValue("Cache-Control").orElseThrow());
        String json = snapshot.body();
        assertTrue(json.contains("\"reads\":2"), json);
        assertFalse(json.endsWith("\"p99Ms\":null}"), json);
        for (String value : List.of("cities", "Lyon", "France", "absent")) assertFalse(json.contains(value), json);
        assertEquals(405, send("POST", "/api/observatory").statusCode());
        assertEquals(404, get("/api/observatory/extra").statusCode());
    }

    @Test
    void thePageAndItsAssetsAreServedFromTheJar() throws Exception {
        HttpResponse<String> page = get("/");
        assertEquals(200, page.statusCode());
        assertEquals(
                "text/html; charset=utf-8",
                page.headers().firstValue("Content-Type").orElseThrow());
        assertTrue(page.body().contains("<script src=\"/ui/app.js\"></script>"), page.body());
        assertFalse(page.body().contains("https://"), "no CDN: the page works offline");
        HttpResponse<String> js = get("/ui/app.js");
        assertEquals(200, js.statusCode());
        assertEquals(
                "text/javascript; charset=utf-8",
                js.headers().firstValue("Content-Type").orElseThrow());
        assertFalse(js.body().contains("https://"), "no CDN");
        assertEquals(200, get("/ui/app.css").statusCode());
        assertEquals(200, get("/ui/favicon.svg").statusCode());
        assertEquals(200, get("/ui/common.js").statusCode());
        assertEquals(200, get("/ui/about.js").statusCode());
        var picture = get("/ui/legionnaire.png");
        assertEquals(200, picture.statusCode());
        assertEquals("image/png", picture.headers().firstValue("Content-Type").orElseThrow());
        var about = get("/api/observatory/about");
        assertEquals(200, about.statusCode());
        assertEquals("no-store", about.headers().firstValue("Cache-Control").orElseThrow());
        assertTrue(about.body().contains("\"java\":\"" + Runtime.version()), about.body());
        assertEquals(405, send("POST", "/api/observatory/about").statusCode());
        assertEquals(404, get("/api/observatory/about/more").statusCode());
        assertEquals(200, get("/ui/network.js").statusCode());
        assertEquals(200, get("/ui/flow.js").statusCode());
        assertEquals(200, get("/ui/observatory.js").statusCode());
        assertTrue(page.body().contains("href=\"#members\""));
        assertEquals(200, get("/ui/cp.js").statusCode());
        var cp = get("/api/observatory/cp");
        assertEquals(200, cp.statusCode());
        assertEquals("no-store", cp.headers().firstValue("Cache-Control").orElseThrow());
        assertTrue(cp.body().contains("\"clusterScope\":false"));
        assertEquals(405, send("POST", "/api/observatory/cp").statusCode());
        assertEquals(404, get("/api/observatory/cp/more").statusCode());
        assertEquals(200, get("/ui/observatory.css").statusCode());
        assertEquals(200, get("/ui/theme.css").statusCode());
        assertEquals(200, get("/ui/icons.css").statusCode());
        assertEquals(404, get("/ui/missing.js").statusCode());
        assertEquals(404, get("/nothing-here").statusCode());
        assertEquals(405, send("POST", "/").statusCode());
    }

    @Test
    void aClusterWithoutWorkflowsHasAnEmptyList() throws Exception {
        var reply = get("/api/observatory/workflows");
        assertEquals(200, reply.statusCode());
        assertEquals("{\"total\":0,\"workflows\":[]}", reply.body());
        assertEquals(404, get("/api/observatory/workflows?id=close").statusCode());
    }

    @Test
    void observesRemoteTasksWithoutValuesOrFailureMessages() throws Exception {
        String path = "/api/observatory/compute";
        assertEquals(
                "private-value",
                writer.executor()
                        .submitToMember(writer.localMember(), c -> "private-value")
                        .get(10, TimeUnit.SECONDS));
        var failed = writer.executor().submitToMember(writer.localMember(), c -> {
            throw new IllegalArgumentException("private-failure");
        });
        assertThrows(java.util.concurrent.ExecutionException.class, () -> failed.get(10, TimeUnit.SECONDS));
        var reply = get(path);
        assertEquals(200, reply.statusCode());
        assertEquals("no-store", reply.headers().firstValue("Cache-Control").orElseThrow());
        String body = reply.body();
        assertTrue(body.contains(writer.localMember().uuid()), body);
        assertTrue(body.contains("\"total\":2"), body);
        assertTrue(body.contains("\"state\":\"FAILED\""), body);
        assertTrue(body.contains("java.lang.IllegalArgumentException"), body);
        assertTrue(body.contains("\"cpuNanos\":null"), body);
        assertTrue(body.contains("\"allocatedBytes\":null"), body);
        assertFalse(body.contains("private-"), body);
        assertEquals(405, send("POST", path).statusCode());
        assertEquals(400, get(path + "?member=http://example.invalid").statusCode());
        assertEquals(404, get(path + "/extra").statusCode());
        assertEquals(200, get("/ui/compute-monitor.js").statusCode());
        assertEquals(200, get("/ui/durable-batches.js").statusCode());
        assertEquals(200, get("/ui/workflow-file.js").statusCode());
        assertEquals(200, get("/ui/workflow-monitor.js").statusCode());
        assertEquals(200, get("/ui/stream-monitor.js").statusCode());
        assertTrue(get(StreamsApi.PATH).body().contains("\"local\":null"));
    }

    @Test
    void readsOnlyAnIdentifiedCurrentMembersJvm() throws Exception {
        var peer = served.info().members().stream()
                .filter(m -> !m.local())
                .findFirst()
                .orElseThrow();
        String path = "/api/observatory/jvm?member=" + peer.member().uuid() + "&generation=";
        var reply = get(path + peer.generation());
        assertEquals(200, reply.statusCode());
        assertTrue(reply.body().contains(peer.member().uuid()));
        assertTrue(reply.body().contains("javaVersion") && reply.body().contains("sampledAt"));
        assertEquals(503, get(path + (peer.generation() + 1)).statusCode());
        assertEquals(405, send("POST", path + peer.generation()).statusCode());
        assertEquals(400, get(path + "1&url=http://elsewhere").statusCode());
    }

    @Test
    void passiveLinkChecksBothGenerationsAndReturnsPayloadCounters() throws Exception {
        var local = served.info().members().stream()
                .filter(m -> m.local())
                .findFirst()
                .orElseThrow();
        var remote = served.info().members().stream()
                .filter(m -> !m.local())
                .findFirst()
                .orElseThrow();
        served.probe(writer.localMember()).join();
        writer.probe(served.localMember()).join();
        String path = NetworkProbe.LINK + "?from=" + local.member().uuid() + "&fg=" + local.generation() + "&to="
                + remote.member().uuid() + "&tg=";
        var response = get(path + remote.generation());
        assertEquals(200, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
        String body = response.body();
        assertTrue(body.contains("\"forward\":{") && body.contains("\"reverse\":{"), body);
        assertTrue(Pattern.compile("\"sent\":[1-9]").matcher(body).find(), body);
        assertTrue(Pattern.compile("\"received\":[1-9]").matcher(body).find(), body);
        assertEquals(
                "{\"forward\":null,\"reverse\":null}",
                get(path + (remote.generation() + 1)).body());
        assertEquals(400, get(path + "1&host=localhost").statusCode());
        assertEquals(405, send("POST", path + remote.generation()).statusCode());
    }

    @Test
    void onlyAnExplicitRoundToCurrentRemoteIdsIsAccepted() throws Exception {
        String path = "/api/network?peers=";
        String id = writer.localMember().uuid();
        assertEquals(405, get(path + id).statusCode());
        assertEquals(404, send("POST", "/api/network/extra").statusCode());
        assertEquals(400, send("POST", "/api/network").statusCode());
        for (String invalid : List.of(
                "",
                served.localMember().uuid(),
                "127.0.0.1:1234",
                id + ",missing",
                id + "," + id,
                "a,b,c,d,e,f,g,h,i",
                id + "&host=localhost")) {
            assertEquals(400, send("POST", path + invalid).statusCode(), invalid);
        }
        var foreign = HttpRequest.newBuilder(URI.create(api.url() + "api/network?peers=" + id))
                .header("Origin", "https://foreign.invalid")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        assertEquals(
                403, CLIENT.send(foreign, HttpResponse.BodyHandlers.ofString()).statusCode());
        var response = send("POST", path + id);
        assertEquals(200, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
        var body = response.body();
        assertTrue(body.contains("\"localMember\":\"" + served.localMember().uuid() + "\""), body);
        assertTrue(body.contains("\"uuid\":\"" + id + "\""), body);
        assertTrue(body.contains("\"status\":\"REACHABLE\",\"elapsedMicros\":"), body);
    }

    @Test
    void writingAnInvalidRequestResponseDoesNotKeepTheProbeBusy() throws Exception {
        var probe = new NetworkProbe(served);
        var writing = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(NetworkProbe.PATH, exchange -> {
            if (exchange.getRequestURI().getRawQuery() == null) {
                // Hold the first error response open while the next request reaches the same handler.
                exchange.setStreams(null, new FilterOutputStream(exchange.getResponseBody()) {
                    @Override
                    public void write(byte[] bytes, int offset, int length) throws IOException {
                        writing.countDown();
                        try {
                            if (!resume.await(10, TimeUnit.SECONDS)) throw new IOException("Response not released");
                        } catch (InterruptedException stopped) {
                            Thread.currentThread().interrupt();
                            throw new IOException(stopped);
                        }
                        out.write(bytes, offset, length);
                    }
                });
            }
            probe.handle(exchange);
        });
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            server.setExecutor(executor);
            server.start();
            try {
                String url = "http://127.0.0.1:" + server.getAddress().getPort() + NetworkProbe.PATH;
                var post = HttpRequest.newBuilder()
                        .timeout(Duration.ofSeconds(10))
                        .POST(HttpRequest.BodyPublishers.noBody());
                var first = CLIENT.sendAsync(post.uri(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
                try {
                    assertTrue(writing.await(5, TimeUnit.SECONDS));
                    var duplicate = post.uri(URI.create(url + "?peers=a,a")).build();
                    assertEquals(
                            400,
                            CLIENT.send(duplicate, HttpResponse.BodyHandlers.ofString())
                                    .statusCode());
                } finally {
                    resume.countDown();
                }
                assertEquals(400, first.get(5, TimeUnit.SECONDS).statusCode());
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void legioUiFalseTurnsThePageOffButKeepsTheJsonApi() throws Exception {
        assertTrue(LegioServer.webUi(null));
        assertTrue(LegioServer.webUi("true"));
        assertFalse(LegioServer.webUi("false"));
        assertFalse(LegioServer.webUi(" FALSE "));
        IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> LegioServer.webUi("no"));
        assertTrue(refused.getMessage().contains("LEGIO_UI"), refused.getMessage());
        HttpApi off = HttpApi.start(served, 0, false, false);
        try {
            HttpResponse<String> page = get(off, "/");
            assertEquals(404, page.statusCode());
            assertTrue(page.body().contains("LEGIO_UI=false"), page.body());
            assertEquals(404, get(off, "/api/observatory").statusCode());
            assertEquals(404, get(off, "/api/observatory/compute").statusCode());
            assertEquals(404, get(off, "/api/observatory/jvm").statusCode());
            assertEquals(404, get(off, "/api/observatory/workflows").statusCode());
            assertEquals(404, get(off, StreamsApi.PATH).statusCode());
            assertEquals(404, get(off, "/api/observatory/cp").statusCode());
            assertEquals(404, get(off, "/ui/app.js").statusCode());
            assertEquals(200, get(off, "/api/maps").statusCode());
            assertEquals(200, get(off, "/metrics").statusCode());
            assertEquals(200, get(off, "/info").statusCode());
        } finally {
            off.stop();
        }
    }

    @Test
    void mapsAreListedWithTheirCountsAndSystemMapsAreMarked() throws Exception {
        HttpResponse<String> res = get("/api/maps");
        assertEquals(200, res.statusCode());
        assertEquals(
                "application/json; charset=utf-8",
                res.headers().firstValue("Content-Type").orElseThrow());
        String body = res.body().strip();
        assertTrue(body.startsWith("{\"complete\":true,\"maps\":["), body);
        assertTrue(body.contains("{\"name\":\"orders\",\"entries\":120,\"bytes\":"), body);
        assertTrue(body.contains("{\"name\":\"secrets\",\"entries\":1,"), body);
        assertTrue(body.contains("\"name\":\"__legio.binary:files/docs/meta\""), body);
        assertTrue(
                body.matches(
                        ".*\"name\":\"__legio\\.binary:files/docs/meta\",\"entries\":\\d+,\"bytes\":\\d+,\"system\":true.*"),
                body);
        assertTrue(body.matches(".*\"name\":\"orders\",\"entries\":120,\"bytes\":\\d+,\"system\":false.*"), body);

        String stats = get("/api/maps/orders").body();
        assertTrue(stats.startsWith("{\"name\":\"orders\",\"stats\":{\"entries\":120,\"backupEntries\":120,"), stats);
        assertTrue(stats.contains("\"hitRatio\":"), stats);
        assertTrue(
                stats.contains(
                        "\"evictions\":0,\"processorRuns\":0,\"events\":0,\"listeners\":0,\"pendingStoreWrites\":0}}"),
                stats);
    }

    /** The keys of a page, as their text. */
    private static List<String> keys(String page) {
        List<String> keys = new ArrayList<>();
        Matcher m = Pattern.compile("\"key\":\"((?:[^\"\\\\]|\\\\.)*)\"").matcher(page);
        while (m.find()) keys.add(m.group(1));
        return keys;
    }

    /** The cursor of the page after this one; {@code null} after the last. */
    private static String next(String page) {
        Matcher m = Pattern.compile("\"next\":(null|\"([^\"]*)\")").matcher(page);
        assertTrue(m.find(), page);
        return m.group(2);
    }

    @Test
    void completionIncludesOnlyUserMapsWithPrintableNames() throws Exception {
        writer.memberMap("été + 2026").put("k", "v");
        writer.memberMap("first\nsecond").put("k", "v");
        writer.memberMap("a\033[2J").put("k", "v");
        HttpResponse<String> names = get("/api/maps?format=names");
        assertEquals(200, names.statusCode());
        assertEquals(
                "text/plain; charset=utf-8",
                names.headers().firstValue("Content-Type").orElseThrow());
        assertEquals("numbers\norders\nsecrets\nété + 2026\n", names.body());
    }

    @Test
    void entriesArePagedSortedAndFilteredWithValuesAsText() throws Exception {
        String first = get("/api/maps/orders/entries").body();
        assertTrue(
                first.startsWith("{\"name\":\"orders\",\"total\":120,\"matched\":120,\"offset\":0,\"limit\":50,"
                        + "\"encrypted\":false,\"next\":\""),
                first);
        assertEquals(50, count(first, "\"key\":"));
        assertTrue(first.contains("\"value\":\"WebConsoleTest.Order[id="), first);
        List<String> firstKeys = keys(first);
        assertEquals(firstKeys.stream().sorted().toList(), firstKeys, "sorted within the page");

        // offsets and cursors walk the same pages: every key once
        Set<String> seen = new HashSet<>();
        String cursor = null;
        for (int offset = 0; offset < 120; offset += 50) {
            String page = get("/api/maps/orders/entries?offset=" + offset + "&limit=50")
                    .body();
            assertTrue(page.contains("\"offset\":" + offset + ",\"limit\":50"), page);
            String byCursor = get("/api/maps/orders/entries?limit=50" + (cursor == null ? "" : "&cursor=" + cursor))
                    .body();
            assertEquals(keys(page), keys(byCursor), "page at " + offset);
            for (String key : keys(page)) {
                assertTrue(seen.add(key), "seen twice: " + key);
            }
            cursor = next(byCursor);
        }
        assertEquals(120, seen.size());
        assertNull(cursor, "no page after the last one");
        assertEquals(
                20, count(get("/api/maps/orders/entries?offset=100&limit=50").body(), "\"key\":"));

        String filtered = get("/api/maps/orders/entries?q=ord-11&limit=5").body();
        assertTrue(filtered.contains("\"total\":120,\"matched\":null,\"offset\":0,\"limit\":5"), filtered);
        assertEquals(5, count(filtered, "\"key\":"));
        String rest = get("/api/maps/orders/entries?q=ord-11&limit=50&offset=5").body();
        assertTrue(rest.contains("\"matched\":10,"), "the end of the map was reached: " + rest);
        assertEquals(5, count(rest, "\"key\":"));

        String beyond = get("/api/maps/orders/entries?q=ord-11&offset=999").body();
        assertTrue(beyond.contains("\"matched\":10,"), beyond);
        assertEquals(0, count(beyond, "\"key\":"));
        String missing =
                get("/api/maps/orders/entries?q=missing&offset=2147483647").body();
        assertTrue(missing.contains("\"matched\":0,"), missing);
        String resumed = get("/api/maps/orders/entries?q=ord-11&cursor=" + next(filtered))
                .body();
        assertNull(next(resumed));
        assertEquals(5, count(resumed, "\"key\":"));
        assertTrue(resumed.contains("\"matched\":null,"), resumed);

        String clamped = get("/api/maps/orders/entries?limit=100000").body();
        assertTrue(clamped.contains("\"limit\":" + MapsApi.MAX_LIMIT), clamped);
        assertEquals(400, get("/api/maps/orders/entries?offset=abc").statusCode());
        assertTrue(get("/api/maps/no-such-map/entries").body().contains("\"total\":0"));
    }

    @Test
    void oneKeyIsReadByItsTypeOr404() throws Exception {
        HttpResponse<String> found = get("/api/maps/orders/entry?key=ORD-042");
        assertEquals(200, found.statusCode());
        assertTrue(found.body().contains("\"value\":\"WebConsoleTest.Order[id=42, city=\\\"Lyon\\\"]\""), found.body());
        assertEquals(200, get("/api/maps/numbers/entry?key=7&type=long").statusCode());
        assertEquals(404, get("/api/maps/numbers/entry?key=7").statusCode(), "the String \"7\" is another key");
        HttpResponse<String> missing = get("/api/maps/orders/entry?key=nope");
        assertEquals(404, missing.statusCode());
        assertTrue(missing.body().startsWith("{\"error\":"), missing.body());
        assertEquals(400, get("/api/maps/numbers/entry?key=x&type=long").statusCode());
        assertEquals(400, get("/api/maps/numbers/entry?key=7&type=float").statusCode());
        assertEquals(400, get("/api/maps/numbers/entry").statusCode());
        assertEquals(405, send("DELETE", "/api/maps/orders/entry?key=ORD-042").statusCode());
        assertEquals(404, get("/api/maps/orders/unknown").statusCode());
    }

    @Test
    void anEncryptedMapIsShownAsSuchWithoutFailing() throws Exception {
        HttpResponse<String> res = get("/api/maps/secrets/entries");
        assertEquals(200, res.statusCode(), res.body());
        String body = res.body();
        assertTrue(
                body.contains("\"total\":1,\"matched\":1,\"offset\":0,\"limit\":50,\"encrypted\":true,\"next\":null"),
                body);
        assertTrue(body.contains("\"value\":\"\",\"keyBytes\":32,"), body);
        assertTrue(body.contains("\"encrypted\":true,\"error\":null,\"truncated\":false}"), body);
        assertFalse(body.contains("very secret") || body.contains("api-token"), body);
        assertEquals(404, get("/api/maps/secrets/entry?key=api-token").statusCode(), "stored under its HMAC");
    }

    @Test
    void fileTreesAreListedAndFilesDownloaded() throws Exception {
        assertEquals("{\"trees\":[\"docs\"]}", get("/api/files").body().strip());

        String root = get("/api/files/docs").body();
        assertTrue(
                root.startsWith("{\"tree\":\"docs\",\"path\":\"\",\"entries\":[{\"name\":\"rapports\","
                        + "\"path\":\"rapports\",\"directory\":true,\"size\":0,\"modified\":\""),
                root);
        assertTrue(
                root.contains(
                        "{\"name\":\"lisez-moi.txt\",\"path\":\"lisez-moi.txt\",\"directory\":false," + "\"size\":7,"),
                root);

        String dir = get("/api/files/docs?path=/rapports/2026/").body();
        assertTrue(dir.contains("\"path\":\"rapports/2026\""), dir);
        assertTrue(
                dir.contains("\"name\":\"bilan été.bin\",\"path\":\"rapports/2026/bilan été.bin\","
                        + "\"directory\":false,\"size\":300000"),
                dir);

        HttpResponse<byte[]> file = CLIENT.send(
                request("GET", api, "/api/files/docs/download?path=rapports/2026/bilan%20%C3%A9t%C3%A9.bin"),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, file.statusCode());
        assertArrayEquals(report, file.body());
        assertEquals(
                "attachment; filename*=UTF-8''bilan%20%C3%A9t%C3%A9.bin",
                file.headers().firstValue("Content-Disposition").orElseThrow());

        assertEquals(404, get("/api/files/docs?path=absent").statusCode());
        assertEquals(404, get("/api/files/docs/download?path=absent.bin").statusCode());
        assertEquals(400, get("/api/files/docs/download?path=rapports").statusCode());
        assertEquals(400, get("/api/files/docs?path=lisez-moi.txt").statusCode());
        assertEquals(
                405, send("PUT", "/api/files/docs/download?path=lisez-moi.txt").statusCode());
    }

    @Test
    void blockStatisticsOfATreeAndOfEachMember() throws Exception {
        // Three files, two of them identical: 3 block positions, 2 blocks stored, 1 shared.
        assertEquals(
                "{\"tree\":\"docs\",\"stats\":{\"fileBlocks\":3,\"storedBlocks\":2,\"sharedBlocks\":1,"
                        + "\"pendingGenerations\":0,\"deduplicationRatio\":1.5}}",
                get("/api/files/docs/stats").body().strip());
        assertEquals(405, send("POST", "/api/files/docs/stats").statusCode());

        // Each stored block is on both members (one backup): 4 block copies in all, on /info.
        Pattern blocks = Pattern.compile("\"blocks\":(\\d+),\"blockBytes\":(\\d+)");
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        long count;
        long size;
        do {
            Matcher m = blocks.matcher(get("/info").body());
            count = 0;
            size = 0;
            while (m.find()) {
                count += Long.parseLong(m.group(1));
                size += Long.parseLong(m.group(2));
            }
        } while (count != 4 && System.nanoTime() < deadline && sleep());
        assertEquals(4, count, "block copies over the two members");
        assertTrue(size > 2 * report.length, "blocks of the report and of the text file, " + size + " bytes");
        String js = get("/ui/app.js").body() + get("/ui/common.js").body();
        assertTrue(js.contains("/stats`") && js.contains("storage.blocks"), "the console shows both");
        // No map kept off-heap on these members: their native memory is null, and the card is left out.
        assertTrue(get("/info").body().contains("\"offHeap\":null"));
        assertTrue(js.contains("storage.offHeap") && js.contains("Hors tas"));
    }

    @Test
    void theJsonWriterPlacesCommasAndEscapes() {
        assertEquals(
                "{\"a\":1,\"b\":[true,null,\"x\"],\"c\":{},\"d\":[],\"e\":null}",
                new Json()
                        .object()
                        .field("a", 1)
                        .name("b")
                        .array()
                        .value(true)
                        .nullValue()
                        .value("x")
                        .end()
                        .name("c")
                        .object()
                        .end()
                        .name("d")
                        .array()
                        .end()
                        .field("e", (String) null)
                        .end()
                        .toString());
        assertEquals(
                "[0.5,null]",
                new Json().array().value(0.5).value(Double.NaN).end().toString());
    }

    @Test
    void timingsCoverReadsWritesAndMapErrorsButNotInvalidRoutes() throws Exception {
        try (HttpApi on = HttpApi.local(served)) {
            String key = "/maps/metrics/key";
            String v1 = "/v1/maps/metrics/entries/key";
            assertEquals(
                    201,
                    CLIENT.send(request("PUT", on, key), HttpResponse.BodyHandlers.ofString())
                            .statusCode());
            assertEquals(
                    200,
                    CLIENT.send(request("PUT", on, v1), HttpResponse.BodyHandlers.ofString())
                            .statusCode());
            assertEquals(200, get(on, v1).statusCode());
            assertEquals(409, get(on, "/v1/maps/orders/entries/ORD-042").statusCode());
            assertEquals(
                    200,
                    CLIENT.send(request("DELETE", on, key), HttpResponse.BodyHandlers.ofString())
                            .statusCode());
            assertEquals(
                    404,
                    CLIENT.send(request("DELETE", on, v1), HttpResponse.BodyHandlers.ofString())
                            .statusCode());
            assertEquals(404, get(on, "/v1/unknown").statusCode());
            assertEquals(200, get(on, "/maps/metrics").statusCode());
            String json = get(on, "/api/observatory").body();
            assertTrue(json.contains("\"read\":{\"count\":2,\"errors\":1"), json);
            assertTrue(json.contains("\"write\":{\"count\":4,\"errors\":0"), json);
            assertTrue(json.contains("\"samples\":4"), json);
            assertFalse(json.contains("ORD-042") || json.contains("orders") || json.contains("metrics"), json);
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static LegioConfig.Builder node(String cluster, int port, int[] seeds) {
        LegioConfig.Builder b = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        for (int seed : seeds) {
            b.seeds("127.0.0.1:" + seed);
        }
        return b;
    }

    /** Waits a little between two polls; always true. */
    private static boolean sleep() throws InterruptedException {
        Thread.sleep(20);
        return true;
    }

    private static HttpResponse<String> get(String path) throws Exception {
        return get(api, path);
    }

    private static HttpResponse<String> get(HttpApi on, String path) throws Exception {
        return CLIENT.send(request("GET", on, path), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> send(String method, String path) throws Exception {
        return CLIENT.send(request(method, api, path), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpRequest request(String method, HttpApi on, String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + on.port() + path))
                .method(method, HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(30))
                .build();
    }

    private static int count(String text, String needle) {
        Matcher m = Pattern.compile(Pattern.quote(needle)).matcher(text);
        int n = 0;
        while (m.find()) {
            n++;
        }
        return n;
    }

    private static void await(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("cluster not formed");
            }
            Thread.sleep(20);
        }
    }
}
