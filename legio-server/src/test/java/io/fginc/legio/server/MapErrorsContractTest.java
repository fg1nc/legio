package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.MapStore;
import io.fginc.legio.spi.Serializer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The errors of {@code /v1/}, {@code /map-ops/}, {@code /maps/} and {@code /replicated/} are the codes of the
 * published contract, and tell a write that may have been applied from one that was not.
 */
@Timeout(60)
class MapErrorsContractTest {
    private static final String OPERATOR = "operator-of-the-maps", READER = "reader-of-the-maps";
    private static final String UNKNOWN = "unknown_outcome", REFUSED = "unavailable";
    private static final String[] QUORUM = {"X-Legio-Consistency", "QUORUM"};

    private static final CountDownLatch answered = new CountDownLatch(1);
    private static final HttpClient http = HttpClient.newHttpClient();
    private static LegioNode entry;
    private static LegioNode owner;
    private static HttpApi api;
    private static Nuntius client;

    /** A database that answers no write before the end of the tests. */
    private static final MapStore<String, String> STUCK = new MapStore<>() {
        @Override
        public String load(String key) {
            return null;
        }

        @Override
        public void store(String key, String value) throws InterruptedException {
            answered.await();
        }

        @Override
        public void delete(String key) throws InterruptedException {
            answered.await();
        }
    };

    /** The built-in format, which fails on one key like a defect of the server would. */
    private static final Serializer DEFECTIVE = new Serializer() {
        private final Serializer real = new DefaultSerializer(List.of(), Map.of(), false);

        @Override
        public byte[] toBytes(Object value) {
            if ("defect".equals(value)) throw new IllegalStateException("defect");
            return real.toBytes(value);
        }

        @Override
        public Object fromBytes(byte[] bytes) {
            return real.fromBytes(bytes);
        }
    };

    private static LegioNode start(String cluster, int[] ports, int index, long offHeapBytes) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .seeds("127.0.0.1:" + ports[0])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .callTimeout(Duration.ofSeconds(1))
                .offHeapMaxBytes(offHeapBytes)
                .serializer(DEFECTIVE)
                .map(
                        "stuck",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(STUCK).build())
                                .build())
                .map("split", MapConfig.builder().minClusterSize(3).build())
                .map(
                        "crowded",
                        MapConfig.builder().storage(MapConfig.Storage.OFF_HEAP).build())
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        entry = start(cluster, ports, 0, Long.MAX_VALUE);
        owner = start(cluster, ports, 1, 1 << 19);
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (keyOf(owner, "stuck") == null || keyOf(entry, "crowded") == null) {
            if (System.nanoTime() > end) fail("Timed out");
            Thread.sleep(20);
        }
        api = HttpApi.local(
                entry,
                HttpSecurity.fromEnvironment(
                        Map.of("LEGIO_HTTP_TOKEN", OPERATOR, "LEGIO_HTTP_CLIENTS", "reader:" + READER + ":read=m")),
                false);
        client = Nuntius.connect(URI.create("http://127.0.0.1:" + api.port()), OPERATOR);
    }

    @AfterAll
    static void close() {
        answered.countDown();
        if (client != null) client.close();
        http.close();
        if (api != null) api.close();
        if (owner != null) owner.close();
        if (entry != null) entry.close();
    }

    /** A key whose primary is this member, or null while there is none. */
    private static String keyOf(LegioNode member, String map) throws Exception {
        String uuid = member.localMember().uuid();
        for (int i = 0; i < 1_000; i++) {
            if (uuid.equals(entry.observe().route(map, "k" + i).ownerUuid())) return "k" + i;
        }
        return null;
    }

    private static HttpResponse<String> send(String token, String route, String body, String... headers)
            throws Exception {
        String[] parts = route.split(" ");
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + parts[1]))
                .header("Authorization", "Bearer " + token)
                .method(parts[0], HttpRequest.BodyPublishers.ofString(body));
        if (headers.length > 0) request.headers(headers);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static final Set<String> emitted = new TreeSet<>();

    private static void expect(int status, String code, String route, String body, String... headers) throws Exception {
        expect(OPERATOR, status, code, route, body, headers);
    }

    private static void expect(String token, int status, String code, String route, String body, String... headers)
            throws Exception {
        var response = send(token, route, body, headers);
        assertEquals(status + " {\"error\":\"" + code + "\"}\n", response.statusCode() + " " + response.body(), route);
        emitted.add(code);
    }

    @Test
    void everyErrorIsACodeOfTheContract() throws Exception {
        entry.memberMap("numbers").put("n", 42);
        entry.memberReplicatedMap("numbers").put("n", 42);
        String big = "x".repeat(ClientApi.MAX_BYTES + 1);
        for (String bad : List.of(
                "PUT /v1/maps/m/entries/%00",
                "PUT /map-ops/m/setTtl/k",
                "POST /map-ops/m/page?limit=0",
                "POST /map-ops/m/loadKeys",
                "PUT /maps/m/k?ttl=soon",
                "PUT /replicated/%20/entries/k")) expect(400, "invalid_request", bad, "");
        for (String write : List.of(
                "PUT /v1/maps/m/entries/k",
                "PUT /map-ops/m/replace/k",
                "PUT /maps/m/k",
                "PUT /replicated/m/entries/k")) {
            expect(READER, 403, "Forbidden", write, "v");
            expect(413, "value_too_large", write, big);
        }
        expect(READER, 403, "Forbidden", "POST /map-ops/m/removeAllWhere", "*");
        for (String unknown : List.of("GET /v1/maps/m", "GET /map-ops/m", "GET /replicated/m"))
            expect(404, "unknown_resource", unknown, "");
        for (String other : List.of(
                "POST /v1/maps/m/entries/k",
                "POST /map-ops/m/evictAll",
                "POST /map-ops/m/evict/k",
                "POST /maps/m/k",
                "POST /replicated/m/entries/k",
                "DELETE /replicated/m/evictAll",
                "PUT /replicated/m/setTtl/k")) expect(405, "method_not_allowed", other, "");
        for (String typed : List.of(
                "GET /v1/maps/numbers/entries/n",
                "PUT /map-ops/numbers/replace/n",
                "POST /map-ops/numbers/removeAllWhere",
                "GET /maps/numbers/n",
                "GET /replicated/numbers/entries/n")) expect(409, "not_a_string", typed, "*");
        expect(413, "request_too_large", "POST /map-ops/m/putAll", "x".repeat((4 << 20) + 1));
        String longKey = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString("k".repeat(HttpKeyLimit.DEFAULT_BYTES + 1).getBytes());
        expect(414, "key_too_large", "POST /map-ops/m/putAll", longKey + ":");
        expect(503, UNKNOWN, "POST /map-ops/split/putAll", "aw:dg");
        expect(503, REFUSED, "PUT /map-ops/split/putIfAbsent/k", "v");
        for (String defect : List.of(
                "PUT /v1/maps/m/entries/defect",
                "PUT /map-ops/m/replace/defect",
                "PUT /maps/m/defect",
                "PUT /replicated/m/entries/defect")) expect(500, "internal_error", defect, "v");

        var codes = OpenApi.object("components", "schemas", "MapError", "properties", "error");
        assertEquals(emitted, new TreeSet<>((List<?>) codes.get("enum")));
    }

    @Test
    void aWriteThatMayHaveBeenAppliedIsNotARefusal() throws Exception {
        String key = keyOf(owner, "stuck");
        // The primary has the write and its answer never comes.
        for (String write :
                List.of("PUT /v1/maps/stuck/entries/", "PUT /map-ops/stuck/putIfAbsent/", "PUT /maps/stuck/"))
            expect(503, UNKNOWN, write + key, "v");
        var map = client.map("stuck");
        assertThrows(UnknownOutcomeException.class, () -> map.put(key, "v"));
        assertThrows(UnknownOutcomeException.class, () -> map.putIfAbsent(key, "v"));
    }

    @Test
    void aWriteThatOnlyItsPrimaryTookIsNotARefusal() throws Exception {
        String key = keyOf(entry, "crowded");
        String value = "x".repeat(ClientApi.MAX_BYTES); // more than the backup has room for
        for (String write :
                List.of("PUT /v1/maps/crowded/entries/", "PUT /map-ops/crowded/replace/", "PUT /maps/crowded/"))
            expect(503, UNKNOWN, write + key, value, QUORUM);
        assertEquals(value, entry.map("crowded").get(key));
    }

    @Test
    void aRefusedWriteIsCertain() throws Exception {
        for (String write :
                List.of("PUT /v1/maps/split/entries/k", "PUT /map-ops/split/putIfAbsent/k", "PUT /maps/split/k"))
            expect(503, REFUSED, write, "v");
        var map = client.map("split");
        for (var refused : List.of(
                assertThrows(LegioException.class, () -> map.put("k", "v")),
                assertThrows(LegioException.class, () -> map.putIfAbsent("k", "v")))) {
            assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
        }
        // Of several entries, some may be written: nothing tells them apart.
        assertThrows(UnknownOutcomeException.class, () -> map.putAll(Map.of("k", "v")));
    }
}
