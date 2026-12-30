package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** What {@link LegioMultiMap} promises, played the same way on a data member, a lite member and the client. */
@Timeout(120)
class MultiMapContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-multimap-123456";
    private static final String READER = "reader-multimap-12345678";
    private static final String WRITER = "writer-multimap-12345678";

    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of(
            "LEGIO_HTTP_TOKEN",
            OPERATOR,
            "LEGIO_HTTP_CLIENTS",
            "reader:" + READER + ":read=orders\nwriter:" + WRITER + ":rw=orders"));

    private static final HttpClient http = HttpClient.newHttpClient();
    private static final String cluster = UUID.randomUUID().toString();
    private static int[] ports;
    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    private static LegioNode start(int index, boolean liteMember) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .seeds("127.0.0.1:" + ports[0])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .liteMember(liteMember)
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        ports = TestPorts.free(4);
        first = start(0, false);
        second = start(1, false);
        lite = start(2, true);
        awaitMembers(3);
        firstApi = HttpApi.local(first, SECURITY, false);
        secondApi = HttpApi.local(second, SECURITY, false);
        client = Nuntius.connect(uri(firstApi), OPERATOR);
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), OPERATOR);
    }

    @AfterAll
    static void close() {
        for (AutoCloseable open :
                new AutoCloseable[] {http, failover, client, secondApi, firstApi, lite, second, first}) {
            try {
                if (open != null) open.close();
            } catch (Exception ignored) {
                // the others still have to be closed
            }
        }
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
    }

    private static void awaitMembers(int count) throws InterruptedException {
        await(() ->
                List.of(first, second, lite).stream().allMatch(n -> n.members().size() == count && n.isReady()));
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    private static Legio legio(Mode mode) {
        return switch (mode) {
            case MEMBER -> first;
            case LITE -> lite;
            case CLIENT -> client;
            case CLIENT_WITH_FAILOVER -> failover;
        };
    }

    /** A multimap no other test uses. */
    private static String name() {
        return "contract-" + UUID.randomUUID();
    }

    @ParameterizedTest
    @EnumSource
    void aKeyKeepsItsDistinctValuesInOrder(Mode mode) {
        var orders = legio(mode).multiMap(name());
        assertEquals(List.of(), orders.values("k"));
        assertEquals(0, orders.count("k"));
        assertTrue(orders.add("k", "b"));
        assertTrue(orders.add("k", ""));
        assertTrue(orders.add("k", "a\r\n\u0000東京"));
        assertFalse(orders.add("k", "b"), "already there: it keeps its place");
        var expected = List.of("b", "", "a\r\n\u0000東京");
        assertEquals(expected, orders.values("k"));
        assertEquals(expected, second.multiMap(orders.name()).values("k"));
        assertEquals(expected, client.multiMap(orders.name()).values("k"));
        assertEquals(3, orders.count("k"));
        assertEquals(0, orders.count("other"));
        assertTrue(orders.remove("k", "b"));
        assertFalse(orders.remove("k", "b"));
        assertTrue(orders.add("k", "b"));
        assertEquals(List.of("", "a\r\n\u0000東京", "b"), orders.values("k"));
        assertEquals(List.of("", "a\r\n\u0000東京", "b"), orders.removeAll("k"));
        assertEquals(List.of(), orders.removeAll("k"));
        assertEquals(0, orders.count("k"));
    }

    private static long entries() {
        return first.clusterInfo().join().maps().stream()
                .filter(map -> map.name().endsWith("/multimaps"))
                .mapToLong(map -> map.entries())
                .sum();
    }

    @ParameterizedTest
    @EnumSource
    void theLastValueTakesTheKeyWithIt(Mode mode) {
        var orders = legio(mode).multiMap(name());
        long before = entries();
        orders.add("k", "a");
        orders.add("k", "b");
        assertEquals(before + 1, entries());
        assertTrue(orders.remove("k", "a"));
        assertTrue(orders.remove("k", "b"));
        assertEquals(before, entries(), "an empty key keeps nothing");
        assertEquals(List.of(), orders.values("k"));
        assertTrue(orders.add("k", "b"));
        orders.removeAll("k");
        assertEquals(before, entries());
    }

    @ParameterizedTest
    @EnumSource
    void twoWritersOnOneKeyLoseNothing(Mode mode) {
        String name = name();
        int count = 60;
        var won = new AtomicInteger();
        var writers = List.of(Map.entry("x", legio(mode)), Map.entry("y", (Legio) second)).stream()
                .map(writer -> CompletableFuture.runAsync(() -> {
                    var orders = writer.getValue().multiMap(name);
                    for (int i = 0; i < count; i++) {
                        assertTrue(orders.add("k", writer.getKey() + i));
                        if (orders.add("k", "shared" + i)) won.incrementAndGet();
                    }
                }))
                .toList();
        writers.forEach(CompletableFuture::join);
        assertEquals(count, won.get(), "each shared value was added by one writer only");
        var values = legio(mode).multiMap(name).values("k");
        assertEquals(3 * count, values.size());
        for (String writer : List.of("x", "y"))
            assertEquals(
                    IntStream.range(0, count).mapToObj(i -> writer + i).toList(),
                    values.stream().filter(v -> v.startsWith(writer)).toList());
    }

    @ParameterizedTest
    @EnumSource
    void aFullKeyRefusesAValueAndKeepsTheOthers(Mode mode) {
        var orders = legio(mode).multiMap(name());
        String half = "é".repeat(LegioMultiMap.MAX_BYTES / 4);
        assertTrue(orders.add("k", half));
        assertTrue(orders.add("k", "x".repeat(LegioMultiMap.MAX_BYTES / 2)));
        assertThrows(IllegalStateException.class, () -> orders.add("k", "one more"));
        assertFalse(orders.add("k", half), "already held: not a refusal");
        assertEquals(2, orders.count("k"));
        assertTrue(orders.add("other", "one more"));
        String oversized = "x".repeat(LegioMultiMap.MAX_BYTES + 1);
        assertThrows(IllegalStateException.class, () -> orders.add("empty", oversized));
        assertFalse(orders.remove("k", oversized));
        assertTrue(orders.remove("k", half));
        assertTrue(orders.add("k", "one more"));
        assertEquals(2, orders.count("k"));
    }

    @Test
    void aKeyHoldsAtMostTenThousandValues() {
        String name = name();
        var orders = first.multiMap(name);
        for (int i = 0; i < LegioMultiMap.MAX_VALUES; i++) orders.add("k", "v" + i);
        for (Mode mode : Mode.values()) {
            var full = legio(mode).multiMap(name);
            assertTrue(assertThrows(IllegalStateException.class, () -> full.add("k", "one more"))
                    .getMessage()
                    .contains("10000"));
            assertFalse(full.add("k", "v0"));
            assertEquals(LegioMultiMap.MAX_VALUES, full.count("k"));
            assertEquals(LegioMultiMap.MAX_VALUES, full.values("k").size());
        }
    }

    @ParameterizedTest
    @EnumSource
    void codecsGiveATypedView(Mode mode) {
        String name = name();
        LegioMultiMap<Integer, Long> typed = legio(mode).multiMap(name, Codec.INTEGER, Codec.LONG);
        assertEquals(name, typed.name());
        assertTrue(typed.add(-7, 42L));
        assertTrue(typed.add(-7, 1L));
        assertFalse(typed.add(-7, 42L));
        assertEquals(List.of(42L, 1L), typed.values(-7));
        assertEquals(List.of("42", "1"), second.multiMap(name).values("-7"));
        assertEquals(2, typed.count(-7));
        assertTrue(typed.remove(-7, 42L));
        assertEquals(List.of(1L), typed.removeAll(-7));
        // Another program wrote it in another way: remove(7, 5L) would miss it.
        second.multiMap(name).add("7", "+5");
        assertThrows(IllegalArgumentException.class, () -> typed.values(7));
    }

    @ParameterizedTest
    @EnumSource
    void invalidArgumentsNeverReachTheMultiMap(Mode mode) {
        var legio = legio(mode);
        for (String invalid : List.of("", " ", ".", "..", "a\nb", "__legio.files", "__legio.service-data:x/y"))
            assertThrows(IllegalArgumentException.class, () -> legio.multiMap(invalid), invalid);
        var orders = legio.multiMap(name());
        for (String invalid : List.of("", ".", "..", "a\u0007b", "\ud800")) {
            assertThrows(IllegalArgumentException.class, () -> orders.values(invalid));
            assertThrows(IllegalArgumentException.class, () -> orders.add(invalid, "v"));
            assertThrows(IllegalArgumentException.class, () -> orders.removeAll(invalid));
        }
        assertThrows(IllegalArgumentException.class, () -> orders.add("k", "\ud800"));
        assertThrows(NullPointerException.class, () -> orders.add("k", null));
        assertThrows(NullPointerException.class, () -> orders.remove("k", null));
        assertThrows(NullPointerException.class, () -> orders.values(null));
        assertEquals(0, orders.count("k"));
    }

    @ParameterizedTest
    @EnumSource
    void namesAndKeysNeverMix(Mode mode) {
        String name = name();
        var orders = legio(mode).multiMap(name);
        String odd = " a/b%2F+?&#é~* ";
        assertTrue(orders.add(odd, "odd"));
        assertTrue(legio(mode).multiMap(name + "a").add("b", "x"));
        assertTrue(orders.add("ab", "y"));
        assertEquals(List.of("odd"), second.multiMap(name).values(odd));
        assertEquals(List.of("x"), orders(name + "a").values("b"));
        assertEquals(List.of("y"), orders(name).values("ab"));
        // The map of the same name is another structure.
        assertNull(legio(mode).map(name).put("ab", "map"));
        assertEquals(List.of("y"), orders.values("ab"));
        assertTrue(legio(mode).capabilities().contains(Capabilities.MULTIMAP));
    }

    private static LegioMultiMap<String, String> orders(String name) {
        return second.multiMap(name);
    }

    @Test
    void aMemberThatJoinsThenLeavesKeepsTheValues() throws Exception {
        String name = name();
        var expected = List.of("a", "b", "c", "d");
        for (int k = 0; k < 50; k++) client.multiMap(name).add("k" + k, "a");
        try (var joining = start(3, false)) {
            for (int k = 0; k < 50; k++) lite.multiMap(name).add("k" + k, "b");
            awaitMembers(4);
            await(joining::isReady);
            for (int k = 0; k < 50; k++) joining.multiMap(name).add("k" + k, "c");
        }
        for (int k = 0; k < 50; k++) failover.multiMap(name).add("k" + k, "d");
        awaitMembers(3);
        for (int k = 0; k < 50; k++) {
            assertEquals(expected, first.multiMap(name).values("k" + k));
            assertEquals(expected, client.multiMap(name).values("k" + k));
        }
    }

    private static HttpResponse<String> send(String method, String path, String token, String body) throws Exception {
        var request = HttpRequest.newBuilder(uri(firstApi).resolve(path))
                .header("Authorization", "Bearer " + token)
                .method(
                        method,
                        body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void theRightsAreThoseOfTheNamedStructure() throws Exception {
        try (Legio reader = Nuntius.connect(uri(firstApi), READER);
                Legio writer = Nuntius.connect(uri(firstApi), WRITER)) {
            assertTrue(writer.multiMap("orders").add("k", "a"));
            assertEquals(List.of("a"), reader.multiMap("orders").values("k"));
            assertEquals(1, reader.multiMap("orders").count("k"));
            for (org.junit.jupiter.api.function.Executable refused : List.<org.junit.jupiter.api.function.Executable>of(
                    () -> reader.multiMap("orders").add("k", "b"),
                    () -> reader.multiMap("orders").remove("k", "a"),
                    () -> reader.multiMap("orders").removeAll("k"),
                    () -> reader.multiMap("other").values("k"),
                    () -> writer.multiMap("other").add("k", "b"))) {
                var error = assertThrows(LegioException.class, refused);
                assertFalse(error instanceof UnknownOutcomeException, "a refusal changes nothing");
                assertEquals(
                        403,
                        assertInstanceOf(HttpStatusException.class, error.getCause())
                                .statusCode());
            }
            assertEquals(List.of("a"), writer.multiMap("orders").removeAll("k"));
        }
    }

    @Test
    void reservedNamesCannotBeReachedThroughTheRoute() throws Exception {
        first.multiMap("orders").add("hidden", "a");
        String stored = "__legio.service-data:collections/multimaps".replace("/", "%2F");
        for (String token : List.of(OPERATOR, READER, WRITER)) {
            for (String path : List.of("/values/hidden", "/count/hidden"))
                assertEquals(
                        400,
                        send("GET", "/structures/multimap/" + stored + path, token, null)
                                .statusCode());
            assertEquals(
                    400,
                    send("POST", "/structures/multimap/" + stored + "/add/hidden", token, "b")
                            .statusCode());
        }
        // The storage of the multimaps is no user map either.
        assertThrows(
                IllegalArgumentException.class, () -> first.memberMap("__legio.service-data:collections/multimaps"));
        assertEquals(List.of("a"), first.multiMap("orders").removeAll("hidden"));
    }

    @Test
    void theRouteRefusesWhatItDoesNotKnow() throws Exception {
        String base = "/structures/multimap/orders/";
        assertEquals(405, send("GET", base + "add/k", OPERATOR, null).statusCode());
        assertEquals(405, send("POST", base + "values/k", OPERATOR, "").statusCode());
        assertEquals(405, send("PUT", base + "add/k", OPERATOR, "v").statusCode());
        assertEquals(405, send("GET", base + "values", OPERATOR, null).statusCode());
        assertEquals(400, send("GET", base + "values/", OPERATOR, null).statusCode());
        assertEquals(404, send("GET", base + "values/a/b", OPERATOR, null).statusCode());
        assertEquals(
                404,
                send("GET", "/structures/set/orders/list/k", OPERATOR, null).statusCode());
        assertEquals(
                413,
                send("POST", base + "add/k", OPERATOR, "x".repeat(LegioMultiMap.MAX_BYTES + 1))
                        .statusCode());
        assertEquals("true\n", send("POST", base + "add/json", OPERATOR, "a\"b").body());
        assertEquals(
                "[\"a\\\"b\"]\n",
                send("GET", base + "values/json?format=json", OPERATOR, null).body());
        assertEquals(
                "a\"b\n", send("POST", base + "removeAll/json", OPERATOR, null).body());
    }

    /** Hands each request to a server, and can drop the answers as a broken connection does. */
    private static final class Relay implements AutoCloseable {
        private final HttpServer server;
        private final AtomicInteger calls = new AtomicInteger();
        private volatile boolean dropping;

        Relay(URI target) throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    calls.incrementAndGet();
                    byte[] body = exchange.getRequestBody().readAllBytes();
                    var request = HttpRequest.newBuilder(target.resolve(exchange.getRequestURI()))
                            .header("Authorization", "Bearer " + OPERATOR)
                            .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(body));
                    var answer = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
                    if (dropping) return;
                    byte[] bytes = answer.body().getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(answer.statusCode(), bytes.length);
                    exchange.getResponseBody().write(bytes);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            server.start();
        }

        URI uri() {
            return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    @Test
    void aClientLearnsThatAnAnswerWasLostAndCanRepeatTheCall() throws Exception {
        String name = name();
        try (var relay = new Relay(uri(firstApi));
                Legio far = Nuntius.connect(relay.uri())) {
            var orders = far.multiMap(name);
            relay.dropping = true;
            assertThrows(UnknownOutcomeException.class, () -> orders.add("k", "a"));
            assertEquals(1, relay.calls.get(), "a write is sent once");
            assertFalse(
                    assertThrows(LegioException.class, () -> orders.values("k")) instanceof UnknownOutcomeException);
            relay.dropping = false;
            assertFalse(orders.add("k", "a"), "the lost call had added it");
            assertEquals(List.of("a"), orders.values("k"));
            relay.dropping = true;
            assertThrows(UnknownOutcomeException.class, () -> orders.remove("k", "a"));
            relay.dropping = false;
            assertFalse(orders.remove("k", "a"), "the lost call had removed it");
            assertEquals(0, orders.count("k"));
        }
    }
}
