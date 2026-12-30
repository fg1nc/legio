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
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** What {@link LegioList} promises, played the same way on a data member, a lite member and the client. */
@Timeout(120)
class ListContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-list-1234567890";
    private static final String READER = "reader-list-123456789012";
    private static final String WRITER = "writer-list-123456789012";

    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of(
            "LEGIO_HTTP_TOKEN",
            OPERATOR,
            "LEGIO_HTTP_CLIENTS",
            "reader:" + READER + ":read=steps\nwriter:" + WRITER + ":rw=steps"));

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

    /** A list no other test uses. */
    private static String name() {
        return "contract-" + UUID.randomUUID();
    }

    private static List<String> all(LegioList<String> list) {
        var page = list.page(null, LegioList.MAX_SIZE);
        assertFalse(page.hasNext());
        return page.elements();
    }

    /** The whole list, by pages of this size. */
    private static List<String> pages(LegioList<String> list, int limit) {
        var elements = new ArrayList<String>();
        String cursor = null;
        do {
            var page = list.page(cursor, limit);
            assertTrue(page.elements().size() == limit || !page.hasNext());
            elements.addAll(page.elements());
            cursor = page.next();
        } while (cursor != null);
        return elements;
    }

    @ParameterizedTest
    @EnumSource
    void elementsAreAddedReadReplacedAndRemovedByIndex(Mode mode) {
        var steps = legio(mode).list(name());
        assertEquals(0, steps.size());
        assertEquals(List.of(), all(steps));
        assertEquals(0, steps.add("b"));
        assertEquals(1, steps.add("b"), "a duplicate is another element");
        assertEquals(2, steps.add(""));
        steps.add(0, "a");
        steps.add(4, "d\n");
        steps.add(4, "\r\u0000東京\"&+%~");
        var expected = List.of("a", "b", "b", "", "\r\u0000東京\"&+%~", "d\n");
        assertEquals(expected, all(steps));
        assertEquals(6, steps.size());
        for (Legio other : List.of(second, client)) assertEquals(expected, all(other.list(steps.name())));
        for (int i = 0; i < expected.size(); i++) assertEquals(expected.get(i), steps.get(i));
        assertEquals("b", steps.set(1, "c\n"));
        assertEquals("c\n", steps.set(1, ""));
        assertEquals("", steps.set(1, "c"));
        assertEquals("", steps.remove(3));
        assertEquals("d\n", steps.remove(4));
        assertEquals(List.of("a", "c", "b", "\r\u0000東京\"&+%~"), all(steps));
        for (int left = 3; left >= 0; left--) {
            steps.remove(0);
            assertEquals(left, steps.size());
        }
        assertEquals(0, steps.add("again"));
    }

    @ParameterizedTest
    @EnumSource
    void anIndexOutsideTheListChangesNothing(Mode mode) {
        var steps = legio(mode).list(name());
        for (int size = 0; size <= 2; size++) {
            for (int index : new int[] {Integer.MIN_VALUE, -1, size, size + 1, Integer.MAX_VALUE}) {
                assertThrows(IndexOutOfBoundsException.class, () -> steps.get(index));
                assertThrows(IndexOutOfBoundsException.class, () -> steps.set(index, "x"));
                assertThrows(IndexOutOfBoundsException.class, () -> steps.remove(index));
                if (index != size) assertThrows(IndexOutOfBoundsException.class, () -> steps.add(index, "x"));
            }
            assertEquals(size, steps.size());
            assertEquals(size, steps.add("e" + size));
        }
        assertEquals(List.of("e0", "e1", "e2"), all(steps));
        String reason = assertThrows(IndexOutOfBoundsException.class, () -> steps.get(7))
                .getMessage();
        assertTrue(reason.contains("7") && reason.contains("3"), reason);
    }

    @ParameterizedTest
    @EnumSource
    void aTraversalSeesEachElementOnceOrIsTold(Mode mode) {
        var steps = legio(mode).list(name());
        for (int i = 0; i < 10; i++) steps.add("e" + i % 3);
        var expected = all(second.list(steps.name()));
        for (int limit : new int[] {1, 3, 5, 10, 11}) assertEquals(expected, pages(steps, limit));

        for (Runnable moves : List.<Runnable>of(
                () -> steps.add(0, "x"), () -> steps.add(9, "x"), () -> steps.remove(1), () -> steps.remove(9))) {
            String cursor = steps.page(null, 3).next();
            moves.run();
            assertThrows(ConcurrentModificationException.class, () -> steps.page(cursor, 3));
            assertEquals(all(steps), pages(steps, 3));
        }
        String cursor = steps.page(null, 3).next();
        while (steps.size() > 0) steps.remove(0);
        assertThrows(ConcurrentModificationException.class, () -> steps.page(cursor, 3));
    }

    @ParameterizedTest
    @EnumSource
    void anAdditionAtTheEndAndAReplacementStopNoTraversal(Mode mode) {
        // A cluster that has just gained or lost a member may still give the list another primary, whose first
        // write ends the traversals. It settles: one of the attempts goes through.
        while (!goesOn(legio(mode).list(name()))) {}
    }

    private static boolean goesOn(LegioList<String> steps) {
        for (int i = 0; i < 10; i++) steps.add("e" + i);
        String cursor = steps.page(null, 3).next();
        steps.add("end");
        steps.set(1, "too late");
        steps.set(5, "new");
        var expected = List.of("e3", "e4", "new", "e6", "e7", "e8", "e9", "end");
        try {
            assertEquals(expected, steps.page(cursor, 100).elements());
            // The cursor is the same text for everyone.
            assertEquals(expected, client.list(steps.name()).page(cursor, 100).elements());
            assertEquals(expected, second.list(steps.name()).page(cursor, 100).elements());
            return true;
        } catch (ConcurrentModificationException moved) {
            return false;
        }
    }

    @ParameterizedTest
    @EnumSource
    void concurrentChangesLoseNothing(Mode mode) {
        String name = name();
        int count = 60;
        var taken = new ConcurrentLinkedQueue<String>();
        var callers = List.of(Map.entry("x", legio(mode)), Map.entry("y", (Legio) second));
        CompletableFuture.allOf(callers.stream()
                        .map(caller -> CompletableFuture.runAsync(() -> {
                            var steps = caller.getValue().list(name);
                            for (int i = 0; i < count; i++) {
                                if (caller.getKey().equals("x")) steps.add("x" + i);
                                else steps.add(0, "y" + i);
                            }
                        }))
                        .toArray(CompletableFuture[]::new))
                .join();
        var expected = new ArrayList<String>();
        for (int i = count - 1; i >= 0; i--) expected.add("y" + i);
        for (int i = 0; i < count; i++) expected.add("x" + i);
        assertEquals(expected, all(first.list(name)));
        CompletableFuture.allOf(callers.stream()
                        .map(caller -> CompletableFuture.runAsync(() -> {
                            var steps = caller.getValue().list(name);
                            for (int i = 0; i < count; i++) taken.add(steps.remove(0));
                        }))
                        .toArray(CompletableFuture[]::new))
                .join();
        assertEquals(2 * count, taken.size());
        assertEquals(Set.copyOf(expected), Set.copyOf(taken), "each element was taken by one caller");
        assertEquals(0, first.list(name).size());
    }

    @ParameterizedTest
    @EnumSource
    void aFullListRefusesAndKeepsItsElements(Mode mode) {
        var steps = legio(mode).list(name());
        String half = "é".repeat(LegioList.MAX_BYTES / 4);
        steps.add(half);
        steps.add("x".repeat(LegioList.MAX_BYTES / 2));
        assertThrows(IllegalStateException.class, () -> steps.add("one more"));
        assertThrows(IllegalStateException.class, () -> steps.add(0, "one more"));
        assertThrows(IllegalStateException.class, () -> steps.set(0, half + "x"));
        String oversized = "x".repeat(LegioList.MAX_BYTES + 1);
        assertThrows(IllegalStateException.class, () -> steps.add(oversized));
        assertThrows(IllegalStateException.class, () -> steps.add(0, oversized));
        assertThrows(IllegalStateException.class, () -> steps.set(0, oversized));
        assertEquals(2, steps.size());
        assertEquals(half, steps.set(0, "short"));
        assertEquals(2, steps.add("one more"));
    }

    @Test
    void aListHoldsAtMostTenThousandElements() {
        String name = name();
        var steps = first.list(name);
        for (int i = 0; i < LegioList.MAX_SIZE; i++) steps.add("same");
        for (Mode mode : Mode.values()) {
            var full = legio(mode).list(name);
            assertTrue(assertThrows(IllegalStateException.class, () -> full.add("one more"))
                    .getMessage()
                    .contains("10000"));
            assertThrows(IllegalStateException.class, () -> full.add(3, "one more"));
            assertEquals(LegioList.MAX_SIZE, all(full).size());
            assertEquals("same", full.set(9_999, "same"));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aCodecGivesATypedView(Mode mode) {
        String name = name();
        LegioList<Integer> numbers = legio(mode).list(name, Codec.INTEGER);
        assertEquals(name, numbers.name());
        assertEquals(0, numbers.add(7));
        numbers.add(0, -7);
        assertEquals(List.of("-7", "7"), all(second.list(name)));
        assertEquals(-7, numbers.get(0));
        assertEquals(7, numbers.set(1, 8));
        assertEquals(List.of(-7), numbers.page(null, 1).elements());
        assertEquals(List.of(8), numbers.page(numbers.page(null, 1).next(), 1).elements());
        assertEquals(2, numbers.size());
        assertEquals(8, numbers.remove(1));
        second.list(name).add("not a number");
        assertThrows(NumberFormatException.class, () -> numbers.page(null, 5));
        assertThrows(NullPointerException.class, () -> numbers.add(null));
    }

    @ParameterizedTest
    @EnumSource
    void invalidArgumentsNeverReachTheList(Mode mode) {
        var legio = legio(mode);
        for (String invalid : List.of("", " ", ".", "..", "a\nb", "__legio.files", "__legio.service-data:x/y"))
            assertThrows(IllegalArgumentException.class, () -> legio.list(invalid), invalid);
        var steps = legio.list(name());
        steps.add("a");
        assertThrows(IllegalArgumentException.class, () -> steps.add("\ud800"));
        assertThrows(IllegalArgumentException.class, () -> steps.set(0, "\ud800"));
        assertThrows(NullPointerException.class, () -> steps.add(null));
        assertThrows(NullPointerException.class, () -> steps.add(0, null));
        for (int limit : new int[] {-1, 0, LegioList.MAX_SIZE + 1})
            assertThrows(IllegalArgumentException.class, () -> steps.page(null, limit));
        for (String cursor : List.of("", "1", ".1", "1.", "0.1", "-1.1", "+1.1", "1.0", "1.g", "1.01", "1.1.1", "1.1 "))
            assertThrows(IllegalArgumentException.class, () -> steps.page(cursor, 1), cursor);
        assertEquals(List.of("a"), all(steps));
    }

    @ParameterizedTest
    @EnumSource
    void aListHasItsOwnName(Mode mode) {
        String odd = "a/b%2F+?&#é~* " + UUID.randomUUID();
        var steps = legio(mode).list(odd);
        steps.add("list");
        assertEquals("list", second.list(odd).get(0));
        assertNull(legio(mode).map(odd).put("0", "map"));
        assertTrue(legio(mode).multiMap(odd).add("0", "multimap"));
        assertEquals(List.of("list"), all(steps));
        assertTrue(legio(mode).capabilities().contains(Capabilities.LIST));
    }

    @Test
    void aMemberThatJoinsThenLeavesKeepsTheOrder() throws Exception {
        var names = IntStream.range(0, 30).mapToObj(i -> name()).toList();
        for (String name : names) client.list(name).add("b");
        try (var joining = start(3, false)) {
            for (String name : names) lite.list(name).add("c");
            awaitMembers(4);
            await(joining::isReady);
            for (String name : names) joining.list(name).add(0, "a");
        }
        for (String name : names) failover.list(name).add("b");
        awaitMembers(3);
        for (String name : names) {
            assertEquals(List.of("a", "b", "c", "b"), all(first.list(name)));
            assertEquals(List.of("a", "b", "c", "b"), all(client.list(name)));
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
            assertEquals(0, writer.list("steps").add("a"));
            assertEquals("a", reader.list("steps").get(0));
            assertEquals(1, reader.list("steps").size());
            assertEquals(List.of("a"), all(reader.list("steps")));
            for (Executable refused : List.<Executable>of(
                    () -> reader.list("steps").add("b"),
                    () -> reader.list("steps").add(0, "b"),
                    () -> reader.list("steps").set(0, "b"),
                    () -> reader.list("steps").remove(0),
                    () -> reader.list("other").get(0),
                    () -> reader.list("other").size(),
                    () -> reader.list("other").page(null, 1),
                    () -> writer.list("other").add("b"))) {
                var error = assertThrows(LegioException.class, refused);
                assertFalse(error instanceof UnknownOutcomeException, "a refusal changes nothing");
                assertEquals(
                        403,
                        assertInstanceOf(HttpStatusException.class, error.getCause())
                                .statusCode());
            }
            assertEquals("a", writer.list("steps").remove(0));
        }
    }

    @Test
    void reservedNamesCannotBeReachedThroughTheRoute() throws Exception {
        String stored = "/structures/list/__legio.service-data:collections%2Flists/";
        for (String token : List.of(OPERATOR, READER, WRITER)) {
            for (String read : List.of("get?index=0", "size", "page"))
                assertEquals(400, send("GET", stored + read, token, null).statusCode());
            assertEquals(400, send("POST", stored + "add", token, "b").statusCode());
        }
        assertThrows(IllegalArgumentException.class, () -> first.memberMap("__legio.service-data:collections/lists"));
    }

    @Test
    void theRouteAnswersWhatItsContractSays() throws Exception {
        String base = "/structures/list/" + name() + "/";
        assertEquals("0\n", send("POST", base + "add", OPERATOR, "a\"b").body());
        assertEquals("1\n", send("POST", base + "insert?index=1", OPERATOR, "c").body());
        assertEquals("c\n", send("POST", base + "set?index=1", OPERATOR, "d").body());
        assertEquals("a\"b\n", send("GET", base + "get?index=0", OPERATOR, null).body());
        assertEquals(
                "\"a\\\"b\"\n",
                send("GET", base + "get?index=0&format=json", OPERATOR, null).body());
        assertEquals("2\n", send("GET", base + "size", OPERATOR, null).body());
        assertEquals(
                "{\"next\":null,\"elements\":[\"a\\\"b\",\"d\"]}\n",
                send("GET", base + "page", OPERATOR, null).body());
        String firstPage = send("GET", base + "page?limit=1", OPERATOR, null).body();
        String cursor = firstPage.replaceFirst(".*\"next\":\"([0-9a-f.]+)\".*\\n", "$1");
        assertEquals(
                "{\"next\":null,\"elements\":[\"d\"]}\n",
                send("GET", base + "page?cursor=" + cursor, OPERATOR, null).body());
        assertEquals(
                "d\n", send("POST", base + "remove?index=1", OPERATOR, null).body());
        assertEquals(
                409, send("GET", base + "page?cursor=" + cursor, OPERATOR, null).statusCode());
        assertEquals(416, send("GET", base + "get?index=1", OPERATOR, null).statusCode());
        assertEquals(416, send("GET", base + "get?index=-1", OPERATOR, null).statusCode());
        assertEquals(416, send("POST", base + "insert?index=2", OPERATOR, "x").statusCode());
        for (String invalid :
                List.of("get", "get?index=", "get?index=a", "page?limit=0", "page?limit=10001", "page?cursor=1"))
            assertEquals(400, send("GET", base + invalid, OPERATOR, null).statusCode(), invalid);
        for (String missing : List.of("insert", "set", "remove"))
            assertEquals(400, send("POST", base + missing, OPERATOR, "x").statusCode(), missing);
        for (String get : List.of("add", "insert?index=0", "set?index=0", "remove?index=0", "clear"))
            assertEquals(405, send("GET", base + get, OPERATOR, null).statusCode(), get);
        for (String post : List.of("get?index=0", "size", "page"))
            assertEquals(405, send("POST", base + post, OPERATOR, "").statusCode(), post);
        String oversized = "x".repeat(LegioList.MAX_BYTES + 1);
        for (String post : List.of("add", "insert?index=0", "set?index=0"))
            assertEquals(413, send("POST", base + post, OPERATOR, oversized).statusCode(), post);
        assertEquals("1\n", send("GET", base + "size", OPERATOR, null).body());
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
    void aClientLearnsThatAnAnswerWasLostAndSendsNothingTwice() throws Exception {
        String name = name();
        try (var relay = new Relay(uri(firstApi));
                Legio far = Nuntius.connect(relay.uri())) {
            var steps = far.list(name);
            relay.dropping = true;
            assertThrows(UnknownOutcomeException.class, () -> steps.add("a"));
            assertEquals(1, relay.calls.get(), "a write is sent once");
            assertThrows(UnknownOutcomeException.class, () -> steps.add(0, "b"));
            assertThrows(UnknownOutcomeException.class, () -> steps.set(1, "c"));
            assertEquals(List.of("b", "c"), all(first.list(name)));
            assertThrows(UnknownOutcomeException.class, () -> steps.remove(0));
            assertEquals(4, relay.calls.get());
            for (Executable read : List.<Executable>of(() -> steps.get(0), steps::size, () -> steps.page(null, 1)))
                assertFalse(assertThrows(LegioException.class, read) instanceof UnknownOutcomeException);
            relay.dropping = false;
            assertEquals(List.of("c"), all(steps));
        }
    }
}
