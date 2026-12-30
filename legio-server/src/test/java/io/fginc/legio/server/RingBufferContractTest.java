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
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioRingBuffer.Batch;
import io.fginc.legio.api.LegioRingBuffer.Bounds;
import io.fginc.legio.api.LegioRingBuffer.Element;
import io.fginc.legio.api.LegioRingBuffer.Overflow;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** What {@link LegioRingBuffer} promises, played the same way on a data member, a lite member and the client. */
@Timeout(120)
class RingBufferContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-ringbuf-123456";
    private static final String READER = "reader-ringbuf-12345678";
    private static final String WRITER = "writer-ringbuf-12345678";

    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of(
            "LEGIO_HTTP_TOKEN",
            OPERATOR,
            "LEGIO_HTTP_CLIENTS",
            "reader:" + READER + ":read=events\nwriter:" + WRITER + ":rw=events"));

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

    /** A ring buffer no other test uses. */
    private static String name() {
        return "contract-" + UUID.randomUUID();
    }

    private static final int CAPACITY = 4;

    private static LegioRingBuffer<String> ring(Mode mode, String name) {
        return legio(mode).ringBuffer(name, CAPACITY);
    }

    private static List<String> values(Batch<String> batch) {
        return batch.elements().stream().map(Element::value).toList();
    }

    private static List<Long> sequences(Batch<String> batch) {
        return batch.elements().stream().map(Element::sequence).toList();
    }

    @ParameterizedTest
    @EnumSource
    void elementsAreReadByTheirSequences(Mode mode) throws Exception {
        var events = ring(mode, name());
        assertEquals(new Bounds(0, -1, 0), events.bounds());
        assertEquals(new Batch<>(List.of(), 0), events.read(LegioRingBuffer.OLDEST, 10));
        assertEquals(new Batch<>(List.of(), 0), events.read(events.bounds().next(), 10));
        assertNull(events.readOne(0));
        var added = Stream.of("a", "", "a\r\n\u0000東京").map(events::add).toList();
        assertEquals(added.stream().sorted().distinct().toList(), added, "sequences grow");
        for (var reader : List.of(events, ring(Mode.CLIENT, events.name()), second.ringBuffer(events.name(), 4))) {
            assertEquals(new Bounds(added.get(0), added.get(2), 3), reader.bounds());
            var all = reader.read(LegioRingBuffer.OLDEST, 10);
            assertEquals(List.of("a", "", "a\r\n\u0000東京"), values(all));
            assertEquals(added, sequences(all));
            assertEquals(added.get(2) + 1, all.next());
            assertEquals(all, reader.read(0, 10), "0 stands before the first element");
            assertEquals(added.subList(0, 2), sequences(reader.read(LegioRingBuffer.OLDEST, 2)));
            assertEquals(added.subList(1, 3), sequences(reader.read(added.get(1), 10)));
            assertEquals(new Element<>(added.get(1), ""), reader.readOne(added.get(1)));
            assertEquals(new Batch<>(List.of(), all.next()), reader.read(all.next(), 10), "not added yet");
            assertNull(reader.readOne(all.next(), Duration.ZERO));
        }
    }

    @ParameterizedTest
    @EnumSource
    void readersFollowSeveralTurnsAtTheirOwnPace(Mode mode) {
        String name = name();
        var events = ring(mode, name);
        long quick = 0;
        long slow = 0;
        var seen = new ArrayList<String>();
        int missed = 0;
        int turns = 5;
        for (int i = 0; i < turns * CAPACITY; i++) {
            events.add("e" + i);
            var batch = ring(mode, name).read(quick, 10);
            assertEquals(List.of("e" + i), values(batch));
            quick = batch.next();
            if (i % 3 != 2) continue;
            // The slow reader takes one element out of three: it is told each time some are gone.
            try {
                var one = events.read(slow, 1);
                seen.addAll(values(one));
                slow = one.next();
            } catch (SequenceGoneException gone) {
                assertEquals(slow, gone.requested());
                assertEquals(events.bounds().head(), gone.oldest());
                assertEquals(gone.oldest(), gone.resumeAt());
                slow = gone.resumeAt();
                missed++;
            }
        }
        assertTrue(missed > 0);
        assertEquals("e0", seen.get(0));
        assertEquals(seen.stream().distinct().toList(), seen);
        assertEquals(CAPACITY, events.bounds().size());
        assertEquals(quick, events.bounds().next());
        assertEquals(List.of("e16", "e17", "e18", "e19"), values(events.read(LegioRingBuffer.OLDEST, 10)));
    }

    @ParameterizedTest
    @EnumSource
    void aSequenceThatExpiredSaysWhereToResume(Mode mode) {
        var events = ring(mode, name());
        var added = IntStream.range(0, 6).mapToLong(i -> events.add("e" + i)).toArray();
        for (long expired : new long[] {0, added[0], added[1]}) {
            var gone = assertThrows(SequenceGoneException.class, () -> events.read(expired, 10));
            assertEquals(expired, gone.requested());
            assertEquals(added[2], gone.oldest());
            assertEquals(added[2], gone.resumeAt());
            assertThrows(SequenceGoneException.class, () -> events.readOne(expired));
            assertThrows(SequenceGoneException.class, () -> events.read(expired, 10, Duration.ofMinutes(1)));
        }
        var beyond = assertThrows(SequenceGoneException.class, () -> events.read(added[5] + 2, 10));
        assertEquals(added[5] + 1, beyond.resumeAt());
        assertEquals(List.of("e2", "e3", "e4", "e5"), values(events.read(added[2], 10)));
    }

    @ParameterizedTest
    @EnumSource
    void aFullBufferRefusesOnRequest(Mode mode) {
        var events = ring(mode, name());
        for (int i = 0; i < CAPACITY; i++) assertTrue(events.add("e" + i, Overflow.REFUSE) >= 0);
        var before = events.bounds();
        assertEquals(LegioRingBuffer.FULL, events.add("no", Overflow.REFUSE));
        assertEquals(before, events.bounds());
        long added = events.add("yes");
        assertTrue(added > before.tail());
        assertEquals(List.of("e1", "e2", "e3", "yes"), values(events.read(LegioRingBuffer.OLDEST, 10)));
        assertEquals(LegioRingBuffer.FULL, events.add("no", Overflow.REFUSE), "it is still full");
    }

    @ParameterizedTest
    @EnumSource
    void writersTogetherNeverShareASequence(Mode mode) {
        String name = name();
        int count = 60;
        var given = new ConcurrentHashMap<Long, String>();
        var writers = List.of(Map.entry("x", legio(mode)), Map.entry("y", (Legio) second)).stream()
                .map(writer -> CompletableFuture.runAsync(() -> {
                    var events = writer.getValue().ringBuffer(name, 1_000);
                    for (int i = 0; i < count; i++) {
                        String value = writer.getKey() + i;
                        assertNull(given.put(events.add(value), value));
                    }
                }))
                .toList();
        writers.forEach(CompletableFuture::join);
        var all = legio(mode).ringBuffer(name, 1_000).read(LegioRingBuffer.OLDEST, 1_000);
        assertEquals(2 * count, all.elements().size());
        for (var element : all.elements()) assertEquals(given.get(element.sequence()), element.value());
        assertEquals(sequences(all).stream().sorted().toList(), sequences(all));
        for (String writer : List.of("x", "y"))
            assertEquals(
                    IntStream.range(0, count).mapToObj(i -> writer + i).toList(),
                    values(all).stream().filter(v -> v.startsWith(writer)).toList());
    }

    @ParameterizedTest
    @EnumSource
    void aReaderWaitsForTheNextElement(Mode mode) throws Exception {
        var events = ring(mode, name());
        long start = System.nanoTime();
        assertEquals(new Batch<>(List.of(), 0), events.read(0, 10, Duration.ofMillis(150)));
        assertTrue(System.nanoTime() - start >= Duration.ofMillis(150).toNanos());
        for (String value : List.of("first", "second")) {
            long next = events.bounds().next();
            var waiting = CompletableFuture.supplyAsync(() -> {
                try {
                    return events.readOne(next, Duration.ofSeconds(30));
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            });
            Thread.sleep(50);
            assertFalse(waiting.isDone());
            long added = second.ringBuffer(events.name(), CAPACITY).add(value);
            assertEquals(new Element<>(added, value), waiting.get(10, TimeUnit.SECONDS));
        }
        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, () -> events.read(0, 1, Duration.ofSeconds(30)));
        assertFalse(Thread.interrupted());
    }

    @ParameterizedTest
    @EnumSource
    void theFirstAdditionFixesTheCapacity(Mode mode) {
        String name = name();
        assertEquals(0, legio(mode).ringBuffer(name, 9).bounds().size(), "a read fixes nothing");
        var events = ring(mode, name);
        long added = events.add("a");
        var other = legio(mode).ringBuffer(name, 9);
        for (Executable refused :
                List.<Executable>of(() -> other.add("b"), () -> other.read(0, 1), () -> other.bounds())) {
            var error = assertThrows(IllegalArgumentException.class, refused);
            assertTrue(error.getMessage().contains("Existing capacity is 4"), error.getMessage());
        }
        assertEquals(new Bounds(added, added, 1), events.bounds());
    }

    @ParameterizedTest
    @EnumSource
    void theBytesOfTheElementsAreBounded(Mode mode) {
        var events = legio(mode).ringBuffer(name(), 10);
        String large = "é".repeat(LegioRingBuffer.MAX_ELEMENT_BYTES / 2);
        assertThrows(IllegalArgumentException.class, () -> events.add(large + "x"));
        for (int i = 0; i < 4; i++) assertTrue(events.add(large, Overflow.REFUSE) >= 0);
        assertEquals(LegioRingBuffer.FULL, events.add("x", Overflow.REFUSE));
        assertEquals(List.of(large, large, large, large), values(events.read(LegioRingBuffer.OLDEST, 10)));
        events.add("x");
        assertEquals(4, events.bounds().size());
        assertEquals(List.of(large, large, large, "x"), values(events.read(LegioRingBuffer.OLDEST, 10)));
    }

    @ParameterizedTest
    @EnumSource
    void aCodecGivesATypedView(Mode mode) throws Exception {
        String name = name();
        LegioRingBuffer<Long> typed = legio(mode).ringBuffer(name, CAPACITY, Codec.LONG);
        assertEquals(name, typed.name());
        assertEquals(CAPACITY, typed.capacity());
        long added = typed.add(42L);
        assertEquals("42", second.ringBuffer(name, CAPACITY).readOne(added).value());
        assertEquals(new Element<>(added, 42L), typed.readOne(added));
        assertEquals(new Batch<>(List.of(new Element<>(added, 42L)), added + 1), typed.read(0, 5, Duration.ZERO));
        assertNull(typed.readOne(added + 1, Duration.ZERO));
        assertEquals(added, typed.bounds().tail());
        // Another program wrote something else: the elements before it are still readable.
        second.ringBuffer(name, CAPACITY).add("not a number");
        assertEquals(42L, typed.readOne(0).value());
        assertThrows(IllegalArgumentException.class, () -> typed.read(0, 5));
    }

    @ParameterizedTest
    @EnumSource
    void invalidArgumentsNeverReachTheBuffer(Mode mode) {
        var legio = legio(mode);
        for (String invalid : List.of("", " ", ".", "..", "a\nb", "__legio.files", "__legio.service-data:x/y"))
            assertThrows(IllegalArgumentException.class, () -> legio.ringBuffer(invalid, 1), invalid);
        for (int invalid : new int[] {-1, 0, LegioRingBuffer.MAX_CAPACITY + 1})
            assertThrows(IllegalArgumentException.class, () -> legio.ringBuffer("a", invalid));
        var events = ring(mode, name());
        assertThrows(IllegalArgumentException.class, () -> events.read(-2, 1));
        assertThrows(IllegalArgumentException.class, () -> events.read(0, 0));
        assertThrows(IllegalArgumentException.class, () -> events.read(0, LegioRingBuffer.MAX_CAPACITY + 1));
        assertThrows(IllegalArgumentException.class, () -> events.read(0, 1, Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> events.read(0, 1, Duration.ofSeconds(301)));
        assertThrows(IllegalArgumentException.class, () -> events.add("\ud800"));
        assertThrows(NullPointerException.class, () -> events.add(null));
        assertThrows(NullPointerException.class, () -> events.add("a", null));
        assertEquals(0, events.bounds().size());
    }

    @ParameterizedTest
    @EnumSource
    void aNameIsSharedWithNoOtherStructure(Mode mode) throws Exception {
        String name = "é/%2F+?&# " + name();
        ring(mode, name).add("ring");
        assertNull(legio(mode).map(name).put("k", "map"));
        first.queue(name, CAPACITY).offer("queue");
        first.topic(name, CAPACITY).publish("topic");
        assertEquals(List.of("ring"), values(ring(mode, name).read(LegioRingBuffer.OLDEST, 10)));
        assertEquals(List.of("ring"), values(second.ringBuffer(name, CAPACITY).read(0, 10)));
        assertTrue(legio(mode).capabilities().contains(Capabilities.RINGBUFFER));
    }

    @Test
    void aMemberThatJoinsThenLeavesIsNoGapForAReader() throws Exception {
        // Enough buffers for the member that comes and goes to be the primary of some.
        var names = IntStream.range(0, 40).mapToObj(i -> name()).toList();
        var positions = new long[names.size()];
        for (int i = 0; i < positions.length; i++) {
            client.ringBuffer(names.get(i), CAPACITY).add("a");
            positions[i] = follow(client, names.get(i), 0, "a");
        }
        try (var joining = start(3, false)) {
            awaitMembers(4);
            await(joining::isReady);
            for (int i = 0; i < positions.length; i++) {
                joining.ringBuffer(names.get(i), CAPACITY).add("b");
                positions[i] = follow(lite, names.get(i), positions[i], "b");
            }
        }
        awaitMembers(3);
        for (int i = 0; i < positions.length; i++) {
            failover.ringBuffer(names.get(i), CAPACITY).add("c");
            follow(client, names.get(i), positions[i], "c");
            assertEquals(
                    List.of("a", "b", "c"),
                    values(second.ringBuffer(names.get(i), CAPACITY).read(0, 10)));
        }
    }

    private static long follow(Legio legio, String name, long position, String expected) {
        var batch = legio.ringBuffer(name, CAPACITY).read(position, 10);
        assertEquals(List.of(expected), values(batch));
        return batch.next();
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
            long added = writer.ringBuffer("events", CAPACITY).add("a");
            var events = reader.ringBuffer("events", CAPACITY);
            assertEquals("a", events.readOne(added).value());
            assertEquals(added, events.bounds().tail());
            for (Executable refused : List.<Executable>of(
                    () -> events.add("b"),
                    () -> reader.ringBuffer("other", CAPACITY).read(0, 1),
                    () -> reader.ringBuffer("other", CAPACITY).bounds(),
                    () -> writer.ringBuffer("other", CAPACITY).add("b"))) {
                var error = assertThrows(LegioException.class, refused);
                assertFalse(error instanceof UnknownOutcomeException, "a refusal changes nothing");
                assertEquals(
                        403,
                        assertInstanceOf(HttpStatusException.class, error.getCause())
                                .statusCode());
            }
            assertEquals(added, events.bounds().tail());
        }
    }

    @Test
    void reservedNamesCannotBeReachedThroughTheRoute() throws Exception {
        String base = "/structures/ringbuffer/__legio.service-data:collections%2Frings/";
        for (String token : List.of(OPERATOR, READER, WRITER)) {
            for (String path : List.of("read", "bounds"))
                assertEquals(
                        400,
                        send("GET", base + path + "?ringCapacity=4", token, null)
                                .statusCode());
            assertEquals(
                    400, send("POST", base + "add?ringCapacity=4", token, "b").statusCode());
        }
        assertThrows(IllegalArgumentException.class, () -> first.memberMap("__legio.service-data:collections/rings"));
    }

    @Test
    void theRouteAnswersJsonAndRefusesWhatItDoesNotKnow() throws Exception {
        String base = "/structures/ringbuffer/" + name() + "/";
        String of4 = "?ringCapacity=4";
        assertEquals(
                "{\"head\":\"0\",\"tail\":\"-1\",\"size\":0}",
                send("GET", base + "bounds" + of4, OPERATOR, null).body().strip());
        assertEquals(
                "{\"next\":\"0\",\"elements\":[]}",
                send("GET", base + "read" + of4, OPERATOR, null).body().strip());
        String added = send("POST", base + "add" + of4, OPERATOR, "a\"b").body().strip();
        long sequence = Long.parseLong(added);
        assertEquals(
                "{\"next\":\"" + (sequence + 1) + "\",\"elements\":[{\"sequence\":\"" + added
                        + "\",\"value\":\"a\\\"b\"}]}",
                send("GET", base + "read" + of4 + "&from=0&max=5", OPERATOR, null)
                        .body()
                        .strip());
        for (int i = 0; i < 3; i++) send("POST", base + "add" + of4 + "&overflow=refuse", OPERATOR, "x");
        assertEquals(
                "-1",
                send("POST", base + "add" + of4 + "&overflow=refuse", OPERATOR, "x")
                        .body()
                        .strip());
        send("POST", base + "add" + of4 + "&overflow=overwrite", OPERATOR, "x");
        var gone = send("GET", base + "read" + of4 + "&from=" + added, OPERATOR, null);
        assertEquals(410, gone.statusCode());
        assertTrue(gone.body().contains("\"resumeAt\":\"" + (sequence + 1) + "\""), gone.body());

        for (String invalid : List.of(
                "bounds",
                "bounds?ringCapacity=5",
                "bounds?ringCapacity=0",
                "read?ringCapacity=10001",
                "read" + of4 + "&max=0",
                "read" + of4 + "&max=10001",
                "read" + of4 + "&from=-2",
                "read" + of4 + "&from=x",
                "read" + of4 + "&timeoutMillis=300001"))
            assertEquals(400, send("GET", base + invalid, OPERATOR, null).statusCode(), invalid);
        assertEquals(
                400,
                send("POST", base + "add" + of4 + "&overflow=block", OPERATOR, "x")
                        .statusCode());
        assertEquals(405, send("GET", base + "add" + of4, OPERATOR, null).statusCode());
        assertEquals(405, send("POST", base + "read" + of4, OPERATOR, "").statusCode());
        assertEquals(405, send("PUT", base + "add" + of4, OPERATOR, "x").statusCode());
        assertEquals(
                413,
                send("POST", base + "add" + of4, OPERATOR, "x".repeat(LegioRingBuffer.MAX_ELEMENT_BYTES + 1))
                        .statusCode());
    }

    /** A server without this structure must answer 405 to every call, whatever its options. */
    @Test
    void theOptionsAreUnknownToTheOtherStructures() throws Exception {
        for (String call : List.of(
                "read?ringCapacity=4&from=0&max=1&timeoutMillis=5&format=fields",
                "bounds?ringCapacity=4&format=fields"))
            assertEquals(
                    405,
                    send("GET", "/structures/unknown/events/" + call, OPERATOR, null)
                            .statusCode());
        assertEquals(
                405,
                send("POST", "/structures/unknown/events/add?ringCapacity=4&overflow=refuse", OPERATOR, "x")
                        .statusCode());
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
    void aClientLearnsThatAnAnswerWasLost() throws Exception {
        String name = name();
        try (var relay = new Relay(uri(firstApi));
                Legio far = Nuntius.connect(relay.uri())) {
            var events = far.ringBuffer(name, CAPACITY);
            relay.dropping = true;
            assertThrows(UnknownOutcomeException.class, () -> events.add("a"));
            assertEquals(1, relay.calls.get(), "a write is sent once");
            assertFalse(assertThrows(LegioException.class, () -> events.read(0, 1)) instanceof UnknownOutcomeException);
            relay.dropping = false;
            assertEquals("a", events.readOne(0).value(), "the lost call had added it");
            long again = events.add("a");
            assertEquals(2, events.bounds().size(), "a repeated addition is another element");
            assertEquals(again, events.bounds().tail());
        }
    }
}
