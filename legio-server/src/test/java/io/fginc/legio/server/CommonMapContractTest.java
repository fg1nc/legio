package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.querycache.QueryCache;
import io.fginc.legio.spi.MapStore;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What {@link LegioMap} promises, played the same way on a data member, a lite member and the client.
 * An operation added to the common contract gets its test here, once for every mode.
 */
class CommonMapContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    /** The database behind the maps {@code through-*} and {@code behind-*}; refuses to read {@code refused-*}, to write {@code read-only-*}. */
    private static final Map<String, String> DATABASE = new ConcurrentHashMap<>();

    private static MapConfig stored(Duration delay) {
        MapStore<String, String> store = new MapStore<>() {
            @Override
            public String load(String key) {
                if (key.startsWith("refused-")) throw new IllegalStateException("database down");
                return DATABASE.get(key);
            }

            @Override
            public void store(String key, String value) {
                if (key.startsWith("read-only-")) throw new IllegalStateException("database down");
                DATABASE.put(key, value);
            }

            @Override
            public void delete(String key) {
                DATABASE.remove(key);
            }
        };
        return MapConfig.builder()
                .store(MapStoreConfig.builder(store).writeDelay(delay).build())
                .build();
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean liteMember) throws Exception {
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
                .map("through-*", stored(Duration.ZERO))
                .map("behind-*", stored(Duration.ofHours(1)))
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        first = start(cluster, ports, 0, false);
        second = start(cluster, ports, 1, false);
        lite = start(cluster, ports, 2, true);
        await(() ->
                List.of(first, second, lite).stream().allMatch(n -> n.members().size() == 3 && n.isReady()));
        firstApi = HttpApi.local(first);
        secondApi = HttpApi.local(second);
        client = Nuntius.connect(uri(firstApi));
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), null);
    }

    @AfterAll
    static void close() {
        for (AutoCloseable open : new AutoCloseable[] {failover, client, secondApi, firstApi, lite, second, first}) {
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

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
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

    /** A map no other test uses. */
    private static String name() {
        return "contract-" + UUID.randomUUID();
    }

    @ParameterizedTest
    @EnumSource
    void aWriteReturnsThePreviousValueAndAnAbsentKeyGivesNull(Mode mode) {
        var map = legio(mode).map(name());
        assertNull(map.get("k"));
        assertNull(map.remove("k"));
        assertFalse(map.containsKey("k"));
        assertNull(map.put("k", ""));
        assertEquals("", map.put("k", "a\r\n\u0000東京"));
        assertEquals("a\r\n\u0000東京", second.map(map.name()).get("k"));
        assertEquals(1, map.size());
        assertEquals("a\r\n\u0000東京", map.remove("k"));
        assertEquals(0, map.size());
    }

    @ParameterizedTest
    @EnumSource
    void aConditionalWriteSaysWhetherItWasApplied(Mode mode) {
        var map = legio(mode).map(name());
        assertFalse(map.replace("k", "x"));
        assertFalse(map.replace("k", "x", "y"));
        assertFalse(map.remove("k", "x"));
        assertTrue(map.putIfAbsent("k", "x"));
        assertFalse(map.putIfAbsent("k", "y"));
        assertFalse(map.replace("k", "other", "y"));
        assertFalse(map.remove("k", "other"));
        assertEquals("x", map.get("k"));
        assertTrue(map.replace("k", "x", "y"));
        assertTrue(map.replace("k", "z"));
        assertTrue(map.remove("k", "z"));
        assertFalse(map.containsKey("k"));
    }

    @ParameterizedTest
    @EnumSource
    void aLifetimeBelongsToTheWriteThatSetIt(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        assertNull(map.put("short", "v", Duration.ofMillis(300)));
        assertNull(map.put("forever", "v", Duration.ZERO));
        assertTrue(map.putIfAbsent("reserved", "me", Duration.ofMillis(300)));
        assertTrue(map.putIfAbsent("kept", "me", Duration.ZERO));
        // The holder keeps its value and its own lifetime: a refused attempt does not renew it.
        assertFalse(map.putIfAbsent("reserved", "you", Duration.ofHours(1)));
        await(() -> !map.containsKey("short") && !map.containsKey("reserved"));
        assertTrue(map.putIfAbsent("reserved", "you", Duration.ofHours(1)));
        assertEquals("you", map.get("reserved"));
        assertEquals("v", map.get("forever"));
        assertEquals("me", map.get("kept"));
        assertThrows(IllegalArgumentException.class, () -> map.put("k", "v", Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> map.putIfAbsent("k", "v", Duration.ofNanos(-1)));
        assertFalse(map.containsKey("k"));
    }

    @ParameterizedTest
    @EnumSource
    void anEntryExpiresAtTheFirstOfItsTwoLimits(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        Duration hour = Duration.ofHours(1), brief = Duration.ofMillis(300);
        assertNull(map.put("idle", "", hour, brief));
        assertEquals("", map.put("idle", "v", hour, brief));
        assertNull(map.put("old", "v", brief, hour));
        assertTrue(map.putIfAbsent("reserved", "me", Duration.ZERO, brief));
        assertFalse(map.putIfAbsent("reserved", "you", hour, Duration.ZERO));
        assertNull(map.put("forever", "v", Duration.ZERO, Duration.ZERO));
        await(() -> map.size() == 1);
        assertEquals("v", map.get("forever"));
        assertNull(map.get("idle"));
        assertNull(map.get("old"));
        assertTrue(map.putIfAbsent("reserved", "you", hour, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> map.put("k", "v", Duration.ofNanos(-1), hour));
        assertThrows(IllegalArgumentException.class, () -> map.put("k", "v", hour, Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> map.putIfAbsent("k", "v", hour, Duration.ofMillis(-1)));
        assertThrows(NullPointerException.class, () -> map.put("k", "v", null, hour));
        assertThrows(NullPointerException.class, () -> map.put("k", "v", hour, null));
        assertThrows(NullPointerException.class, () -> map.putIfAbsent("k", "v", hour, null));
        assertFalse(map.containsKey("k"));
    }

    @ParameterizedTest
    @EnumSource
    void aNewLifetimeKeepsTheValue(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        assertFalse(map.setTtl("k", Duration.ofHours(1)));
        assertFalse(map.containsKey("k"));
        map.put("k", "a\r\n", Duration.ofHours(1));
        assertTrue(map.setTtl("k", Duration.ofMillis(200)));
        await(() -> !map.containsKey("k"));
        assertFalse(map.setTtl("k", Duration.ofHours(1)));
        // Both removing the TTL and overwriting a timed entry must outlive the original deadline.
        Duration ttl = Duration.ofSeconds(1);
        map.put("k", "a\r\n", ttl);
        assertTrue(map.setTtl("k", Duration.ZERO));
        map.put("async", "v", ttl);
        assertNull(done(map.setAsync("async", "w")));
        map.put("control", "v", ttl);
        assertTrue(map.containsKey("control"));
        assertThrows(IllegalArgumentException.class, () -> map.setTtl("k", Duration.ofNanos(-1)));
        assertThrows(NullPointerException.class, () -> map.setTtl("k", null));
        assertThrows(IllegalArgumentException.class, () -> map.setTtl("..", Duration.ZERO));
        await(() -> !map.containsKey("control"));
        assertEquals("a\r\n", map.get("k"));
        assertEquals("w", map.get("async"));
    }

    @ParameterizedTest
    @EnumSource
    void aBatchHoldsAtMostSixtyFourEntriesAndIsRefusedWhole(Mode mode) {
        var map = legio(mode).map(name());
        var entries = new LinkedHashMap<String, String>();
        for (int i = 0; i < LegioMap.MAX_ENTRIES; i++) entries.put("k" + i, "v" + i);
        map.putAll(entries);
        assertEquals(entries, map.getAll(entries.keySet()));
        assertEquals(Map.of("k1", "v1"), map.getAll(Set.of("k1", "absent")));
        assertEquals(Map.of("k1", "v1"), map.removeAll(Set.of("k1", "absent")));
        map.putAll(Map.of());
        assertEquals(Map.of(), map.getAll(Set.of()));
        entries.put("one-too-many", "v");
        assertThrows(IllegalArgumentException.class, () -> map.putAll(entries));
        assertThrows(IllegalArgumentException.class, () -> map.getAll(entries.keySet()));
        assertThrows(IllegalArgumentException.class, () -> map.removeAll(entries.keySet()));
        assertThrows(IllegalArgumentException.class, () -> map.putAll(Map.of("fine", "v", "..", "v")));
        assertFalse(map.containsKey("fine"));
        assertEquals(LegioMap.MAX_ENTRIES - 1, map.size());
        map.clear();
        assertEquals(0, map.size());
    }

    @ParameterizedTest
    @EnumSource
    void aCursorGoesOnFromAnyConnection(Mode mode) {
        String name = name();
        var expected = new HashMap<String, String>();
        for (int i = 0; i < 50; i++) expected.put("k" + i, "v" + i);
        legio(mode).map(name).putAll(expected);
        var read = new HashMap<String, String>();
        var connections = List.of(legio(mode), first, lite, client);
        String cursor = null;
        int pages = 0;
        do {
            var page = connections.get(pages++ % connections.size()).map(name).page(cursor, 7);
            assertTrue(page.items().size() <= 7);
            for (var entry : page.items()) assertNull(read.put(entry.getKey(), entry.getValue()));
            cursor = page.next();
        } while (cursor != null);
        assertEquals(expected, read);
        var map = legio(mode).map(name);
        for (int limit : new int[] {-1, 0, LegioMap.MAX_ENTRIES + 1})
            assertThrows(IllegalArgumentException.class, () -> map.page(null, limit));
        assertThrows(IllegalArgumentException.class, () -> map.page("", 7));
        assertThrows(IllegalArgumentException.class, () -> map.page("not a cursor", 7));
    }

    @ParameterizedTest
    @EnumSource
    void aValueThatIsNotTextIsReportedAndKept(Mode mode) {
        String name = name();
        first.memberMap(name).put("other", 42);
        var map = legio(mode).map(name);
        assertThrows(ClassCastException.class, () -> map.get("other"));
        assertThrows(ClassCastException.class, () -> map.put("other", "x"));
        assertThrows(ClassCastException.class, () -> map.put("other", "x", Duration.ofMinutes(1)));
        assertThrows(ClassCastException.class, () -> map.replace("other", "x"));
        assertThrows(ClassCastException.class, () -> map.remove("other"));
        assertThrows(ClassCastException.class, () -> map.putAll(Map.of("other", "x")));
        assertFalse(map.putIfAbsent("other", "x"));
        assertFalse(map.putIfAbsent("other", "x", Duration.ofMinutes(1)));
        assertThrows(
                ClassCastException.class, () -> map.put("other", "x", Duration.ofMinutes(1), Duration.ofMinutes(1)));
        assertFalse(map.putIfAbsent("other", "x", Duration.ofMinutes(1), Duration.ofMinutes(1)));
        // The value is not read: any entry can be given a lifetime.
        assertTrue(map.setTtl("other", Duration.ofMinutes(1)));
        assertEquals(42, first.memberMap(name).get("other"));
    }

    @ParameterizedTest
    @EnumSource
    void invalidArgumentsNeverReachTheMap(Mode mode) {
        var legio = legio(mode);
        for (String invalid : List.of("", " ", ".", "..", "a\nb", "__legio.files"))
            assertThrows(IllegalArgumentException.class, () -> legio.map(invalid), invalid);
        var map = legio.map(name());
        for (String invalid : List.of("", ".", "..", "a\u0007b", "\ud800")) {
            assertThrows(IllegalArgumentException.class, () -> map.get(invalid));
            assertThrows(IllegalArgumentException.class, () -> map.put(invalid, "v"));
            assertThrows(IllegalArgumentException.class, () -> map.putIfAbsent(invalid, "v", Duration.ZERO));
        }
        assertThrows(IllegalArgumentException.class, () -> map.put("k", "\ud800"));
        assertThrows(NullPointerException.class, () -> map.get(null));
        assertThrows(NullPointerException.class, () -> map.put("k", null));
        assertThrows(NullPointerException.class, () -> map.putIfAbsent("k", null));
        assertThrows(NullPointerException.class, () -> map.replace("k", null, "v"));
        assertThrows(NullPointerException.class, () -> map.putIfAbsent("k", "v", null));
        assertEquals(0, map.size());
    }

    @ParameterizedTest
    @EnumSource
    void aThresholdAppliesToEveryKeyOperation(Mode mode) {
        for (Consistency level : Consistency.values()) {
            var map = legio(mode).map(name(), level);
            assertNull(map.put("k", "v"));
            assertTrue(map.putIfAbsent("reserved", "v", Duration.ofMinutes(1)));
            assertTrue(map.replace("k", "v", "w"));
            assertTrue(map.setTtl("k", Duration.ofMinutes(1)));
            assertNull(map.put("idle", "v", Duration.ZERO, Duration.ofMinutes(1)));
            assertTrue(map.putIfAbsent("idle too", "v", Duration.ZERO, Duration.ofMinutes(1)));
            assertEquals(Map.of("k", "w"), map.getAll(Set.of("k")));
            assertEquals("w", map.remove("k"));
        }
    }

    @ParameterizedTest
    @EnumSource
    void codecsGiveTheSameEntriesInEveryMode(Mode mode) {
        String name = name();
        var map = legio(mode).map(name, Codec.INTEGER, Codec.LONG);
        assertNull(map.put(-7, Long.MAX_VALUE));
        assertTrue(map.putIfAbsent(8, 1L, Duration.ofMinutes(1)));
        assertEquals(Long.toString(Long.MAX_VALUE), second.map(name).get("-7"));
        assertEquals(Map.of(-7, Long.MAX_VALUE, 8, 1L), map.getAll(Set.of(-7, 8, 9)));
        assertTrue(map.setTtl(8, Duration.ofMinutes(2)));
        assertEquals(1L, map.put(8, 3L, Duration.ofMinutes(1), Duration.ofMinutes(1)));
        assertFalse(map.putIfAbsent(8, 4L, Duration.ofMinutes(1), Duration.ofMinutes(1)));
        assertEquals(3L, map.put(8, 1L));
        assertTrue(map.replace(8, 1L, 2L));
        assertEquals(2L, map.remove(8));
        assertEquals(Map.entry(-7, Long.MAX_VALUE), map.page(null, 1).items().getFirst());
        second.map(name).put("+7", "1");
        assertThrows(IllegalArgumentException.class, () -> map.page(null, 64));
    }

    private static <T> T done(CompletableFuture<T> operation) throws Exception {
        return operation.get(20, TimeUnit.SECONDS);
    }

    private static Throwable failed(CompletableFuture<?> operation) {
        return assertThrows(ExecutionException.class, () -> done(operation)).getCause();
    }

    @ParameterizedTest
    @EnumSource
    void anAsynchronousOperationGivesTheResultOfTheSynchronousOne(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        assertNull(done(map.getAsync("k")));
        assertNull(done(map.putAsync("k", "")));
        assertEquals("", done(map.putAsync("k", "a\r\n\u0000東京")));
        assertEquals("a\r\n\u0000東京", done(map.getAsync("k")));
        assertNull(done(map.setAsync("k", "b")));
        assertEquals("b", second.map(map.name()).get("k"));
        assertEquals("b", done(map.removeAsync("k")));
        assertNull(done(map.removeAsync("k")));
        assertFalse(done(map.deleteAsync("k")));
        map.put("k", "c");
        assertTrue(done(map.deleteAsync("k")));
        assertNull(done(map.putAllAsync(Map.of("a", "1", "b", "2"))));
        assertNull(done(map.putAllAsync(Map.of())));
        assertEquals(Map.of("a", "1", "b", "2"), map.getAll(Set.of("a", "b", "k")));
    }

    @ParameterizedTest
    @EnumSource
    void anAsynchronousOperationRefusesWhatTheSynchronousOneRefuses(Mode mode) throws Exception {
        String name = name();
        first.memberMap(name).put("other", 42);
        var map = legio(mode).map(name);
        for (var refused : List.of(
                map.getAsync("other"),
                map.putAsync("other", "x"),
                map.setAsync("other", "x"),
                map.removeAsync("other"),
                map.deleteAsync("other"),
                map.putAllAsync(Map.of("other", "x")))) assertInstanceOf(ClassCastException.class, failed(refused));
        assertEquals(42, first.memberMap(name).get("other"));

        var entries = new LinkedHashMap<String, String>();
        for (int i = 0; i <= LegioMap.MAX_ENTRIES; i++) entries.put("k" + i, "v");
        assertThrows(IllegalArgumentException.class, () -> map.putAllAsync(entries));
        assertThrows(IllegalArgumentException.class, () -> map.putAllAsync(Map.of("fine", "v", "..", "v")));
        for (String invalid : List.of("", "..", "a\u0007b")) {
            assertThrows(IllegalArgumentException.class, () -> map.getAsync(invalid));
            assertThrows(IllegalArgumentException.class, () -> map.setAsync(invalid, "v"));
            assertThrows(IllegalArgumentException.class, () -> map.deleteAsync(invalid));
        }
        assertThrows(IllegalArgumentException.class, () -> map.putAsync("k", "\ud800"));
        assertThrows(NullPointerException.class, () -> map.removeAsync(null));
        assertThrows(NullPointerException.class, () -> map.setAsync("k", null));
        assertEquals(1, map.size());
    }

    /** A batch goes on up to the entry that fails, in the order of the map, as putAll does. */
    @ParameterizedTest
    @EnumSource
    void anAsynchronousBatchThatFailsKeepsWhatItWrote(Mode mode) {
        String name = name();
        first.memberMap(name).put("other", 42);
        var map = legio(mode).map(name);
        var entries = new LinkedHashMap<String, String>();
        entries.put("before", "1");
        entries.put("other", "2");
        entries.put("after", "3");
        assertInstanceOf(ClassCastException.class, failed(map.putAllAsync(entries)));
        assertEquals(Map.of("before", "1"), map.getAll(Set.of("before", "after")));
        assertEquals(42, first.memberMap(name).get("other"));
    }

    @ParameterizedTest
    @EnumSource
    void aThresholdAppliesToTheAsynchronousOperations(Mode mode) throws Exception {
        for (Consistency level : Consistency.values()) {
            var map = legio(mode).map(name(), level);
            assertNull(done(map.putAsync("k", "v")));
            done(map.setAsync("k", "w"));
            done(map.putAllAsync(Map.of("a", "1", "b", "2")));
            assertEquals("w", done(map.getAsync("k")));
            assertEquals("w", done(map.removeAsync("k")));
            assertTrue(done(map.deleteAsync("a")));
        }
    }

    @ParameterizedTest
    @EnumSource
    void asynchronousOperationsReadAndWriteWithTheCodecs(Mode mode) throws Exception {
        String name = name();
        var map = legio(mode).map(name, Codec.INTEGER, Codec.LONG);
        assertNull(done(map.putAsync(-7, Long.MAX_VALUE)));
        assertEquals(Long.toString(Long.MAX_VALUE), second.map(name).get("-7"));
        assertEquals(Long.MAX_VALUE, done(map.getAsync(-7)));
        done(map.setAsync(-7, 1L));
        done(map.putAllAsync(Map.of(8, 2L, 9, 3L)));
        assertEquals(Map.of(-7, 1L, 8, 2L, 9, 3L), map.getAll(Set.of(-7, 8, 9)));
        assertEquals(2L, done(map.removeAsync(8)));
        assertTrue(done(map.deleteAsync(9)));
        second.map(name).put("-7", "not a number");
        assertInstanceOf(NumberFormatException.class, failed(map.getAsync(-7)));
        assertEquals(1, map.size());
    }

    /** The application may wait in a callback, even for the map: no thread of the network runs it. */
    @ParameterizedTest
    @EnumSource
    void aCallbackMayUseTheMap(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        var threads = new CopyOnWriteArrayList<String>();
        var chained = new ArrayList<CompletableFuture<String>>();
        for (int i = 0; i < 100; i++) {
            String key = "k" + i;
            chained.add(map.putAsync(key, "1").thenApply(previous -> {
                threads.add(Thread.currentThread().getName());
                return map.put(key, "2");
            }));
        }
        for (var operation : chained) assertEquals("1", done(operation));
        assertEquals(100, threads.size());
        assertTrue(threads.stream().noneMatch(name -> name.contains("HttpClient")), threads::toString);
        assertEquals(100, map.size());
    }

    /** Every place is given back, whatever the end of the operations. */
    @ParameterizedTest
    @EnumSource
    void manyOperationsRunTogetherAndTheirPlacesAreUsedAgain(Mode mode) throws Exception {
        String name = name();
        first.memberMap(name).put("other", 42);
        var map = legio(mode).map(name);
        for (int round = 0; round < 3; round++) {
            var running = new ArrayList<CompletableFuture<?>>();
            for (int i = 0; i < LegioMap.MAX_ASYNC; i++)
                running.add(
                        i % 4 == 0
                                ? map.getAsync("other")
                                : map.putAsync("k" + i, "v" + round).thenCompose(previous -> map.getAsync("absent")));
            for (int i = 0; i < running.size(); i++) {
                if (i % 4 == 0) assertInstanceOf(ClassCastException.class, failed(running.get(i)));
                else assertNull(done(running.get(i)));
            }
        }
        assertEquals("v2", map.get("k1"));
        assertEquals(1 + LegioMap.MAX_ASYNC * 3 / 4, map.size());
    }

    @ParameterizedTest
    @EnumSource
    void aListenerHearsTheAsynchronousWrites(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        var recorder = new Recorder<String, String>();
        try (var _ = map.addEntryListener("k", recorder, true)) {
            done(map.setAsync("k", "1"));
            done(map.putAsync("k", "2"));
            done(map.putAllAsync(Map.of("k", "3")));
            done(map.deleteAsync("k"));
            recorder.expect("ADDED k null>1", "UPDATED k 1>2", "UPDATED k 2>3", "REMOVED k 3>null");
        }
    }

    /** Collects what a listener receives, as text. */
    private static final class Recorder<K, V> implements MapListener<K, V> {
        final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(MapEvent<K, V> e) {
            events.add(e.type() + " " + e.key() + " " + e.oldValue() + ">" + e.newValue());
        }

        @Override
        public void onLost(int partition, long count) {
            events.add("LOST " + count);
        }

        @Override
        public void onEnd(LegioException cause) {
            events.add("END " + cause);
        }

        void expect(String... expected) throws InterruptedException {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (events.size() < expected.length && System.nanoTime() < end) Thread.sleep(10);
            assertEquals(List.of(expected), events);
        }
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfOneKeyFollowsItThroughEveryChange(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        var values = new Recorder<String, String>();
        var types = new Recorder<String, String>();
        var all = new Recorder<String, String>();
        try (var everything = map.addEntryListener(all, true);
                var keysOnly = map.addEntryListener("k", types, false)) {
            var registration = map.addEntryListener("k", values, true);
            var writer = second.map(map.name());
            writer.put("k", "1");
            writer.put("j", "x");
            writer.put("k", "été");
            writer.remove("j");
            writer.remove("k");
            writer.put("k", "3", Duration.ofMillis(200));
            values.expect(
                    "ADDED k null>1", "UPDATED k 1>été", "REMOVED k été>null", "ADDED k null>3", "EXPIRED k 3>null");
            types.expect(
                    "ADDED k null>null",
                    "UPDATED k null>null",
                    "REMOVED k null>null",
                    "ADDED k null>null",
                    "EXPIRED k null>null");
            await(() -> all.events.size() == 7);
            assertEquals(
                    values.events,
                    all.events.stream().filter(e -> e.contains(" k ")).toList());
            registration.close();
            registration.close();
            writer.put("k", "4");
            await(() -> types.events.size() == 6);
            assertEquals(5, values.events.size(), "a closed listener gets nothing");
        }
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerWithAPredicateSeesTheMatchingEntriesAsAMap(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        var open = new Recorder<String, String>();
        var types = new Recorder<String, String>();
        var predicate = new MapPredicate("this = 'open' or this = 'late'");
        try (var one = map.addEntryListener(predicate, open, true);
                var two = map.addEntryListener(predicate, types, false)) {
            var writer = second.map(map.name());
            writer.put("k", "draft");
            writer.put("k", "open");
            writer.put("k", "late");
            writer.put("k", "closed");
            writer.remove("k");
            writer.put("k", "open");
            writer.remove("k");
            open.expect(
                    "ADDED k null>open",
                    "UPDATED k open>late",
                    "REMOVED k late>null",
                    "ADDED k null>open",
                    "REMOVED k open>null");
            types.expect(
                    "ADDED k null>null",
                    "UPDATED k null>null",
                    "REMOVED k null>null",
                    "ADDED k null>null",
                    "REMOVED k null>null");
        }
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerReadsKeysAndValuesWithTheCodecs(Mode mode) throws Exception {
        String name = name();
        var numbers = legio(mode).map(name, Codec.INTEGER, Codec.LONG);
        var one = new Recorder<Integer, Long>();
        var some = new Recorder<Integer, Long>();
        try (var a = numbers.addEntryListener(7, one, true);
                var b = numbers.addEntryListener(new MapPredicate("__key = '7'"), some, true)) {
            numbers.put(8, 1L);
            numbers.put(7, 2L);
            second.map(name).put("7", "not a number"); // reported, not hidden
            first.memberMap(name).put("7", 42); // not text either
            numbers.clear();
            numbers.put(7, 3L);
            one.expect("ADDED 7 null>2", "LOST 1", "LOST 1", "ADDED 7 null>3");
            some.expect("ADDED 7 null>2", "LOST 1", "LOST 1", "ADDED 7 null>3");
        }
    }

    @ParameterizedTest
    @EnumSource
    void anInvalidListenerIsRefused(Mode mode) {
        var map = legio(mode).map(name());
        var listener = new Recorder<String, String>();
        assertThrows(NullPointerException.class, () -> map.addEntryListener((MapListener<String, String>) null, true));
        assertThrows(IllegalArgumentException.class, () -> map.addEntryListener("", listener, true));
        for (String invalid : List.of("this", "this = ", "this.getClass() = 'x'", "this = 'a' and", "* or this = 'a'"))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> map.addEntryListener(new MapPredicate(invalid), listener, true),
                    invalid);
        assertThrows(IllegalArgumentException.class, () -> new MapPredicate(" "));
        assertThrows(IllegalArgumentException.class, () -> new MapPredicate("this = '" + "x".repeat(4096) + "'"));
        assertEquals(List.of(), listener.events);
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfAReplicatedMapFollowsTheCopyRead(Mode mode) throws Exception {
        String name = name();
        var map = legio(mode).replicatedMap(name);
        var all = new Recorder<String, String>();
        var one = new Recorder<String, String>();
        var types = new Recorder<String, String>();
        var open = new Recorder<String, String>();
        try (var a = map.addEntryListener(all, true);
                var b = map.addEntryListener("k", types, false);
                var c = map.addEntryListener(new MapPredicate("this = 'open'"), open, true)) {
            var registration = map.addEntryListener("k", one, true);
            // One change at a time: a value replaced on its way is not told, and changes can overtake one another.
            var writer = second.<String, String>memberReplicatedMap(name);
            writer.put("k", "1");
            one.expect("ADDED k null>1");
            writer.put("k", "open");
            one.expect("ADDED k null>1", "UPDATED k 1>open");
            writer.put("k", "open");
            writer.put("j", "été");
            all.expect("ADDED k null>1", "UPDATED k 1>open", "ADDED j null>été");
            writer.remove("k");
            all.expect("ADDED k null>1", "UPDATED k 1>open", "ADDED j null>été", "REMOVED k open>null");
            open.expect("ADDED k null>open", "REMOVED k open>null");
            registration.close();
            registration.close();
            writer.put("k", "open", Duration.ofMillis(200));
            types.expect(
                    "ADDED k null>null",
                    "UPDATED k null>null",
                    "REMOVED k null>null",
                    "ADDED k null>null",
                    "EXPIRED k null>null");
            open.expect("ADDED k null>open", "REMOVED k open>null", "ADDED k null>open", "EXPIRED k open>null");
            map.put("mine", "x");
            await(() -> all.events.size() == 7);
            map.clear();
            await(() -> all.events.size() == 9);
            assertEquals("ADDED mine null>x", all.events.get(6));
            assertEquals(Set.of("REMOVED j été>null", "REMOVED mine x>null"), Set.copyOf(all.events.subList(7, 9)));
            assertEquals(3, one.events.size(), "a closed listener gets nothing");
        }
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfAReplicatedMapReadsWithTheCodecsAndRefusesWhatIsInvalid(Mode mode) throws Exception {
        String name = name();
        var numbers = legio(mode).replicatedMap(name, Codec.INTEGER, Codec.LONG);
        var one = new Recorder<Integer, Long>();
        var some = new Recorder<Integer, Long>();
        try (var a = numbers.addEntryListener(7, one, true);
                var b = numbers.addEntryListener(new MapPredicate("__key = '7'"), some, true)) {
            var writer = second.memberReplicatedMap(name);
            numbers.put(8, 1L);
            numbers.put(7, 2L);
            one.expect("ADDED 7 null>2");
            await(() -> "2".equals(writer.get("7")));
            writer.put("7", "not a number"); // reported, not hidden
            one.expect("ADDED 7 null>2", "LOST 1");
            writer.put("7", 42); // not text either
            one.expect("ADDED 7 null>2", "LOST 1", "LOST 1");
            some.expect("ADDED 7 null>2", "LOST 1", "LOST 1");
        }
        var map = legio(mode).replicatedMap(name);
        var listener = new Recorder<String, String>();
        assertThrows(NullPointerException.class, () -> map.addEntryListener((MapListener<String, String>) null, true));
        assertThrows(IllegalArgumentException.class, () -> map.addEntryListener("", listener, true));
        assertThrows(
                IllegalArgumentException.class,
                () -> map.addEntryListener(new MapPredicate("this = "), listener, true));
        assertEquals(List.of(), listener.events);
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resource is only closed
    void anEvictionLeavesTheDatabaseAlone(Mode mode) throws Exception {
        String key = "été/" + UUID.randomUUID();
        var map = legio(mode).map("through-" + UUID.randomUUID());
        var events = new Recorder<String, String>();
        try (var listening = second.map(map.name()).addEntryListener(events, true)) {
            assertFalse(map.evict(key));
            map.put(key, "1");
            assertTrue(map.evict(key));
            assertFalse(map.evict(key));
            assertEquals(0, map.size());
            assertEquals("1", DATABASE.get(key));
            events.expect("ADDED " + key + " null>1", "EVICTED " + key + " 1>null");
            assertEquals("1", map.get(key), "read from the database again");
            map.evictAll();
            assertEquals(0, second.map(map.name()).size());
            events.expect("ADDED " + key + " null>1", "EVICTED " + key + " 1>null", "EVICTED " + key + " 1>null");
            assertEquals("1", DATABASE.get(key));
        }
        var alone = legio(mode).map(name());
        alone.put("k", "1");
        assertTrue(alone.evict("k"));
        assertNull(alone.get("k"), "no database: gone for good");
        alone.put("k", "2");
        alone.evictAll();
        assertEquals(0, alone.size());
    }

    @ParameterizedTest
    @EnumSource
    void aTransientValueNeverReachesTheDatabase(Mode mode) throws Exception {
        for (String kind : List.of("through-", "behind-")) {
            String key = UUID.randomUUID().toString();
            var map = legio(mode).map(kind + UUID.randomUUID());
            DATABASE.put(key, "stored");
            map.putTransient(key, "in memory");
            assertEquals("in memory", second.map(map.name()).get(key));
            map.flush();
            assertEquals("stored", DATABASE.get(key));
            map.putTransient(key, "for a moment", Duration.ofMillis(100));
            await(() -> "stored".equals(map.get(key)));
            map.putTransient(key, "", Duration.ZERO);
            assertEquals("", map.get(key));
            assertTrue(map.evict(key));
            assertEquals("stored", map.get(key));
            map.putTransient(key, "again");
            map.put(key, "to store");
            map.flush();
            assertEquals("to store", DATABASE.get(key));
        }
        var alone = legio(mode).map(name());
        alone.putTransient("k", "v");
        assertEquals("v", alone.get("k"), "no database: an ordinary put");
    }

    @ParameterizedTest
    @EnumSource
    void aFlushStoresWhatWaits(Mode mode) {
        String key = UUID.randomUUID().toString();
        var map = legio(mode).map("behind-" + UUID.randomUUID());
        for (int i = 0; i < 10; i++) map.put(key + i, Integer.toString(i));
        assertTrue(map.evict(key + 3));
        assertEquals("3", map.get(key + 3), "waits for the database, and is not lost");
        assertTrue(map.evict(key + 3));
        assertNull(DATABASE.get(key + 3));
        map.flush();
        for (int i = 0; i < 10; i++) assertEquals(Integer.toString(i), DATABASE.get(key + i));
        map.remove(key + 1);
        assertEquals("1", DATABASE.get(key + 1));
        map.flush();
        assertNull(DATABASE.get(key + 1));

        map.put("read-only-" + key, "x");
        var refused = assertThrows(LegioException.class, map::flush);
        assertFalse(refused instanceof io.fginc.legio.api.UnsupportedCapabilityException);
        assertEquals("x", map.get("read-only-" + key), "kept, and tried again");

        legio(mode).map(name()).flush(); // nothing can wait
        legio(mode).map("through-" + key).flush();
    }

    @ParameterizedTest
    @EnumSource
    void loadAllReadsTheKeysAskedFromTheDatabase(Mode mode) {
        String key = UUID.randomUUID().toString();
        var map = legio(mode).map("through-" + UUID.randomUUID());
        map.put(key + "held", "1");
        DATABASE.put(key + "held", "2");
        DATABASE.put(key + "new", "2");
        map.putTransient(key + "memory", "1");
        var asked = Set.of(key + "held", key + "new", key + "memory", key + "nowhere");
        assertEquals(3, map.loadAll(asked, false));
        assertEquals(3, map.size());
        assertEquals("1", map.get(key + "held"));
        assertEquals("2", map.get(key + "new"));
        assertEquals(3, map.loadAll(asked, true));
        assertEquals("2", map.get(key + "held"));
        assertEquals("1", map.get(key + "memory"), "the database lacks it");
        assertEquals(0, map.loadAll(Set.of(), true));

        var tooMany = new java.util.HashSet<String>();
        for (int i = 0; i <= LegioMap.MAX_ENTRIES; i++) tooMany.add("k" + i);
        assertThrows(IllegalArgumentException.class, () -> map.loadAll(tooMany, false));
        assertThrows(LegioException.class, () -> map.loadAll(Set.of("refused-" + key), true));
        var alone = legio(mode).map(name());
        alone.put("k", "v");
        assertThrows(LegioException.class, () -> alone.loadAll(Set.of("k"), false), "no database");
        assertEquals("v", alone.get("k"));
    }

    /** Collects what a follower is told, in order but for the partitions, which load in any order. */
    private static final class Follower<K, V> implements MapFollower<K, V> {
        final Map<K, V> held = new ConcurrentHashMap<>();
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile int remaining = -1;

        @Override
        public void onEntry(int partition, K key, V value) {
            held.put(key, value);
            calls.add("ENTRY " + key + " " + value);
        }

        @Override
        public void onRemoved(int partition, K key) {
            held.remove(key);
            calls.add("REMOVED " + key);
        }

        @Override
        public void onStale(int partition) {
            calls.add("STALE");
        }

        @Override
        public void onLoaded(int partition, int remaining) {
            this.remaining = remaining;
        }

        @Override
        public void onUnreadable(int partition) {
            calls.add("UNREADABLE");
        }
    }

    @ParameterizedTest
    @EnumSource
    void aFollowerGetsTheMatchingEntriesThenEachDifference(Mode mode) throws Exception {
        var map = legio(mode).map(name());
        var writer = second.map(map.name());
        writer.put("été/東京", "a\r\n\u0000");
        writer.put("b", "closed");
        var follower = new Follower<String, String>();
        var registration = map.follow(new MapPredicate("this = 'open' or this = '' or __key = 'été/東京'"), follower);
        await(() -> follower.remaining == 0);
        assertEquals(List.of("ENTRY été/東京 a\r\n\u0000"), follower.calls);
        follower.calls.clear();
        writer.put("b", "open");
        writer.put("b", "");
        writer.put("b", "closed");
        writer.put("b", "other");
        writer.put("b", "open", Duration.ofMillis(200));
        await(() -> follower.calls.size() == 5);
        assertEquals(List.of("ENTRY b open", "ENTRY b ", "REMOVED b", "ENTRY b open", "REMOVED b"), follower.calls);
        registration.close();
        registration.close();
        writer.put("b", "open");
        Thread.sleep(300);
        assertEquals(5, follower.calls.size(), "a closed registration gets nothing");
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resource is only closed
    void aFollowerReadsKeysAndValuesWithTheCodecs(Mode mode) throws Exception {
        String name = name();
        var numbers = legio(mode).map(name, Codec.INTEGER, Codec.LONG);
        numbers.put(1, 10L);
        second.map(name).put("2", "not a number");
        var follower = new Follower<Integer, Long>();
        try (var open = numbers.follow(new MapPredicate("*"), follower)) {
            await(() -> follower.remaining == 0 && follower.calls.size() == 3);
            assertEquals(Map.of(1, 10L), follower.held);
            assertEquals(Set.of("ENTRY 1 10", "REMOVED 2", "UNREADABLE"), Set.copyOf(follower.calls));
            follower.calls.clear();
            first.memberMap(name).put("1", 42); // not text
            await(() -> follower.calls.size() == 2);
            assertEquals(List.of("REMOVED 1", "UNREADABLE"), follower.calls);
            second.map(name).put("2", "20");
            await(() -> follower.held.equals(Map.of(2, 20L)));
        }
    }

    @ParameterizedTest
    @EnumSource
    void anInvalidFollowerIsRefused(Mode mode) {
        var map = legio(mode).map(name());
        var follower = new Follower<String, String>();
        assertThrows(NullPointerException.class, () -> map.follow(new MapPredicate("*"), null));
        assertThrows(NullPointerException.class, () -> map.follow(null, follower));
        assertThrows(IllegalArgumentException.class, () -> map.follow(new MapPredicate("this = "), follower));
        assertEquals(List.of(), follower.calls);
    }

    @ParameterizedTest
    @EnumSource
    void aViewAnswersLocallyWithTheEntriesThatMatch(Mode mode) throws Exception {
        var orders = legio(mode).map(name());
        for (int i = 0; i < 50; i++) orders.put("order-" + i, i % 2 == 0 ? "late" : "paid");
        try (var late = QueryCache.open("late", orders, new MapPredicate("this = 'late'"))) {
            assertTrue(late.awaitReady(Duration.ofSeconds(20)));
            assertEquals(QueryCache.State.READY, late.state());
            assertEquals(25, late.size());
            assertEquals("late", late.get("order-2"));
            assertNull(late.get("order-1"));
            second.map(orders.name()).put("order-1", "late");
            await(() -> late.containsKey("order-1"));
            second.map(orders.name()).remove("order-2");
            await(() -> !late.containsKey("order-2"));
            orders.clear();
            await(() -> late.state() == QueryCache.State.READY && late.size() == 0);
        }
        var small = QueryCache.open("small", orders, new MapPredicate("*"), 3);
        for (int i = 0; i < 4; i++) orders.put("order-" + i, "late");
        await(() -> small.state() == QueryCache.State.CLOSED);
        assertTrue(small.status().cause().getMessage().contains("3 entries"));
    }

    @ParameterizedTest
    @EnumSource
    void everyModeOffersTheCurrentCapabilities(Mode mode) {
        assertEquals(Capabilities.CURRENT, legio(mode).capabilities());
    }
}
