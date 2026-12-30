package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Compute.Mutation;
import io.fginc.legio.api.Compute.Processor;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * {@link LegioMap#removeAll(MapPredicate)} and {@link LegioMap#executeOnEntries}, the same on a data member,
 * a lite member and the client. The servers have a token: a processor over HTTP needs it.
 */
class MatchingEntriesContractTest {
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String TOKEN = "operator-token-0123456789";
    private static final String WRITER = "writer-token-0123456789";

    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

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
                .map(
                        "indexed-*",
                        MapConfig.builder()
                                .index("this", IndexType.HASH)
                                .index("__key", IndexType.SORTED)
                                .build())
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        first = start(cluster, ports, 0, false);
        second = start(cluster, ports, 1, false);
        lite = start(cluster, ports, 2, true);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!List.of(first, second, lite).stream().allMatch(n -> n.members().size() == 3 && n.isReady())) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
        HttpSecurity security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", TOKEN, "LEGIO_HTTP_CLIENTS", "writer:" + WRITER + ":rw=granted"));
        firstApi = HttpApi.local(first, security, false);
        secondApi = HttpApi.local(second, security, false);
        client = Nuntius.connect(uri(firstApi), TOKEN);
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), TOKEN);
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

    private static Legio legio(Mode mode) {
        return switch (mode) {
            case MEMBER -> first;
            case LITE -> lite;
            case CLIENT -> client;
            case CLIENT_WITH_FAILOVER -> failover;
        };
    }

    private static final Processor CLOSE = new Processor(Mutation.SET, "closed");

    private static void fill(String name, int entries) {
        Map<String, String> all = new HashMap<>();
        for (int i = 0; i < entries; i++) all.put("o-%04d".formatted(i), i % 5 == 0 ? "paid" : "open");
        first.memberMap(name).putAll(all);
    }

    @ParameterizedTest
    @EnumSource
    void onlyTheMatchingEntriesChangeWithAndWithoutAnIndex(Mode mode) {
        for (String prefix : List.of("indexed-", "plain-")) {
            var map = legio(mode).map(prefix + UUID.randomUUID());
            assertEquals(0, map.removeAll(new MapPredicate("*")));
            fill(map.name(), 500);
            assertEquals(100, map.executeOnEntries(CLOSE, new MapPredicate("this = 'paid'")), prefix);
            assertEquals("closed", map.get("o-0005"));
            assertEquals("open", map.get("o-0006"));
            assertEquals(
                    20,
                    map.executeOnEntries(
                            new Processor(Mutation.APPEND, "!"),
                            new MapPredicate("this = 'closed' and __key < 'o-0100'")));
            assertEquals("closed!", map.get("o-0095"));
            assertEquals("closed", map.get("o-0100"));
            assertEquals(
                    20,
                    map.executeOnEntries(new Processor(Mutation.REMOVE, null), new MapPredicate("this = 'closed!'")));
            assertEquals(80, map.removeAll(new MapPredicate("this = 'closed'")), prefix);
            assertEquals(0, map.removeAll(new MapPredicate("this = 'closed'")));
            assertEquals(400, map.size());
            assertFalse(map.containsKey("o-0100"));
            assertEquals(400, map.removeAll(new MapPredicate("*")), "more than a batch or a page holds");
            assertEquals(0, second.map(map.name()).size());
        }
    }

    @ParameterizedTest
    @EnumSource
    void theCodecsAndTheLevelOfTheMapApply(Mode mode) {
        String name = UUID.randomUUID().toString();
        var numbers = legio(mode).map(name, Codec.TEXT, Codec.LONG);
        numbers.put("a", 1L);
        numbers.put("b", 2L);
        assertEquals(1, numbers.executeOnEntries(new Processor(Mutation.SET, "10"), new MapPredicate("this = '1'")));
        assertEquals(10L, numbers.get("a"));
        assertEquals(1, numbers.removeAll(new MapPredicate("this = '2'")));
        assertNull(numbers.get("b"));
        var all = legio(mode).map(name, Consistency.ALL);
        assertEquals(1, all.executeOnEntries(new Processor(Mutation.SET, "11"), new MapPredicate("*")));
        assertEquals(1, all.removeAll(new MapPredicate("this = '11'")));
        assertEquals(0, all.size());
    }

    @ParameterizedTest
    @EnumSource
    void anInvalidPredicateChangesNothing(Mode mode) {
        var map = legio(mode).map("m-" + UUID.randomUUID());
        map.put("k", "v");
        for (String where : List.of("this =", "this = 'v' or", "nothing here")) {
            assertThrows(IllegalArgumentException.class, () -> map.removeAll(new MapPredicate(where)), where);
            assertThrows(
                    IllegalArgumentException.class, () -> map.executeOnEntries(CLOSE, new MapPredicate(where)), where);
        }
        assertThrows(NullPointerException.class, () -> map.executeOnEntries(CLOSE, null));
        assertThrows(NullPointerException.class, () -> map.executeOnEntries(null, new MapPredicate("*")));
        assertThrows(IllegalArgumentException.class, () -> new MapPredicate(" "));
        assertEquals("v", map.get("k"));
    }

    /** A value stored as a Java object is not one of the text view: left alone, and said so. */
    @ParameterizedTest
    @EnumSource
    void aMatchingEntryThatIsNotTextStays(Mode mode) {
        String name = "m-" + UUID.randomUUID();
        LegioMap<String, String> map = legio(mode).map(name);
        first.<String, Object>memberMap(name).put("number", 42);
        map.put("a", "text");
        map.put("b", "text");
        assertEquals(1, map.executeOnEntries(CLOSE, new MapPredicate("__key = 'a'")), "it does not match");
        assertThrows(ClassCastException.class, () -> map.executeOnEntries(CLOSE, new MapPredicate("*")));
        assertThrows(ClassCastException.class, () -> map.removeAll(new MapPredicate("*")));
        assertEquals(42, first.<String, Object>memberMap(name).get("number"));
        assertEquals(1, map.size(), "the text entries are gone");
    }

    /** Each entry counts its writers: a run that matched it changed it, once. */
    @ParameterizedTest
    @EnumSource
    void concurrentCallsNeverHandleAnEntryTwice(Mode mode) throws Exception {
        var map = legio(mode).map("m-" + UUID.randomUUID());
        fill(map.name(), 300);
        long total = 0;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            Callable<Long> take = () -> map.executeOnEntries(
                    new Processor(Mutation.APPEND, "+"), new MapPredicate("this = 'open' or this = 'paid'"));
            Callable<Long> remove = () -> map.removeAll(new MapPredicate("this = 'paid'"));
            for (var call : threads.invokeAll(List.of(take, take, take, remove))) total += call.get();
        }
        assertEquals(300, total);
        for (String value : first.<String, String>memberMap(map.name()).values()) {
            assertTrue(value.equals("open+") || value.equals("paid+"), value);
        }
    }

    @Test
    void theyNeedTheOperatorOverHttp() throws Exception {
        first.memberMap("granted").put("k", "v");
        try (var writer = Nuntius.connect(uri(firstApi), WRITER)) {
            var map = writer.map("granted");
            assertEquals("v", map.get("k"));
            for (var refused : List.of(
                    assertThrows(LegioException.class, () -> map.removeAll(new MapPredicate("*"))),
                    assertThrows(LegioException.class, () -> map.executeOnEntries(CLOSE, new MapPredicate("*"))))) {
                assertFalse(refused instanceof UnknownOutcomeException);
                assertEquals(
                        403,
                        assertInstanceOf(HttpStatusException.class, refused.getCause())
                                .statusCode());
            }
            assertEquals("v", map.get("k"));
        }
        // Without a token, whoever reaches the server may clear a map, but runs no processor.
        try (var open = HttpApi.local(first);
                var anonymous = Nuntius.connect(uri(open))) {
            var map = anonymous.map("granted");
            var refused = assertThrows(LegioException.class, () -> map.executeOnEntries(CLOSE, new MapPredicate("*")));
            assertEquals(
                    403,
                    assertInstanceOf(HttpStatusException.class, refused.getCause())
                            .statusCode());
            assertEquals("v", map.get("k"));
            assertEquals(1, map.removeAll(new MapPredicate("*")));
        }
    }
}
