package io.fginc.legio.server;

import static io.fginc.legio.api.DistributedObjects.*;
import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.DistributedObjects;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What {@link DistributedObjects} promises, played the same way on a CP member, a lite member and the client, on
 * a cluster of three CP members and a lite one.
 */
@Timeout(180)
class CommonObjectsContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-contract-123456";
    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", OPERATOR));

    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode third;

    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    private static LegioConfig.Builder config(String cluster, int port) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false);
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean liteMember) {
        return LegioNode.start(config(cluster, ports[index])
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .liteMember(liteMember)
                .partitionCount(31)
                .cpMemberCount(3)
                .operationTimeout(Duration.ofSeconds(8))
                .probeInterval(Duration.ofMillis(200))
                .probeTimeout(Duration.ofMillis(100))
                .syncInterval(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(1))
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(4);
        String cluster = UUID.randomUUID().toString();
        first = start(cluster, ports, 0, false);
        second = start(cluster, ports, 1, false);
        third = start(cluster, ports, 2, false);
        lite = start(cluster, ports, 3, true);
        awaitWholeCluster();
        firstApi = HttpApi.local(first, SECURITY, false);
        secondApi = HttpApi.local(second, SECURITY, false);
        client = Nuntius.connect(uri(firstApi), OPERATOR);
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), OPERATOR);
    }

    @AfterAll
    static void close() {
        for (AutoCloseable open :
                new AutoCloseable[] {failover, client, secondApi, firstApi, lite, third, second, first}) {
            try {
                if (open != null) open.close();
            } catch (Exception ignored) {
                // the others still have to be closed
            }
        }
    }

    private static void awaitWholeCluster() throws Exception {
        await(() ->
                Stream.of(first, second, third, lite).allMatch(n -> n.members().size() == 4 && n.isReady()));
        // A member cut off for long leaves the CP group for a while. With two members left, one more
        // cut would take the majority away.
        await(() -> Stream.of(first, second, third)
                .flatMap(n -> n.cp().groups().stream())
                .filter(g -> g.name().equals("cp-structures"))
                .allMatch(g -> g.leader() != null && g.members().size() == 3));
        await(() -> leader(null) != null);
    }

    /** The leader of the CP structures seen by a CP member that is not {@code except}, itself excluded. */
    private static Member leader(Member except) {
        return Stream.of(first, second, third)
                .filter(n -> !n.localMember().equals(except))
                .flatMap(n -> n.cp().groups().stream())
                .filter(g -> g.name().equals("cp-structures"))
                .map(CpGroupInfo::leader)
                .filter(m -> m != null && !m.equals(except))
                .findFirst()
                .orElse(null);
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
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

    /** A name that no other test uses. */
    private static String name() {
        return "contract-é/*" + UUID.randomUUID();
    }

    /** Two members and a client of the first. The map "guarded" is written with both only. */
    private static final class Pair implements AutoCloseable {
        final LegioNode left;
        final LegioNode right;
        final HttpApi api;
        final Legio client;

        Pair() throws Exception {
            int[] ports = TestPorts.free(2);
            String cluster = UUID.randomUUID().toString();
            left = guarded(cluster, ports, 0);
            right = guarded(cluster, ports, 1);
            await(() -> left.members().size() == 2 && right.members().size() == 2 && left.isReady());
            api = HttpApi.local(left, SECURITY, false);
            client = Nuntius.connect(uri(api), OPERATOR);
        }

        private static LegioNode guarded(String cluster, int[] ports, int index) {
            return LegioNode.start(config(cluster, ports[index])
                    .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                    .partitionCount(7)
                    .map(
                            "guarded",
                            io.fginc.legio.MapConfig.builder().minClusterSize(2).build())
                    .build());
        }

        @Override
        public void close() throws IOException {
            client.close();
            api.close();
            right.close();
            left.close();
        }
    }

    private interface Use {
        void on(Legio legio, String name) throws Exception;
    }

    private interface Reading {
        Object of(Legio legio, String name) throws Exception;
    }

    /**
     * How an application uses one type.
     *
     * @param first   creates an object of three elements, worth 3 for a number
     * @param reading what {@code empty} is for a name without object
     * @param measure the one that must be 3 after {@code first}
     */
    private record Usage(Use first, Reading reading, Object empty, String measure, boolean local) {}

    private static Usage usage(String type) {
        return switch (type) {
            case MAP ->
                new Usage((l, n) -> l.map(n).putAll(THREE), (l, n) -> l.map(n).size(), 0, "entries", false);
            case REPLICATED_MAP ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.replicatedMap(n).put(k, k);
                        },
                        (l, n) -> l.replicatedMap(n).size(),
                        0,
                        "entries",
                        true);
            case MULTIMAP ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.multiMap(n).add(k, "v");
                        },
                        (l, n) -> l.multiMap(n).values("1"),
                        List.of(),
                        "keys",
                        false);
            case RING_BUFFER ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.ringBuffer(n, 10).add(k);
                        },
                        (l, n) -> l.ringBuffer(n, 10).bounds().size(),
                        0,
                        "elements",
                        false);
            case QUEUE ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.queue(n, 10).offer(k);
                        },
                        (l, n) -> l.queue(n, 10).size(),
                        0,
                        "elements",
                        false);
            case LIST ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.list(n).add(k);
                        },
                        (l, n) -> l.list(n).size(),
                        0,
                        "elements",
                        false);
            case TOPIC ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.topic(n, 10).publish(k);
                        },
                        (l, n) -> first.memberTopic(n, 10).read(0, 10).messages(),
                        List.of(),
                        "elements",
                        false);
            case SET ->
                new Usage(
                        (l, n) -> {
                            for (String k : THREE.keySet()) l.crdtSet(n).add(k);
                        },
                        (l, n) -> l.crdtSet(n).size(),
                        0,
                        "elements",
                        true);
            case COUNTER ->
                new Usage(
                        (l, n) -> l.counter(n).addAndGet(3),
                        (l, n) -> l.counter(n).get(),
                        0L,
                        "total",
                        true);
            case ATOMIC_LONG ->
                new Usage((l, n) -> session(l, s -> s.set(n, 3)), (l, n) -> read(l, s -> s.get(n)), 0L, "value", false);
            case ATOMIC_REFERENCE ->
                new Usage(
                        (l, n) -> l.atomicReference(n).set("abc"),
                        (l, n) -> l.atomicReference(n).get(),
                        null,
                        "bytes",
                        false);
            case CP_MAP ->
                new Usage(
                        (l, n) -> session(l, s -> {
                            for (String k : THREE.keySet()) s.mapPut(n, k, k);
                        }),
                        (l, n) -> read(l, s -> s.mapSize(n)),
                        0,
                        "entries",
                        false);
            case SEMAPHORE ->
                new Usage(
                        (l, n) -> session(l, s -> s.initSemaphore(n, 3)),
                        (l, n) -> read(l, s -> s.availablePermits(n)),
                        0,
                        "available",
                        false);
            default -> throw new AssertionError("No test of type " + type);
        };
    }

    private static final Map<String, String> THREE = Map.of("1", "1", "2", "2", "3", "3");

    private interface InSession {
        void run(io.fginc.legio.api.Coordination session) throws Exception;
    }

    private interface FromSession {
        Object run(io.fginc.legio.api.Coordination session) throws Exception;
    }

    private static void session(Legio legio, InSession use) throws Exception {
        try (var session = legio.openSession(Duration.ofSeconds(30))) {
            use.run(session);
        }
    }

    private static Object read(Legio legio, FromSession use) throws Exception {
        try (var session = legio.openSession(Duration.ofSeconds(30))) {
            return use.run(session);
        }
    }

    private static final Set<String> TYPES = Set.of(
            MAP,
            REPLICATED_MAP,
            MULTIMAP,
            RING_BUFFER,
            QUEUE,
            LIST,
            TOPIC,
            SET,
            COUNTER,
            SEMAPHORE,
            ATOMIC_LONG,
            ATOMIC_REFERENCE,
            CP_MAP);

    @ParameterizedTest
    @EnumSource
    void everyTypeIsListedMeasuredDestroyedAndUsedAgain(Mode mode) throws Exception {
        var legio = legio(mode);
        var objects = legio.objects();
        assertTrue(legio.capabilities().contains(Capabilities.OBJECTS));
        for (String type : TYPES) {
            String name = name();
            var usage = usage(type);
            var ref = new Ref(type, name);
            assertFalse(objects.list(type).objects().contains(ref), type);
            assertFalse(objects.destroy(type, name), type + " never written");
            assertEquals(0, measures(objects.statistics(type, name), usage).get(usage.measure()), type);

            usage.first().on(legio, name);
            assertTrue(objects.list(type).objects().contains(ref), type);
            assertTrue(objects.list().objects().contains(ref), type);
            assertTrue(objects.list(type).complete(), type);
            var statistics = objects.statistics(ref);
            assertEquals(ref, statistics.object());
            assertEquals(3, measures(statistics, usage).get(usage.measure()), statistics.toString());
            assertEquals(usage.local(), statistics.cluster().isEmpty(), statistics.toString());

            assertTrue(objects.destroy(ref), type);
            assertEquals(usage.empty(), usage.reading().of(legio, name), type);
            assertFalse(objects.destroy(ref), type + " twice");
            assertFalse(objects.list(type).objects().contains(ref), type);
            for (Mode other : Mode.values())
                await(() -> {
                    try {
                        return java.util.Objects.equals(
                                usage.empty(), usage.reading().of(legio(other), name));
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });

            usage.first().on(legio, name);
            assertEquals(3, measures(objects.statistics(ref), usage).get(usage.measure()), type + " used again");
            assertTrue(objects.destroy(ref), type);
        }
    }

    private static Map<String, Long> measures(Statistics statistics, Usage usage) {
        return usage.local() ? statistics.local() : statistics.cluster();
    }

    /** The counters of a member are its own, those of the cluster are the same whoever answers. */
    @Test
    void theLocalMeasuresAreThoseOfTheMemberThatAnswers() throws Exception {
        String name = name();
        first.map(name).putAll(THREE);
        for (int i = 0; i < 5; i++)
            for (String key : THREE.keySet()) second.map(name).get(key);
        long hits = 0;
        for (var node : List.of(first, second, third)) {
            var statistics = node.objects().statistics(MAP, name);
            assertEquals(node.localMember().uuid(), statistics.observer().uuid());
            assertEquals(15, statistics.cluster().get("hits"));
            hits += statistics.local().get("hits");
        }
        assertEquals(15, hits, "each hit is counted by one member");
        assertEquals(0, lite.objects().statistics(MAP, name).local().get("entries"), "a lite member holds nothing");
        assertEquals(
                first.localMember().uuid(),
                client.objects().statistics(MAP, name).observer().uuid());
    }

    @ParameterizedTest
    @EnumSource
    void aHandleOpenedBeforeWritesInANewObject(Mode mode) throws Exception {
        String name = name();
        var legio = legio(mode);
        var queue = legio.queue(name, 2);
        var ring = legio.ringBuffer(name, 2);
        assertTrue(queue.offer("old"));
        var list = legio.list(name);
        for (String element : List.of("1", "2", "3")) list.add(element);
        String cursor = list.page(null, 1).next();
        long old = ring.add("old");
        assertThrows(Exception.class, () -> legio.queue(name, 5).offer("other capacity"));
        assertTrue(first.objects().destroy(QUEUE, name));
        assertTrue(first.objects().destroy(RING_BUFFER, name));
        assertTrue(first.objects().destroy(LIST, name));
        assertThrows(java.util.ConcurrentModificationException.class, () -> list.page(cursor, 1), "destroyed");
        assertThrows(IndexOutOfBoundsException.class, () -> list.get(0));
        for (String element : List.of("4", "5")) list.add(element);
        assertThrows(java.util.ConcurrentModificationException.class, () -> list.page(cursor, 1), "another list");
        assertEquals(List.of("4", "5"), list.page(null, 9).elements());
        assertNull(queue.peek());
        assertTrue(legio.queue(name, 5).offer("new"), "the first writer sets the capacity again");
        long next = ring.add("new");
        assertTrue(next > old, next + " after " + old);
        assertThrows(io.fginc.legio.api.SequenceGoneException.class, () -> ring.read(old, 1));
        assertEquals(
                "new",
                ring.read(LegioRingBuffer.OLDEST, 1).elements().getFirst().value());
        assertEquals("new", legio.queue(name, 5).poll());
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aWaitGoesOnAndListenersFollowTheNewObject(Mode mode) throws Exception {
        String name = name();
        var legio = legio(mode);
        var items = new ConcurrentLinkedQueue<String>();
        var entries = new ConcurrentLinkedQueue<String>();
        var messages = new ConcurrentLinkedQueue<String>();
        try (var queue = legio.queue(name).addItemListener(e -> items.add(e.type() + " " + e.value()), true);
                var set = legio.crdtSet(name)
                        .addItemListener(
                                e -> items.add((e.type() == ItemEvent.Type.ADDED ? "set+ " : "set- ") + e.value()),
                                true);
                var map = legio.map(name).addEntryListener(e -> entries.add(e.type() + " " + e.key()), true);
                var topic = legio.topic(name, 10).addMessageListener(new TopicListener<String>() {
                    @Override
                    public void onMessage(TopicMessage<String> message) {
                        messages.add(message.value());
                    }

                    @Override
                    public void onLost(long cursor, long count) {
                        messages.add("lost " + count);
                    }
                })) {
            legio.queue(name).offer("a");
            legio.crdtSet(name).add("s");
            legio.map(name).put("k", "v");
            legio.topic(name, 10).publish("m1");
            await(() -> items.size() == 2 && entries.size() == 1 && messages.size() == 1);

            for (String type : List.of(QUEUE, SET, MAP, TOPIC))
                assertTrue(legio.objects().destroy(type, name), type);
            await(() -> items.size() == 4);
            var waiting = CompletableFuture.supplyAsync(() -> {
                try {
                    return legio.queue(name).poll(Duration.ofSeconds(20));
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            Thread.sleep(200);
            legio.objects().destroy(QUEUE, name);
            legio.queue(name).offer("b");
            legio.map(name).put("k2", "v");
            legio.topic(name, 10).publish("m2");
            assertEquals("b", waiting.get(20, TimeUnit.SECONDS));
            await(() -> items.size() == 6 && entries.size() == 2 && messages.size() == 3);
        }
        assertEquals(
                List.of("ADDED a", "ADDED b", "REMOVED a", "REMOVED b", "set+ s", "set- s"),
                items.stream().sorted().toList());
        assertEquals(List.of("ADDED k", "ADDED k2"), List.copyOf(entries), "no event per entry, as for clear");
        assertEquals(List.of("m1", "lost -1", "m2"), List.copyOf(messages));
    }

    @ParameterizedTest
    @EnumSource
    void whatIsHeldOrWaitedForIsRefused(Mode mode) throws Exception {
        String name = name();
        var objects = legio(mode).objects();
        try (var session = second.openSession(Duration.ofSeconds(30))) {
            long fence = session.tryLock(name, Duration.ofSeconds(5));
            assertTrue(fence > 0);
            assertTrue(session.initSemaphore(name, 2));
            assertTrue(session.tryAcquire(name, 1, Duration.ofSeconds(5)));
            assertEquals(
                    Map.of("holds", 1L, "waiters", 0L),
                    objects.statistics(LOCK, name).cluster());
            assertEquals(
                    Map.of("available", 1L, "held", 1L, "waiters", 0L),
                    objects.statistics(SEMAPHORE, name).cluster());
            assertThrows(IllegalStateException.class, () -> objects.destroy(LOCK, name));
            assertThrows(IllegalStateException.class, () -> objects.destroy(SEMAPHORE, name));
            assertTrue(session.isLocked(name), "nothing changed");
            session.unlock(name);
            session.release(name, 1);
            assertFalse(objects.destroy(LOCK, name), "a free lock keeps nothing");
            assertTrue(objects.destroy(SEMAPHORE, name));
            var latch = second.countDownLatch(name);
            assertTrue(latch.trySetCount(2));
            var waiting = CompletableFuture.supplyAsync(() -> {
                try {
                    return legio(mode).countDownLatch(name).await(Duration.ofSeconds(30));
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            latch.countDown();
            assertTrue(objects.list(COUNT_DOWN_LATCH).objects().contains(new Ref(COUNT_DOWN_LATCH, name)));
            assertEquals(
                    Map.of("count", 1L),
                    objects.statistics(COUNT_DOWN_LATCH, name).cluster());
            assertThrows(IllegalStateException.class, () -> objects.destroy(COUNT_DOWN_LATCH, name));
            assertEquals(1, latch.getCount(), "nothing changed");
            assertFalse(waiting.isDone(), "nobody is told that everything was counted");
            latch.countDown();
            assertTrue(waiting.get(30, TimeUnit.SECONDS));
            assertFalse(objects.destroy(COUNT_DOWN_LATCH, name), "a latch at zero keeps nothing");
            assertTrue(session.tryLock(name, Duration.ofSeconds(5)) > fence, "tokens keep growing");
            session.unlock(name);
            assertTrue(session.initSemaphore(name, 7), "a new semaphore");
        }
        assertTrue(objects.destroy(SEMAPHORE, name));
    }

    @ParameterizedTest
    @EnumSource
    void onlyTheExactNameIsDestroyed(Mode mode) throws Exception {
        var legio = legio(mode);
        String prefix = "exact-" + UUID.randomUUID();
        for (String name : List.of(prefix, prefix + "-1", prefix + "*"))
            legio.queue(name).offer("x");
        assertTrue(legio.objects().destroy(QUEUE, prefix + "*"), "a name like another");
        assertFalse(legio.objects().destroy(QUEUE, prefix + "*"));
        assertEquals(1, legio.queue(prefix).size());
        assertEquals(1, legio.queue(prefix + "-1").size());
        legio.map(prefix).put("k", "v");
        assertTrue(legio.objects().destroy(QUEUE, prefix));
        assertEquals("v", legio.map(prefix).get("k"), "the map of the same name is another object");

        for (String reserved : List.of("__legio.control", "__legio-data.legio-collections.queues"))
            assertThrows(IllegalArgumentException.class, () -> legio.objects().destroy(MAP, reserved));
        assertThrows(IllegalArgumentException.class, () -> legio.objects().destroy("no-such-type", prefix));
        assertThrows(IllegalArgumentException.class, () -> legio.objects().list("*"));
        assertTrue(legio.objects().list().objects().stream()
                .noneMatch(o -> o.name().startsWith("__legio")));
    }

    /** Too few members to write the map are too few to destroy it: nothing changes, and the caller knows it. */
    @ParameterizedTest
    @EnumSource(names = {"MEMBER", "CLIENT"})
    void aDestructionNeedsTheMembersThatAWriteNeeds(Mode mode) throws Exception {
        try (var members = new Pair()) {
            var legio = mode == Mode.MEMBER ? members.left : members.client;
            legio.map("guarded").putAll(THREE);
            members.right.close();
            await(() -> members.left.members().size() == 1);
            var refused =
                    assertThrows(LegioException.class, () -> legio.objects().destroy(MAP, "guarded"));
            assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
            assertEquals(
                    3,
                    members.left.objects().statistics(MAP, "guarded").cluster().get("entries"));
        }
    }

    private static int status(LegioException refused) {
        return ((HttpStatusException) refused.getCause()).statusCode();
    }

    /** Even a client that may write the map: a destruction is the operator's. */
    @Test
    void onlyTheOperatorListsMeasuresAndDestroys() throws Exception {
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", OPERATOR, "LEGIO_HTTP_CLIENTS", "app:app-token-123456789:rw=mine"));
        first.map("mine").put("k", "v");
        try (var api = HttpApi.local(first, security, false);
                var app = Nuntius.connect(uri(api), "app-token-123456789");
                var stranger = Nuntius.connect(uri(api))) {
            assertEquals("v", app.map("mine").get("k"));
            for (var caller : List.of(app, stranger)) {
                int expected = caller == app ? 403 : 401;
                for (org.junit.jupiter.api.function.Executable call :
                        List.<org.junit.jupiter.api.function.Executable>of(
                                () -> caller.objects().list(),
                                () -> caller.objects().statistics(MAP, "mine"),
                                () -> caller.objects().destroy(MAP, "mine"))) {
                    assertEquals(expected, status(assertThrows(LegioException.class, call)));
                }
            }
            assertEquals("v", first.map("mine").get("k"));
        }
        // Without a token, reading is open on the loopback interface. Destroying is not.
        try (var api = HttpApi.local(first);
                var anonymous = Nuntius.connect(uri(api))) {
            assertTrue(anonymous.objects().list(MAP).objects().contains(new Ref(MAP, "mine")));
            assertEquals(
                    403,
                    status(assertThrows(
                            LegioException.class, () -> anonymous.objects().destroy(MAP, "mine"))));
        }
        assertTrue(first.objects().destroy(MAP, "mine"));
    }

    @Test
    void aDestructionIsAnAdministrationChangeInTheAudit() throws Exception {
        client.objects().destroy(MAP, name());
        client.objects().list(MAP);
        try (var http = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(uri(firstApi).resolve("/cluster/audit"))
                    .header("Authorization", "Bearer " + OPERATOR)
                    .build();
            String audit =
                    http.send(request, HttpResponse.BodyHandlers.ofString()).body();
            assertTrue(audit.contains("\"action\":\"object.destroy\",\"result\":\"accepted\""), audit);
            assertFalse(audit.contains("contract-"), "no name of the application in the audit");
            assertFalse(audit.contains("object.list"), "reading is not a change");
        }
    }

    @Test
    void anOlderServerIsReportedAsUnsupported() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/portable/", ex -> Http.sendError(ex, 404, "Unknown operation"));
        server.start();
        try (var remote = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()), OPERATOR)) {
            for (org.junit.jupiter.api.function.Executable call : List.<org.junit.jupiter.api.function.Executable>of(
                    () -> remote.objects().list(), () -> remote.objects().destroy(MAP, "m"))) {
                var refused = assertThrows(UnsupportedCapabilityException.class, call);
                assertEquals(Capabilities.OBJECTS, refused.capability());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void withoutCpMembersTheirTypesAreUnknown() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var alone =
                LegioNode.start(config(UUID.randomUUID().toString(), port).build())) {
            alone.queue("q", 5).offer("x");
            assertEquals(List.of(new Ref(QUEUE, "q")), alone.objects().list().objects());
            assertThrows(IllegalArgumentException.class, () -> alone.objects().destroy(LOCK, "l"));
        }
    }
}
