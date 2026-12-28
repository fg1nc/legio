package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.DatasetService;
import io.fginc.legio.dataset.api.BroadcastLimit;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.DatasetDiagnostics;
import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.dataset.api.Row;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Joins that copy their small side to three real nodes in this JVM. */
class BroadcastJoinTest {

    /** By test run: what holds the tasks of the join until the test has looked. */
    private static final Map<String, CountDownLatch> GATES = new ConcurrentHashMap<>();
    /** By test run: the sources' readers closed. */
    private static final Map<String, List<Integer>> CLOSED = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String run = UUID.randomUUID().toString();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        GATES.put(run, new CountDownLatch(1));
        CLOSED.put(run, new CopyOnWriteArrayList<>());
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory()
                                                .targets(Datasets.SERVICE)
                                                .size()
                                        == 3));
    }

    @AfterEach
    void stopAll() {
        GATES.remove(run).countDown();
        started.forEach(l -> l.node().crash());
        CLOSED.remove(run);
    }

    @Test
    void itFindsTheEntriesOfTheOrdinaryJoins() {
        // Keys on one side only, on both, several times on each, and null values.
        KeyedDataset<Integer, String> large = Datasets.on(a)
                .fromCollection(IntStream.range(0, 400).boxed().toList(), 7)
                .toKeyed(i -> i % 90, i -> i % 11 == 0 ? null : "l" + i);
        KeyedDataset<Integer, String> small = Datasets.on(a)
                .fromCollection(IntStream.range(0, 60).boxed().toList(), 3)
                .toKeyed(i -> i % 40 + 70, i -> i % 7 == 0 ? null : "s" + i);
        KeyedDataset<Integer, String> none = small.filter((k, v) -> false);

        for (KeyedDataset<Integer, String> right : List.of(small, none)) {
            assertEquals(sorted(large.join(right)), sorted(large.broadcastJoin(right)));
            assertEquals(sorted(large.leftJoin(right)), sorted(large.broadcastLeftJoin(right)));
        }
        assertEquals(List.of(), sorted(none.broadcastLeftJoin(small)));
        assertFalse(sorted(large.broadcastJoin(small)).isEmpty());
    }

    @Test
    void theLargeSideStaysInItsStageAndKeepsItsPartitioning() {
        Map<Integer, String> byNumber = a.memberMap("orders");
        byNumber.putAll(Map.of(1, "FR", 2, "BE", 3, "FR", 4, "IT"));
        KeyedDataset<String, Integer> countries = Datasets.on(a)
                .fromCollection(List.of("FR", "BE"), 1)
                .toKeyed(country -> country, country -> country.equals("FR") ? 20 : 21);
        KeyedDataset<Integer, String> orders = Datasets.on(a).fromMap("orders");

        var joined = orders.values().keyBy(country -> country).broadcastJoin(countries);
        assertEquals("""
                Stage 0 (1 task): 1 slices → toKeyed → shuffle 0 (hash, 1 partitions)
                Stage 1 (271 tasks): broadcast join of map 'orders' → values → toKeyed with all of shuffle 0 (16777216 bytes at \
                most) → result""", joined.explain().strip());
        assertEquals(3, joined.count());

        // Entries still sit where the map keeps them: the reduction by the same partitioning does not move them.
        var kept = orders.broadcastLeftJoin(orders.filter((k, v) -> v.equals("FR")))
                .partitionBy(Partitioning.likeMaps());
        assertEquals(2, kept.explain().strip().lines().count(), kept.explain());
        assertEquals(4, kept.count());
    }

    @Test
    void severalSmallSidesAreJoinedInOneStage() {
        var numbers = Datasets.on(a).range(0, 1_000, 6).keyBy(n -> n % 10);
        var tens = Datasets.on(a).range(0, 10, 2).keyBy(n -> n);
        var twice = numbers.broadcastJoin(tens).broadcastLeftJoin(tens.filter((k, v) -> k < 3));
        assertEquals(3, twice.explain().strip().lines().count(), twice.explain());
        assertEquals(1_000, twice.count());
        assertEquals(300, twice.values().filter(j -> j.right().present()).count());

        // And under an ordinary join, a cache or a second broadcast's small side.
        var cached =
                numbers.broadcastJoin(tens).mapValues(j -> j.left() + j.right()).cache();
        long expected = numbers.join(tens)
                .mapValues(j -> j.left() + j.right())
                .values()
                .reduce(Long::sum)
                .orElseThrow();
        assertEquals(expected, cached.values().reduce(Long::sum).orElseThrow());
        assertEquals(expected, cached.values().reduce(Long::sum).orElseThrow());
        assertEquals(1_000, tens.join(cached).count());
        assertEquals(
                1_000,
                cached.join(numbers.broadcastJoin(tens).filter((k, v) -> v.left() < 10))
                        .count());
        assertEquals(1_000, tens.broadcastJoin(numbers.broadcastJoin(tens)).count());
        cached.unpersist();
    }

    @Test
    void aMemberHoldsOneCopyForAllItsTasksUntilTheJobEnds() throws Exception {
        String gate = run;
        int size = 40_000;
        var small = Datasets.on(a)
                .fromCollection(IntStream.range(0, 4).boxed().toList(), 2)
                .toKeyed(i -> i, i -> new byte[size / 4]);
        DatasetStats before = clusterStats();
        var count = Datasets.on(a)
                .range(0, 2_400, 24)
                .keyBy(n -> (int) (n % 8))
                .broadcastJoin(small)
                .values()
                .map(v -> {
                    passGate(gate);
                    return v;
                })
                .countAsync();
        await("a copy on each member", () -> started.stream().allMatch(n -> held(n) > size));
        started.forEach(n -> assertTrue(held(n) < size + 1_000, "one copy: " + held(n)));
        GATES.get(run).countDown();
        assertEquals(1_200, count.get(30, TimeUnit.SECONDS));
        await("copies released", () -> started.stream().allMatch(n -> held(n) == 0));

        DatasetStats moved = clusterStats().minus(before);
        long read = moved.shuffleBytesReadLocally() + moved.shuffleBytesReadRemotely();
        assertEquals(3 * moved.shuffleBytesWritten(), read, "each member read the small side once, and nothing else");
        var stages = Datasets.on(a).jobDiagnostics().getFirst().stages().values();
        assertEquals(
                moved.shuffleBytesReadRemotely(),
                stages.stream()
                        .mapToLong(DatasetDiagnostics.Stage::receivedBytes)
                        .sum());
        assertTrue(moved.shuffleBytesReadRemotely() > 0, moved::toString);
    }

    @Test
    void copiesAreReleasedAfterAFailureAndACancellation() {
        String gate = run;
        var small = Datasets.on(a).range(0, 100, 2).keyBy(n -> n);
        var joined = Datasets.on(a).range(0, 1_000, 12).keyBy(n -> n % 100).broadcastJoin(small);

        var failing = joined.values().map(v -> {
            passGate(gate);
            throw new IllegalStateException("refused");
        });
        var failed = failing.countAsync();
        await("copies", () -> started.stream().allMatch(n -> held(n) > 0));
        GATES.get(run).countDown();
        assertThrows(Exception.class, failed::join);
        await("copies released", () -> started.stream().allMatch(n -> held(n) == 0));

        GATES.put(run, new CountDownLatch(1));
        var cancelled = joined.values()
                .map(v -> {
                    passGate(gate);
                    return v;
                })
                .countAsync();
        await("copies", () -> started.stream().allMatch(n -> held(n) > 0));
        cancelled.cancel(true);
        await("copies released", () -> started.stream().allMatch(n -> held(n) == 0));
    }

    @Test
    void aSmallSideOverItsLimitFailsTheActionAndNoMember() {
        var small = Datasets.on(a).range(0, 5_000, 3).toKeyed(n -> n, n -> "value " + n);
        var large = Datasets.on(a).range(0, 10_000, 6).keyBy(n -> n);
        var error = assertThrows(
                LegioException.class,
                () -> large.broadcastJoin(small, BroadcastLimit.bytes(10_000)).count());
        assertTrue(
                error.getMessage()
                        .matches("The small side of a broadcast join takes \\d+ bytes, its limit is 10000: .*"),
                error.getMessage());
        started.forEach(n -> assertEquals(0, held(n), "never copied"));
        assertTrue(Datasets.on(a).jobs().getFirst().error().contains("its limit is 10000"));

        // The limit counts exactly what is copied.
        long bytes = Long.parseLong(error.getMessage().replaceAll("\\D*(\\d+) bytes.*", "$1"));
        assertEquals(
                5_000, large.broadcastJoin(small, BroadcastLimit.bytes(bytes)).count());
        assertThrows(
                LegioException.class,
                () -> large.broadcastJoin(small, BroadcastLimit.bytes(bytes - 1))
                        .count());
        assertThrows(IllegalArgumentException.class, () -> BroadcastLimit.bytes(0));
        assertThrows(IllegalArgumentException.class, () -> BroadcastLimit.bytes(BroadcastLimit.MAX_BYTES + 1));
    }

    @Test
    void withAFallbackTheActionRunsAsAnOrdinaryJoin() {
        BroadcastLimit little = BroadcastLimit.bytes(10_000).withFallback(true);
        var small = Datasets.on(a).range(0, 5_000, 3).toKeyed(n -> n % 4_000, n -> "value " + n);
        var large = Datasets.on(a).range(0, 10_000, 6).keyBy(n -> n % 5_000);

        var joined = large.broadcastLeftJoin(small, little);
        assertTrue(joined.explain().contains("(10000 bytes at most, else left join)"), joined.explain());
        assertEquals(sorted(large.leftJoin(small)), sorted(joined));
        var stages = Datasets.on(a).jobDiagnostics().getFirst().stages();
        assertTrue(stages.get(2).explanation().startsWith("left join of shuffles"), stages::toString);

        // Effects of the action happen once: the first run never reached it.
        long written = joined.keys().map(k -> Row.of(List.of("k"), k)).write(new DatasetIoFixtures.Memory(run));
        DatasetIoFixtures.forget(run);
        assertEquals(joined.count(), written);
        joined.filter((k, v) -> k < 10).mapValues(v -> v.left()).saveToMap("saved-" + run);
        assertEquals(10, a.memberMap("saved-" + run).size());

        // A small side that fits is still broadcast, and one without a fallback still fails.
        assertEquals(
                10_020,
                large.broadcastLeftJoin(small.filter((k, v) -> k < 10), little).count());
        assertThrows(
                LegioException.class,
                () -> joined.broadcastJoin(small, BroadcastLimit.bytes(10_000)).count());
    }

    @Test
    void aMemberKilledWithItsCopyLosesNoEntry() throws Exception {
        String gate = run;
        var small = Datasets.on(a).range(0, 300, 3).keyBy(n -> n);
        var large = Datasets.on(a).range(0, 6_000, 24).keyBy(n -> n % 400);
        var pairs = large.broadcastLeftJoin(small)
                .entries()
                .map(e -> {
                    passGate(gate);
                    return e;
                })
                .collectAsync();
        await("a copy on each member", () -> started.stream().allMatch(n -> held(n) > 0));
        c.node().crash();
        started.remove(c);
        LegioNode d = start(TestPorts.free(1)[0], a.localMember().port());
        await("3 members again", () -> d.isReady() && a.members().size() == 3);
        GATES.get(run).countDown();

        assertEquals(sorted(large.leftJoin(small)), sorted(pairs.get(60, TimeUnit.SECONDS)));
        await("copies released", () -> started.stream().allMatch(n -> held(n) == 0));
    }

    @Test
    void theReaderOfTheLargeSideIsClosedAlsoAfterAFailure() {
        var rows = Datasets.on(a).read(new Readers(run, 4)).keyBy(n -> n % 10);
        var small = Datasets.on(a).fromCollection(List.of(1, 2), 1).keyBy(n -> n);
        assertEquals(40 * 2, rows.broadcastJoin(small).count());
        assertEquals(List.of(0, 1, 2, 3), CLOSED.get(run).stream().sorted().toList());

        CLOSED.get(run).clear();
        assertThrows(
                IllegalStateException.class,
                () -> rows.broadcastJoin(small).foreach((k, v) -> {
                    throw new IllegalStateException("refused");
                }));
        await("a reader closed", () -> !CLOSED.get(run).isEmpty());
    }

    /** 100 numbers a split, from readers that say when they are closed. */
    private record Readers(String run, int count) implements DataSource<Integer, Readers.Part> {

        record Part(int number) implements DataSource.Split {}

        @Override
        public List<Part> splits() {
            return IntStream.range(0, count).mapToObj(Part::new).toList();
        }

        @Override
        public Iterator<Integer> read(Part split, Filter filter, TaskContext task) {
            return new Reader(run, split.number());
        }
    }

    private static final class Reader implements Iterator<Integer>, AutoCloseable {
        private final String run;
        private final int split;
        private int next;

        Reader(String run, int split) {
            this.run = run;
            this.split = split;
        }

        @Override
        public boolean hasNext() {
            return next < 100;
        }

        @Override
        public Integer next() {
            return next++;
        }

        @Override
        public void close() {
            CLOSED.get(run).add(split);
        }
    }

    private static void passGate(String run) {
        try {
            GATES.get(run).await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static <K, V> List<String> sorted(KeyedDataset<K, V> data) {
        return sorted(data.entries().collect());
    }

    private static List<String> sorted(List<?> entries) {
        return entries.stream().map(String::valueOf).sorted().toList();
    }

    private static long held(LegioNode node) {
        return ((DatasetService) MemberContext.of(node).engine(io.fginc.legio.dataset.api.DatasetEngine.class))
                .broadcastBytes();
    }

    private DatasetStats clusterStats() {
        return Datasets.on(a)
                .localStats()
                .plus(Datasets.on(b).localStats())
                .plus(Datasets.on(c).localStats());
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("broadcast-" + run)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
