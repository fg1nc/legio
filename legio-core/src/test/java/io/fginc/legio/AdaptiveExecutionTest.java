package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.AdaptiveStats;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Speculative and adaptive execution of dataset jobs on three real nodes in this JVM. */
class AdaptiveExecutionTest {

    /** Whether the slow task of a test run already slept: its copy does not. */
    private static final Map<String, AtomicBoolean> SLEPT = new ConcurrentHashMap<>();

    /** Counts the copies that run at the same time, per run id. */
    private static final Map<String, CountDownLatch> COPIES = new ConcurrentHashMap<>();

    private static final AdaptiveExecution SETTINGS = AdaptiveExecution.DEFAULT
            .withTargetPartitionBytes(4 << 10)
            .withSkew(4, 8 << 10)
            .withSpeculation(1.5, 0.75, Duration.ofMillis(200));

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "adaptive-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady() && n.members().size() == 3));
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aSkewedGroupIsSplitByKeyAndCountsEveryValue() {
        AdaptiveStats before = Datasets.on(a).adaptiveStats();
        Map<Long, Integer> sizes = Datasets.on(a)
                .range(0, 40_000, 6)
                .toKeyed(AdaptiveExecutionTest::skewedKey, n -> n)
                .groupByKey(Partitioning.hash(12))
                .mapValues(List::size)
                .collectAsMap();

        assertEquals(expectedSizes(), sizes);
        AdaptiveStats job = Datasets.on(a).adaptiveStats().minus(before);
        assertTrue(job.adaptedStages() >= 1, job::toString);
        assertTrue(job.splitPartitions() >= 1, job::toString);
        var finished = Datasets.on(c).jobDiagnostics().getFirst();
        assertEquals(DatasetJob.Status.SUCCEEDED, finished.job().status());
        var writer = finished.stages().get(0);
        var reader = finished.stages().get(1);
        assertTrue(writer.shuffleBytes() > 0);
        assertEquals(0, reader.shuffleBytes());
        assertEquals(List.of(0), reader.parents());
        assertTrue(reader.durationMicros() > 0);
        assertEquals(3, reader.slowest().size());
        assertTrue(reader.slowest().getFirst().durationMicros()
                >= reader.slowest().getLast().durationMicros());
    }

    @Test
    void aJoinWithASkewedSideStaysExact() {
        AdaptiveStats before = Datasets.on(b).adaptiveStats();
        KeyedDataset<Long, Long> left =
                Datasets.on(b).range(0, 40_000, 6).toKeyed(AdaptiveExecutionTest::skewedKey, n -> 1L);
        KeyedDataset<Long, String> right = Datasets.on(b).range(0, 2_000, 3).toKeyed(n -> n, n -> "name-" + n);

        Map<Long, Long> joined = left.join(right, Partitioning.hash(12))
                .mapValues(pair -> 1L)
                .reduceByKey(Long::sum)
                .collectAsMap();

        Map<Long, Long> expected = new HashMap<>();
        expectedSizes().forEach((key, count) -> {
            if (key < 2_000) {
                expected.put(key, (long) count);
            }
        });
        assertEquals(expected, joined);
        var stages = Datasets.on(c).jobDiagnostics().getFirst().stages();
        assertEquals(List.of(0, 1), stages.get(2).parents());
        AdaptiveStats job = Datasets.on(b).adaptiveStats().minus(before);
        assertTrue(job.splitPartitions() >= 1, job::toString);
    }

    @Test
    void manySmallPartitionsAreReadByFewerTasks() {
        AdaptiveStats before = Datasets.on(a).adaptiveStats();
        Map<Long, Long> counts = Datasets.on(a)
                .range(0, 3_000, 6)
                .toKeyed(n -> n % 5, n -> 1L)
                .reduceByKey(Long::sum, Partitioning.hash(64))
                .collectAsMap();

        assertEquals(Map.of(0L, 600L, 1L, 600L, 2L, 600L, 3L, 600L, 4L, 600L), counts);
        AdaptiveStats job = Datasets.on(a).adaptiveStats().minus(before);
        assertTrue(job.coalescedPartitions() >= 50, job::toString);
    }

    @Test
    void undeclaredFunctionsAndEffectfulActionsAreNeverCopied() {
        var datasets = Datasets.on(a);
        var pure = datasets.forPureFunctions();
        AdaptiveStats before = datasets.adaptiveStats();
        assertEquals(
                1200,
                datasets.range(0, 1200, 6)
                        .map(AdaptiveExecutionTest::stallFirst)
                        .count());
        pure.range(0, 1200, 6).foreach(AdaptiveExecutionTest::stallFirst);
        assertEquals(0, datasets.adaptiveStats().minus(before).speculativeTasks());
    }

    private static long stallFirst(long n) {
        if (n == 0) {
            try {
                Thread.sleep(800);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return n;
    }

    @Test
    void aLateTaskIsCopiedElsewhereAndItsAccumulatorCountsOnce() {
        String run = UUID.randomUUID().toString();
        SLEPT.put(run, new AtomicBoolean());
        Accumulator<Long> seen = Datasets.on(a).counter();
        AdaptiveStats before = Datasets.on(a).adaptiveStats();
        long start = System.nanoTime();

        long count = Datasets.on(a)
                .forPureFunctions()
                .range(0, 1_200, 6)
                .map(n -> {
                    seen.add(1L);
                    if (n == 0 && SLEPT.get(run).compareAndSet(false, true)) {
                        try {
                            Thread.sleep(30_000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return n;
                })
                .count();

        long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        SLEPT.remove(run);
        assertEquals(1_200, count);
        assertEquals(1_200L, seen.value(), "the copy and the late task count once");
        assertTrue(millis < 15_000, "the copy finished the job in " + millis + " ms");
        AdaptiveStats job = Datasets.on(a).adaptiveStats().minus(before);
        assertTrue(job.speculativeTasks() >= 1 && job.speculativeWins() >= 1, job::toString);
        assertTrue(Datasets.on(b).jobDiagnostics().getFirst().stages().get(0).retries() >= 1);
    }

    /** Copies wait for one another: the job only ends if all the late tasks of the member run again at once. */
    @Test
    void everyTaskOfAStalledMemberIsCopiedAtOnceByDefault() {
        int[] ports = TestPorts.free(5);
        var nodes = new ArrayList<LegioNode>();
        for (int port : ports)
            nodes.add(start(settings("stalled-" + cluster, port, ports).taskConcurrency(4)));
        await(
                "5 workers",
                () -> nodes.stream()
                        .allMatch(n ->
                                n.serviceDirectory().targets(Datasets.SERVICE).size() == 5
                                        && n.serviceDirectory()
                                                        .targets(ClusterExecutor.SERVICE)
                                                        .size()
                                                == 5));
        String run = UUID.randomUUID().toString();
        COPIES.put(run, new CountDownLatch(4));

        long count = Datasets.on(nodes.getFirst())
                .forPureFunctions()
                .range(0, 20, 20)
                .map(n -> {
                    // One partition per element and four per member: those of one member stall.
                    if (n % 5 == 0) {
                        boolean copy = !SLEPT.computeIfAbsent(run + n, k -> new AtomicBoolean())
                                .compareAndSet(false, true);
                        try {
                            if (copy) {
                                COPIES.get(run).countDown();
                                COPIES.get(run).await(20, TimeUnit.SECONDS);
                            } else {
                                Thread.sleep(60_000);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return n;
                })
                .count();

        assertEquals(20, count);
        assertEquals(0, COPIES.get(run).getCount(), "copies running at once");
        assertEquals(4, Datasets.on(nodes.getFirst()).adaptiveStats().speculativeTasks());
    }

    /** Three hot keys of 10,000 values each, then 2,000 keys of 5 values. */
    private static long skewedKey(long n) {
        return n < 30_000 ? 100_000 + n % 3 : n % 2_000;
    }

    private static Map<Long, Integer> expectedSizes() {
        Map<Long, Integer> sizes = new HashMap<>();
        IntStream.range(0, 40_000).forEach(n -> sizes.merge(skewedKey(n), 1, Integer::sum));
        return sizes;
    }

    private LegioNode start(int port, int... seedPorts) {
        return start(settings(cluster, port, seedPorts));
    }

    private LegioNode start(LegioConfig.Builder builder) {
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static LegioConfig.Builder settings(String cluster, int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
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
                .operationTimeout(Duration.ofSeconds(10))
                .option(DatasetOptions.ADAPTIVE, SETTINGS);
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return builder;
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
