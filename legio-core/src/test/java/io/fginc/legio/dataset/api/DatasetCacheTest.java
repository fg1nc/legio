package io.fginc.legio.dataset.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestMember;
import io.fginc.legio.TestPorts;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.AffinityFrame;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Cached datasets on three real nodes in this JVM. */
class DatasetCacheTest {

    /** Elements computed from the lineage, per test run. */
    private static final Map<String, AtomicInteger> COMPUTED = new ConcurrentHashMap<>();
    /** Per test run: tasks reaching their last element, and the gate that lets them go on. */
    private static final Map<String, CountDownLatch[]> GATES = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-cache-" + UUID.randomUUID();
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
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory()
                                                .targets(Datasets.SERVICE)
                                                .size()
                                        == 3));
        COMPUTED.put(cluster, new AtomicInteger());
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> TestMember.node(l).crash());
        COMPUTED.remove(cluster);
    }

    @Test
    void theFirstActionStoresTheDatasetAndTheNextOnesReadIt() {
        String run = cluster;
        Dataset<Long> squares = Datasets.on(a)
                .range(0, 1_000, 6)
                .map(n -> {
                    COMPUTED.get(run).incrementAndGet();
                    return n * n;
                })
                .cache();
        assertTrue(squares.explain().contains("into cache"), squares.explain());

        assertEquals(1_000, squares.count());
        assertEquals(1_000, COMPUTED.get(run).get());
        assertEquals(6, stored(squares));
        assertTrue(squares.explain().startsWith("Stage 0 (6 tasks): cache "), squares.explain());

        long sum = squares.reduce(Long::sum).orElseThrow();
        List<Long> even = squares.filter(n -> n % 2 == 0).collect();

        assertEquals(IntStream.range(0, 1_000).mapToLong(n -> (long) n * n).sum(), sum);
        assertEquals(500, even.size());
        assertEquals(0L, even.getFirst());
        assertEquals(998L * 998, even.getLast(), "elements keep their order");
        assertEquals(1_000, COMPUTED.get(run).get(), "read back, not computed again");
    }

    @Test
    void aCachedReduceKeepsItsPartitioningAndJoinsAMapInPlace() {
        Map<Integer, String> names = a.memberMap("names");
        Map<Integer, String> expectedNames = new HashMap<>();
        IntStream.range(0, 50).forEach(i -> expectedNames.put(i, "n" + i));
        names.putAll(expectedNames);
        String run = cluster;
        KeyedDataset<Integer, Integer> totals = Datasets.on(a)
                .fromCollection(IntStream.range(0, 500).boxed().toList(), 4)
                .map(i -> {
                    COMPUTED.get(run).incrementAndGet();
                    return i;
                })
                .toKeyed(i -> i % 50, i -> i)
                .reduceByKey(Integer::sum, Partitioning.likeMaps())
                .cache();

        assertEquals(50, totals.count());
        KeyedDataset<Integer, KeyedDataset.Joined<Integer, String>> joined =
                totals.join(Datasets.on(a).<Integer, String>fromMap("names"));
        String plan = joined.explain();
        assertEquals(1, plan.lines().count(), plan);
        assertTrue(plan.contains("join in place of cache"), plan);

        Map<Integer, KeyedDataset.Joined<Integer, String>> result = joined.collectAsMap();
        assertEquals(50, result.size());
        for (int k = 0; k < 50; k++) {
            int key = k;
            int total = IntStream.range(0, 500).filter(i -> i % 50 == key).sum();
            assertEquals(new KeyedDataset.Joined<>(total, "n" + k), result.get(k));
        }
        assertEquals(500, COMPUTED.get(run).get(), "the reduce ran once");
    }

    @Test
    void aMissingChunkFallsBackToTheLineage() throws Exception {
        String run = cluster;
        Dataset<Integer> numbers = Datasets.on(a)
                .publishing(new DatasetJob.Access(
                        Duration.ofMinutes(1), Set.of(b.localMember().uuid()), Set.of()))
                .fromCollection(IntStream.range(0, 300).boxed().toList(), 3)
                .map(i -> {
                    COMPUTED.get(run).incrementAndGet();
                    return i + 1;
                })
                .cache();
        assertEquals(300, numbers.count());

        // Lose a chunk while every manifest stays: the job plans to read the cache, a task finds the hole.
        String map = DatasetCache.mapName(((DatasetPlan.Cached) numbers.plan).id());
        Maps maps = TestMember.node(a).maps();
        byte[] chunk = maps.entries(map).stream()
                .map(Maps.KeyValue::key)
                .filter(k -> AffinityFrame.key(k)[0] == 1)
                .findFirst()
                .orElseThrow();
        maps.invoke(map, chunk, new MapOperation.Delete());
        assertTrue(numbers.explain().contains("cache"), numbers.explain());

        var sum = numbers.reduceTracked(Integer::sum);
        var result = sum.result().get(30, TimeUnit.SECONDS);
        assertEquals(IntStream.rangeClosed(1, 300).sum(), result.orElseThrow());
        assertEquals(
                DatasetJob.Status.FAILED,
                Datasets.on(b).job(sum.id()).orElseThrow().status());
        assertEquals(result, Datasets.on(b).outcome(sum.id()).orElseThrow().result());
        var attempts = Datasets.on(b).jobs().stream()
                .filter(j -> j.actionId().equals(sum.id()))
                .toList();
        assertEquals(2, attempts.size(), attempts.toString());
        assertTrue(
                attempts.stream().anyMatch(j -> j.status() == DatasetJob.Status.SUCCEEDED && !j.id().equals(sum.id())));
        assertEquals(600, COMPUTED.get(run).get(), "computed again from the lineage");
        assertEquals(3, stored(numbers), "and stored anew");
        assertEquals(300, numbers.count());
        assertEquals(600, COMPUTED.get(run).get());
    }

    @Test
    void unpersistRemovesTheStoredPartitionsAndStopsCaching() {
        String run = cluster;
        Dataset<Long> numbers = Datasets.on(a)
                .range(0, 100, 2)
                .map(n -> {
                    COMPUTED.get(run).incrementAndGet();
                    return n;
                })
                .persist();
        assertEquals(100, numbers.count());
        assertEquals(2, stored(numbers));

        assertEquals(numbers, numbers.unpersist());
        assertEquals(0, stored(numbers));
        assertEquals(100, numbers.count());
        assertEquals(200, COMPUTED.get(run).get());
        assertEquals(0, stored(numbers), "no longer stored");
        assertFalse(numbers.explain().contains("cache"), numbers.explain());
    }

    @Test
    void unpersistWhileATaskStoresLeavesNoBlockBehind() throws Exception {
        String run = cluster;
        CountDownLatch reading = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        GATES.put(run, new CountDownLatch[] {reading, release});
        Dataset<Long> numbers = Datasets.on(a)
                .range(0, 2_000, 2)
                .map(n -> {
                    if (n % 1_000 == 999) {
                        // The last element of each partition waits until the cache is unpersisted.
                        CountDownLatch[] gates = GATES.get(run);
                        gates[0].countDown();
                        try {
                            gates[1].await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    }
                    return n;
                })
                .cache();
        CompletableFuture<Long> count = CompletableFuture.supplyAsync(numbers::count);
        assertTrue(reading.await(20, TimeUnit.SECONDS), "both tasks reached their last element");
        numbers.unpersist();
        release.countDown();
        assertEquals(2_000L, count.get(30, TimeUnit.SECONDS));

        String map = DatasetCache.mapName(((DatasetPlan.Cached) numbers.plan).id());
        assertEquals(List.of(), TestMember.node(a).maps().entries(map), "no chunk, no manifest left");
        GATES.remove(run);
    }

    @Test
    void aDatasetWiderThanTheClusterCannotBeCached() {
        Dataset<Long> wide = Datasets.on(a).range(0, 10, TestMember.node(a).partitionCount() + 1);
        assertThrows(IllegalArgumentException.class, wide::cache);
        Dataset<Long> cached = Datasets.on(a).range(0, 10, 2).cache();
        assertEquals(cached, cached.cache());
    }

    private int stored(Dataset<?> dataset) {
        return Datasets.on(a).caches().storedPartitions(((DatasetPlan.Cached) dataset.plan).id(), dataset.partitions());
    }

    private LegioNode start(int port, int... seedPorts) {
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
