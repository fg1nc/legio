package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.Broadcast;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.internal.serial.SerialFilter;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Broadcast variables and accumulators on three real nodes in this JVM. */
class DatasetSharedTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-shared-" + UUID.randomUUID();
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
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void accumulatorsCountOnBothSidesOfAShuffle() {
        Accumulator<Long> skipped = Datasets.on(a).counter();
        Accumulator<Long> keys = Datasets.on(a).counter();
        Map<Long, Long> counts = Datasets.on(a)
                .range(0, 10_000, 8)
                .filter(n -> {
                    boolean keep = n % 3 != 0;
                    if (!keep) {
                        skipped.add(1L);
                    }
                    return keep;
                })
                .toKeyed(n -> n % 7, n -> 1L)
                .reduceByKey(Long::sum, Partitioning.hash(5))
                .mapValues(v -> {
                    keys.add(1L);
                    return v;
                })
                .collectAsMap();

        assertEquals(7, counts.size());
        assertEquals(
                10_000 - 3_334,
                counts.values().stream().mapToLong(Long::longValue).sum());
        assertEquals(3_334L, skipped.value());
        assertEquals(7L, keys.value());
    }

    @Test
    void anAccumulatorMergesWithItsOwnFunctionAndAddsUpOverActions() {
        Accumulator<Set<Integer>> remainders = Datasets.on(a).accumulator(Set.of(), (x, y) -> {
            Set<Integer> union = new TreeSet<>(x);
            union.addAll(y);
            return Set.copyOf(union);
        });
        Accumulator<Long> seen = Datasets.on(a).counter();
        Dataset<Integer> numbers = Datasets.on(a)
                .fromCollection(IntStream.range(0, 100).boxed().toList(), 4)
                .map(i -> {
                    remainders.add(Set.of(i % 5));
                    seen.add(1L);
                    return i;
                });

        assertEquals(100, numbers.count());
        assertEquals(Set.of(0, 1, 2, 3, 4), remainders.value());
        assertEquals(100L, seen.value());

        assertEquals(100, numbers.collect().size());
        assertEquals(200L, seen.value(), "each action computes the dataset, and counts it, again");

        seen.reset();
        seen.add(5L);
        assertEquals(5L, seen.value(), "added on the member that made it");
    }

    @Test
    void aFailedJobAddsNothing() {
        Accumulator<Long> seen = Datasets.on(a).counter();
        Dataset<Integer> failing = Datasets.on(a)
                .fromCollection(IntStream.range(0, 40).boxed().toList(), 4)
                .map(i -> {
                    seen.add(1L);
                    if (i == 39) {
                        throw new IllegalStateException("boom");
                    }
                    return i;
                });

        assertThrows(IllegalStateException.class, failing::count);
        assertEquals(0L, seen.value());
    }

    @Test
    void aBroadcastIsReadByTheTasksOfEveryMember() {
        Map<Integer, String> names = new HashMap<>();
        IntStream.range(0, 10).forEach(i -> names.put(i, "digit-" + i));
        Broadcast<Map<Integer, String>> lookup = Datasets.on(a).broadcast(names);
        Map<Integer, Integer> numbers = c.memberMap("numbers");
        Map<Integer, Integer> batch = new HashMap<>();
        IntStream.range(0, 500).forEach(i -> batch.put(i, i % 10));
        numbers.putAll(batch);

        Map<String, Long> perName = Datasets.on(b)
                .<Integer, Integer>fromMap("numbers")
                .values()
                .toKeyed(d -> lookup.value().get(d), d -> 1L)
                .reduceByKey(Long::sum)
                .collectAsMap();

        assertEquals(10, perName.size());
        assertEquals(50L, perName.get("digit-7"));
        assertEquals(names, lookup.value(), "read on the member that made it");
    }

    @Test
    void aDestroyedBroadcastFailsTheJobsThatReadIt() {
        Broadcast<String> prefix = Datasets.on(a).broadcast("n-");
        prefix.destroy();

        RuntimeException e = assertThrows(
                RuntimeException.class,
                () -> Datasets.on(a)
                        .range(0, 10, 2)
                        .map(n -> prefix.value() + n)
                        .collect());
        assertTrue(String.valueOf(e.getMessage()).contains("destroyed"), e.toString());
    }

    @Test
    void sharedVariablesAreNotResolvedOutsideDatasets() throws Exception {
        Broadcast<String> broadcast = Datasets.on(a).broadcast("x");
        Accumulator<Long> counter = Datasets.on(a).counter();
        Broadcast<?> copy = (Broadcast<?>) TaskCodec.decode(TaskCodec.encode(broadcast), SerialFilter.DEFAULT);
        Accumulator<?> counterCopy = (Accumulator<?>) TaskCodec.decode(TaskCodec.encode(counter), SerialFilter.DEFAULT);

        assertEquals(broadcast, copy);
        assertThrows(IllegalStateException.class, copy::value);
        assertThrows(IllegalStateException.class, counterCopy::value);
        assertThrows(IllegalArgumentException.class, () -> Datasets.on(a).broadcast(new Object()));
        broadcast.close();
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
