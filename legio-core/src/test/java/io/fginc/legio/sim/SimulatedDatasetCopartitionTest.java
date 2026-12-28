package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Joins read in place on simulated nodes while a member crashes, over many seeds ({@link Seeds}):
 * the partitions of the join stage are read again on the new primaries of both maps, and a lost
 * shuffle output feeding a join in place is computed again; every pair is found exactly once.
 */
class SimulatedDatasetCopartitionTest {

    private static final int KEYS = 240;

    @Test
    void twoMapsJoinedInPlaceSurviveTheCrashOfAPrimary() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            fill(a);

            CompletableFuture<Map<Integer, KeyedDataset.Joined<Integer, String>>> joined = a.datasets()
                    .<Integer, Integer>fromMap("numbers")
                    .join(a.datasets().<Integer, String>fromMap("names"))
                    .collectAsMapAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 10_000) * 1000L));
            c.crash();

            Map<Integer, KeyedDataset.Joined<Integer, String>> result = sim.result(joined, Duration.ofMinutes(2));
            assertEquals(KEYS / 2, result.size());
            result.forEach((k, v) -> assertEquals(new KeyedDataset.Joined<>(k, "name-" + k), v));
        });
    }

    @Test
    void aShuffleJoinedWithAMapInPlaceIsComputedAgainWhenItsOutputsAreLost() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            fill(b);

            CompletableFuture<Map<Integer, KeyedDataset.Joined<String, Integer>>> joined = a.datasets()
                    .<Integer, String>fromMap("names")
                    .join(a.datasets()
                            .fromCollection(IntStream.range(0, KEYS * 2).boxed().toList(), 6)
                            .toKeyed(i -> i % KEYS, i -> 1)
                            .reduceByKey(Integer::sum, Partitioning.likeMaps()))
                    .collectAsMapAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
            c.crash();

            Map<Integer, KeyedDataset.Joined<String, Integer>> result = sim.result(joined, Duration.ofMinutes(2));
            Map<Integer, KeyedDataset.Joined<String, Integer>> expected = new HashMap<>();
            for (int k = 0; k < KEYS; k += 2) {
                expected.put(k, new KeyedDataset.Joined<>("name-" + k, 2));
            }
            assertEquals(expected, result);
        });
    }

    private static final AtomicInteger LEFT_READS = new AtomicInteger();

    @Test
    void fullJoinKeepsEveryPairAndUnmatchedRowAfterLostShuffleOutput() {
        Seeds.runOne(1, UnaryOperator.identity(), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            LEFT_READS.set(0);
            var left = a.datasets().range(0, 240, 6).keyBy(n -> {
                LEFT_READS.incrementAndGet();
                return n % 120;
            });
            var right = a.datasets().range(0, 360, 6).keyBy(n -> n % 120 + 1);
            var result = left.fullJoin(right).entries().collectAsync();
            sim.await("left input read", () -> LEFT_READS.get() >= 240, Duration.ofMinutes(1));
            c.crash();
            var rows = sim.result(result, Duration.ofMinutes(2));
            assertTrue(LEFT_READS.get() > 240, "the crash should force a retry");

            Set<Map.Entry<Long, KeyedDataset.Joined<KeyedDataset.Side<Long>, KeyedDataset.Side<Long>>>> expected =
                    new HashSet<>();
            for (long key = 0; key <= 120; key++) {
                for (int l = 0; l < (key == 120 ? 1 : 2); l++) {
                    for (int r = 0; r < (key == 0 ? 1 : 3); r++) {
                        expected.add(Map.entry(
                                key,
                                new KeyedDataset.Joined<>(
                                        key == 120 ? KeyedDataset.Side.absent() : KeyedDataset.Side.of(key + l * 120),
                                        key == 0
                                                ? KeyedDataset.Side.absent()
                                                : KeyedDataset.Side.of(key - 1 + r * 120))));
                    }
                }
            }
            assertEquals(expected.size(), rows.size());
            assertEquals(expected, new HashSet<>(rows));
        });
    }

    /** {@code numbers}: every key to itself; {@code names}: every even key to its name. */
    private static void fill(SimNode node) {
        Map<Integer, Integer> numbers = new HashMap<>();
        Map<Integer, String> names = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            numbers.put(i, i);
            if (i % 2 == 0) {
                names.put(i, "name-" + i);
            }
        }
        node.<Integer, Integer>map("numbers").putAll(numbers);
        node.<Integer, String>map("names").putAll(names);
    }
}
