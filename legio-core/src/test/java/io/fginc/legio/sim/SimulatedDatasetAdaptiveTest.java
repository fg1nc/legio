package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.AdaptiveStats;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/**
 * Speculative and adaptive execution on simulated nodes, over many seeds ({@link Seeds}): a member
 * that stalls is overtaken by copies of its tasks, and a stage reshaped by its sizes goes on, as
 * decided, after its coordinator crashed.
 */
class SimulatedDatasetAdaptiveTest {

    private static final int NUMBERS = 2_000;
    private static final int KEYS = 13;
    private static final AdaptiveExecution SETTINGS = AdaptiveExecution.DEFAULT
            .withTargetPartitionBytes(1 << 10)
            .withSkew(4, 2 << 10)
            .withSpeculation(1.5, 0.5, Duration.ofMillis(200));

    /** Elements mapped so far, per seed. */
    private static final Map<Long, AtomicInteger> MAPPED = new ConcurrentHashMap<>();
    /** Reduced keys so far, per seed. */
    private static final Map<Long, AtomicInteger> REDUCED = new ConcurrentHashMap<>();
    /** Seeds where a copy of a late task answered first. */
    private static final AtomicInteger OVERTAKEN = new AtomicInteger();

    /**
     * A member stalls, as in a long garbage collection, once the job's tasks run: the coordinator
     * copies its late tasks to the others and the job ends; every element is counted once, by the
     * result and by an accumulator, whichever copy answered.
     */
    @Test
    void aStalledMemberIsOvertakenByCopiesOfItsTasks() {
        Seeds.check(s -> s.nodes(config -> config.option(DatasetOptions.ADAPTIVE, SETTINGS)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            // Membership alone does not ensure that the coordinator can assign tasks to c.
            sim.awaitWorkers(3, a, b, c);
            long seed = sim.seed();
            MAPPED.put(seed, new AtomicInteger());
            AdaptiveStats before = a.datasets().adaptiveStats();

            Accumulator<Long> seen = a.datasets().counter();
            CompletableFuture<Map<Long, Long>> counts = a.datasets()
                    .forPureFunctions()
                    .range(0, NUMBERS, 8)
                    .map(n -> {
                        MAPPED.get(seed).incrementAndGet();
                        seen.add(1L);
                        return n;
                    })
                    .toKeyed(n -> n % KEYS, n -> 1L)
                    .reduceByKey(Long::sum, Partitioning.hash(4))
                    .collectAsMapAsync();
            sim.await("a task ran", () -> MAPPED.get(seed).get() > 0, Duration.ofMinutes(1));
            c.pause();
            sim.runFor(Duration.ofSeconds(3));
            c.resume();

            Map<Long, Long> result = sim.result(counts, Duration.ofMinutes(2));
            MAPPED.remove(seed);
            Map<Long, Long> expected = new HashMap<>();
            LongStream.range(0, NUMBERS).forEach(n -> expected.merge(n % KEYS, 1L, Long::sum));
            assertEquals(expected, result);
            assertEquals(NUMBERS, seen.value(), "elements mapped, counted once");
            if (a.datasets().adaptiveStats().minus(before).speculativeWins() > 0) {
                OVERTAKEN.incrementAndGet();
            }
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || OVERTAKEN.get() >= seeds / 2,
                "a copy answered first for " + OVERTAKEN.get() + " of " + seeds + " seeds");
    }

    /**
     * The coordinator decides how the skewed reduce stage runs, then crashes while it runs: the
     * member that takes the job over reads the decision in the job's state and saves every group,
     * each exactly once.
     */
    @Test
    void aMemberTakingTheJobOverKeepsTheDecisionOfTheCrashedCoordinator() {
        Seeds.check(s -> s.nodes(config -> config.option(DatasetOptions.ADAPTIVE, SETTINGS)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            long seed = sim.seed();
            REDUCED.put(seed, new AtomicInteger());

            a.datasets()
                    .range(0, 4_000, 6)
                    .toKeyed(SimulatedDatasetAdaptiveTest::skewedKey, n -> n)
                    .groupByKey(Partitioning.hash(8))
                    .mapValues(values -> {
                        REDUCED.get(seed).incrementAndGet();
                        return values.size();
                    })
                    .saveToMapAsync("sizes");
            sim.await("a reduce task ran", () -> REDUCED.get(seed).get() > 0, Duration.ofMinutes(1));
            AdaptiveStats decided = a.datasets().adaptiveStats();
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
            a.crash();

            Map<Long, Integer> expected = new HashMap<>();
            LongStream.range(0, 4_000).forEach(n -> expected.merge(skewedKey(n), 1, Integer::sum));
            Map<Long, Integer> saved = Map.of();
            for (int i = 0; i < 240 && !saved.equals(expected); i++) {
                sim.runFor(Duration.ofMillis(500));
                saved = new HashMap<>(b.<Long, Integer>map("sizes"));
            }
            REDUCED.remove(seed);
            assertTrue(decided.splitPartitions() >= 1, decided::toString);
            assertEquals(expected, saved, "saved by the member that took the job over");
        });
    }

    /** Three hot keys of 1,000 values, then 200 keys of 5 values. */
    private static long skewedKey(long n) {
        return n < 3_000 ? 100_000 + n % 3 : n % 200;
    }
}
