package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.KeyedDataset;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Dataset jobs on simulated nodes while members crash, over many seeds ({@link Seeds}). */
class SimulatedDatasetTest {

    private static final int NUMBERS = 2_000;
    private static final int KEYS = 13;
    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();
    /** Elements mapped so far, per seed: a task ran, so the job was recorded. */
    private static final Map<Long, AtomicInteger> MAPPED = new ConcurrentHashMap<>();

    /**
     * A member crashes at an instant drawn from the seed, most often while the map tasks run or
     * after they wrote their shuffle outputs: the outputs it held are computed again elsewhere,
     * and every number is counted exactly once.
     */
    @Test
    void aShuffleJobCountsEveryElementOnceWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);

            CompletableFuture<Map<Long, Long>> counts = a.datasets()
                    .range(0, NUMBERS, 6)
                    .toKeyed(n -> n % KEYS, n -> 1L)
                    .reduceByKey(Long::sum, io.fginc.legio.dataset.api.Partitioning.hash(4))
                    .collectAsMapAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
            if (!counts.isDone()) {
                CRASHED_MID_RUN.incrementAndGet();
            }
            c.crash();

            Map<Long, Long> result = sim.result(counts, Duration.ofMinutes(2));
            assertEquals(expectedCounts(), result);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
    }

    /**
     * The member that submitted a job, and coordinates it, crashes once the tasks run: another
     * member takes the job over from its recorded state and saves the whole result.
     */
    @Test
    void anotherMemberFinishesAJobWhoseCoordinatorCrashed() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            long seed = sim.seed();
            MAPPED.put(seed, new AtomicInteger());

            KeyedDataset<Integer, Integer> totals = a.datasets()
                    .fromCollection(IntStream.range(0, 600).boxed().toList(), 5)
                    .map(i -> {
                        MAPPED.get(seed).incrementAndGet();
                        return i;
                    })
                    .toKeyed(i -> i % 7, i -> i)
                    .reduceByKey(Integer::sum);
            totals.saveToMapAsync("totals");
            sim.await("a task ran", () -> MAPPED.get(seed).get() > 0, Duration.ofMinutes(1));
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
            a.crash();

            Map<Integer, Integer> expected = new HashMap<>();
            IntStream.range(0, 600).forEach(i -> expected.merge(i % 7, i, Integer::sum));
            Map<Integer, Integer> saved = Map.of();
            for (int i = 0; i < 240 && !saved.equals(expected); i++) {
                sim.runFor(Duration.ofMillis(500));
                saved = new HashMap<>(b.<Integer, Integer>map("totals"));
            }
            MAPPED.remove(seed);
            assertEquals(expected, saved, "saved by the member that took the job over");
        });
    }

    /**
     * A job whose result is collected by a member that stays up survives the crash of a member
     * holding map data: its partitions are read again from the new primaries.
     */
    @Test
    void aJobOverAMapReadsTheLostPartitionsFromTheirNewPrimaries() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<Integer, Integer> numbers = a.map("numbers");
            Map<Integer, Integer> batch = new HashMap<>();
            for (int i = 0; i < 300; i++) {
                batch.put(i, i);
            }
            numbers.putAll(batch);

            CompletableFuture<Long> sum = a.datasets()
                    .<Integer, Integer>fromMap("numbers")
                    .values()
                    .map(Integer::longValue)
                    .reduceAsync(Long::sum)
                    .thenApply(o -> o.orElse(0L));
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 10_000) * 1000L));
            b.crash();

            assertEquals(300L * 299 / 2, sim.result(sum, Duration.ofMinutes(2)));
        });
    }

    @Test
    void failureInALaterPartitionFailsFirstAndTheSweepRemovesPartialResults() {
        Seeds.check(sim -> {
            SimNode node = sim.start();
            sim.awaitMembers(1, node);
            var first = node.datasets()
                    .range(0, 4, 2)
                    .map(n -> {
                        if (n == 3) throw new IllegalStateException("last partition failed");
                        return n;
                    })
                    .firstAsync();
            var error = assertThrows(CompletionException.class, () -> sim.result(first, Duration.ofMinutes(1)));
            assertTrue(error.getCause().toString().contains("last partition failed"), error::toString);

            // The local visitor never started. Failed jobs leave partial chunks to the periodic sweep.
            sim.runFor(Duration.ofSeconds(11));
            assertTrue(node.node()
                    .maps()
                    .localKeys("__legio.service:dataset/results")
                    .isEmpty());
        });
    }

    private static Map<Long, Long> expectedCounts() {
        Map<Long, Long> expected = new HashMap<>();
        for (long n = 0; n < NUMBERS; n++) {
            expected.merge(n % KEYS, 1L, Long::sum);
        }
        return expected;
    }
}
