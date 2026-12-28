package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.DatasetCacheProbe;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Cached datasets on simulated nodes while members crash, over many seeds ({@link Seeds}). */
class SimulatedDatasetCacheTest {

    private static final int NUMBERS = 2_000;
    private static final int KEYS = 13;
    /** Elements computed from the lineage, per seed. */
    private static final Map<Long, AtomicInteger> COMPUTED = new ConcurrentHashMap<>();
    /** Seeds where cached partitions were lost and computed again. */
    private static final AtomicInteger RECOMPUTED = new AtomicInteger();

    /**
     * A member crashes, at an instant drawn from the seed, while a job reads a stored dataset: its
     * partitions are read from the copies on the other members, and nothing is computed again.
     */
    @Test
    void aStoredDatasetIsReadFromItsCopiesWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            long seed = sim.seed();
            COMPUTED.put(seed, new AtomicInteger());

            KeyedDataset<Long, Long> counts = counted(a, seed);
            assertEquals(expectedCounts(), sim.result(counts.collectAsMapAsync(), Duration.ofMinutes(2)));
            assertEquals(NUMBERS, COMPUTED.get(seed).get());

            CompletableFuture<Map<Long, Long>> again = counts.collectAsMapAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 20_000) * 1000L));
            c.crash();

            assertEquals(expectedCounts(), sim.result(again, Duration.ofMinutes(2)));
            assertEquals(NUMBERS, COMPUTED.remove(seed).get(), "read back from the copies, not computed again");
        });
    }

    /**
     * Two of five members crash at once after the dataset is stored: the partitions whose every copy
     * was on them are gone, and the next job computes them from the lineage, with the same result.
     */
    @Test
    void lostCachedPartitionsAreComputedAgainFromTheLineage() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            SimNode d = sim.start();
            SimNode e = sim.start();
            sim.awaitMembers(5, a, b, c, d, e);
            long seed = sim.seed();
            COMPUTED.put(seed, new AtomicInteger());

            KeyedDataset<Long, Long> counts = counted(a, seed);
            assertEquals(expectedCounts(), sim.result(counts.collectAsMapAsync(), Duration.ofMinutes(2)));
            d.crash();
            e.crash();
            sim.awaitMembers(3, a, b, c);

            assertEquals(expectedCounts(), sim.result(counts.collectAsMapAsync(), Duration.ofMinutes(2)));
            assertEquals(counts.partitions(), stored(b, counts), "stored anew");
            if (COMPUTED.remove(seed).get() > NUMBERS) {
                RECOMPUTED.incrementAndGet();
            }
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || RECOMPUTED.get() > 0,
                "partitions were lost and computed again for " + RECOMPUTED.get() + " of " + seeds + " seeds");
    }

    /**
     * The member that runs the first action, and coordinates its job, crashes once tasks run: the
     * member that takes the job over finishes storing the dataset.
     */
    @Test
    void storingGoesOnWhenTheCoordinatorCrashes() {
        Seeds.check(SimulatedDatasetCacheTest::storeAfterCrash);
    }

    @Test
    void allOutputKeysCanBeVisibleBeforeTheLastPartitionIsCached() {
        Seeds.runOne(2056434897408L, b -> b, SimulatedDatasetCacheTest::storeAfterCrash);
    }

    private static void storeAfterCrash(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        long seed = sim.seed();
        COMPUTED.put(seed, new AtomicInteger());

        KeyedDataset<Integer, Integer> totals = a.datasets()
                .fromCollection(IntStream.range(0, 600).boxed().toList(), 5)
                .map(i -> {
                    COMPUTED.get(seed).incrementAndGet();
                    return i;
                })
                .toKeyed(i -> i % 7, i -> i)
                .reduceByKey(Integer::sum)
                .cache();
        String id = totals.saveToMapTracked("totals").id();
        sim.await("a task ran", () -> COMPUTED.get(seed).get() > 0, Duration.ofMinutes(1));
        sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
        a.crash();

        Map<Integer, Integer> expected = new HashMap<>();
        IntStream.range(0, 600).forEach(i -> expected.merge(i % 7, i, Integer::sum));
        // An empty output partition may still have to be cached when every key is visible.
        DatasetJob job = null;
        for (int i = 0; i < 240; i++) {
            sim.runFor(Duration.ofMillis(500));
            job = b.datasets().job(id).orElse(null);
            if (job != null && job.status() != DatasetJob.Status.RUNNING) {
                break;
            }
        }
        COMPUTED.remove(seed);
        assertNotNull(job);
        assertEquals(DatasetJob.Status.SUCCEEDED, job.status(), job::toString);
        var saved = new HashMap<>(b.<Integer, Integer>map("totals"));
        assertEquals(expected, saved, "saved by the member that took the job over");
        assertEquals(totals.partitions(), stored(b, totals), "every partition stored");
    }

    /** Counts of each number modulo {@value #KEYS}, cached; counts the numbers it computes. */
    private static KeyedDataset<Long, Long> counted(SimNode node, long seed) {
        return node.datasets()
                .range(0, NUMBERS, 6)
                .map(n -> {
                    COMPUTED.get(seed).incrementAndGet();
                    return n;
                })
                .toKeyed(n -> n % KEYS, n -> 1L)
                .reduceByKey(Long::sum, Partitioning.hash(4))
                .cache();
    }

    private static int stored(SimNode node, KeyedDataset<?, ?> dataset) {
        return DatasetCacheProbe.storedPartitions(
                io.fginc.legio.MemberContext.of(node.memberApi()).maps(io.fginc.legio.dataset.api.Datasets.SERVICE),
                node.node().partitionCount(),
                dataset);
    }

    private static Map<Long, Long> expectedCounts() {
        Map<Long, Long> expected = new HashMap<>();
        for (long n = 0; n < NUMBERS; n++) {
            expected.merge(n % KEYS, 1L, Long::sum);
        }
        return expected;
    }
}
