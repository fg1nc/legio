package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Dataset;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A member that holds map data crashes while the stage after a round-robin shuffle runs. Its map
 * outputs are computed again from the copies, in another order, so its elements go to other buckets:
 * every element must still come out exactly once.
 */
class SimulatedDatasetRepartitionTest {

    private static final int NUMBERS = 3_000;
    /** Elements read by the stage after the shuffle, per seed. */
    private static final Map<Long, AtomicInteger> REDUCED = new ConcurrentHashMap<>();
    /** Seeds where the crash came while the job ran. */
    private static final AtomicInteger MID_JOB = new AtomicInteger();

    @Test
    void repartitionKeepsEveryElementOnceWhenAMemberCrashes() {
        everyElementOnce(NUMBERS, values -> values.repartition(16));
    }

    @Test
    void unionKeepsEveryElementOnceWhenAMemberCrashes() {
        everyElementOnce(2 * NUMBERS, values -> values.union(values.map(x -> x + NUMBERS)));
    }

    @Test
    void coalesceAfterRepartitionKeepsEveryElementOnceWhenAMemberCrashes() {
        everyElementOnce(NUMBERS, values -> values.repartition(16).map(x -> x).repartition(5));
    }

    private static void everyElementOnce(int expected, Function<Dataset<Integer>, Dataset<Integer>> moved) {
        MID_JOB.set(0);
        int[] seeds = {0};
        Seeds.seeds().forEach(seed -> {
            seeds[0]++;
            Seeds.runOne(seed, UnaryOperator.identity(), sim -> {
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                Map<Integer, Integer> batch = new HashMap<>();
                for (int i = 0; i < NUMBERS; i++) {
                    batch.put(i, i);
                }
                a.<Integer, Integer>map("numbers").putAll(batch);
                SimNode c = sim.start();
                sim.awaitMembers(3, a, b, c);
                sim.runFor(Duration.ofSeconds(30)); // partitions move to c
                AtomicInteger reduced = new AtomicInteger();
                REDUCED.put(seed, reduced);
                long s = seed;
                Dataset<Integer> values =
                        a.datasets().<Integer, Integer>fromMap("numbers").values();
                CompletableFuture<List<Integer>> job = moved.apply(values)
                        .map(x -> {
                            REDUCED.get(s).incrementAndGet();
                            return x;
                        })
                        .collectAsync();
                sim.await(
                        "a task after the shuffle ran", () -> reduced.get() > 0 || job.isDone(), Duration.ofMinutes(1));
                sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 3_000) * 1000L));
                if (!job.isDone()) {
                    MID_JOB.incrementAndGet();
                }
                c.crash();
                List<Integer> result = new ArrayList<>(sim.result(job, Duration.ofMinutes(3)));
                REDUCED.remove(seed);
                int[] seen = new int[expected];
                for (int v : result) {
                    seen[v]++;
                }
                int duplicates = 0;
                int missing = 0;
                for (int v = 0; v < expected; v++) {
                    if (seen[v] == 0) {
                        missing++;
                    } else if (seen[v] > 1) {
                        duplicates += seen[v] - 1;
                    }
                }
                assertEquals(
                        "0 duplicates, 0 missing",
                        duplicates + " duplicates, " + missing + " missing",
                        "seed " + seed + ": every element exactly once");
            });
        });
        assertTrue(
                MID_JOB.get() * 2 >= seeds[0], MID_JOB.get() + " of " + seeds[0] + " crashes came while the job ran");
    }
}
