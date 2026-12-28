package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.Broadcast;
import io.fginc.legio.dataset.api.Partitioning;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Broadcast variables and accumulators on simulated nodes while a member crashes, over many seeds ({@link Seeds}). */
class SimulatedDatasetSharedTest {

    private static final int NUMBERS = 2_000;
    private static final int KEYS = 13;
    /** Elements mapped by every run of a task, per seed, recomputed ones included. */
    private static final Map<Long, AtomicInteger> RAN = new ConcurrentHashMap<>();
    /** Seeds where some elements were mapped more than once: the crash cost a recomputation. */
    private static final AtomicInteger RECOMPUTED = new AtomicInteger();

    /**
     * A member crashes at an instant drawn from the seed: the map outputs it held are computed again
     * elsewhere, yet the accumulators count each element, and each key, exactly once; the tasks
     * computed again read the broadcast too.
     */
    @Test
    void accumulatorsCountEachElementOnceWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            long seed = sim.seed();
            RAN.put(seed, new AtomicInteger());

            Accumulator<Long> mapped = a.datasets().counter();
            Accumulator<Long> keys = a.datasets().counter();
            Broadcast<Integer> modulo = a.datasets().broadcast(KEYS);
            CompletableFuture<Map<Long, Long>> counts = a.datasets()
                    .range(0, NUMBERS, 6)
                    .map(n -> {
                        RAN.get(seed).incrementAndGet();
                        mapped.add(1L);
                        return n;
                    })
                    .toKeyed(n -> n % modulo.value(), n -> 1L)
                    .reduceByKey(Long::sum, Partitioning.hash(4))
                    .mapValues(v -> {
                        keys.add(1L);
                        return v;
                    })
                    .collectAsMapAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
            c.crash();

            Map<Long, Long> result = sim.result(counts, Duration.ofMinutes(2));
            Map<Long, Long> expected = new HashMap<>();
            for (long n = 0; n < NUMBERS; n++) {
                expected.merge(n % KEYS, 1L, Long::sum);
            }
            assertEquals(expected, result);
            assertEquals(NUMBERS, mapped.value(), "elements mapped, counted once");
            assertEquals(KEYS, keys.value(), "keys reduced, counted once");
            if (RAN.remove(seed).get() > NUMBERS) {
                RECOMPUTED.incrementAndGet();
            }
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || RECOMPUTED.get() > 0,
                "elements were mapped twice for " + RECOMPUTED.get() + " of " + seeds + " seeds");
    }
}
