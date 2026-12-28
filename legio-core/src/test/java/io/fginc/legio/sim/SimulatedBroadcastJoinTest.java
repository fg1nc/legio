package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MemberContext;
import io.fginc.legio.dataset.DatasetService;
import io.fginc.legio.dataset.api.BroadcastLimit;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.KeyedDataset.Joined;
import io.fginc.legio.dataset.api.KeyedDataset.Side;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Joins that copy their small side to every member, on simulated nodes while one of them crashes, over many seeds
 * ({@link Seeds}): the partitions it computed, the outputs of the small side it held and its copy are all lost, and
 * every pair is still found once. No survivor keeps a copy once the job is over.
 */
class SimulatedBroadcastJoinTest {

    private static final int NUMBERS = 1_200;
    /** Keys of the large side; the small side has every third one, twice. */
    private static final int KEYS = 60;

    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();
    private static final AtomicInteger CRASHED_WITH_A_COPY = new AtomicInteger();
    /** Elements joined so far, per seed. */
    private static final Map<Long, AtomicInteger> JOINED = new ConcurrentHashMap<>();

    @Test
    void everyPairIsFoundOnceWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);

            CompletableFuture<List<Map.Entry<Long, Joined<Long, Side<Long>>>>> pairs =
                    large(a).broadcastLeftJoin(small(a)).entries().collectAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
            if (!pairs.isDone()) {
                CRASHED_MID_RUN.incrementAndGet();
            }
            if (held(c) > 0) {
                CRASHED_WITH_A_COPY.incrementAndGet();
            }
            c.crash();

            assertEquals(expected(), sums(sim.result(pairs, Duration.ofMinutes(2))));
            assertReleased(sim, a, b);
        });
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
        assertTrue(
                seeds < 100 || CRASHED_WITH_A_COPY.get() > 0,
                "the crash found a copy for " + CRASHED_WITH_A_COPY.get() + " of " + seeds + " seeds");
    }

    /** The member that takes the job over does not know how large the small side was, and finds out. */
    @Test
    void anotherMemberFinishesTheJoinOfACrashedCoordinator() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            long seed = sim.seed();
            JOINED.put(seed, new AtomicInteger());

            large(a).broadcastJoin(small(a))
                    .mapValues(j -> {
                        JOINED.get(seed).incrementAndGet();
                        return j.left() + j.right();
                    })
                    .reduceByKey(Long::sum)
                    .saveToMapAsync("totals");
            sim.await("a task joined", () -> JOINED.get(seed).get() > 0, Duration.ofMinutes(1));
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
            a.crash();

            Map<Long, Long> totals = new HashMap<>();
            for (long n = 0; n < NUMBERS; n++) {
                if (n % KEYS % 3 == 0) {
                    totals.merge(n % KEYS, 2 * n + 2 * (n % KEYS) + 1, Long::sum);
                }
            }
            Map<Long, Long> saved = Map.of();
            for (int i = 0; i < 240 && !saved.equals(totals); i++) {
                sim.runFor(Duration.ofMillis(500));
                saved = new HashMap<>(b.<Long, Long>map("totals"));
            }
            JOINED.remove(seed);
            assertEquals(totals, saved, "saved by the member that took the job over");
            assertReleased(sim, b, c);
        });
    }

    @Test
    void aSmallSideThatIsTooLargeIsJoinedByShufflesWhileAMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);

            var pairs = large(b).broadcastLeftJoin(
                            small(b), BroadcastLimit.bytes(100).withFallback(true))
                    .entries()
                    .collectAsync();
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 40_000) * 1000L));
            c.crash();

            assertEquals(expected(), sums(sim.result(pairs, Duration.ofMinutes(2))));
            assertEquals(0, held(a) + held(b), "never copied");
        });
    }

    private static KeyedDataset<Long, Long> large(SimNode node) {
        return node.datasets().range(0, NUMBERS, 9).keyBy(n -> n % KEYS);
    }

    /** Every third key, with itself and its successor. */
    private static KeyedDataset<Long, Long> small(SimNode node) {
        return node.datasets()
                .range(0, KEYS * 2, 4)
                .toKeyed(n -> n / 2, n -> (n + 1) / 2 + 0L)
                .filter((k, v) -> k % 3 == 0);
    }

    /** The number of pairs and the sum of both sides, by key: what a lost or repeated pair would change. */
    private static Map<Long, List<Long>> sums(List<Map.Entry<Long, Joined<Long, Side<Long>>>> pairs) {
        Map<Long, List<Long>> sums = new HashMap<>();
        pairs.forEach(e -> sums.merge(
                e.getKey(),
                List.of(
                        1L,
                        e.getValue().left(),
                        e.getValue().right().present() ? e.getValue().right().value() : -1L),
                SimulatedBroadcastJoinTest::plus));
        return sums;
    }

    private static Map<Long, List<Long>> expected() {
        Map<Long, List<Long>> sums = new HashMap<>();
        for (long n = 0; n < NUMBERS; n++) {
            long key = n % KEYS;
            sums.merge(
                    key,
                    key % 3 == 0 ? List.of(2L, 2 * n, 2 * key + 1) : List.of(1L, n, -1L),
                    SimulatedBroadcastJoinTest::plus);
        }
        return sums;
    }

    private static List<Long> plus(List<Long> x, List<Long> y) {
        return List.of(x.get(0) + y.get(0), x.get(1) + y.get(1), x.get(2) + y.get(2));
    }

    private static void assertReleased(Simulation sim, SimNode... nodes) {
        sim.await("copies released", () -> List.of(nodes).stream().allMatch(n -> held(n) == 0), Duration.ofMinutes(1));
        // Nor does a late task bring one back for good.
        sim.runFor(Duration.ofSeconds(25));
        for (SimNode node : nodes) {
            assertEquals(0, held(node), node.host());
        }
    }

    private static long held(SimNode node) {
        return ((DatasetService)
                        MemberContext.of(node.memberApi()).engine(io.fginc.legio.dataset.api.DatasetEngine.class))
                .broadcastBytes();
    }
}
