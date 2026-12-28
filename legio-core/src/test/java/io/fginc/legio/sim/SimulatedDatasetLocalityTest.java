package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.KeyedDataset;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Tasks placed where their input is, on simulated nodes over many seeds ({@link Seeds}): a shuffle
 * whose keys stay in their map partition never crosses the network, and a job taken over by
 * another coordinator, which no longer knows the sizes of the map outputs, still completes.
 */
class SimulatedDatasetLocalityTest {

    private static final int KEYS = 300;
    /** Map tasks run so far, per seed. */
    private static final Map<Long, AtomicInteger> MAPPED = new ConcurrentHashMap<>();

    @Test
    void aShuffleAlignedWithTheMapsIsReadWhereItWasWritten() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            fill(a);
            for (int i = 0; i < 120; i++) {
                if (sim.result(a.clusterInfo(), Duration.ofSeconds(30))
                        .migrations()
                        .isEmpty()) {
                    break;
                }
                sim.runFor(Duration.ofMillis(500));
            }
            DatasetStats before = stats(a, b, c);

            CompletableFuture<Map<Integer, Integer>> result =
                    aligned(b, sim.seed()).collectAsMapAsync();

            assertEquals(expected(), sim.result(result, Duration.ofMinutes(1)));
            DatasetStats job = stats(a, b, c).minus(before);
            assertEquals(0, job.shuffleBytesReadRemotely(), job::toString);
            assertEquals(job.shuffleBytesWritten(), job.shuffleBytesReadLocally(), job::toString);
        });
    }

    /**
     * The coordinator crashes once the map tasks ran: the member that takes the job over places the
     * reduce tasks without the sizes of the outputs, on the primaries, and saves every key.
     */
    @Test
    void aJobTakenOverWithoutTheSizesOfItsOutputsSavesEveryKey() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            fill(b);
            long seed = sim.seed();
            MAPPED.put(seed, new AtomicInteger());

            aligned(a, seed).saveToMapAsync("doubled");
            sim.await("a map task ran", () -> MAPPED.get(seed).get() > 0, Duration.ofMinutes(1));
            sim.runFor(Duration.ofNanos(Math.floorMod(seed * 7919, 5_000) * 1000L));
            a.crash();

            Map<Integer, Integer> saved = Map.of();
            for (int i = 0; i < 240 && !saved.equals(expected()); i++) {
                sim.runFor(Duration.ofMillis(500));
                saved = new HashMap<>(c.<Integer, Integer>map("doubled"));
            }
            MAPPED.remove(seed);
            assertEquals(expected(), saved, "saved by the member that took the job over");
        });
    }

    private static void fill(SimNode node) {
        Map<Integer, Integer> batch = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            batch.put(i, i);
        }
        node.<Integer, Integer>map("numbers").putAll(batch);
    }

    /** Each entry twice, re-keyed by its own key and summed: a shuffle like the maps, aligned with them. */
    private static KeyedDataset<Integer, Integer> aligned(SimNode node, long seed) {
        return node.datasets()
                .<Integer, Integer>fromMap("numbers")
                .entries()
                .flatMap(e -> {
                    AtomicInteger mapped = MAPPED.get(seed);
                    if (mapped != null) {
                        mapped.incrementAndGet();
                    }
                    return List.of(Map.entry(e.getKey(), e.getValue()), Map.entry(e.getKey(), e.getValue()));
                })
                .toKeyed(Map.Entry::getKey, Map.Entry::getValue)
                .reduceByKey(Integer::sum);
    }

    private static Map<Integer, Integer> expected() {
        Map<Integer, Integer> expected = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            expected.put(i, 2 * i);
        }
        return expected;
    }

    private static DatasetStats stats(SimNode... nodes) {
        DatasetStats total = new DatasetStats(0, 0, 0, 0);
        for (SimNode node : nodes) {
            total = total.plus(node.datasets().localStats());
        }
        return total;
    }
}
