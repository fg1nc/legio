package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * {@code executeOnEntries} and {@code executeOnKeys} run each entry once: a batch larger than one
 * {@code callTimeout} of work is answered in parts, and a member that took its slices and fell
 * silent gives an unknown outcome rather than a second run.
 */
class MapBatchSimulationTest {

    private static final EntryProcessor<Integer, Integer, Integer> INCREMENT = entry -> {
        int next = (entry.exists() ? entry.value() : 0) + 1;
        entry.setValue(next);
        return next;
    };

    private static Map<Integer, Integer> runs(LegioMap<Integer, Integer> map) {
        Map<Integer, Integer> histogram = new TreeMap<>();
        for (int v : map.values()) {
            histogram.merge(v, 1, Integer::sum);
        }
        return histogram;
    }

    private static Map<Integer, Integer> zeros(int keys) {
        Map<Integer, Integer> all = new HashMap<>();
        for (int i = 0; i < keys; i++) {
            all.put(i, 0);
        }
        return all;
    }

    /** Twelve thousand entries on two healthy members, default timings: many seconds of backups. */
    @Test
    void executeOnEntriesRunsOncePerEntryOnAHealthyCluster() {
        for (long seed = 1; seed <= 3; seed++) {
            Seeds.runOne(seed, UnaryOperator.identity(), sim -> {
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                LegioMap<Integer, Integer> map = a.map("counters");
                int keys = 12_000;
                map.putAll(zeros(keys));
                assertEquals(keys, map.size());

                assertEquals(keys, map.executeOnEntries(INCREMENT).size());
                assertEquals(Map.of(1, keys), runs(map), "entries by number of runs");

                assertEquals(
                        keys, map.executeOnKeys(zeros(keys).keySet(), INCREMENT).size());
                assertEquals(Map.of(2, keys), runs(map), "entries by number of runs");
            });
        }
    }

    /**
     * A member freezes after the batch reached it: its slices may have run, or may run when it
     * wakes up. The caller reports an unknown outcome and never sends them again.
     */
    @Test
    void aMemberSilentAfterTheBatchReachedItGivesAnUnknownOutcome() {
        Seeds.check(b -> b.nodes(n -> n.callTimeout(Duration.ofMillis(500))), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("counters");
            int keys = 200;
            map.putAll(zeros(keys));
            b.pause();
            assertThrows(UnknownOutcomeException.class, () -> map.executeOnEntries(INCREMENT));
            b.resume();
            sim.runFor(Duration.ofSeconds(5));
            for (int runs : runs(map).keySet()) {
                assertTrue(runs <= 1, "an entry ran " + runs + " times: " + runs(map));
            }
        });
    }
}
