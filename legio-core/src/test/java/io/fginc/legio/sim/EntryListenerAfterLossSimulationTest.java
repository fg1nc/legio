package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.sim.SimulatedEntryListenerTest.Recorder;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A listener outlives every copy of the map: the member that serves it next numbers its changes from
 * the start, below the places the listener has seen. The listener is told that it lost events, then
 * receives the changes again.
 */
class EntryListenerAfterLossSimulationTest {

    private static final int PARTITIONS = 8;
    private static final Duration SOON = Duration.ofSeconds(30);

    /** Every kind of listener of a member that holds no data, by name. */
    private static Map<String, Recorder<Integer, Integer>> listen(SimNode lite) {
        LegioMap<Integer, Integer> map = lite.map("m");
        Map<String, Recorder<Integer, Integer>> recorders = new LinkedHashMap<>();
        for (String name : List.of("whole map", "one key", "predicate")) recorders.put(name, new Recorder<>());
        map.addEntryListener(recorders.get("whole map"), true);
        map.addEntryListener(0, recorders.get("one key"), true);
        map.addEntryListener((key, value) -> value >= 0, recorders.get("predicate"), true);
        return recorders;
    }

    private static int written(Recorder<Integer, Integer> recorder, int value) {
        return (int) recorder.events().stream()
                .filter(e -> e.key() == 0 && Integer.valueOf(value).equals(e.newValue()))
                .count();
    }

    /**
     * Writes the key 0 under a new primary that knows nothing of the earlier ones: the first changes are
     * delivered or reported lost, the later ones delivered, once each.
     */
    private static void assertHears(Simulation sim, SimNode writer, Map<String, Recorder<Integer, Integer>> listeners) {
        LegioMap<Integer, Integer> map = writer.map("m");
        int partition = map.partitionOf(0);
        for (int i = 1000; i < 1003; i++) map.put(0, i);
        sim.runFor(SOON);
        for (int i = 2000; i < 2003; i++) map.put(0, i);
        sim.runFor(SOON);
        listeners.forEach((name, recorder) -> {
            boolean reported = recorder.lost().stream().anyMatch(l -> l.partition() == partition);
            for (int i = 1000; i < 1003; i++) {
                assertTrue(
                        reported || written(recorder, i) == 1,
                        name + ": the change to " + i + " was neither delivered nor reported lost");
            }
            assertTrue(reported, name + ": what the lost copies made of the map is unknown");
            for (int i = 2000; i < 2003; i++) {
                assertEquals(1, written(recorder, i), name + ": deliveries of the change to " + i);
            }
        });
    }

    /** The only data member made 20 changes, the one that takes over none: same epoch, lower numbers. */
    @Test
    void aNewPrimaryOfTheSameEpochIsHeard() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode data = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, data, lite);
            var listeners = listen(lite);
            LegioMap<Integer, Integer> map = data.map("m");
            for (int i = 0; i < 20; i++) map.put(0, i);
            sim.await(
                    "the first changes", () -> listeners.values().stream().allMatch(r -> r.size() == 20), SOON);
            listeners.forEach((name, r) -> assertEquals(List.of(), r.lost(), name));

            data.crash();
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, lite);
            assertHears(sim, anew, listeners);
        });
    }

    /** The partitions changed hands before every data member was lost: the epochs start again below. */
    @Test
    void aNewPrimaryOfAnEarlierEpochIsHeard() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode first = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, first, lite);
            var listeners = listen(lite);
            first.<Integer, Integer>map("m").put(0, 0);
            SimNode second = sim.start();
            SimNode third = sim.start();
            sim.awaitMembers(4, first, second, third, lite);
            SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
            first.shutdown();
            sim.awaitMembers(3, second, third, lite);
            SimulatedClusterTest.awaitRedundancy(sim, second, Redundancy.SAFE);
            second.<Integer, Integer>map("m").put(0, 1);
            sim.await(
                    "the first changes",
                    () -> listeners.values().stream().allMatch(r -> written(r, 1) == 1),
                    SOON);
            int losses = listeners.values().stream().mapToInt(r -> r.lost().size()).sum();
            assertEquals(0, losses, "nothing was lost so far");

            second.crash();
            third.crash();
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, lite);
            assertFalse(anew.map("m").containsKey(0), "every copy was lost");
            assertHears(sim, anew, listeners);
        });
    }
}
