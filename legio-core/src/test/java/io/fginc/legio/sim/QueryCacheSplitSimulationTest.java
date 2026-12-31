package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.querycache.QueryCache;
import io.fginc.legio.querycache.QueryCache.State;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Views opened on both sides of a network split, while each side changes the map, end up equal to the merged map. */
class QueryCacheSplitSimulationTest {

    private static final EntryPredicate<String, Integer> SOME = (key, value) -> value % 3 != 0;
    private static final Duration SOON = Duration.ofSeconds(90);

    private static QueryCache<String, Integer> view(SimNode node) {
        LegioMap<String, Integer> map = node.map("m");
        return FollowSimulationTest.view("view", 100_000, f -> map.follow(SOME, f));
    }

    private static void assertSame(Simulation sim, SimNode reader, QueryCache<String, Integer> view, String what) {
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        sim.runFor(Duration.ofSeconds(12));
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        Map<String, Integer> map = new TreeMap<>();
        for (var e : reader.<String, Integer>map("m").entrySet()) {
            if (e.getValue() % 3 != 0) map.put(e.getKey(), e.getValue());
        }
        assertEquals(map, new TreeMap<>(view.entries()), what + " seed " + sim.seed());
    }

    @Test
    void viewsOfBothSidesAgreeWithTheMergedMap() {
        Seeds.check(Simulation.Builder::mapsOnly, sim -> {
            List<SimNode> n = new ArrayList<>();
            for (int i = 0; i < 5; i++) n.add(sim.start());
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            AtomicBoolean stopped = new AtomicBoolean();
            AtomicInteger running = new AtomicInteger(2);
            AtomicInteger done = new AtomicInteger();
            OperationMix.start(sim, n.get(0), 1, Duration.ofSeconds(6), false, stopped, running, done);
            OperationMix.start(sim, n.get(4), 2, Duration.ofSeconds(6), false, stopped, running, done);
            sim.runFor(Duration.ofMillis(500));
            QueryCache<String, Integer> large = view(n.get(1));
            QueryCache<String, Integer> small = view(n.get(4));
            Random random = new Random(sim.seed());
            sim.runFor(Duration.ofMillis(500 + random.nextInt(1_500)));
            sim.partition(n.subList(0, 3), n.subList(3, 5));
            sim.awaitMembers(3, n.get(0), n.get(1), n.get(2));
            sim.awaitMembers(2, n.get(3), n.get(4));
            sim.runFor(Duration.ofMillis(1_000 + random.nextInt(6_000)));
            QueryCache<String, Integer> during = view(n.get(3));
            sim.runFor(Duration.ofMillis(random.nextInt(2_000)));
            sim.heal();
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(random.nextInt(5)));
            stopped.set(true);
            sim.await("the mixers", () -> running.get() == 0, SOON);
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            // What still has a deadline goes first: the comparison is then between two readings of a quiet map.
            sim.runFor(Duration.ofSeconds(15));
            assertSame(sim, n.get(1), large, "the view of the large side");
            assertSame(sim, n.get(1), small, "the view of the small side");
            assertSame(sim, n.get(2), during, "the view opened during the split");
            assertTrue(done.get() > 50, "the mix did little: " + done);
        });
    }
}
