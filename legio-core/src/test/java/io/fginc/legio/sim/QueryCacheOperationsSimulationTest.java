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

/** A view ends up equal to its map after any mix of map operations, with and without failures of members. */
class QueryCacheOperationsSimulationTest {

    private static final EntryPredicate<String, Integer> SOME = (key, value) -> value % 3 != 0;
    private static final Duration SOON = Duration.ofSeconds(60);

    private static QueryCache<String, Integer> view(SimNode node) {
        LegioMap<String, Integer> map = node.map("m");
        return FollowSimulationTest.view("view", 100_000, f -> map.follow(SOME, f));
    }

    private static Map<String, Integer> matching(SimNode node) {
        Map<String, Integer> matching = new TreeMap<>();
        for (var e : node.<String, Integer>map("m").entrySet()) {
            if (e.getValue() % 3 != 0) matching.put(e.getKey(), e.getValue());
        }
        return matching;
    }

    private static void assertSame(Simulation sim, SimNode reader, QueryCache<String, Integer> view, String what) {
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        sim.runFor(Duration.ofSeconds(12));
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        Map<String, Integer> map = matching(reader);
        Map<String, Integer> held = view.entries();
        Map<String, String> wrong = new TreeMap<>();
        map.forEach((key, value) -> {
            if (!value.equals(held.get(key))) wrong.put(key, value + " in the map, " + held.get(key) + " in the view");
        });
        held.forEach((key, value) -> {
            if (!map.containsKey(key)) wrong.put(key, "not in the map, " + value + " in the view");
        });
        assertEquals(Map.of(), wrong, what + " seed " + sim.seed());
    }

    private static void mix(Simulation sim, boolean failures, boolean destroys) {
        Random random = new Random(sim.seed());
        List<SimNode> live = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, live.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, live.getFirst(), Redundancy.SAFE);
        SimNode reader = live.getFirst();
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger running = new AtomicInteger(1);
        AtomicInteger done = new AtomicInteger();
        OperationMix.start(sim, reader, 1, Duration.ofSeconds(3), destroys, stopped, running, done);
        List<QueryCache<String, Integer>> views = new ArrayList<>();
        for (int round = 0; round < 4; round++) {
            sim.runFor(Duration.ofMillis(200 + random.nextInt(1_500)));
            views.add(view(reader));
            sim.runFor(Duration.ofMillis(random.nextInt(40)));
            if (failures) {
                SimNode other = live.get(1 + random.nextInt(live.size() - 1));
                switch (random.nextInt(3)) {
                    case 0 -> {
                        other.crash();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    case 1 -> {
                        other.shutdown();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    default -> live.add(sim.start());
                }
                sim.awaitMembers(live.size(), live.toArray(SimNode[]::new));
            }
        }
        stopped.set(true);
        sim.await("the mixer", () -> running.get() == 0, SOON);
        int i = 0;
        for (var view : views) assertSame(sim, reader, view, "view " + i++);
        assertTrue(done.get() > 50, "the mix did little: " + done);
    }

    @Test
    void viewsFollowEveryOperationWithoutFailure() {
        Seeds.check(Simulation.Builder::mapsOnly, sim -> mix(sim, false, false));
    }

    @Test
    void viewsFollowEveryOperationAndDestructions() {
        Seeds.check(Simulation.Builder::mapsOnly, sim -> mix(sim, false, true));
    }

    @Test
    void viewsFollowEveryOperationThroughFailures() {
        Seeds.check(Simulation.Builder::mapsOnly, sim -> mix(sim, true, true));
    }
}
