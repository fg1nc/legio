package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Removals from persistent maps survive the return of a member that kept older copies on its
 * disk: a member away longer than {@code tombstoneTtl} gives none of its copies before it
 * discarded them, and a cleared map leaves removal markers like single removals.
 */
class PersistentRemovalSimulationTest {

    private static final String MAP = "orders";
    private static final String CONTROL = "audit";

    private enum Return {
        /** The two others never stop: the stale member rejoins a running cluster. */
        REJOIN_RUNNING,
        /** The two others crash too; all three restart in a random order, 0 to 400 ms apart. */
        WHOLE_SHUFFLED,
        /** The two others crash too and restart first; the stale one 0 to 2 s later. */
        WHOLE_STALE_LAST
    }

    private static final UnaryOperator<Simulation.Builder> STALE = b -> b.nodes(c -> c.persistentMaps(MAP)
            .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
            .tombstoneTtl(Duration.ofSeconds(20)));

    /**
     * A member dies; the two others go on longer than {@code tombstoneTtl}, remove entries and purge
     * the markers. The removed entries must not come back when the member returns.
     */
    private static void staleMemberReturns(Simulation sim, Return mode) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        LegioMap<String, Integer> map = nodes.get(1).map(MAP);
        for (int i = 0; i < 60; i++) {
            map.put("k" + i, i);
        }
        sim.runFor(Duration.ofSeconds(1));
        SimNode stale = nodes.get(0);
        stale.crash();
        sim.powerLoss(stale.host());
        sim.runFor(Duration.ofSeconds(75)); // past the grace of a dead member in the others' baseline
        for (int i = 0; i < 30; i++) {
            map.remove("k" + i);
        }
        sim.runFor(Duration.ofSeconds(60)); // past tombstoneTtl: markers purged
        List<SimNode> back = new ArrayList<>();
        SplittableRandom random = new SplittableRandom(sim.seed());
        switch (mode) {
            case REJOIN_RUNNING -> {
                back.add(nodes.get(1));
                back.add(nodes.get(2));
                back.add(sim.start(stale.host()));
            }
            case WHOLE_STALE_LAST -> {
                crashAll(sim, nodes.subList(1, 3));
                back.add(sim.start(nodes.get(1).host()));
                back.add(sim.start(nodes.get(2).host()));
                sim.runFor(Duration.ofMillis(random.nextInt(2_000)));
                back.add(sim.start(stale.host()));
            }
            case WHOLE_SHUFFLED -> {
                crashAll(sim, nodes.subList(1, 3));
                List<SimNode> order = new ArrayList<>(nodes);
                Collections.shuffle(order, new Random(sim.seed()));
                for (SimNode node : order) {
                    back.add(sim.start(node.host()));
                    sim.runFor(Duration.ofMillis(random.nextInt(400)));
                }
            }
        }
        sim.awaitMembers(3, back.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, back.getFirst(), Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(5));
        List<String> wrong = new ArrayList<>();
        for (SimNode node : back) {
            LegioMap<String, Integer> m = node.map(MAP);
            for (int i = 0; i < 60; i++) {
                Integer v = m.get("k" + i);
                if (!Objects.equals(v, i < 30 ? null : Integer.valueOf(i))) {
                    wrong.add(node.host() + ": k" + i + "=" + v);
                }
            }
        }
        assertEquals(List.of(), wrong, "removed entries came back, or written ones are missing; stale " + stale.host());
    }

    private static void crashAll(Simulation sim, List<SimNode> nodes) {
        for (SimNode node : nodes) {
            node.crash();
            sim.powerLoss(node.host());
        }
    }

    @Test
    void aStaleMemberRejoiningARunningClusterBringsNothingBack() {
        Seeds.check(STALE, sim -> staleMemberReturns(sim, Return.REJOIN_RUNNING));
    }

    @Test
    void aWholeClusterRestartInAnyOrderBringsNothingBack() {
        Seeds.check(STALE, sim -> staleMemberReturns(sim, Return.WHOLE_SHUFFLED));
    }

    @Test
    void aWholeClusterRestartWithTheStaleMemberLastBringsNothingBack() {
        Seeds.check(STALE, sim -> staleMemberReturns(sim, Return.WHOLE_STALE_LAST));
    }

    /**
     * A persistent map is cleared (and another emptied key by key, as a control) while a member is
     * down for a few seconds; the member restarts on its disk with its copies. Both stay empty.
     */
    @Test
    void aClearedPersistentMapStaysEmptyWhenAMemberRestarts() {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps(MAP, CONTROL).persistenceSync(LegioConfig.PersistenceSync.ALWAYS)),
                sim -> {
                    List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
                    sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                    SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
                    LegioMap<String, Integer> map = nodes.get(1).map(MAP);
                    LegioMap<String, Integer> control = nodes.get(1).map(CONTROL);
                    for (int i = 0; i < 60; i++) {
                        map.put("k" + i, i);
                        control.put("k" + i, i);
                    }
                    sim.runFor(Duration.ofSeconds(1));
                    SimNode down = nodes.get(0);
                    down.crash();
                    sim.runFor(Duration.ofSeconds(8));
                    sim.awaitMembers(2, nodes.get(1), nodes.get(2));
                    SimulatedClusterTest.awaitRedundancy(sim, nodes.get(1), Redundancy.SAFE);
                    map.clear();
                    for (int i = 0; i < 60; i++) {
                        control.remove("k" + i);
                    }
                    assertEquals(0, map.size(), "cleared");
                    map.put("after", 1);
                    sim.runFor(Duration.ofSeconds(2));
                    SimNode back = sim.start(down.host());
                    sim.awaitMembers(3, back, nodes.get(1), nodes.get(2));
                    SimulatedClusterTest.awaitRedundancy(sim, nodes.get(1), Redundancy.SAFE);
                    sim.runFor(Duration.ofSeconds(5));
                    assertEquals(0, control.size(), "removed key by key while a member was down: stays removed");
                    assertEquals(1, map.size(), "cleared while a member was down: stays cleared after it restarts");
                    assertEquals(1, back.<String, Integer>map(MAP).get("after"), "a write after the clear stays");
                });
    }
}
