package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * Three members hold two copies of each entry, and all lose power: what the ones that come back do
 * with the partitions that only the others held.
 */
class LostPartitionsSimulationTest {

    private static final String MAP = "orders";
    private static final int ENTRIES = 100;
    private static final Duration PAST_TIMEOUT = Duration.ofSeconds(25);

    /** The hosts of the three members, all stopped. */
    private record Stopped(Simulation sim, String a, String b, String c) {
        SimNode[] start(String... hosts) {
            SimNode[] nodes = new SimNode[hosts.length];
            for (int i = 0; i < hosts.length; i++) {
                nodes[i] = sim.start(hosts[i]);
                sim.runFor(Duration.ofSeconds(1));
            }
            return nodes;
        }
    }

    private static void check(Consumer<Stopped> scenario) {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                        .persistenceRecoveryTimeout(Duration.ofSeconds(20))
                        .partitionCount(17)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    LegioMap<Integer, Integer> map = a.map(MAP);
                    for (int i = 0; i < ENTRIES; i++) map.set(i, i);
                    crash(sim, a, b, c);
                    scenario.accept(new Stopped(sim, a.host(), b.host(), c.host()));
                });
    }

    private static void crash(Simulation sim, SimNode... nodes) {
        for (SimNode node : nodes) {
            node.crash();
            sim.powerLoss(node.host());
        }
        sim.runFor(Duration.ofSeconds(1));
    }

    /** Reads every entry from each member: right, or refused as lost. Returns the keys refused, the same for all. */
    private static Set<Integer> refused(SimNode... nodes) {
        Set<Integer> first = null;
        for (SimNode node : nodes) {
            assertEquals(PersistenceInfo.Phase.SERVING, node.persistence().phase());
            Set<Integer> refused = new HashSet<>();
            for (int i = 0; i < ENTRIES; i++) {
                try {
                    assertEquals(i, node.<Integer, Integer>map(MAP).get(i), "read from " + node.host());
                } catch (LegioException lost) {
                    assertTrue(lost.getMessage().contains("is lost"), lost.getMessage());
                    refused.add(i);
                }
            }
            assertEquals(
                    nodes[0].persistence().lostPartitions(), node.persistence().lostPartitions());
            assertEquals(
                    nodes[0].persistence().lostMembers(), node.persistence().lostMembers());
            assertEquals(first == null ? refused : first, refused);
            first = refused;
        }
        return first;
    }

    private static void allRight(Simulation sim, SimNode... nodes) {
        sim.awaitMembers(nodes.length, nodes);
        SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
        assertEquals(Set.of(), refused(nodes));
        assertEquals(List.of(), nodes[0].persistence().lostPartitions());
    }

    @Test
    void aBlankMachineRefusesWhatOnlyTheAbsentMemberHolds() {
        for (boolean blankFirst : new boolean[] {true, false}) {
            check(s -> {
                s.sim.replaceDisk(s.b);
                SimNode[] two = blankFirst ? s.start(s.b, s.a) : s.start(s.a, s.b);
                s.sim.runFor(PAST_TIMEOUT);
                assertFalse(refused(two).isEmpty());
                // The one that kept them comes back, while both are asked to write what they do not find.
                List<Integer> overwritten = new ArrayList<>();
                boolean[] stop = {false};
                int[] finished = {0};
                for (SimNode node : two) {
                    node.run("writer", () -> {
                        LegioMap<Integer, Integer> orders = node.map(MAP);
                        while (!stop[0]) {
                            for (int i = 0; i < ENTRIES; i++) {
                                try {
                                    if (orders.putIfAbsent(i, -1) == null) overwritten.add(i);
                                } catch (LegioException refused) {
                                    // still lost: the caller knows
                                }
                            }
                        }
                        finished[0]++;
                    });
                }
                SimNode back = s.start(s.c)[0];
                s.sim.awaitMembers(3, two[0], two[1], back);
                s.sim.runFor(Duration.ofSeconds(20));
                stop[0] = true;
                s.sim.await("the writers", () -> finished[0] == 2, Duration.ofMinutes(5));
                assertEquals(List.of(), overwritten);
                allRight(s.sim, two[0], two[1], back);
            });
        }
    }

    @Test
    void theMembersThatComeBackLateMakeThePartitionsWhole() {
        check(s -> {
            SimNode alone = s.start(s.a)[0];
            s.sim.runFor(PAST_TIMEOUT);
            assertFalse(refused(alone).isEmpty());
            SimNode[] back = s.start(s.b, s.c);
            allRight(s.sim, alone, back[0], back[1]);
        });
    }

    @Test
    void aBlankMachineThatJoinsLaterRefusesThemToo() {
        check(s -> {
            s.sim.replaceDisk(s.b);
            SimNode alone = s.start(s.a)[0];
            s.sim.runFor(PAST_TIMEOUT);
            SimNode blank = s.start(s.b)[0];
            SimNode other = s.sim.start();
            s.sim.awaitMembers(3, alone, blank, other);
            SimulatedClusterTest.awaitRedundancy(s.sim, alone, Redundancy.SAFE);
            assertFalse(refused(alone, blank, other).isEmpty());
        });
    }

    @Test
    void theLossOutlivesTheMembersThatKnowIt() {
        check(s -> {
            s.sim.replaceDisk(s.b);
            SimNode[] two = s.start(s.a, s.b);
            s.sim.runFor(PAST_TIMEOUT);
            Set<Integer> lost = refused(two);
            assertFalse(lost.isEmpty());

            // One, then the other.
            for (int i = 0; i < 2; i++) {
                crash(s.sim, two[i]);
                two[i] = s.start(two[i].host())[0];
                s.sim.awaitMembers(2, two);
                SimulatedClusterTest.awaitRedundancy(s.sim, two[0], Redundancy.SAFE);
                assertEquals(lost, refused(two));
            }
            // Both at once.
            crash(s.sim, two);
            two = s.start(s.b, s.a);
            s.sim.runFor(PAST_TIMEOUT);
            assertEquals(lost, refused(two));

            // The absent member comes with a restart of the whole cluster, its copies older than tombstoneTtl.
            s.sim.runFor(Duration.ofMinutes(12));
            crash(s.sim, two);
            SimNode[] all = s.start(s.a, s.b, s.c);
            allRight(s.sim, all);
        });
    }

    @Test
    void acceptingTheLossOnAnyMemberEndsItEverywhere() {
        check(s -> {
            s.sim.replaceDisk(s.b);
            SimNode[] two = s.start(s.a, s.b);
            s.sim.runFor(PAST_TIMEOUT);
            Set<Integer> lost = refused(two);
            assertFalse(lost.isEmpty());
            two[1].acceptDataLoss();
            s.sim.runFor(Duration.ofSeconds(5));
            for (SimNode node : two) {
                assertEquals(List.of(), node.persistence().lostPartitions());
                assertEquals(List.of(), node.persistence().lostMembers());
                for (int i = 0; i < ENTRIES; i++) {
                    assertEquals(
                            lost.contains(i) ? null : i,
                            node.<Integer, Integer>map(MAP).get(i));
                }
            }
            assertThrows(IllegalStateException.class, two[0]::acceptDataLoss);
            for (int i : lost) two[0].map(MAP).set(i, i);

            crash(s.sim, two);
            two = s.start(s.a, s.b);
            s.sim.runFor(PAST_TIMEOUT);
            allRight(s.sim, two);
        });
    }

    @Test
    void whatOnlyReplacedMachinesHeldIsLostEvenWhenAllAreBack() {
        check(s -> {
            s.sim.replaceDisk(s.b);
            s.sim.replaceDisk(s.c);
            SimNode[] all = s.start(s.b, s.a, s.c);
            s.sim.runFor(PAST_TIMEOUT);
            Set<Integer> lost = refused(all);
            assertFalse(lost.isEmpty());
            all[2].acceptDataLoss();
            s.sim.runFor(Duration.ofSeconds(5));
            for (int i : lost) all[0].map(MAP).set(i, i);
            allRight(s.sim, all);
        });
    }
}
