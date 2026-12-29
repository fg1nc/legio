package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import io.fginc.legio.internal.partition.PartitionTable;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Copies placed by zone and host: three zones of two hosts, then a whole zone lost at once. */
class TopologySimulationTest {

    private static final int ENTRIES = 300;

    @Test
    void losingAWholeZoneLosesNoDataAndTheCopiesSpreadOverTheOtherZones() {
        Seeds.check(TopologySimulationTest::declareTopologies, sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(6, nodes.toArray(SimNode[]::new));
            Map<Integer, Integer> data = nodes.getFirst().map("data");
            for (int i = 0; i < ENTRIES; i++) {
                data.put(i, i);
            }
            ClusterInfo before = SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            assertEquals(new PlacementInfo(true, 3, 0, 6, 0, List.of()), before.placement(), before::toString);
            assertSpread(before, nodes);
            for (SimNode node : nodes) {
                assertEquals(replicas(before), replicas(node.info()), "same table on " + node);
            }

            // zone-c (node-5 and node-6) goes away at once.
            nodes.get(4).crash();
            nodes.get(5).crash();
            List<SimNode> survivors = nodes.subList(0, 4);
            sim.awaitMembers(4, survivors.toArray(SimNode[]::new));
            Map<Integer, Integer> read = survivors.getLast().map("data");
            for (int i = 0; i < ENTRIES; i++) {
                assertEquals(i, read.get(i), "entry " + i);
            }
            ClusterInfo after = SimulatedClusterTest.awaitRedundancy(sim, survivors.getFirst(), Redundancy.SAFE);
            assertEquals(new PlacementInfo(true, 2, 0, 4, 0, List.of()), after.placement(), after::toString);
            assertSpread(after, survivors);
            for (SimNode node : survivors) {
                assertEquals(replicas(after), replicas(node.info()), "same table on " + node);
            }
        });
    }

    @Test
    void theTopologyTravelsAsAReservedAttributeCountedInTheLimit() {
        Seeds.runOne(1, TopologySimulationTest::declareTopologies, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            assertEquals(Map.of(), a.membership().attributes(), "reserved attributes are not the application's");
            assertThrows(IllegalArgumentException.class, () -> a.membership().setAttribute("legio.topology", "x"));
            for (int i = 0; i < 31; i++) {
                a.membership().setAttribute("k" + i, "v");
            }
            IllegalArgumentException full = assertThrows(
                    IllegalArgumentException.class, () -> a.membership().setAttribute("k31", "v"));
            assertTrue(full.getMessage().contains("topology included"), full::getMessage);
            MemberInfo seen = b.info().members().stream()
                    .filter(m -> m.member().equals(a.member()))
                    .findFirst()
                    .orElseThrow();
            assertEquals(Topology.of("zone-a", "host-1"), seen.topology());
            assertTrue(seen.attributes().keySet().stream().noneMatch(k -> k.startsWith("legio.")), seen::toString);
        });
    }

    /** Gives the nodes of the six first hosts their {@link #topologyOf topology}. */
    private static Simulation.Builder declareTopologies(Simulation.Builder builder) {
        for (int n = 1; n <= 6; n++) {
            String host = "node-" + n;
            builder.node(host, config -> config.topology(topologyOf(host)));
        }
        return builder.mapsOnly();
    }

    /** node-1 and node-2 in zone-a, node-3 and node-4 in zone-b, node-5 and node-6 in zone-c; one host each. */
    private static Topology topologyOf(String host) {
        int n = Integer.parseInt(host.substring(host.indexOf('-') + 1));
        return Topology.of("zone-" + (char) ('a' + (n - 1) / 2), "host-" + n);
    }

    /**
     * Rendezvous hashing gives each member its share on average across identities. For any one
     * seed, check the exact placement instead. With distinct hosts and no racks, the backup must
     * be the first member outside the primary's zone in the ranking without topology.
     */
    private static void assertSpread(ClusterInfo info, List<SimNode> nodes) {
        var members = nodes.stream().map(SimNode::member).toList();
        var zones = nodes.stream()
                .collect(Collectors.toMap(
                        SimNode::member, n -> topologyOf(n.host()).zone()));
        var ranking = PartitionTable.of(members, info.partitionCount(), members.size() - 1);
        assertEquals(info.partitionCount(), info.partitions().size());
        for (PartitionInfo p : info.partitions()) {
            var ranked = ranking.replicas(p.id());
            Member primary = ranked.getFirst();
            Member backup = ranked.stream()
                    .filter(m -> !zones.get(m).equals(zones.get(primary)))
                    .findFirst()
                    .orElseThrow();
            assertEquals(List.of(primary, backup), p.replicas(), () -> "partition " + p.id() + " ranked " + ranked);
        }
    }

    private static List<List<Member>> replicas(ClusterInfo info) {
        return info.partitions().stream().map(PartitionInfo::replicas).toList();
    }
}
