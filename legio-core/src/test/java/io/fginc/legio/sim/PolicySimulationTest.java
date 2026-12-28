package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.ClusterState;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class PolicySimulationTest {
    @Test
    void reservationExpiresDuringMaintenance() {
        Seeds.check(builder -> builder.nodes(c -> c.baselineDelay(Duration.ofSeconds(30))), sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            c.crash();
            sim.awaitMembers(2, a, b);
            var held = a.node().partitions().table();
            assertEquals(List.of(c.member().uuid()), a.info().reservedMembers());
            a.membership().setClusterState(ClusterState.FROZEN);
            sim.await("freeze", () -> b.membership().clusterState() == ClusterState.FROZEN, Duration.ofSeconds(20));
            sim.runFor(Duration.ofSeconds(31));
            assertEquals(held, a.node().partitions().table());
            a.membership().setClusterState(ClusterState.ACTIVE);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            assertEquals(List.of(), a.info().reservedMembers());
        });
    }

    @Test
    void freezeDefersPlacementUntilResume() {
        Seeds.check(sim -> {
            var a = sim.start();
            a.membership().setClusterState(ClusterState.FROZEN);
            var before = a.node().partitions().table();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            assertEquals(ClusterState.FROZEN, b.membership().clusterState());
            assertEquals(before, a.node().partitions().table());
            a.membership().setClusterState(ClusterState.ACTIVE);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
        });
    }

    @Test
    void concurrentChangesConverge() {
        Seeds.check(sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            a.map("orders").put("k", "v");
            var before = a.node().partitions().table();
            sim.partition(List.of(a), List.of(b));
            a.membership().setClusterState(ClusterState.FROZEN);
            b.membership().setClusterState(ClusterState.PASSIVE);
            sim.awaitMembers(1, a, b);
            assertEquals(before, a.node().partitions().table());
            sim.heal();
            sim.awaitMembers(2, a, b);
            sim.await(
                    "policy convergence",
                    () -> a.membership().clusterState() == ClusterState.PASSIVE,
                    Duration.ofMinutes(1));
            assertThrows(LegioException.class, () -> a.map("orders").clear());
            assertThrows(LegioException.class, () -> b.map("orders").put("k", "x"));
            io.fginc.legio.EntryProcessor<String, String, String> update = entry -> {
                entry.setValue("x");
                return "x";
            };
            var orders = a.<String, String>map("orders");
            assertThrows(LegioException.class, () -> orders.executeOnKey("k", update));
            assertThrows(LegioException.class, () -> orders.executeOnKeys(java.util.Set.of("k"), update));
            assertThrows(LegioException.class, () -> orders.executeOnEntries(update));
            assertEquals("v", b.map("orders").get("k"));
            a.membership().setClusterState(ClusterState.ACTIVE);
            sim.await("resume", () -> b.membership().clusterState() == ClusterState.ACTIVE, Duration.ofMinutes(1));
            b.map("orders").put("k", "new");
        });
    }

    @Test
    void aPassiveStateHeldByAMemberThatDiesIsGivenBack() {
        Seeds.check(sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            a.membership().holdPassive();
            sim.await("passive", () -> b.membership().clusterState() == ClusterState.PASSIVE, Duration.ofSeconds(20));
            assertThrows(LegioException.class, () -> b.map("orders").put("k", "x"));
            a.crash(); // the member that backs up dies before it gives the state back
            sim.await(
                    "the state given back",
                    () -> b.membership().clusterState() == ClusterState.ACTIVE
                            && c.membership().clusterState() == ClusterState.ACTIVE,
                    Duration.ofMinutes(1));
            b.map("orders").put("k", "v");
        });
    }

    @Test
    void anOperatorsPassiveStateOutlivesTheMemberThatSetIt() {
        Seeds.check(sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            a.membership().setClusterState(ClusterState.PASSIVE);
            sim.await("passive", () -> b.membership().clusterState() == ClusterState.PASSIVE, Duration.ofSeconds(20));
            a.crash();
            sim.awaitMembers(1, b);
            sim.runFor(Duration.ofSeconds(30));
            assertEquals(ClusterState.PASSIVE, b.membership().clusterState());
            assertThrows(LegioException.class, () -> b.map("orders").put("k", "x"));
        });
    }

    @Test
    void twoBackupsHoldingThePassiveStateAgreeOnOne() {
        Seeds.check(sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            sim.partition(List.of(a), List.of(b));
            a.membership().holdPassive();
            b.membership().holdPassive();
            sim.heal();
            sim.awaitMembers(2, a, b);
            sim.await(
                    "one holder",
                    () -> a.membership().holdsPassive() != b.membership().holdsPassive()
                            && a.membership().clusterStateAdopted()
                            && b.membership().clusterStateAdopted(),
                    Duration.ofMinutes(1));
            var holder = a.membership().holdsPassive() ? a : b;
            holder.membership().setClusterState(ClusterState.ACTIVE);
            sim.await(
                    "resume",
                    () -> a.membership().clusterState() == ClusterState.ACTIVE
                            && b.membership().clusterState() == ClusterState.ACTIVE,
                    Duration.ofMinutes(1));
        });
    }
}
