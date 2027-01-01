package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ConsistencySimulationTest {
    @Test
    void aMissingReplicaDoesNotShrinkTheThreshold() {
        try (var sim = Simulation.builder(91).nodes(b -> b.backupCount(2)).build()) {
            var map = sim.start().<String, String>map("m");
            map.withConsistency(Consistency.ONE).set("k", "first");
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.QUORUM).get("k"));
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.ALL).set("k", "second"));
            assertEquals("first", map.get("k"));
        }
    }

    @Test
    void quorumSurvivesOneLostLinkAndHintsReplayTheLatestVersion() {
        try (var c = new Cluster()) {
            c.sim.partition(List.of(c.isolated), List.of(c.primary, c.other));
            var map = c.primary.<String, String>map("m");
            map.withConsistency(Consistency.ONE).set("k", "first");
            c.other.<String, String>map("m").withConsistency(Consistency.QUORUM).set("k", "second");
            assertEquals("second", map.withConsistency(Consistency.QUORUM).get("k"));
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.ALL).get("k"));
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.ALL).set("k", "third"));
            c.sim.runFor(Duration.ofMillis(120));
            assertNull(c.store(c.isolated).get(0, "m", c.key));
            c.sim.heal();
            c.sim.runFor(Duration.ofMillis(1300));
            assertArrayEquals(
                    c.bytes("third"), c.store(c.isolated).get(0, "m", c.key).value());
        }
    }

    @Test
    void allRepairsAMissingPrimaryAndPropagatesRemovalMarkers() {
        try (var c = new Cluster()) {
            var map = c.other.<String, String>map("m").withConsistency(Consistency.ALL);
            map.set("k", "v");
            var old = c.store(c.primary).get(0, "m", c.key);
            c.store(c.primary).remove(0, "m", c.key);
            c.store(c.other).remove(0, "m", c.key);
            assertEquals("v", map.get("k"));
            c.sim.runFor(Duration.ofMillis(20));
            for (var s : c.stores)
                assertArrayEquals(c.bytes("v"), s.get(0, "m", c.key).value());
            assertEquals("v", map.remove("k"));
            c.store(c.primary).put(0, "m", c.key, old);
            c.store(c.isolated).put(0, "m", c.key, old);
            assertFalse(map.containsKey("k"));
            c.sim.runFor(Duration.ofMillis(20));
            for (var s : c.stores) assertTrue(s.get(0, "m", c.key).removed());
        }
    }

    @Test
    void aQuorumWriteSurvivesPrimaryLossBeforeSwimDetectsTheFirstFailure() {
        try (var c = new Cluster()) {
            c.isolated.crash();
            var map = c.other.<String, String>map("m");
            map.withConsistency(Consistency.QUORUM).set("k", "saved");
            c.primary.crash();
            c.sim.awaitMembers(1, c.other);
            assertEquals("saved", map.withConsistency(Consistency.ONE).get("k"));
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.QUORUM).get("k"));
        }
    }

    @Test
    void anIsolatedPrimaryCannotAcknowledgeAQuorum() {
        try (var c = new Cluster()) {
            c.sim.partition(List.of(c.primary), List.of(c.isolated, c.other));
            var map = c.primary.<String, String>map("m").withConsistency(Consistency.QUORUM);
            assertThrows(LegioException.class, () -> map.set("k", "partial"));
            assertThrows(LegioException.class, () -> map.get("k"));
        }
    }

    @Test
    void aTimedOutRequestDeliveredAfterANewerWriteCannotRollItBack() {
        try (var c = new Cluster()) {
            c.sim.network().latency(Duration.ofMillis(180), Duration.ofMillis(180));
            var remote = c.other.<String, String>map("m").withConsistency(Consistency.QUORUM);
            assertThrows(LegioException.class, () -> remote.put("k", "late"));
            c.sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            var primary = c.primary.<String, String>map("m").withConsistency(Consistency.ALL);
            primary.put("k", "accepted");
            c.sim.runFor(Duration.ofMillis(300));
            assertEquals("accepted", primary.get("k"));
            assertEquals("accepted", remote.put("k", "next"));
        }
    }

    private static final class Cluster implements AutoCloseable {
        final List<PartitionStore> stores = new ArrayList<>();
        final Simulation sim = Simulation.builder(27)
                .nodes(b -> b.partitionCount(1)
                        .backupCount(2)
                        .callTimeout(Duration.ofMillis(100))
                        .partitionStore(n -> {
                            var store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        }))
                .build();
        final List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
        final SimNode primary, isolated, other;
        final byte[] key;

        Cluster() {
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            var backups = nodes.stream().filter(n -> n != primary).toList();
            isolated = backups.getFirst();
            other = backups.getLast();
            key = bytes("k");
        }

        byte[] bytes(String s) {
            return primary.node().serializer().toBytes(s);
        }

        /** For a test that loses or brings back an entry of one copy. */
        PartitionStore store(SimNode n) {
            sim.storesChangedByTheTest();
            return stores.get(nodes.indexOf(n));
        }

        public void close() {
            sim.close();
        }
    }
}
