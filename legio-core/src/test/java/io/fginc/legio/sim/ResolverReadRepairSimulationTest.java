package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.PartitionStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class ResolverReadRepairSimulationTest {

    @ParameterizedTest
    @EnumSource(
            value = Consistency.class,
            names = {"QUORUM", "ALL"})
    void theResolverCanRepairANewerCopyWithAnOlderWinner(Consistency consistency) {
        try (var c = new Cluster()) {
            c.splitBids();
            if (consistency == Consistency.QUORUM) c.isolate(c.old);
            assertEquals(
                    17,
                    c.primary
                            .<String, Integer>map("bids")
                            .withConsistency(consistency)
                            .get("k"));
            c.sim.heal();
            c.sim.runFor(Duration.ofMillis(500));
            c.assertCopies(17);
        }
    }

    @Test
    void aLateRepairCannotUndoASubsequentWrite() {
        try (var c = new Cluster()) {
            c.splitBids();
            var map = c.primary.<String, Integer>map("bids").withConsistency(Consistency.ALL);
            c.sim.network().latency(Duration.ofMillis(30), Duration.ofMillis(30));
            assertEquals(17, map.get("k"));
            c.sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            map.set("k", 1);
            c.sim.runFor(Duration.ofMillis(500));
            c.assertCopies(1);
        }
    }

    private static final class Cluster implements AutoCloseable {
        final List<PartitionStore> stores = new ArrayList<>();
        final Simulation sim = Simulation.builder(27)
                .nodes(b -> b.partitionCount(1)
                        .backupCount(2)
                        .callTimeout(Duration.ofMillis(100))
                        .antiEntropyInterval(Duration.ZERO)
                        .map(
                                "bids",
                                MapConfig.builder()
                                        .conflictResolver(ConflictResolver.<String, Integer>merging(Integer::max))
                                        .build())
                        .partitionStore(n -> {
                            var store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        }))
                .build();
        final List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
        final SimNode primary, old, newer;

        Cluster() {
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            var backups = nodes.stream().filter(n -> n != primary).toList();
            old = backups.getFirst();
            newer = backups.getLast();
        }

        void isolate(SimNode node) {
            sim.partition(List.of(node), nodes.stream().filter(n -> n != node).toList());
        }

        void splitBids() {
            var map = primary.<String, Integer>map("bids");
            map.withConsistency(Consistency.ALL).set("k", 17);
            isolate(old);
            map.withConsistency(Consistency.QUORUM).set("k", 4);
            sim.runFor(Duration.ofMillis(120));
            sim.heal();
            isolate(newer);
            assertEquals(17, map.withConsistency(Consistency.QUORUM).get("k"));
            sim.heal();
            sim.runFor(Duration.ofMillis(1500));
            // The missed write's hint has been replayed. The third copy still holds the later 4.
            assertCopy(newer, 4);
        }

        void assertCopies(int value) {
            for (var node : nodes) assertCopy(node, value);
        }

        void assertCopy(SimNode node, int value) {
            var serializer = primary.node().serializer();
            var copy = stores.get(nodes.indexOf(node)).get(0, "bids", serializer.toBytes("k"));
            assertArrayEquals(serializer.toBytes(value), copy.value(), node.host());
        }

        public void close() {
            sim.close();
        }
    }
}
