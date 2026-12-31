package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Clusters that formed apart and meet: a member whose seeds did not answer starts alone, then finds
 * the others. What each side holds stays readable. Over many seeds ({@link Seeds}).
 */
class LateMergeSimulationTest {
    private static final int KEYS = 200;

    /** By turns, the member comes back with the identity it had, which the other one knows, or with a new one. */
    @Test
    void aMemberStartedAloneServesTheEntriesOfTheClusterItMeets() {
        Seeds.check(sim -> {
            SimNode first = sim.start();
            SimNode other = sim.start();
            sim.awaitMembers(2, first, other);
            write(first, 0, KEYS, "v");
            SimulatedClusterTest.awaitRedundancy(sim, other, Redundancy.SAFE);
            first.shutdown();
            sim.awaitMembers(1, other);

            sim.partition(List.of(first), List.of(other));
            SimNode alone = sim.seed() % 2 == 0 ? sim.start(first.host()) : sim.startAnew(first.host());
            sim.awaitMembers(1, alone);
            sim.heal();
            sim.awaitMembers(2, alone, other);

            assertReads(alone, 0, KEYS, "v"); // at once: a read waits for the copies, it does not miss
            assertReads(other, 0, KEYS, "v");
            SimulatedClusterTest.awaitRedundancy(sim, alone, Redundancy.SAFE);
            other.crash();
            sim.awaitMembers(1, alone);
            assertReads(alone, 0, KEYS, "v");
        });
    }

    /** Safe means that either member may be lost: the backups took the entries of the other side too. */
    @Test
    void theCopiesOfBothSidesAreWholeOnceSafe() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            write(a, 0, KEYS, "a");
            String host = "node-2";
            sim.network().partition(List.of(a.host()), List.of(host));
            SimNode b = sim.start(host);
            sim.awaitMembers(1, a, b);
            write(b, KEYS, 2 * KEYS, "b");
            sim.heal();
            sim.awaitMembers(2, a, b);
            assertReads(a, 0, KEYS, "a");
            assertReads(b, KEYS, 2 * KEYS, "b");

            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode lost = sim.seed() % 2 == 0 ? a : b;
            SimNode kept = lost == a ? b : a;
            lost.crash();
            sim.awaitMembers(1, kept);
            assertReads(kept, 0, KEYS, "a");
            assertReads(kept, KEYS, 2 * KEYS, "b");
        });
    }

    @Test
    void twoClustersOfTwoKeepTheEntriesOfBoth() {
        Seeds.check(sim -> {
            List<String> here = List.of("left-1", "left-2");
            List<String> there = List.of("right-1", "right-2");
            sim.network().partition(here, there);
            SimNode[] left = here.stream().map(sim::start).toArray(SimNode[]::new);
            SimNode[] right = there.stream().map(sim::start).toArray(SimNode[]::new);
            sim.awaitMembers(2, left);
            sim.awaitMembers(2, right);
            write(left[0], 0, KEYS, "left");
            write(right[0], KEYS, 2 * KEYS, "right");
            sim.heal();
            SimNode[] all = {left[0], left[1], right[0], right[1]};
            sim.awaitMembers(4, all);
            SimulatedClusterTest.awaitRedundancy(sim, left[0], Redundancy.SAFE);
            for (SimNode n : all) {
                assertReads(n, 0, KEYS, "left");
                assertReads(n, KEYS, 2 * KEYS, "right");
            }
        });
    }

    /** A backup that knows a later epoch than its primary holds entries the primary may lack, even without any write. */
    @Test
    void theBackgroundComparisonHealsAPrimaryBehindItsBackup() {
        List<PartitionStore> stores = new ArrayList<>();
        Duration interval = Duration.ofSeconds(5);
        try (Simulation sim = Simulation.builder(12)
                .nodes(c -> settings(c, stores).antiEntropyInterval(interval))
                .build()) {
            List<SimNode> nodes = List.of(sim.start(), sim.start());
            sim.awaitMembers(2, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            SimNode primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            SimNode backup = nodes.get(1 - nodes.indexOf(primary));
            var copy = backup.node().partitions();
            byte[] key = backup.node().serializer().toBytes("k");
            byte[] value = backup.node().serializer().toBytes("v");
            assertTrue(copy.acceptsFrom(0, copy.epoch(0) + 5));
            stores.get(nodes.indexOf(backup))
                    .put(0, "m", key, new Versioned(value, 1, backup.member().uuid(), Expiry.NONE));

            sim.runFor(interval.multipliedBy(3));
            assertEquals("v", primary.<String, String>map("m").get("k"));
            assertEquals(copy.epoch(0), primary.node().partitions().epoch(0));
        }
    }

    private static LegioConfig.Builder settings(LegioConfig.Builder c, List<PartitionStore> stores) {
        return c.partitionCount(1).partitionStore(n -> {
            PartitionStore store = new InMemoryPartitionStore(n);
            stores.add(store);
            return store;
        });
    }

    private static void write(SimNode node, int from, int to, String value) {
        LegioMap<String, String> map = node.map("m");
        IntStream.range(from, to).forEach(i -> map.set("k" + i, value + i));
    }

    private static void assertReads(SimNode node, int from, int to, String value) {
        LegioMap<String, String> map = node.map("m");
        List<Integer> missing = IntStream.range(from, to)
                .filter(i -> !(value + i).equals(map.get("k" + i)))
                .boxed()
                .toList();
        assertEquals(List.of(), missing, "keys " + node + " does not read");
    }
}
