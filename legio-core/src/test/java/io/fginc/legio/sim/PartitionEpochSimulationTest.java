package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MembershipListener;
import io.fginc.legio.internal.partition.PartitionService.BackupVerdict;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Ownership changes under faults, over many seeds: every write acknowledged on either side of a
 * network cut survives its heal, the last write by HLC winning; a crash and a join at once lose
 * nothing.
 */
class PartitionEpochSimulationTest {

    @Test
    void aStaleBackupCannotOverwriteTheValueReadAfterFailover() {
        Seeds.check(sim -> {
            List<SimNode> nodes = startCluster(sim, 2);
            SimNode first = nodes.getFirst();
            SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
            byte[] key = first.node().serializer().toBytes("key");
            int p = first.node().partitions().partitionOf(key);
            SimNode primary = first.node().partitions().isPrimary(p) ? first : nodes.getLast();
            SimNode backup = primary == first ? nodes.getLast() : first;
            primary.map("m").put("key", "current");

            var partitions = backup.node().partitions();
            long epoch = partitions.epoch(p);
            // Even a later timestamp cannot make an old primary's deletion valid.
            Versioned removal =
                    new Versioned(null, Long.MAX_VALUE, primary.member().uuid());
            assertEquals(
                    BackupVerdict.STALE,
                    partitions.applyBackup(
                            p, "m", key, removal, epoch - 1, io.fginc.legio.internal.partition.EventMark.NONE));
            assertEquals(epoch, partitions.epoch(p));

            primary.crash();
            sim.awaitMembers(1, backup);
            assertEquals("current", backup.map("m").get("key"));
        });
    }

    @Test
    void aBackupAheadOfThePrimaryRecoversTheRefusedWriteBeforeSafe() {
        Seeds.check(
                setup -> setup.nodes(c -> c.partitionCount(1).backupCount(1).antiEntropyInterval(Duration.ZERO)),
                sim -> {
                    List<SimNode> nodes = startCluster(sim, 2);
                    SimNode first = nodes.getFirst();
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    SimNode primary = first.node().partitions().isPrimary(0) ? first : nodes.getLast();
                    SimNode backup = primary == first ? nodes.getLast() : first;
                    // As after competing claims during placement: only the backup has heard the higher epoch.
                    long next = primary.node().partitions().epoch(0) + 1;
                    assertTrue(backup.node().partitions().acceptsFrom(0, next));
                    primary.map("m").put("key", "confirmed");
                    SimulatedClusterTest.awaitRedundancy(sim, primary, Redundancy.SAFE);
                    primary.crash();
                    sim.awaitMembers(1, backup);
                    assertEquals("confirmed", backup.map("m").get("key"));
                });
    }

    @Test
    void aWriteRefusedByTheBackupSurvivesTheNextPrimaryRestart() {
        Seeds.runOne(628, UnaryOperator.identity(), sim -> rollingRestart(sim, true));
    }

    @Test
    void writesOnBothSidesOfATwoThreeSplitSurviveTheHeal() {
        Seeds.check(PartitionEpochSimulationTest::splitTwoThree);
    }

    @Test
    void aCrashAndAJoinAtOnceLoseNothing() {
        Seeds.check(PartitionEpochSimulationTest::crashAndJoin);
    }

    @Test
    void aRollingRestartKeepsEveryIdentityAndMovesNoOtherPartition() {
        Seeds.check(sim -> rollingRestart(sim, false));
    }

    @Test
    void aGracefulRollingRestartKeepsEveryIdentityAndEveryEntry() {
        Seeds.check(sim -> {
            List<SimNode> nodes = startCluster(sim, 4);
            Map<String, String> expected = writeKeys(nodes.getFirst(), 0, 200);
            for (int i = 0; i < nodes.size(); i++) {
                SimNode old = nodes.get(i);
                old.shutdown();
                SimNode again = sim.start(old.host());
                assertEquals(old.member().uuid(), again.member().uuid());
                nodes.set(i, again);
                sim.awaitMembers(nodes.size(), nodes.toArray(SimNode[]::new));
                SimulatedClusterTest.awaitRedundancy(sim, again, Redundancy.SAFE);
            }
            awaitContent(sim, nodes, "m", expected, expected.keySet());
        });
    }

    /**
     * Five nodes restarted one after the other, each killed and started again on its data directory
     * before the others notice: every node keeps its uuid, comes back with a higher generation, and
     * the others never change their view, so no partition moves but the restarted node's own copies,
     * which it pulls back, taking a higher epoch for the partitions it is primary of. Writes made
     * while a node restarts are kept too.
     */
    private static void rollingRestart(Simulation sim, boolean verifyAll) {
        List<SimNode> nodes = startCluster(sim, 5);
        Map<String, String> expected = writeKeys(nodes.getFirst(), 0, 300);
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        PartitionTable owners = nodes.getFirst().node().partitions().table();
        Map<SimNode, AtomicInteger> viewChanges = new HashMap<>();
        nodes.forEach(n -> countViewChanges(n, viewChanges));

        for (int i = 0; i < nodes.size(); i++) {
            SimNode old = nodes.get(i);
            SimNode witness = nodes.get((i + 1) % nodes.size());
            long generation = generationOf(witness, old);
            viewChanges.values().forEach(c -> c.set(0));
            Map<Integer, Long> epochs = new HashMap<>();
            for (int p = 0; p < owners.partitionCount(); p++) {
                if (old.member().equals(owners.primary(p))) {
                    epochs.put(p, old.node().partitions().epoch(p));
                }
            }

            old.crash();
            SimNode again = sim.start(old.host());
            nodes.set(i, again);
            countViewChanges(again, viewChanges);
            expected.putAll(writeKeys(witness, 300 + 20 * i, 20));

            assertEquals(old.member().uuid(), again.member().uuid());
            sim.awaitMembers(nodes.size(), nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, again, Redundancy.SAFE);
            sim.await(
                    "the others hear of the new generation",
                    () -> generationOf(witness, again) > generation,
                    Duration.ofSeconds(30));
            epochs.forEach((p, before) -> assertTrue(
                    again.node().partitions().epoch(p) > before, "partition " + p + " primary took a new epoch"));
            for (SimNode n : nodes) {
                if (n != again) {
                    assertEquals(0, viewChanges.get(n).get(), n + " changed its view");
                }
                PartitionTable table = n.node().partitions().table();
                for (int p = 0; p < table.partitionCount(); p++) {
                    assertEquals(owners.replicas(p), table.replicas(p), "owners of partition " + p + " on " + n);
                }
            }
        }
        awaitContent(sim, nodes, "m", expected, expected.keySet());
        if (verifyAll) {
            for (SimNode node : nodes) {
                Map<String, String> map = node.map("m");
                expected.forEach((key, value) -> assertEquals(value, map.get(key), node + " " + key));
            }
        }
    }

    private static void countViewChanges(SimNode node, Map<SimNode, AtomicInteger> counts) {
        AtomicInteger count = counts.computeIfAbsent(node, n -> new AtomicInteger());
        node.membership().addListener(new MembershipListener() {
            @Override
            public void viewChanged(ClusterView previous, ClusterView view) {
                count.incrementAndGet();
            }
        });
    }

    private static long generationOf(SimNode observer, SimNode member) {
        return observer.membership().records().stream()
                .filter(r -> r.uuid().equals(member.member().uuid()))
                .mapToLong(MemberRecord::generation)
                .findFirst()
                .orElse(-1);
    }

    private static List<SimNode> startCluster(Simulation sim, int count) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        return nodes;
    }

    /** Writes {@code k<from>} to {@code k<from + count - 1>} through {@code node}; returns them. */
    private static Map<String, String> writeKeys(SimNode node, int from, int count) {
        Map<String, String> written = new HashMap<>();
        Map<String, String> map = node.map("m");
        for (int i = from; i < from + count; i++) {
            map.put("k" + i, "v" + i);
            written.put("k" + i, "v" + i);
        }
        return written;
    }

    /**
     * Five nodes cut 2|3. Each side writes keys of its own, overwrites and removes keys written before
     * the cut, and both sides write the same keys, the three-node side 50 ms later. After the heal,
     * every node reads every acknowledged write, the later one for the keys written on both sides. A
     * removal counts as a write when it removed something: a side that held no copy of the key's
     * partition saw it absent and wrote nothing.
     */
    static void splitTwoThree(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        Map<String, String> expected = new HashMap<>();
        Map<String, String> first = nodes.getFirst().map("m");
        for (int i = 0; i < 100; i++) {
            first.put("base-" + i, "before");
            expected.put("base-" + i, "before");
        }

        List<SimNode> small = nodes.subList(0, 2);
        List<SimNode> large = nodes.subList(2, 5);
        sim.partition(small, large);
        sim.awaitMembers(2, small.toArray(SimNode[]::new));
        sim.awaitMembers(3, large.toArray(SimNode[]::new));
        Map<String, String> onSmall = small.getFirst().map("m");
        Map<String, String> onLarge = large.getFirst().map("m");
        for (int i = 0; i < 100; i++) {
            onSmall.put("small-" + i, "s" + i);
            expected.put("small-" + i, "s" + i);
            onLarge.put("large-" + i, "l" + i);
            expected.put("large-" + i, "l" + i);
            onSmall.put("shared-" + i, "from-small");
        }
        for (int i = 0; i < 20; i++) {
            onSmall.put("base-" + i, "small-update");
            expected.put("base-" + i, "small-update");
            // A side that holds no copy of the key's partition reads it absent: its removal writes nothing.
            if (onLarge.remove("base-" + (20 + i)) != null) {
                expected.remove("base-" + (20 + i));
            }
        }
        sim.runFor(Duration.ofMillis(50));
        for (int i = 0; i < 100; i++) {
            onLarge.put("shared-" + i, "from-large");
            expected.put("shared-" + i, "from-large");
        }

        sim.heal();
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        Set<String> written = new TreeSet<>(expected.keySet());
        for (int i = 0; i < 100; i++) {
            written.add("base-" + i);
        }
        awaitContent(sim, nodes, "m", expected, written);
    }

    /** Four nodes; one crashes and a fifth joins at the same instant; nothing written before is lost. */
    static void crashAndJoin(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        Map<String, String> expected = new HashMap<>();
        Map<String, String> first = nodes.getFirst().map("m");
        for (int i = 0; i < 300; i++) {
            first.put("k" + i, "v" + i);
            expected.put("k" + i, "v" + i);
        }
        nodes.get(1).crash();
        SimNode joined = sim.start();
        List<SimNode> alive = List.of(nodes.get(0), nodes.get(2), nodes.get(3), joined);
        sim.awaitMembers(4, alive.toArray(SimNode[]::new));
        awaitContent(sim, alive, "m", expected, expected.keySet());
    }

    /**
     * Waits until the nodes read exactly {@code expected} for every key written ({@code written}):
     * the first node reads all of them, the others one key in seven. Then checks the map's size.
     */
    static void awaitContent(
            Simulation sim, List<SimNode> nodes, String map, Map<String, String> expected, Collection<String> written) {
        List<String> keys = List.copyOf(written);
        String mismatch = null;
        for (int attempt = 0; attempt < 60; attempt++) {
            mismatch = firstMismatch(nodes, map, keys, expected);
            if (mismatch == null) {
                break;
            }
            sim.runFor(Duration.ofSeconds(1));
        }
        if (mismatch != null) {
            throw new AssertionError("Not converged after 60 s of virtual time: " + mismatch);
        }
        assertEquals(expected.size(), nodes.getFirst().map(map).size());
    }

    /** Each node's view of the key's partition: its table's replicas, its copy's state and epoch. */
    static String describe(List<SimNode> nodes, String key) {
        StringBuilder text = new StringBuilder();
        for (SimNode n : nodes) {
            var partitions = n.node().partitions();
            int p = partitions.partitionOf(n.node().serializer().toBytes(key));
            text.append("\n  ")
                    .append(n)
                    .append(" p")
                    .append(p)
                    .append(" replicas ")
                    .append(partitions.table().replicas(p))
                    .append(" state ")
                    .append(partitions.state(p))
                    .append(" epoch ")
                    .append(partitions.epoch(p));
        }
        return text.toString();
    }

    private static String firstMismatch(
            List<SimNode> nodes, String map, List<String> keys, Map<String, String> expected) {
        for (SimNode n : nodes) {
            Map<String, String> m = n.map(map);
            int step = n == nodes.getFirst() ? 1 : 7;
            for (int i = 0; i < keys.size(); i += step) {
                String k = keys.get(i);
                String got = m.get(k);
                if (!Objects.equals(expected.get(k), got)) {
                    return n + " reads " + k + "=" + got + ", expected " + expected.get(k) + describe(nodes, k);
                }
            }
        }
        return null;
    }
}
