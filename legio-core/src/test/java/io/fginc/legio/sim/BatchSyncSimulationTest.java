package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * {@code putAll} on a persistent map whose writes are synced: once per partition and copy, not once
 * per entry, and without confirming an entry that is not on the disk of its copies.
 */
class BatchSyncSimulationTest {

    private static final String MAP = "orders";
    private static final int PARTITIONS = 13;

    private static UnaryOperator<Simulation.Builder> synced() {
        return synced(c -> c.persistenceLogBytes(4_096));
    }

    private static UnaryOperator<Simulation.Builder> synced(UnaryOperator<LegioConfig.Builder> more) {
        return b -> b.nodes(c -> more.apply(
                c.persistentMaps(MAP).persistenceSync(PersistenceSync.ALWAYS).partitionCount(PARTITIONS)));
    }

    private static List<SimNode> start(Simulation sim, int count) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) nodes.add(sim.start());
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    private static Map<String, Integer> entries(int count, int value) {
        Map<String, Integer> entries = new HashMap<>();
        for (int i = 0; i < count; i++) entries.put("k" + i, value);
        return entries;
    }

    private static LegioMap<String, Integer> map(SimNode node, Consistency level) {
        LegioMap<String, Integer> map = node.map(MAP);
        return level == null ? map : map.withConsistency(level);
    }

    @Test
    void aBatchIsSyncedOncePerPartitionAndCopy() {
        for (Consistency level : new Consistency[] {null, Consistency.QUORUM, Consistency.AVAILABLE}) {
            Seeds.check(
                    // No snapshot here: each one syncs files of its own.
                    synced(c -> c.persistenceLogBytes(1 << 24)), sim -> {
                        List<SimNode> nodes = start(sim, 3);
                        LegioMap<String, Integer> map = map(nodes.getFirst(), level);
                        map.putAll(entries(1_000, 1)); // opens the journals
                        long before = forces(sim, nodes);
                        map.putAll(entries(1_000, 2));
                        long forces = forces(sim, nodes) - before;
                        assertTrue(forces <= 2 * PARTITIONS, level + ": " + forces + " syncs for 1000 entries");
                        assertTrue(forces >= 2 * PARTITIONS, level + ": " + forces + " syncs, a copy is not synced");
                        for (SimNode node : nodes)
                            assertEquals(1_000, node.map(MAP).size());
                    });
        }
    }

    /** Requests answered in turn for longer than {@code callTimeout}: none of them waited that long. */
    @Test
    void aBatchThatOutlastsACallIsStillSyncedOncePerPartitionAndCopy() {
        Seeds.check(
                b -> synced(c -> c.persistenceLogBytes(1 << 26).callTimeout(Duration.ofSeconds(4)))
                        .apply(b.latency(Duration.ofMillis(350), Duration.ofMillis(400))),
                sim -> {
                    List<SimNode> nodes = start(sim, 3);
                    LegioMap<String, byte[]> map = nodes.getFirst().<String, byte[]>map(MAP);
                    Map<String, byte[]> entries = new HashMap<>();
                    for (int i = 0; i < 1_200; i++) entries.put("k" + i, new byte[10_000]);
                    map.putAll(entries); // opens the journals
                    long before = forces(sim, nodes);
                    Duration start = sim.scheduler().elapsed();
                    map.withConsistency(Consistency.QUORUM).putAll(entries);
                    long millis = sim.scheduler().elapsed().minus(start).toMillis();
                    assertTrue(millis > 4_000, "only " + millis + " ms: give more to write");
                    long forces = forces(sim, nodes) - before;
                    // A request holds 1 MiB, so a partition may end in the next one.
                    assertTrue(forces <= 4 * 2 * PARTITIONS, forces + " syncs in " + millis + " ms");
                });
    }

    private static long forces(Simulation sim, List<SimNode> nodes) {
        return nodes.stream().mapToLong(n -> sim.disk(n.host()).forces()).sum();
    }

    /** What a client got acknowledged, and the values its unanswered batches may have left. */
    private static final class Writer {
        final Map<String, Integer> acknowledged = new HashMap<>();
        final Map<String, Set<Integer>> uncertain = new HashMap<>();
        int confirmed;
        volatile boolean stop;

        void run(SimNode node, Consistency level, long seed) {
            LegioMap<String, Integer> map = map(node, level);
            SplittableRandom random = new SplittableRandom(seed);
            for (int i = 1; !stop; i++) {
                Map<String, Integer> batch = new HashMap<>();
                int size = 1 + random.nextInt(120);
                for (int k = 0; k < size; k++) batch.put("k" + random.nextInt(200), i);
                int value = i;
                synchronized (this) {
                    batch.keySet()
                            .forEach(k -> uncertain
                                    .computeIfAbsent(k, x -> new HashSet<>())
                                    .add(value));
                }
                try {
                    map.putAll(batch);
                } catch (LegioException unknown) {
                    continue; // maybe written in part
                }
                synchronized (this) {
                    acknowledged.putAll(batch);
                    batch.keySet().forEach(k -> uncertain.get(k).clear());
                    confirmed++;
                }
            }
        }

        synchronized List<String> check(LegioMap<String, Integer> map) {
            List<String> wrong = new ArrayList<>();
            for (String key : uncertain.keySet()) {
                Integer value = map.get(key);
                Integer acked = acknowledged.get(key);
                if (!java.util.Objects.equals(value, acked)
                        && !uncertain.get(key).contains(value)) {
                    wrong.add(key + "=" + value + " (acknowledged " + acked + ")");
                }
            }
            return wrong;
        }
    }

    @Test
    void thePowerLossOfEveryMachineLosesNoConfirmedBatch() {
        for (Consistency level : new Consistency[] {null, Consistency.QUORUM}) {
            Seeds.check(synced(), sim -> {
                List<SimNode> nodes = start(sim, 3);
                Writer writer = new Writer();
                nodes.getFirst().run("writer", () -> writer.run(nodes.getFirst(), level, sim.seed()));
                SplittableRandom random = new SplittableRandom(sim.seed());
                sim.runFor(Duration.ofMillis(200 + random.nextInt(1_500)));
                nodes.forEach(SimNode::crash);
                writer.stop = true;
                nodes.forEach(node -> sim.powerLoss(node.host()));
                List<SimNode> back = new ArrayList<>();
                for (SimNode node : nodes) back.add(sim.start(node.host()));
                sim.awaitMembers(3, back.toArray(SimNode[]::new));
                SimulatedClusterTest.awaitRedundancy(sim, back.getFirst(), Redundancy.SAFE);
                assertTrue(writer.confirmed > 0, "the client wrote");
                assertEquals(List.of(), writer.check(back.get(2).map(MAP)));
            });
        }
    }

    /** One machine loses power for good while a client writes: the copies left hold what was confirmed. */
    @Test
    void theLossOfOneMachineLosesNoConfirmedBatch() {
        for (Consistency level : new Consistency[] {null, Consistency.QUORUM}) {
            Seeds.check(synced(), sim -> {
                List<SimNode> nodes = start(sim, 3);
                Writer writer = new Writer();
                nodes.getFirst().run("writer", () -> writer.run(nodes.getFirst(), level, sim.seed()));
                sim.runFor(Duration.ofMillis(200 + new SplittableRandom(sim.seed()).nextInt(1_500)));
                SimNode lost = nodes.get(1 + (int) (sim.seed() % 2));
                lost.crash();
                sim.runFor(Duration.ofSeconds(20));
                writer.stop = true;
                sim.runFor(Duration.ofSeconds(20));
                SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
                assertTrue(writer.confirmed > 0, "the client wrote");
                assertEquals(List.of(), writer.check(nodes.getFirst().map(MAP)));
            });
        }
    }

    /** A sync that fails on the only copy covers a whole group: nothing of it is confirmed, nor comes back. */
    @Test
    void aFailedSyncConfirmsNothingOfItsGroup() {
        Seeds.check(synced(c -> c.partitionCount(1).backupCount(0)), sim -> {
            SimNode node = sim.start();
            LegioMap<String, Integer> map = node.map(MAP);
            map.putAll(entries(20, 1));
            sim.disk(node.host()).failNextForce();
            Map<String, Integer> refused = entries(20, 2);
            refused.put("new", 2);
            LegioException error = assertThrows(LegioException.class, () -> map.putAll(refused));
            assertTrue(error.getMessage().contains("part of the batch may have been applied"), error.getMessage());
            assertThrows(LegioException.class, () -> map.putAll(Map.of("later", 3, "last", 3)));
            node.crash();
            sim.powerLoss(node.host());
            LegioMap<String, Integer> back = sim.start(node.host()).map(MAP);
            assertEquals(20, back.size());
            for (int i = 0; i < 20; i++) assertEquals(1, back.get("k" + i));
            assertNull(back.get("new"));
        });
    }

    /** With a level, a group that a backup could not sync has too few copies; without one, it goes on. */
    @Test
    void aBackupThatCannotSyncConfirmsNoneOfTheGroup() {
        Seeds.check(synced(c -> c.partitionCount(1)), sim -> {
            List<SimNode> nodes = start(sim, 2);
            boolean first = nodes.getFirst().node().partitions().isPrimary(0);
            SimNode primary = nodes.get(first ? 0 : 1);
            SimNode backup = nodes.get(first ? 1 : 0);
            map(primary, Consistency.QUORUM).putAll(entries(20, 1));
            sim.disk(backup.host()).failNextForce();
            LegioException error = assertThrows(
                    LegioException.class, () -> map(primary, Consistency.QUORUM).putAll(entries(20, 2)));
            assertTrue(error.getMessage().contains("QUORUM requires 2 copies"), error.getMessage());
            primary.<String, Integer>map(MAP).putAll(entries(20, 3));
            assertEquals(3, primary.map(MAP).get("k7"));
        });
    }
}
