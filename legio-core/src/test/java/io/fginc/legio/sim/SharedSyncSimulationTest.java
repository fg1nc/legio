package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Writers of a persistent map whose writes are synced: those of one partition share their syncs, the next callers
 * go on meanwhile, and nobody is told of a change before it is on the disk. Every machine loses power at any moment,
 * the syncs included.
 */
class SharedSyncSimulationTest {

    private static final String MAP = "orders";

    private static UnaryOperator<Simulation.Builder> synced(UnaryOperator<LegioConfig.Builder> more) {
        return b -> b.diskTime(Duration.ofMillis(8))
                .nodes(c -> more.apply(c.persistentMaps(MAP)
                        .persistenceSync(PersistenceSync.ALWAYS)
                        .partitionCount(3)));
    }

    private static List<SimNode> start(Simulation sim, int count) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) nodes.add(sim.start());
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        if (count > 1) SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    private static LegioMap<String, Integer> map(SimNode node, Consistency level) {
        LegioMap<String, Integer> map = node.map(MAP);
        return level == null ? map : map.withConsistency(level);
    }

    /** Runs {@code writers} tasks on the nodes in turn, each writing {@code writes} entries of its own. */
    private static void write(Simulation sim, List<SimNode> nodes, Consistency level, int writers, int writes) {
        int[] done = {0};
        for (int w = 0; w < writers; w++) {
            int writer = w;
            SimNode node = nodes.get(w % nodes.size());
            node.run("writer-" + w, () -> {
                for (int i = 0; i < writes; i++) map(node, level).set(writer + "/" + i, i);
                done[0]++;
            });
        }
        sim.scheduler().runUntil(() -> done[0] == writers);
    }

    private static long forces(Simulation sim, List<SimNode> nodes) {
        return nodes.stream().mapToLong(n -> sim.disk(n.host()).forces()).sum();
    }

    @Test
    void theWritersOfAPartitionShareItsSyncs() {
        for (Consistency level : new Consistency[] {null, Consistency.QUORUM}) {
            Seeds.check(synced(c -> c.partitionCount(1).persistenceLogBytes(1 << 24)), sim -> {
                List<SimNode> nodes = start(sim, 2);
                write(sim, nodes, level, 1, 1); // opens the journals
                long before = forces(sim, nodes);
                write(sim, nodes, level, 1, 20);
                assertEquals(before + 2 * 20, forces(sim, nodes), "alone, a write is synced at once on each copy");
                before = forces(sim, nodes);
                write(sim, nodes, level, 30, 20);
                long forces = forces(sim, nodes) - before;
                assertTrue(forces <= 2 * 30 * 20 / 5, forces + " syncs for 600 writes on two copies");
                assertEquals(600, map(nodes.getFirst(), null).size());
            });
        }
    }

    /** What the clients know: for each key, the last value confirmed or read, and the last one sent. */
    private static final class Known {
        final Map<String, Integer> least = new TreeMap<>();
        final Map<String, Integer> sent = new HashMap<>();
        final List<String> wrong = new ArrayList<>();
        int reads;
        /** Whether what a client read must be found again, as what it was told of its writes. */
        boolean countReads = true;

        boolean stop;

        /** The only writer of {@code key}: 1, 2, 3... */
        void write(SimNode node, LegioMap<String, Integer> map, String key, SplittableRandom random) {
            for (int i = sent.getOrDefault(key, 0) + 1; !stop; i++) {
                node.sleep(Duration.ofNanos(
                        random.nextLong(100_000))); // without syncs or backups, nothing else takes time
                sent.put(key, i);
                int value = i;
                switch (random.nextInt(4)) {
                    case 0 -> map.set(key, value);
                    case 1 -> map.put(key, value);
                    case 2 -> map.putAll(Map.of(key, value));
                    default ->
                        map.executeOnKey(key, e -> {
                            e.setValue(value);
                            return null;
                        });
                }
                seen(key, value);
            }
        }

        void read(SimNode node, LegioMap<String, Integer> map, int keys, SplittableRandom random) {
            while (!stop) {
                node.sleep(Duration.ofNanos(random.nextLong(2_000_000)));
                String key = "k" + random.nextInt(keys);
                Integer value = switch (random.nextInt(3)) {
                    case 0 -> map.get(key);
                    case 1 -> map.getAll(java.util.Set.of(key)).get(key);
                    default -> map.putIfAbsent(key, 0);
                };
                if (value == null) continue;
                reads++;
                if (countReads) seen(key, value);
            }
        }

        private void seen(String key, int value) {
            if (!stop) least.merge(key, value, Math::max);
        }

        void check(LegioMap<String, Integer> map) {
            least.forEach((key, value) -> {
                Integer found = map.get(key);
                if (found == null || found < value || found > sent.getOrDefault(key, 0))
                    wrong.add(key + "=" + found + ", was told " + value + ", sent " + sent.get(key));
            });
        }
    }

    /**
     * Clients write and read the same few keys; then every machine loses power at the same instant, and with
     * {@code machineLost} one of them never finds its disk again.
     */
    private static Known crash(Simulation sim, int members, Consistency level, boolean machineLost) {
        List<SimNode> nodes = start(sim, members);
        Known known = new Known();
        known.countReads = !machineLost; // a read promises no second copy
        for (int i = 0; i < 6; i++) {
            SimNode node = nodes.get(i % members);
            String key = "k" + i;
            long seed = sim.seed() * 31 + i;
            node.run("writer-" + i, () -> known.write(node, map(node, level), key, new SplittableRandom(seed)));
            node.run("reader-" + i, () -> known.read(node, map(node, level), 6, new SplittableRandom(~seed)));
        }
        sim.runFor(Duration.ofMillis(200)
                .plusNanos(new SplittableRandom(sim.seed())
                        .nextLong(Duration.ofMillis(300).toNanos())));
        known.stop = true;
        nodes.forEach(SimNode::crash);
        nodes.forEach(node -> sim.powerLoss(node.host()));
        if (machineLost) sim.replaceDisk(nodes.getFirst().host());
        List<SimNode> back = new ArrayList<>();
        for (SimNode node : nodes) back.add(sim.start(node.host()));
        sim.awaitMembers(members, back.toArray(SimNode[]::new));
        if (members > 1) SimulatedClusterTest.awaitRedundancy(sim, back.getFirst(), Redundancy.SAFE);
        known.check(back.getLast().map(MAP));
        assertTrue(known.reads > 0, "the clients read");
        return known;
    }

    @Test
    void nothingConfirmedOrReadIsLostWhenThePowerGoes() {
        for (int members : new int[] {1, 3}) {
            for (Consistency level : new Consistency[] {null, Consistency.QUORUM}) {
                if (members == 1 && level != null) continue;
                Seeds.check(
                        synced(c -> c.persistenceLogBytes(4_096).backupCount(members == 1 ? 0 : 1)),
                        sim -> assertEquals(List.of(), crash(sim, members, level, false).wrong));
            }
        }
    }

    /** Two copies confirmed each write: either is enough. */
    @Test
    void whatTwoCopiesConfirmedOutlivesOneMachine() {
        Seeds.check(
                synced(c -> c.persistenceLogBytes(4_096)),
                sim -> assertEquals(List.of(), crash(sim, 2, Consistency.QUORUM, true).wrong));
    }

    /** Counter-proof: the same clients, with a journal the system writes when it wants. */
    @Test
    void withoutSyncsTheSameClientsLoseWhatTheyWereTold() {
        int losses = 0;
        for (long seed = 1; seed <= 10; seed++) {
            List<Known> runs = new ArrayList<>();
            Seeds.runOne(
                    seed,
                    synced(c -> c.persistenceSync(PersistenceSync.NONE).backupCount(0)),
                    sim -> runs.add(crash(sim, 1, null, false)));
            if (!runs.getFirst().wrong.isEmpty()) losses++;
        }
        assertTrue(losses > 0, "no seed lost anything");
    }

    /** The sync that several writers share fails: each of them hears that nobody knows, and none is confirmed. */
    @Test
    void aFailedSyncConfirmsNoneOfTheWritersItCovers() {
        for (boolean remote : new boolean[] {false, true}) {
            Seeds.check(synced(c -> c.partitionCount(1).backupCount(0)), sim -> {
                List<SimNode> nodes = start(sim, 2);
                boolean first = nodes.getFirst().node().partitions().isPrimary(0);
                SimNode primary = nodes.get(first ? 0 : 1);
                SimNode client = remote ? nodes.get(first ? 1 : 0) : primary;
                LegioMap<String, Integer> map = client.map(MAP);
                for (int i = 0; i < 10; i++) map.set("k" + i, 1);
                sim.disk(primary.host()).failNextForce();
                Map<String, RuntimeException> failures = new TreeMap<>();
                int[] confirmed = {0};
                for (int i = 0; i < 10; i++) {
                    String key = "k" + i;
                    int kind = i % 4;
                    client.run("writer-" + i, () -> {
                        try {
                            switch (kind) {
                                case 0 -> map.set(key, 2);
                                case 1 -> map.put(key, 2);
                                case 2 -> map.replace(key, 1, 2);
                                default -> map.putAll(Map.of(key, 2));
                            }
                            confirmed[0]++;
                        } catch (RuntimeException e) {
                            failures.put(key, e);
                        }
                    });
                }
                sim.scheduler().runUntil(() -> failures.size() + confirmed[0] == 10);
                assertEquals(0, confirmed[0], "confirmed without being on the disk");
                assertNotNull(primary.node().journal().failure());
                int unknown = 0;
                for (var e : failures.entrySet()) {
                    if (e.getValue() instanceof UnknownOutcomeException
                            || e.getValue().getMessage().contains("may have been applied")) {
                        unknown++;
                        // Whoever checks the write must not take memory for the disk.
                        assertThrows(LegioException.class, () -> map.get(e.getKey()), e.getKey());
                    } else {
                        assertTrue(
                                e.getValue().getMessage().contains("refused"), e.toString()); // came after the failure
                        assertEquals(1, map.get(e.getKey()), e.getKey());
                    }
                }
                assertTrue(unknown > 0, failures.toString());
                assertThrows(LegioException.class, () -> map.set("later", 3));

                primary.crash();
                sim.powerLoss(primary.host());
                SimNode back = sim.start(primary.host());
                sim.awaitMembers(2, back, nodes.get(first ? 1 : 0));
                for (int i = 0; i < 10; i++) assertEquals(1, back.map(MAP).get("k" + i), "k" + i);
            });
        }
    }

    /** With a level, a backup that could not sync is no copy; the sync it shared fails for every write it covers. */
    @Test
    void aBackupAcknowledgesNothingItsDiskDidNotKeep() {
        Seeds.check(synced(c -> c.partitionCount(1)), sim -> {
            List<SimNode> nodes = start(sim, 2);
            boolean first = nodes.getFirst().node().partitions().isPrimary(0);
            SimNode primary = nodes.get(first ? 0 : 1);
            SimNode backup = nodes.get(first ? 1 : 0);
            map(primary, Consistency.QUORUM).set("opened", 1);
            sim.disk(backup.host()).failNextForce();
            int[] done = {0};
            List<String> confirmed = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                String key = "k" + i;
                primary.run("writer-" + i, () -> {
                    try {
                        map(primary, Consistency.QUORUM).set(key, 2);
                        confirmed.add(key);
                    } catch (LegioException tooFewCopies) {
                        // expected
                    }
                    done[0]++;
                });
            }
            sim.scheduler().runUntil(() -> done[0] == 10);
            assertEquals(List.of(), confirmed);
        });
    }

    /**
     * A member that leaves in the middle of the writes hands over what it confirmed. The simulated network does not
     * wait for its last answers, as the real one does: the outcome of a write may be unknown.
     */
    @Test
    void aGracefulLeaveLosesNothingConfirmed() {
        Seeds.check(synced(c -> c.persistenceLogBytes(4_096)), sim -> {
            List<SimNode> nodes = start(sim, 3);
            SimNode client = nodes.getFirst();
            Known known = new Known();
            int[] ended = {0};
            int[] unknown = {0};
            for (int i = 0; i < 6; i++) {
                String key = "k" + i;
                long seed = sim.seed() * 31 + i;
                client.run("writer-" + i, () -> {
                    SplittableRandom random = new SplittableRandom(seed);
                    while (!known.stop) {
                        try {
                            known.write(client, client.map(MAP), key, random);
                        } catch (LegioException unknownOutcome) {
                            unknown[0]++;
                        }
                    }
                    ended[0]++;
                });
            }
            sim.runFor(Duration.ofMillis(200));
            boolean[] left = {false};
            SimNode leaving = nodes.getLast();
            leaving.run("leave", () -> {
                leaving.node().shutdown();
                left[0] = true;
            });
            sim.runFor(Duration.ofSeconds(20));
            assertTrue(left[0], "the member left");
            known.stop = true;
            sim.scheduler().runUntil(() -> ended[0] == 6);
            SimulatedClusterTest.awaitRedundancy(sim, client, Redundancy.SAFE);
            known.check(client.map(MAP));
            assertEquals(List.of(), known.wrong);
            assertTrue(unknown[0] <= 6, "at most the write each client was waiting for: " + unknown[0]);
        });
    }
}
