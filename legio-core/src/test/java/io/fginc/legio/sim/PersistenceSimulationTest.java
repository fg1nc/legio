package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.backup.BackupFiles;
import io.fginc.legio.internal.partition.PartitionMessages.HandOff;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Persistent maps through crashes and power losses: a node, or every node, dies where it stands
 * and its machine loses what it did not sync; restarted on the same disk, it must still hold every
 * write it acknowledged, and nothing that was never written.
 */
class PersistenceSimulationTest {

    private static final String MAP = "orders";

    private static UnaryOperator<Simulation.Builder> persistent(LegioConfig.PersistenceSync sync) {
        return b -> b.nodes(c -> c.persistentMaps(MAP).persistenceSync(sync).persistenceLogBytes(4_096));
    }

    @Test
    void restoreWaitsForLateAcknowledgementsOnlyUntilItsOwnDeadline() {
        Seeds.runOne(
                740,
                b -> b.nodes(c -> c.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(1500))),
                sim -> {
                    SimNode first = sim.start();
                    SimNode second = sim.start();
                    sim.awaitMembers(2, first, second);
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    var partitions = first.node().partitions();
                    // The hand-off alone takes longer than the ordinary 750 ms transfer timeout.
                    sim.network().observeRequests(bytes -> {
                        boolean handOff = ByteBuffer.wrap(bytes).getShort() == HandOff.TYPE.id();
                        Duration delay = Duration.ofMillis(handOff ? 900 : 1);
                        sim.network().latency(delay, delay);
                    });
                    var accepted = partitions.restore(0, List.of(), Duration.ofSeconds(3));
                    sim.result(accepted, Duration.ofSeconds(4));

                    var late = partitions.restore(0, List.of(), Duration.ofMillis(500));
                    assertThrows(CompletionException.class, () -> sim.result(late, Duration.ofMillis(700)));
                    sim.runFor(Duration.ofSeconds(2));
                    assertTrue(late.isCompletedExceptionally());
                });
    }

    @Test
    void aBackupCanStartAsSoonAsThePersistentMapServesWrites(@TempDir Path dir) {
        // Seed 2 lets the first write complete before the new restart state is published.
        Seeds.runOne(2, b -> b.nodes(c -> c.persistentMaps(MAP).partitionCount(7)), sim -> {
            SimNode member = sim.start();
            member.map(MAP).put(1, "one");
            var backup = member.node().backupMaps(dir);
            assertEquals(1, backup.entries());
            assertEquals(ClusterState.ACTIVE, member.membership().clusterState());
            assertEquals("one", member.map(MAP).get(1));
        });
    }

    @Test
    void aBackupRequiresACompletePrimaryEvenAfterEveryoneTurnedPassive(@TempDir Path dir) {
        Seeds.runOne(
                1, b -> b.nodes(c -> c.persistentMaps(MAP).partitionCount(1).backupCount(0)), sim -> {
                    SimNode first = sim.start();
                    first.map(MAP).put("accepted", "one");
                    // Membership converges while the new primary is still waiting for its data.
                    sim.network().observeRequests(bytes -> {
                        int type = ByteBuffer.wrap(bytes).getShort();
                        boolean migration = type == Pull.TYPE.id() || type == HandOff.TYPE.id();
                        Duration delay = Duration.ofMillis(migration ? 30_000 : 1);
                        sim.network().latency(delay, delay);
                    });
                    SimNode second = sim.start();
                    sim.awaitMembers(2, first, second);
                    var partitions = second.node().partitions();
                    sim.await(
                            "new primary",
                            () -> partitions.isPrimary(0)
                                    && !first.node().partitions().isPrimary(0)
                                    && partitions.state(0) == ReplicaState.SYNCING,
                            Duration.ofSeconds(2));
                    second.membership().setClusterState(ClusterState.PASSIVE);
                    sim.await("passive", second.membership()::clusterStateAdopted, Duration.ofSeconds(15));
                    assertEquals(ClusterState.PASSIVE, first.membership().clusterState());
                    assertEquals(ReplicaState.SYNCING, partitions.state(0));
                    sim.network().observeRequests(null);
                    sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));

                    Path partial = dir.resolve("partial");
                    LegioException error = assertThrows(
                            LegioException.class, () -> second.node().backupMaps(partial));
                    assertTrue(error.getMessage().contains("primary"), error.getMessage());
                    assertFalse(Files.exists(partial.resolve(BackupFiles.MANIFEST)));
                    // The previous owner must also refuse the new primary's incomplete remote copy.
                    var remote = first.node().partitions().backupCopy(0, MAP::equals, Duration.ofSeconds(1));
                    CompletionException failed =
                            assertThrows(CompletionException.class, () -> sim.result(remote, Duration.ofSeconds(2)));
                    assertTrue(failed.getCause().getMessage().contains("primary"), failed.getMessage());

                    second.membership().setClusterState(ClusterState.ACTIVE);
                    sim.await("complete copy", () -> partitions.serves(0), Duration.ofSeconds(60));
                    assertEquals("one", second.map(MAP).get("accepted"));
                    second.membership().setClusterState(ClusterState.PASSIVE);
                    sim.await("passive again", second.membership()::clusterStateAdopted, Duration.ofSeconds(15));
                    var remoteCopy = first.node().partitions().backupCopy(0, MAP::equals, Duration.ofSeconds(1));
                    assertEquals(
                            1, sim.result(remoteCopy, Duration.ofSeconds(2)).size());
                    Path complete = dir.resolve("complete");
                    var backup = second.node().backupMaps(complete);
                    assertEquals(1, backup.entries());
                    assertEquals(1, BackupFiles.readManifest(complete).entries());
                    var entries = BackupFiles.readPartition(
                            complete, 0, backup.createdAt().toEpochMilli());
                    assertEquals(1, entries.size());
                    var entry = entries.getFirst();
                    assertEquals(MAP, entry.map());
                    assertArrayEquals(second.node().serializer().toBytes("accepted"), entry.key());
                    assertArrayEquals(
                            second.node().serializer().toBytes("one"),
                            entry.value().value());
                });
    }

    @Test
    void aSingleNodeFindsItsMapsAfterAPowerLoss() {
        Seeds.check(persistent(LegioConfig.PersistenceSync.ALWAYS), sim -> {
            SimNode a = sim.start();
            LegioMap<String, Integer> map = a.map(MAP);
            Map<String, Integer> expected = new HashMap<>();
            SplittableRandom random = new SplittableRandom(sim.seed());
            for (int i = 0; i < 300; i++) {
                String key = "k" + random.nextInt(60);
                if (random.nextInt(5) == 0) {
                    map.remove(key);
                    expected.remove(key);
                } else {
                    map.put(key, i);
                    expected.put(key, i);
                }
            }
            a.map("scratch").put("x", 1);
            a.crash();
            sim.powerLoss(a.host());
            SimNode again = sim.start(a.host());
            LegioMap<String, Integer> back = again.map(MAP);
            assertEquals(expected.size(), back.size());
            for (Map.Entry<String, Integer> e : expected.entrySet()) {
                assertEquals(e.getValue(), back.get(e.getKey()), e.getKey());
            }
            assertNull(again.map("scratch").get("x"), "a map that is not persistent starts empty");
        });
    }

    /** One client writing its own keys: what it got acknowledged, and the one operation it had in flight. */
    private static final class Writer {
        final String prefix;
        final Map<String, Integer> acknowledged = new HashMap<>();
        final Map<String, Boolean> touched = new HashMap<>();
        String pendingKey;
        Integer pendingValue;
        boolean pending;
        volatile boolean stop;

        Writer(String prefix) {
            this.prefix = prefix;
        }

        void run(SimNode node, long seed) {
            LegioMap<String, Integer> map = node.map(MAP);
            SplittableRandom random = new SplittableRandom(seed);
            for (int i = 1; !stop; i++) {
                String key = prefix + random.nextInt(40);
                Integer value = random.nextInt(6) == 0 ? null : i;
                synchronized (this) {
                    pendingKey = key;
                    pendingValue = value;
                    pending = true;
                }
                if (value == null) {
                    removeAgainUntilAnswered(map, key);
                } else {
                    map.set(key, value);
                }
                synchronized (this) {
                    acknowledged.put(key, value);
                    touched.put(key, true);
                    pending = false;
                }
            }
        }

        /** A removal is the same whether it ran once or twice: after a lost answer, it is sent again. */
        private static void removeAgainUntilAnswered(LegioMap<String, Integer> map, String key) {
            while (true) {
                try {
                    map.remove(key);
                    return;
                } catch (UnknownOutcomeException lost) {
                    // its primary crashed: the next attempt goes to the new one
                }
            }
        }

        /** Each key holds what was acknowledged last, or what was in flight; anything else is a loss or an invention. */
        synchronized List<String> check(LegioMap<String, Integer> map) {
            List<String> wrong = new ArrayList<>();
            for (String key : touched.keySet()) {
                Integer value = map.get(key);
                Integer acked = acknowledged.get(key);
                boolean ok = java.util.Objects.equals(value, acked)
                        || (pending && key.equals(pendingKey) && java.util.Objects.equals(value, pendingValue));
                if (!ok) {
                    wrong.add(key + "=" + value + " (acknowledged " + acked + ")");
                }
            }
            return wrong;
        }
    }

    /**
     * Two clients write; every node crashes at the same instant and every machine loses power;
     * all restart on their disks. With {@code ALWAYS}, no acknowledged write may be missing.
     */
    private static List<String> crashTheWholeCluster(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        Writer first = new Writer("a");
        Writer second = new Writer("b");
        nodes.get(0).run("writer-a", () -> first.run(nodes.get(0), sim.seed()));
        nodes.get(1).run("writer-b", () -> second.run(nodes.get(1), sim.seed() + 1));
        SplittableRandom random = new SplittableRandom(sim.seed());
        sim.runFor(Duration.ofMillis(500 + random.nextInt(3_000)));
        for (SimNode node : nodes) {
            node.crash();
        }
        first.stop = true;
        second.stop = true;
        for (SimNode node : nodes) {
            sim.powerLoss(node.host());
        }
        List<SimNode> back = new ArrayList<>();
        for (SimNode node : nodes) {
            back.add(sim.start(node.host()));
        }
        sim.awaitMembers(3, back.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, back.getFirst(), Redundancy.SAFE);
        List<String> wrong = new ArrayList<>(first.check(back.get(2).map(MAP)));
        wrong.addAll(second.check(back.get(2).map(MAP)));
        assertTrue(first.touched.size() + second.touched.size() > 0, "the clients wrote");
        return wrong;
    }

    @Test
    void theWholeClusterLosesPowerAndLosesNoAcknowledgedWrite() {
        Seeds.check(persistent(LegioConfig.PersistenceSync.ALWAYS), sim -> {
            List<String> wrong = crashTheWholeCluster(sim);
            assertEquals(List.of(), wrong);
        });
    }

    /** Counter-proof: without syncing, the same power loss loses acknowledged writes. */
    @Test
    void withoutSyncThePowerLossLosesAcknowledgedWrites() {
        int losses = 0;
        for (long seed = 1; seed <= 10; seed++) {
            List<List<String>> wrong = new ArrayList<>();
            Seeds.runOne(
                    seed, persistent(LegioConfig.PersistenceSync.NONE), sim -> wrong.add(crashTheWholeCluster(sim)));
            if (!wrong.getFirst().isEmpty()) {
                losses++;
                System.Logger log = System.getLogger(PersistenceSimulationTest.class.getName());
                log.log(System.Logger.Level.INFO, "seed " + seed + " without sync lost: " + wrong.getFirst());
            }
        }
        assertTrue(losses > 0, "no seed lost a write without sync");
    }

    /** Some writes are only on the last machine to come back: until it does, nobody may see them as absent. */
    @Test
    void aBlankMachineStartedFirstHidesNoWriteOfALateOne() {
        blankMachineAndLateOne(true);
    }

    @Test
    void aBlankMachineStartedSecondHidesNoWriteOfALateOne() {
        blankMachineAndLateOne(false);
    }

    private static void blankMachineAndLateOne(boolean blankFirst) {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                        .partitionCount(17)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    LegioMap<Integer, Integer> map = a.map(MAP);
                    for (int i = 0; i < 100; i++) map.set(i, i);
                    a.crash();
                    b.crash();
                    c.crash();
                    sim.replaceDisk(b.host());
                    sim.runFor(Duration.ofSeconds(1));

                    SimNode first = sim.start(blankFirst ? b.host() : a.host());
                    sim.runFor(Duration.ofSeconds(5));
                    SimNode second = sim.start(blankFirst ? a.host() : b.host());
                    sim.runFor(Duration.ofSeconds(20));
                    List<Integer> overwritten = new ArrayList<>();
                    int[] finished = {0};
                    for (SimNode node : List.of(first, second)) {
                        node.run("writer", () -> {
                            LegioMap<Integer, Integer> orders = node.map(MAP);
                            for (int i = 0; i < 100; i++) {
                                try {
                                    if (orders.putIfAbsent(i, -1) == null) overwritten.add(i);
                                } catch (io.fginc.legio.api.LegioException refused) {
                                    // not served yet: the caller knows
                                }
                            }
                            finished[0]++;
                        });
                    }
                    sim.runFor(Duration.ofSeconds(30));
                    SimNode late = sim.start(c.host());
                    sim.awaitMembers(3, first, second, late);
                    sim.await("the writers", () -> finished[0] == 2, Duration.ofMinutes(20));
                    assertEquals(List.of(), overwritten);
                    for (SimNode node : List.of(first, second, late)) {
                        for (int i = 0; i < 100; i++)
                            assertEquals(i, node.map(MAP).get(i));
                    }
                });
    }

    /** The others hold a copy of every write: the blank machine takes it, however long they take to place it. */
    @Test
    void aBlankMachineWaitsForTheCopiesTheOthersRecovered() {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                        .partitionCount(17)
                        .antiEntropyInterval(Duration.ZERO)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    LegioMap<Integer, Integer> map = a.map(MAP);
                    for (int i = 0; i < 100; i++) map.set(i, i);
                    a.crash();
                    b.crash();
                    sim.replaceDisk(a.host());
                    sim.runFor(Duration.ofSeconds(1));

                    // b recovered its copies and joined, but its first placement comes later.
                    SimNode blank = sim.start(a.host());
                    blank.membership().setClusterState(ClusterState.FROZEN);
                    sim.await("frozen", blank.membership()::clusterStateAdopted, Duration.ofSeconds(15));
                    SimNode full = sim.start(b.host());
                    sim.awaitMembers(2, blank, full);
                    assertNull(full.node().partitions().state(0));
                    blank.node().partitions().policyChanged(ClusterState.ACTIVE);
                    sim.runFor(Duration.ofSeconds(3));

                    blank.membership().setClusterState(ClusterState.ACTIVE);
                    SimulatedClusterTest.awaitRedundancy(sim, blank, Redundancy.SAFE);
                    for (int i = 0; i < 100; i++) {
                        assertEquals(i, blank.map(MAP).get(i));
                        assertEquals(i, full.map(MAP).get(i));
                    }
                    full.crash();
                    sim.awaitMembers(1, blank);
                    for (int i = 0; i < 100; i++)
                        assertEquals(i, blank.map(MAP).get(i), "the copy of the blank machine");
                });
    }

    @Test
    void rollingCrashesWithPowerLossLoseNothing() {
        Seeds.check(persistent(LegioConfig.PersistenceSync.ALWAYS), sim -> {
            List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            Writer writer = new Writer("r");
            SimNode client = nodes.getFirst();
            client.run("writer", () -> writer.run(client, sim.seed()));
            for (int round = 1; round < 3; round++) {
                sim.runFor(Duration.ofSeconds(1));
                SimNode victim = nodes.get(round);
                victim.crash();
                sim.powerLoss(victim.host());
                sim.runFor(Duration.ofSeconds(2));
                SimNode again = sim.start(victim.host());
                nodes.set(round, again);
                sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                SimulatedClusterTest.awaitRedundancy(sim, client, Redundancy.SAFE);
            }
            writer.stop = true;
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(List.of(), writer.check(nodes.get(2).map(MAP)));
        });
    }

    // --- the whole cluster restarts in another order ------------------------------------------

    /**
     * A member dies, the others go on writing, then they die too, all machines losing power; the
     * member with the oldest copies restarts first, the others a few seconds later in a random
     * order. A reader asks the first one for every key from the moment it is back: no answer may
     * be older than what was acknowledged. Returns the wrong answers, and those of the end.
     */
    private static List<String> restartInAnotherOrder(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SplittableRandom random = new SplittableRandom(sim.seed());
        Writer writer = new Writer("w");
        SimNode client = nodes.get(0);
        client.run("writer", () -> writer.run(client, sim.seed()));
        sim.runFor(Duration.ofMillis(300 + random.nextInt(1_000)));
        SimNode first = nodes.get(3);
        first.crash();
        sim.powerLoss(first.host());
        sim.runFor(Duration.ofMillis(1_000 + random.nextInt(2_000)));
        writer.stop = true;
        sim.runFor(Duration.ofMillis(200));
        for (SimNode node : nodes.subList(0, 3)) {
            node.crash();
            sim.powerLoss(node.host());
        }

        SimNode back = sim.start(first.host());
        List<String> wrong = new ArrayList<>();
        boolean[] reading = {true};
        boolean[] finished = {false};
        int[] answers = {0};
        back.run("reader", () -> {
            LegioMap<String, Integer> map = back.map(MAP);
            while (reading[0]) {
                for (String key : writer.touched.keySet()) {
                    try {
                        Integer value = map.get(key);
                        answers[0]++;
                        boolean inFlight = writer.pending
                                && key.equals(writer.pendingKey)
                                && java.util.Objects.equals(value, writer.pendingValue);
                        if (!inFlight && !java.util.Objects.equals(value, writer.acknowledged.get(key))) {
                            wrong.add("read " + key + "=" + value + " (acknowledged " + writer.acknowledged.get(key)
                                    + ")");
                        }
                    } catch (RuntimeException refused) {
                        // waited too long for the others, or a lost partition: no answer is fine
                        try {
                            back.node().scheduler().sleep(Duration.ofMillis(50));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                }
            }
            finished[0] = true;
        });
        List<SimNode> again = new ArrayList<>(List.of(back));
        List<SimNode> others = new ArrayList<>(nodes.subList(0, 3));
        java.util.Collections.shuffle(others, new java.util.Random(sim.seed()));
        for (SimNode other : others) {
            sim.runFor(Duration.ofMillis(500 + random.nextInt(3_000)));
            again.add(sim.start(other.host()));
        }
        sim.awaitMembers(4, again.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, back, Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(1));
        reading[0] = false;
        // A get started before the other members returned can still be retrying after SAFE.
        // Finish the last pass before checking its answers and the final contents.
        sim.await("the restart reader finishes its last pass", () -> finished[0], Duration.ofSeconds(20));
        assertTrue(answers[0] > 0, "the reader got answers");
        wrong.addAll(writer.check(back.map(MAP)));
        return wrong;
    }

    @Test
    void aReadStartedDuringRecoveryCanFinishAfterRedundancyIsSafe() {
        // Seed 587: the first answer arrives more than two seconds after SAFE.
        Seeds.runOne(
                587,
                persistent(LegioConfig.PersistenceSync.ALWAYS),
                sim -> assertEquals(List.of(), restartInAnotherOrder(sim)));
    }

    @Test
    void anAnnouncementInFlightAtPowerLossCannotReopenAnOldCopy() {
        // A message sent before node-1 died reaches node-4 just after its restart.
        Seeds.runOne(
                97,
                persistent(LegioConfig.PersistenceSync.ALWAYS),
                sim -> assertEquals(List.of(), restartInAnotherOrder(sim)));
    }

    @Test
    void aClusterRestartedInAnotherOrderServesNoOlderCopy() {
        Seeds.check(persistent(LegioConfig.PersistenceSync.ALWAYS), sim -> {
            List<String> wrong = restartInAnotherOrder(sim);
            assertEquals(List.of(), wrong);
        });
    }

    /** Counter-proof: a member that serves without waiting for the others answers with its older copies. */
    @Test
    void withoutWaitingForTheOthersOlderCopiesAreServed() {
        int stale = 0;
        for (long seed = 1; seed <= 10; seed++) {
            List<List<String>> wrong = new ArrayList<>();
            Seeds.runOne(
                    seed,
                    b -> b.nodes(c -> c.persistentMaps(MAP)
                            .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                            .persistenceLogBytes(4_096)
                            .persistenceRecoveryTimeout(Duration.ZERO)),
                    sim -> wrong.add(restartInAnotherOrder(sim)));
            if (!wrong.getFirst().isEmpty()) {
                stale++;
                System.Logger log = System.getLogger(PersistenceSimulationTest.class.getName());
                log.log(System.Logger.Level.INFO, "seed " + seed + " without waiting served: " + wrong.getFirst());
            }
        }
        assertTrue(stale > 0, "no seed served an older copy without waiting");
    }

    /**
     * Only one member of three comes back: after the timeout, it serves the partitions it holds a
     * copy of and refuses the others, until an operator accepts their loss.
     */
    @Test
    void lostPartitionsWaitForTheOperator() {
        Seeds.check(
                b -> b.nodes(c -> c.persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                        .persistenceRecoveryTimeout(Duration.ofSeconds(5))),
                sim -> {
                    List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
                    sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                    SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
                    LegioMap<String, Integer> map = nodes.getFirst().map(MAP);
                    for (int i = 0; i < 60; i++) {
                        map.put("k" + i, i);
                    }
                    for (SimNode node : nodes) {
                        node.crash();
                        sim.powerLoss(node.host());
                    }
                    SimNode back = sim.start(nodes.getFirst().host());
                    assertEquals(
                            io.fginc.legio.PersistenceInfo.Phase.RECOVERING,
                            back.persistence().phase());
                    assertEquals(2, back.persistence().awaitedMembers().size());
                    sim.runFor(Duration.ofSeconds(6));
                    io.fginc.legio.PersistenceInfo info = back.persistence();
                    assertEquals(io.fginc.legio.PersistenceInfo.Phase.SERVING, info.phase());
                    assertTrue(!info.lostPartitions().isEmpty(), "some partitions had no copy on it");
                    LegioMap<String, Integer> again = back.map(MAP);
                    int served = 0;
                    int refused = 0;
                    for (int i = 0; i < 60; i++) {
                        try {
                            assertEquals(i, again.get("k" + i));
                            served++;
                        } catch (io.fginc.legio.api.LegioException lost) {
                            assertTrue(lost.getMessage().contains("lost"), lost.getMessage());
                            refused++;
                        }
                    }
                    assertTrue(served > 0 && refused > 0, served + " served, " + refused + " refused");
                    back.acceptDataLoss();
                    sim.runFor(Duration.ofSeconds(1));
                    assertTrue(back.persistence().lostPartitions().isEmpty());
                    int present = 0;
                    for (int i = 0; i < 60; i++) {
                        Integer value = again.get("k" + i);
                        if (value != null) {
                            assertEquals(i, value);
                            present++;
                        }
                    }
                    assertEquals(served, present, "the lost partitions are served empty");
                });
    }
}
