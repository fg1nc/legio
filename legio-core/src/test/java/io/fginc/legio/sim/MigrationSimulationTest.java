package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Copies of partitions that move when members join and leave: a copy is {@code ACTIVE} only once it
 * holds everything, even a partition much larger than what a link carries within a call timeout;
 * a primary that keeps its place stays {@code ACTIVE}; a graceful leave sends an owner only what
 * it lacks; and members that join and leave while a client writes lose no acknowledged write.
 */
class MigrationSimulationTest {

    private static final int PARTITIONS = 4;
    private static final int VALUE_BYTES = 4_000;
    /** About 3 MB per partition. */
    private static final int ENTRIES = PARTITIONS * 750;

    @Test
    void aJoiningMemberHoldsAWholeLargePartitionBeforeItsCopyIsActive() {
        // Large partitions: five seeds at most, whatever the run asks for.
        Seeds.seeds(5, 5).forEach(MigrationSimulationTest::largePartition);
    }

    @Test
    void concurrentPullsFromOneSourceRecoverAfterAChunkTimeout() {
        // Three transfers on the same 1 MB/s link outlast the first 2.5 s deadline.
        largePartition(7281065452257L);
    }

    private static void largePartition(long seed) {
        List<PartitionStore> stores = new ArrayList<>();
        Seeds.runOne(
                seed,
                setup -> setup.nodes(c -> c.partitionCount(PARTITIONS)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO)
                        .partitionStore(n -> {
                            var store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        })),
                sim -> joinWithALargePartition(sim, stores));
    }

    private static void joinWithALargePartition(Simulation sim, List<PartitionStore> stores) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        LegioMap<Integer, byte[]> map = a.map("m");
        var random = new java.util.SplittableRandom(sim.seed());
        for (int k = 0; k < ENTRIES; k++) {
            byte[] value = new byte[VALUE_BYTES]; // random: does not compress
            random.nextBytes(value);
            map.set(k, value);
        }
        int[] expected = new int[PARTITIONS];
        PartitionService partitionsOfA = a.node().partitions();
        for (int k = 0; k < ENTRIES; k++) {
            expected[partitionsOfA.partitionOf(a.node().serializer().toBytes(k))]++;
        }
        sim.runFor(Duration.ofSeconds(2));

        // 1 MB/s per link: a partition takes about 3 s to cross, longer than a pull's timeout.
        sim.network().bandwidth(1_000_000);
        // With only four partitions, rendezvous hashing may legitimately give a fourth
        // member no copy at all. Ensure every seed actually exercises a transfer.
        SimNode d = sim.startMatching(candidate -> {
            var table = PartitionTable.of(List.of(a.member(), b.member(), c.member(), candidate), PARTITIONS, 1);
            return IntStream.range(0, PARTITIONS)
                    .anyMatch(p -> table.replicas(p).contains(candidate));
        });
        List<SimNode> nodes = List.of(a, b, c, d);
        List<String> incomplete = new ArrayList<>();
        // Sampled every 50 ms on each member's own state: asking the cluster would run the
        // simulation for as long as the answer waits behind the transfers on the links.
        var expectedTable =
                PartitionTable.of(nodes.stream().map(SimNode::member).toList(), PARTITIONS, 1);
        boolean settled = false;
        for (int step = 0; step < 1_200 && !settled; step++) {
            sim.runFor(Duration.ofMillis(50));
            incomplete.addAll(incompleteActiveCopies(nodes, stores, expected));
            settled = settled(nodes, expectedTable);
        }
        assertTrue(settled, "the copies did not settle within 60 s");
        assertEquals(List.of(), incomplete.stream().distinct().limit(10).toList(), "copies ACTIVE but incomplete");
        boolean joined = false;
        for (int p = 0; p < PARTITIONS; p++) {
            joined |= d.node().partitions().state(p) == ReplicaState.ACTIVE;
        }
        assertTrue(joined, "the new member holds no copy");
    }

    /** Every partition has its two copies ACTIVE, and no other copy is left anywhere. */
    private static boolean settled(List<SimNode> nodes, PartitionTable expected) {
        for (int p = 0; p < PARTITIONS; p++) {
            var owners = expected.replicas(p);
            for (SimNode n : nodes) {
                ReplicaState wanted = owners.contains(n.member()) ? ReplicaState.ACTIVE : null;
                if (n.node().partitions().state(p) != wanted) return false;
            }
        }
        return true;
    }

    /** Copies ACTIVE that lack entries: {@code host p<partition> <held>/<expected>}. */
    private static List<String> incompleteActiveCopies(
            List<SimNode> nodes, List<PartitionStore> stores, int[] expected) {
        List<String> incomplete = new ArrayList<>();
        for (int i = 0; i < nodes.size(); i++) {
            PartitionService partitions = nodes.get(i).node().partitions();
            for (int p = 0; p < PARTITIONS; p++) {
                if (partitions.state(p) != ReplicaState.ACTIVE) continue;
                int held = stores.get(i).liveCount(p, "m");
                if (held != expected[p]) {
                    incomplete.add(nodes.get(i).host() + " p" + p + " " + held + "/" + expected[p]);
                }
            }
        }
        return incomplete;
    }

    @Test
    void aNewPrimaryTakesTheLastWriteBeforeItsPredecessorBecomesItsBackup() {
        joinBeforeTheOldPrimaryInstallsTheNewTable(false);
    }

    @Test
    void aNewPrimaryStopsWaitingWhenTheOldOneLeavesTheView() {
        joinBeforeTheOldPrimaryInstallsTheNewTable(true);
    }

    private static void joinBeforeTheOldPrimaryInstallsTheNewTable(boolean split) {
        Seeds.runOne(
                110,
                setup -> setup.nodes(c -> c.partitionCount(271).backupCount(1).antiEntropyInterval(Duration.ZERO)),
                sim -> {
                    SimNode a = sim.start();
                    sim.awaitMembers(1, a);
                    LegioMap<Integer, Integer> map = a.map("m");
                    PartitionService old = a.node().partitions();
                    // Delay only the installation of the new table at A. B sees the join first
                    // and has time to ask A for its copy while A is still serving writes.
                    old.policyChanged(ClusterState.FROZEN);
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.runFor(Duration.ofSeconds(1));
                    PartitionService next = b.node().partitions();
                    // More primaries waiting for A than parallel transfers. The partitions
                    // where B is only a backup must nevertheless finish their copies.
                    for (int p = 0; p < next.partitionCount(); p++) {
                        if (!next.isPrimary(p)) assertEquals(ReplicaState.ACTIVE, next.state(p));
                    }
                    int key = IntStream.range(0, 100)
                            .filter(k -> next.isPrimary(map.partitionOf(k)))
                            .findFirst()
                            .orElseThrow();
                    int partition = map.partitionOf(key);
                    assertTrue(old.serves(partition));
                    assertEquals(ReplicaState.SYNCING, next.state(partition));
                    if (split) {
                        sim.partition(List.of(a), List.of(b));
                        sim.awaitMembers(1, a, b);
                        b.map("m").put(key, 452);
                        assertTrue(next.serves(partition));
                        old.policyChanged(ClusterState.ACTIVE);
                        sim.heal();
                        sim.awaitMembers(2, a, b);
                    } else {
                        map.put(key, 452);
                        old.policyChanged(ClusterState.ACTIVE);
                    }
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    assertTrue(next.serves(partition));
                    assertEquals(452, b.map("m").get(key));
                    assertEquals(452, map.get(key));
                });
    }

    @Test
    void membersJoinAndLeaveWhileAClientWritesWithoutLosingAnAcknowledgedWrite() {
        Seeds.check(MigrationSimulationTest::churnSetup, MigrationSimulationTest::churnWhileWriting);
    }

    @Test
    void acknowledgedWritesSurviveChurnAtSeed110() {
        // The targeted handover tests also use seed 110, but without continuous writes and churn.
        Seeds.runOne(110, MigrationSimulationTest::churnSetup, MigrationSimulationTest::churnWhileWriting);
    }

    private static Simulation.Builder churnSetup(Simulation.Builder setup) {
        return setup.nodes(c -> c.partitionCount(31).backupCount(1));
    }

    private static void churnWhileWriting(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        LegioMap<String, Integer> map = a.map("m");
        for (int k = 0; k < 200; k++) {
            map.put("k" + k, k);
        }
        Map<String, Integer> acked = new LinkedHashMap<>();
        boolean[] stop = {false};
        boolean[] done = {false};
        a.run("writer", () -> {
            try {
                for (int i = 0; !stop[0]; i++) {
                    String key = "w" + (i % 500);
                    try {
                        map.put(key, i);
                        acked.put(key, i);
                    } catch (RuntimeException unknownOutcome) {
                        acked.remove(key); // may or may not have happened: not checked
                    }
                }
            } finally {
                done[0] = true;
            }
        });
        sim.runFor(Duration.ofMillis(300));
        SimNode d = sim.start();
        sim.runFor(Duration.ofMillis(700));
        b.shutdown();
        sim.runFor(Duration.ofMillis(500));
        SimNode e = sim.start();
        sim.runFor(Duration.ofMillis(800));
        d.shutdown();
        sim.runFor(Duration.ofSeconds(1));
        stop[0] = true;
        sim.await("writer stops", () -> done[0], Duration.ofSeconds(60));
        sim.awaitMembers(3, a, c, e);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);

        List<String> lost = new ArrayList<>();
        for (SimNode reader : List.of(c, e)) {
            LegioMap<String, Integer> view = reader.map("m");
            for (int k = 0; k < 200; k++) {
                Integer now = view.get("k" + k);
                if (now == null || now != k) lost.add(reader.host() + " k" + k + "=" + now);
            }
            acked.forEach((key, v) -> {
                Integer now = view.get(key);
                if (!v.equals(now)) lost.add(reader.host() + " " + key + " acked " + v + " reads " + now);
            });
        }
        assertTrue(acked.size() > 0, "the writer acknowledged no write");
        assertEquals(
                List.of(), lost.subList(0, Math.min(10, lost.size())), lost.size() + " acknowledged write(s) lost");
    }

    @Test
    void aPrimaryThatKeepsItsPlaceStaysActiveWhenAMemberJoins() {
        Seeds.check(
                // A WAN: a sync takes a few round trips, long enough to be seen.
                setup -> setup.latency(Duration.ofMillis(20), Duration.ofMillis(40))
                        .nodes(c -> c.partitionCount(31).backupCount(1)),
                MigrationSimulationTest::primariesStayActive);
    }

    private static void primariesStayActive(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        LegioMap<String, Integer> map = a.map("m");
        for (int k = 0; k < 300; k++) {
            map.put("k" + k, k);
        }
        List<SimNode> before = List.of(a, b, c);
        Map<String, List<Integer>> primaries = new HashMap<>();
        for (SimNode n : before) {
            List<Integer> own = new ArrayList<>();
            for (int p = 0; p < 31; p++) {
                if (n.node().partitions().isPrimary(p)) own.add(p);
            }
            primaries.put(n.host(), own);
        }
        SimNode d = sim.start();
        List<String> syncing = new ArrayList<>();
        for (int step = 0; step < 500; step++) {
            sim.runFor(Duration.ofMillis(10));
            for (SimNode n : before) {
                PartitionService partitions = n.node().partitions();
                for (int p : primaries.get(n.host())) {
                    if (partitions.isPrimary(p) && partitions.state(p) == ReplicaState.SYNCING) {
                        syncing.add(n.host() + " p" + p);
                    }
                }
            }
        }
        sim.awaitMembers(4, a, b, c, d);
        assertEquals(List.of(), syncing.stream().distinct().limit(10).toList(), "primaries that stayed went SYNCING");
        LegioMap<String, Integer> fromD = d.map("m");
        for (int k = 0; k < 300; k++) {
            assertEquals(k, fromD.get("k" + k));
        }
    }

    @Test
    void aGracefulLeaveSendsAnOwnerOnlyWhatItLacks() {
        Seeds.check(
                setup -> setup.nodes(c -> c.partitionCount(7).backupCount(2)),
                MigrationSimulationTest::leaveSendsOnlyDifferences);
    }

    private static void leaveSendsOnlyDifferences(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        LegioMap<Integer, byte[]> map = a.map("m");
        for (int k = 0; k < 700; k++) {
            map.set(k, new byte[1_000]);
        }
        sim.runFor(Duration.ofSeconds(2));
        // Every member holds every partition (two backups of three members): the owners that stay
        // already have it all, a hand-off has nothing to carry.
        long[] handed = {0};
        sim.network().observeRequests(bytes -> {
            if (ByteBuffer.wrap(bytes).getShort() == 30) handed[0] += bytes.length;
        });
        c.shutdown();
        sim.awaitMembers(2, a, b);
        assertTrue(handed[0] < 100_000, handed[0] + " bytes handed off for 700 KB the owners already held");
        LegioMap<Integer, byte[]> fromB = b.map("m");
        for (int k = 0; k < 700; k++) {
            assertEquals(1_000, fromB.get(k).length);
        }
    }

    @Test
    void aPartitionLargerThanTheHeapMovesWithoutHoldingItsValues() {
        int entries = 1_000; // 1 GiB of values, twice the heap of the test JVM
        int valueBytes = 1 << 20;
        List<LargeValueStore> stores = new ArrayList<>();
        Seeds.runOne(
                1,
                setup -> setup.nodes(c -> c.partitionCount(1)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO)
                        .maxMessageBytes(io.fginc.legio.spi.TransportFactory.Settings.MIN_MESSAGE_BYTES)
                        .partitionStore(n -> {
                            var store = new LargeValueStore(n);
                            stores.add(store);
                            return store;
                        })),
                sim -> {
                    SimNode a = sim.start();
                    sim.awaitMembers(1, a);
                    sim.runFor(Duration.ofSeconds(1));
                    sim.storesChangedByTheTest();
                    LargeValueStore source = stores.getFirst();
                    for (int k = 0; k < entries; k++) {
                        byte[] key = a.node().serializer().toBytes(k);
                        source.put(
                                0,
                                "m",
                                key,
                                new Versioned(
                                        LargeValueStore.value(key, valueBytes),
                                        a.node().timestamp(),
                                        a.member().uuid()));
                    }
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.await(
                            "the copy of the new member is active",
                            () -> b.node().partitions().state(0) == ReplicaState.ACTIVE,
                            Duration.ofMinutes(5));
                    LargeValueStore copy = stores.get(1);
                    assertEquals(entries, copy.large());
                    byte[] key = a.node().serializer().toBytes(entries - 1);
                    assertTrue(java.util.Arrays.equals(
                            LargeValueStore.value(key, valueBytes),
                            copy.get(0, "m", key).value()));
                });
    }

    /**
     * A partition of 200 MiB, with the smallest message limit: its backup copy is pulled from its
     * primary, and pushed back to it, in pieces. A backup holds the partition it writes in memory,
     * so this one stays below the heap of the test JVM.
     */
    @Test
    void aLargePartitionIsCopiedForABackupAndRestoredInPieces() {
        int entries = 200;
        int valueBytes = 1 << 20;
        List<LargeValueStore> stores = new ArrayList<>();
        Seeds.runOne(
                1,
                setup -> setup.nodes(c -> c.partitionCount(1)
                        .backupCount(0)
                        .antiEntropyInterval(Duration.ZERO)
                        .maxMessageBytes(io.fginc.legio.spi.TransportFactory.Settings.MIN_MESSAGE_BYTES)
                        .partitionStore(n -> {
                            var store = new LargeValueStore(n);
                            stores.add(store);
                            return store;
                        })),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.runFor(Duration.ofSeconds(1));
                    SimNode owner = a.node().partitions().isPrimary(0) ? a : b;
                    SimNode other = owner == a ? b : a;
                    LargeValueStore held = stores.get(owner == a ? 0 : 1);
                    for (int k = 0; k < entries; k++) {
                        byte[] key = owner.node().serializer().toBytes(k);
                        held.put(
                                0,
                                "m",
                                key,
                                new Versioned(
                                        LargeValueStore.value(key, valueBytes),
                                        owner.node().timestamp(),
                                        owner.member().uuid()));
                    }
                    // Taken by the member that does not hold it: every byte crosses the network.
                    List<io.fginc.legio.spi.StoredEntry> copy = sim.result(
                            other.node().partitions().backupCopy(0, m -> true, Duration.ofMinutes(1)),
                            Duration.ofMinutes(2));
                    assertEquals(entries, copy.size());
                    held.removeMap(0, "m");
                    assertEquals(0, held.large());
                    sim.result(
                            other.node().partitions().restore(0, copy, Duration.ofMinutes(1)), Duration.ofMinutes(2));
                    copy = null;
                    assertEquals(entries, held.large());
                    byte[] key = owner.node().serializer().toBytes(entries - 1);
                    assertTrue(java.util.Arrays.equals(
                            LargeValueStore.value(key, valueBytes),
                            held.get(0, "m", key).value()));
                });
    }
}
