package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpMap;
import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Mandatum;
import io.fginc.legio.Member;
import io.fginc.legio.ReplicatedMap;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.spi.TransportFactory;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * With the smallest message limit, 16 MiB, what grows with the data goes in pieces: listings,
 * batches, events, the replicated state, repairs and shuffles of tens of MiB all arrive. What
 * goes whole, one entry, one task result, one CP command, is refused with a message that names
 * the limit, and nothing is left half done.
 */
class MessageLimitSimulationTest {

    private static final int MIB = 1 << 20;
    private static final int LIMIT = TransportFactory.Settings.MIN_MESSAGE_BYTES;
    /** Values of 1 MiB: three times the limit in all. */
    private static final int VALUES = 48;

    private static final UnaryOperator<Simulation.Builder> LIMITED = limited(UnaryOperator.identity());

    /** Nodes with the smallest limit, and {@code more}. */
    private static UnaryOperator<Simulation.Builder> limited(UnaryOperator<LegioConfig.Builder> more) {
        return b -> b.nodes(n -> more.apply(n.maxMessageBytes(LIMIT)));
    }

    private static final EntryProcessor<Integer, byte[], byte[]> READ = entry -> entry.value();

    private static byte[] value(int i) {
        byte[] bytes = new byte[MIB];
        Arrays.fill(bytes, (byte) i);
        bytes[0] = (byte) (i >> 8);
        return bytes;
    }

    private static void runSeeds(UnaryOperator<Simulation.Builder> setup, Seeds.Scenario scenario) {
        for (long seed = 1; seed <= 3; seed++) {
            Seeds.runOne(seed, setup, scenario);
        }
    }

    private static void fill(LegioMap<Integer, byte[]> map) {
        for (int i = 0; i < VALUES; i++) {
            map.set(i, value(i));
        }
    }

    @Test
    void aMapLargerThanOneMessageIsListedWhole() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, byte[]> map = a.map("m");
            fill(map);
            Map<Integer, byte[]> listed = new HashMap<>();
            for (Map.Entry<Integer, byte[]> e : map.entrySet()) {
                listed.put(e.getKey(), e.getValue());
            }
            assertEquals(VALUES, listed.size());
            for (int i = 0; i < VALUES; i++) {
                assertArrayEquals(value(i), listed.get(i), "value " + i);
            }
        });
    }

    @Test
    void aBatchWhoseResultsOutgrowOneMessageIsAnsweredInPieces() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, byte[]> map = a.map("m");
            fill(map);
            Set<Integer> keys = IntStream.range(0, VALUES).boxed().collect(Collectors.toSet());
            Map<Integer, byte[]> read = map.executeOnKeys(keys, READ);
            assertEquals(VALUES, read.size());
            for (int i = 0; i < VALUES; i++) {
                assertArrayEquals(value(i), read.get(i), "value " + i);
            }
        });
    }

    @Test
    void aListenerGetsEveryLargeValueOfABurst() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedEntryListenerTest.Recorder<Integer, byte[]> recorder = new SimulatedEntryListenerTest.Recorder<>();
            b.<Integer, byte[]>map("m").addEntryListener(recorder, true);
            sim.runFor(Duration.ofSeconds(1));
            Set<Integer> keys = IntStream.range(0, VALUES).boxed().collect(Collectors.toSet());
            a.<Integer, byte[]>map("m").executeOnKeys(keys, entry -> {
                entry.setValue(new byte[MIB]);
                return null;
            });
            sim.await("every event", () -> recorder.size() == VALUES, Duration.ofMinutes(1));
            assertEquals(MIB, recorder.events().getLast().newValue().length);
            assertTrue(recorder.lost().isEmpty(), "lost: " + recorder.lost());
        });
    }

    @Test
    void aReplicatedMapLargerThanOneMessageReachesAMemberThatJoins() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            sim.awaitMembers(1, a);
            ReplicatedMap<Integer, byte[]> onA = a.replicatedMap("r");
            for (int i = 0; i < VALUES; i++) {
                onA.put(i, value(i));
            }
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            ReplicatedMap<Integer, byte[]> onB = b.replicatedMap("r");
            sim.await("the whole state on the new member", () -> onB.size() == VALUES, Duration.ofMinutes(1));
            assertArrayEquals(value(VALUES - 1), onB.get(VALUES - 1));
        });
    }

    @Test
    void aRepairOfARangeLargerThanOneMessageGoesInPieces() {
        List<LargeValueStore> stores = new ArrayList<>();
        runSeeds(
                limited(n -> n.partitionCount(1)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ofSeconds(1))
                        .partitionStore(count -> {
                            LargeValueStore store = new LargeValueStore(count);
                            stores.add(store);
                            return store;
                        })),
                sim -> {
                    stores.clear();
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.await(
                            "two active copies",
                            () -> a.node().partitions().table().replicas(0).size() == 2,
                            Duration.ofMinutes(1));
                    boolean aLeads = a.node().partitions().isPrimary(0);
                    SimNode primary = aLeads ? a : b;
                    LargeValueStore held = stores.get(aLeads ? 0 : 1);
                    LargeValueStore lacking = stores.get(aLeads ? 1 : 0);
                    sim.storesChangedByTheTest();
                    // Entries the backup lacks, all in one range of the Merkle tree: one repair.
                    int range = -1;
                    int written = 0;
                    for (int k = 0; written < VALUES; k++) {
                        byte[] key = primary.node().serializer().toBytes(k);
                        int r = merkleRange("m", key);
                        if (range == -1) range = r;
                        if (r != range) continue;
                        held.put(
                                0,
                                "m",
                                key,
                                new Versioned(
                                        LargeValueStore.value(key, MIB),
                                        primary.node().timestamp(),
                                        primary.member().uuid()));
                        written++;
                    }
                    sim.await("the backup repaired", () -> lacking.large() == VALUES, Duration.ofMinutes(2));
                });
    }

    /** The range of the anti-entropy tree an entry falls in, as {@code MerkleTree.range} computes it. */
    private static int merkleRange(String map, byte[] key) {
        int hash = 31 * map.hashCode() + Arrays.hashCode(key);
        return (hash * 0x9e3779b9) >>> (Integer.SIZE - 6);
    }

    /**
     * Two partitions, one per member: each map task writes one block of about 24 MiB, and the
     * reduce task fetches the other member's block in pieces.
     */
    @Test
    void aShuffleBlockLargerThanOneMessageIsFetchedInPieces() {
        runSeeds(limited(n -> n.partitionCount(2)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            fill(a.map("m"));
            CompletableFuture<Map<Long, Long>> sizes = a.datasets()
                    .<Integer, byte[]>fromMap("m")
                    .values()
                    .toKeyed(v -> 0L, v -> v)
                    .groupByKey()
                    .mapValues(
                            values -> values.stream().mapToLong(v -> v.length).sum())
                    .collectAsMapAsync();
            assertEquals(Map.of(0L, (long) VALUES * MIB), sim.result(sizes, Duration.ofMinutes(2)));
        });
    }

    /**
     * Many map outputs on one member, each with a block of about 1 MiB: the first ranges of all of
     * them together are larger than one message, and come in several answers.
     */
    @Test
    void theFirstRangesOfManyBlocksOnOneMemberComeInSeveralAnswers() {
        int count = 64;
        int size = MIB;
        runSeeds(
                limited(n -> n.partitionCount(64)
                        .backupCount(0)
                        .option(DatasetOptions.SHUFFLE_MEMORY, 64L * MIB)
                        .taskConcurrency(1)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    LegioMap<Integer, byte[]> map = a.map("m");
                    for (int i = 0; i < count; i++) {
                        map.set(i, new byte[size]);
                    }
                    CompletableFuture<Long> read = a.datasets()
                            .<Integer, byte[]>fromMap("m")
                            .values()
                            .repartition(1)
                            .countAsync();
                    assertEquals(count, sim.result(read, Duration.ofMinutes(2)));
                });
    }

    @Test
    void anEntryLargerThanAMessageCanHoldIsRefusedAndNothingIsStored() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            int key = 0;
            while (!a.node()
                    .partitions()
                    .isPrimary(a.node()
                            .partitions()
                            .partitionOf(a.node().serializer().toBytes(key)))) {
                key++;
            }
            int onA = key;
            // On its primary: stored there, it would not reach the backup.
            Exception refused = assertThrows(
                    RuntimeException.class, () -> a.<Integer, byte[]>map("m").set(onA, new byte[LIMIT + MIB]));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            // From another member: refused before it is sent.
            refused = assertThrows(
                    RuntimeException.class, () -> b.<Integer, byte[]>map("m").set(onA, new byte[LIMIT + MIB]));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            // Larger than half: its events would not fit.
            refused = assertThrows(
                    RuntimeException.class, () -> a.<Integer, byte[]>map("m").set(onA, new byte[LIMIT / 2]));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            assertNull(a.<Integer, byte[]>map("m").get(onA));
            assertNull(b.<Integer, byte[]>map("m").get(onA));
            a.<Integer, byte[]>map("m").set(onA, new byte[LIMIT / 4]);
            assertEquals(LIMIT / 4, b.<Integer, byte[]>map("m").get(onA).length);
        });
    }

    @Test
    void aLargeCollectRecordFitsRegardlessOfItsNeighbours() {
        runSeeds(limited(n -> n.backupCount(0)), sim -> {
            SimNode a = sim.start();
            // The records fit individually in a map entry, but not together (8 MiB minus framing).
            int big = 8100 * 1024;
            int small = 100 * 1024;
            for (List<Integer> sizes : List.of(List.of(big, small), List.of(small, big))) {
                var collected = a.datasets()
                        .fromCollection(sizes, 1)
                        .map(n -> new byte[n])
                        .collectAsync();
                List<byte[]> result = sim.result(collected, Duration.ofMinutes(1));
                assertEquals(sizes, result.stream().map(bytes -> bytes.length).toList());
            }
        });
    }

    @Test
    void collectRefusesARecordThatAloneExceedsTheMapEntryLimit() {
        runSeeds(limited(n -> n.backupCount(0)), sim -> {
            SimNode a = sim.start();
            var collected = a.datasets()
                    .fromCollection(List.of(LIMIT / 2), 1)
                    .map(n -> new byte[n])
                    .collectAsync();
            CompletionException failure =
                    assertThrows(CompletionException.class, () -> sim.result(collected, Duration.ofMinutes(1)));
            assertTrue(failure.getMessage().contains("maxMessageBytes"), failure.toString());
        });
    }

    @Test
    void aTaskResultLargerThanOneMessageFailsTheTaskAtOnce() {
        runSeeds(LIMITED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitWorkers(2, a, b);
            Member onB = b.member();
            Mandatum<byte[]> large = context -> new byte[LIMIT + MIB];
            CompletableFuture<byte[]> result = a.executor().submitToMember(onB, large);
            sim.await("the task to end", result::isDone, Duration.ofSeconds(30));
            Throwable failure = assertThrows(Exception.class, result::join);
            assertTrue(String.valueOf(failure.getMessage()).contains("maxMessageBytes"), failure.toString());
        });
    }

    @Test
    void aCpCommandLargerThanOneMessageIsRefusedAndTheGroupGoesOn() {
        runSeeds(limited(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5))), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            CpMap<String, byte[]> map = a.cp().map("cp");
            Exception refused = assertThrows(RuntimeException.class, () -> map.put("large", new byte[LIMIT + MIB]));
            assertTrue(refused.getMessage().contains("maxMessageBytes"), refused.getMessage());
            map.put("small", new byte[] {1});
            assertArrayEquals(new byte[] {1}, c.cp().<String, byte[]>map("cp").get("small"));
        });
    }
}
