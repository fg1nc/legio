package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.store.MemoryBlockStore;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A member whose store cannot hold every copy it is given: what it could not store is never served
 * as absent nor counted as a copy, the rest of its partitions serve as usual, and once room is made
 * (files deleted) its copies fill up and the redundancy comes back.
 */
class FullStoreSimulationTest {

    private static final int PARTITIONS = 12;
    private static final int FILES = 48;
    private static final int FILE_BYTES = 1_000;
    /** Room for about six blocks of {@link #FILE_BYTES}. */
    private static final long BLOCK_ROOM = 6 * (FILE_BYTES + 200);

    private static final int KEPT = 3;
    private static final int PLAIN = 200;

    /**
     * A member joins with a block store that holds a few files only, and becomes primary of
     * partitions whose other copies are whole. The ordinary maps of those partitions read and write
     * at once; deleting files frees its store, and every copy then fills up: the files kept read
     * back whole from every member, no acknowledged write is lost.
     */
    @Test
    void aFullMemberThatBecomesPrimaryServesTheRestAndFillsUpOnceFilesGo() {
        MemoryBlockStore[] full = new MemoryBlockStore[1];
        Seeds.check(fullStorePlacement(full), sim -> fullMemberBecomesPrimary(sim, full));
    }

    @Test
    void theFullMemberReallyBecomesPrimaryAtSeed153() {
        MemoryBlockStore[] full = new MemoryBlockStore[1];
        Seeds.runOne(153, fullStorePlacement(full), sim -> fullMemberBecomesPrimary(sim, full));
    }

    private static UnaryOperator<Simulation.Builder> fullStorePlacement(MemoryBlockStore[] full) {
        return setup -> setup.nodes(c -> c.service(LegioFiles.SERVICE)
                        .partitionCount(PARTITIONS)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO))
                // Keep placement stable as the schedule varies. With random identities the third
                // member can own no primary at all (seed 153).
                .node("node-1", c -> c.nodeId("store-1"))
                .node("node-2", c -> c.nodeId("store-2"))
                .node("node-3", c -> c.nodeId("store-3").blockStore(() -> full[0] = new MemoryBlockStore(BLOCK_ROOM)));
    }

    private static void fullMemberBecomesPrimary(Simulation sim, MemoryBlockStore[] full) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        LegioFiles files = a.files("docs");
        for (int i = 0; i < FILES; i++) {
            write(files, "f" + i, content(i));
        }
        LegioMap<Integer, Integer> plain = a.map("plain");
        for (int k = 0; k < PLAIN; k++) {
            plain.put(k, k);
        }

        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        sim.runFor(Duration.ofSeconds(10));
        PartitionService onC = c.node().partitions();
        List<Integer> led = new ArrayList<>();
        for (int p = 0; p < PARTITIONS; p++) {
            if (onC.isPrimary(p)) led.add(p);
        }
        assertFalse(led.isEmpty(), "node-3 leads no partition");
        assertTrue(full[0].blockCount() < FILES / 2, full[0].blockCount() + " blocks fit on node-3");

        ClusterInfo info = sim.result(a.clusterInfo(), Duration.ofSeconds(10));
        assertNotEquals(Redundancy.SAFE, info.redundancy(), "node-3 lacks blocks, yet the redundancy is SAFE");

        // The ordinary map of the partitions node-3 leads, read and written at once.
        List<Integer> misses = new ArrayList<>();
        int checked = 0;
        for (int k = 0; k < PLAIN; k++) {
            if (!led.contains(onC.partitionOf(c.node().serializer().toBytes(k)))) continue;
            checked++;
            try {
                if (!Integer.valueOf(k).equals(plain.get(k))) misses.add(k);
                plain.put(k, k + PLAIN);
            } catch (RuntimeException e) {
                misses.add(k);
            }
        }
        assertTrue(checked > 0, "no plain key on the full primary");
        assertEquals(List.of(), misses, "plain keys of the partitions node-3 leads not served");

        // Room made: every file but a few deleted.
        for (int i = KEPT; i < FILES; i++) {
            try {
                files.delete("f" + i);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        awaitRedundancySafe(sim, a);

        for (SimNode n : List.of(a, b, c)) {
            for (int i = 0; i < KEPT; i++) {
                assertArrayEquals(content(i), read(n.files("docs"), "f" + i), "f" + i + " read on " + n.host());
            }
        }
        List<Integer> lost = new ArrayList<>();
        for (int k = 0; k < PLAIN; k++) {
            int partition = onC.partitionOf(c.node().serializer().toBytes(k));
            int expected = led.contains(partition) ? k + PLAIN : k;
            if (!Integer.valueOf(expected).equals(plain.get(k))) lost.add(k);
        }
        assertEquals(List.of(), lost, "acknowledged writes lost");
    }

    /**
     * The new copy of a member whose store holds half the partition: never counted as a copy,
     * never answering a key it lacks as absent, and whole once the store has room.
     */
    @Test
    void aCopyTheStoreCannotHoldWholeIsNeitherCountedNorServedAsAbsentUntilThereIsRoom() {
        CappedStore[] capped = new CappedStore[1];
        Seeds.check(
                setup -> setup.nodes(c -> c.partitionCount(1).backupCount(1).antiEntropyInterval(Duration.ZERO))
                        .node("node-2", c -> c.partitionStore(n -> capped[0] = new CappedStore(n, 100))),
                sim -> copyWaitsForRoom(sim, capped));
    }

    private static void copyWaitsForRoom(Simulation sim, CappedStore[] capped) {
        SimNode a = sim.start();
        sim.awaitMembers(1, a);
        LegioMap<Integer, Integer> map = a.map("m");
        for (int k = 0; k < 200; k++) {
            map.put(k, k);
        }
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        for (int step = 0; step < 20; step++) {
            sim.runFor(Duration.ofSeconds(1));
            assertNotEquals(
                    Redundancy.SAFE,
                    sim.result(a.clusterInfo(), Duration.ofSeconds(10)).redundancy(),
                    "node-2 holds 100 of 200 entries, yet the redundancy is SAFE");
        }
        List<Integer> wrong = new ArrayList<>();
        for (int k = 0; k < 200; k += 10) {
            try {
                Integer v = map.get(k);
                if (!Integer.valueOf(k).equals(v)) wrong.add(k);
            } catch (RuntimeException unanswered) {
                // a key the primary lacks waits for room: no answer is better than a wrong one
            }
        }
        assertEquals(List.of(), wrong, "keys answered wrong");
        capped[0].capacity(Integer.MAX_VALUE);
        awaitRedundancySafe(sim, a);
        assertEquals(200, capped[0].live());
        for (int k = 0; k < 200; k++) {
            assertEquals(Integer.valueOf(k), map.get(k));
        }
    }

    /**
     * A primary whose copy lacks entries (its store was full) neither counts nor lists the map
     * without them: {@code size()}, {@code isEmpty()} and the views of the whole map wait, as a read
     * of a lacking key does, and give every entry once the store has room.
     */
    @Test
    void aCountOrAListingNeverLeavesOutTheKeysAFullPrimaryLacks() {
        CappedStore[] capped = new CappedStore[1];
        Seeds.check(
                setup -> setup.nodes(c -> c.partitionCount(16).backupCount(1).antiEntropyInterval(Duration.ZERO))
                        .node("node-2", c -> c.partitionStore(n -> capped[0] = new CappedStore(n, 5))),
                sim -> countsWaitForRoom(sim, capped));
    }

    private static void countsWaitForRoom(Simulation sim, CappedStore[] capped) {
        SimNode a = sim.start();
        sim.awaitMembers(1, a);
        LegioMap<Integer, Integer> map = a.map("m");
        for (int k = 0; k < 200; k++) {
            map.put(k, k);
        }
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        sim.runFor(Duration.ofSeconds(10));
        // Each partition holds about 12 entries: every copy of node-2 but one at most lacks some.
        PartitionService onB = b.node().partitions();
        boolean ledAndLacking = false;
        for (int p = 0; p < 16; p++) {
            ledAndLacking |= onB.isPrimary(p) && onB.lacks(p, "m");
        }
        assertTrue(ledAndLacking, "node-2 leads no partition it lacks entries of");

        List<String> wrong = new ArrayList<>();
        for (SimNode n : List.of(a, b)) {
            LegioMap<Integer, Integer> m = n.map("m");
            answered(() -> m.size(), 200, n.host() + " size()", wrong);
            answered(() -> m.isEmpty(), false, n.host() + " isEmpty()", wrong);
            answered(() -> m.entrySet().size(), 200, n.host() + " entrySet()", wrong);
            answered(() -> m.keySet().size(), 200, n.host() + " keySet()", wrong);
            answered(() -> m.values().size(), 200, n.host() + " values()", wrong);
            // the views are read page by page: iterating them waits for the lacking keys too
            answered(() -> m.entrySet().stream().count(), 200L, n.host() + " entrySet() iterated", wrong);
            answered(() -> pagedCount(m), 200, n.host() + " pages", wrong);
        }
        assertEquals(List.of(), wrong, "whole-map reads that left out the keys node-2 lacks");

        capped[0].capacity(Integer.MAX_VALUE);
        awaitRedundancySafe(sim, a);
        for (SimNode n : List.of(a, b)) {
            LegioMap<Integer, Integer> m = n.map("m");
            assertEquals(200, m.size(), n.host());
            assertFalse(m.isEmpty(), n.host());
            assertEquals(200, m.entrySet().size(), n.host());
            assertEquals(200, m.keySet().size(), n.host());
            assertEquals(200, m.keySet().stream().distinct().count(), n.host());
        }
    }

    /** Entries read page by page, cursor after cursor (a page may stop short at a partition not readable yet). */
    private static int pagedCount(LegioMap<?, ?> map) {
        int count = 0;
        String cursor = null;
        do {
            var page = map.page(cursor, 1_000);
            count += page.items().size();
            cursor = page.next();
        } while (cursor != null);
        return count;
    }

    /** Records {@code what} when it answers other than {@code expected}; no answer is not wrong. */
    private static void answered(
            java.util.function.Supplier<Object> read, Object expected, String what, List<String> wrong) {
        try {
            Object got = read.get();
            if (!expected.equals(got)) wrong.add(what + " = " + got);
        } catch (RuntimeException unanswered) {
            // the primary lacks keys: no answer is better than a wrong one
        }
    }

    @Test
    void aHandOffTheReceiverCannotHoldIsKeptBySender() {
        CappedStore[] capped = new CappedStore[1];
        Seeds.check(
                setup -> setup.nodes(c -> c.partitionCount(16).backupCount(0).antiEntropyInterval(Duration.ZERO))
                        .node("node-2", c -> c.partitionStore(n -> capped[0] = new CappedStore(n, 30))),
                sim -> handOffWaitsForRoom(sim, capped));
    }

    private static void handOffWaitsForRoom(Simulation sim, CappedStore[] capped) {
        SimNode a = sim.start();
        sim.awaitMembers(1, a);
        LegioMap<Integer, Integer> map = a.map("m");
        for (int k = 0; k < 400; k++) {
            map.put(k, k);
        }
        SimNode b = sim.start();
        sim.awaitMembers(2, a, b);
        sim.runFor(Duration.ofSeconds(15));
        capped[0].capacity(Integer.MAX_VALUE);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(5));
        List<Integer> lost = new ArrayList<>();
        for (int k = 0; k < 400; k++) {
            if (!Integer.valueOf(k).equals(map.get(k))) lost.add(k);
        }
        assertEquals(List.of(), lost.subList(0, Math.min(10, lost.size())), lost.size() + " entries lost");
    }

    /** Waits for every copy to be whole again: room was made, the copies pulled again (30 s apart at most). */
    private static void awaitRedundancySafe(Simulation sim, SimNode node) {
        ClusterInfo info = null;
        for (int attempt = 0; attempt < 600; attempt++) {
            info = sim.result(node.clusterInfo(), Duration.ofSeconds(10));
            if (info.redundancy() == Redundancy.SAFE) return;
            sim.runFor(Duration.ofMillis(500));
        }
        throw new AssertionError("Redundancy still not SAFE once room was made:\n" + info);
    }

    private static byte[] content(int i) {
        byte[] bytes = new byte[FILE_BYTES];
        Arrays.fill(bytes, (byte) i);
        bytes[0] = (byte) (i >> 8);
        return bytes;
    }

    private static void write(LegioFiles files, String name, byte[] bytes) {
        try {
            files.write(name, new ByteArrayInputStream(bytes));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] read(LegioFiles files, String name) {
        try (InputStream in = files.newInputStream(name)) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
