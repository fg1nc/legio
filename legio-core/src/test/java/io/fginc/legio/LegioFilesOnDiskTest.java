package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.files.api.FileTreeConfig;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.internal.data.DataMessages.Refused;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.Message;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * File blocks on disk ({@code LEGIO_FILES_STORE=disk}) on real nodes on 127.0.0.1: a restarted node
 * finds its blocks again, a node down too long discards its blocks and nothing else, a full disk
 * publishes nothing, a damaged block is read from another copy and repaired, and files larger than
 * the heap go through.
 */
class LegioFilesOnDiskTest {

    private static final System.Logger LOG = System.getLogger(LegioFilesOnDiskTest.class.getName());
    private static final int MB = 1024 * 1024;
    private static final int ORDERS = 50;
    private static final Duration SHORT_TTL = Duration.ofSeconds(2);
    private static final Duration STOPPED_PAST_TTL = SHORT_TTL.plusMillis(1500);

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "disk-" + UUID.randomUUID();

    @TempDir
    Path tmp;

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aRestartedPrimaryFindsItsBlocksAgainAndTheCopiesAreRebuilt() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], "a", ports);
        LegioNode b = start(ports[1], "b", ports);
        LegioNode c = start(ports[2], "c", ports);
        awaitMembers(3, a, b, c);
        LegioFiles onA = LegioFiles.on(a, "docs");
        for (int i = 0; i < 6; i++) {
            onA.write("f" + i, generated(9 * MB + i, i));
        }
        long held = a.node().blocks().blockCount();
        assertTrue(held > 0, "a holds blocks on disk");
        try (Stream<Path> files = Files.walk(tmp.resolve("a").resolve("blocks"))) {
            assertTrue(files.anyMatch(Files::isRegularFile));
        }

        InputStream reading = LegioFiles.on(c, "docs").newInputStream("f5");
        assertEquals(4 * MB, reading.readNBytes(4 * MB).length);
        a.node().crash();
        started.remove(a);
        assertSameContent(generated(9 * MB + 5, 5), 4 * MB, reading);
        awaitMembers(2, b, c);

        LegioNode again = start(ports[0], "a", ports);
        assertTrue(again.node().blocks().blockCount() >= held, "its blocks are back before any sync");
        awaitMembers(3, again, b, c);
        await("redundancy back to SAFE", () -> again.clusterInfo().join().redundancy() == Redundancy.SAFE);
        for (LegioNode node : List.of(again, b, c)) {
            for (int i = 0; i < 6; i++) {
                assertSameContent(
                        generated(9 * MB + i, i), 0, LegioFiles.on(node, "docs").newInputStream("f" + i));
            }
        }
        // The extra copies made while a was down are dropped asynchronously, after SAFE.
        await(
                "6 files of 3 blocks, 2 copies each, nothing left over",
                () -> again.node().blocks().blockCount()
                                + b.node().blocks().blockCount()
                                + c.node().blocks().blockCount()
                        == 6 * 3 * 2);
    }

    /** Characterize the tree independently of block recovery, without requiring metadata loss. */
    @Test
    void aWholeClusterRestartSeparatesDiskBlocksFromFileNames() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode[] original = startDiskCluster(ports);
        fillOrders(original[0]);
        LegioFiles.on(original[0], "docs").write("report", generated(10_000, 1));
        assertSameContent(
                generated(10_000, 1), 0, LegioFiles.on(original[1], "docs").newInputStream("report"));
        for (LegioNode node : original) {
            assertTrue(node.node().blocks().blockCount() > 0);
        }
        for (LegioNode node : original) {
            node.node().crash();
            started.remove(node);
        }

        // Reuse both directories immediately, before the tombstone lifetime expires.
        LegioNode[] nodes = startDiskCluster(ports);
        boolean visible = LegioFiles.on(nodes[0], "docs").exists("report");
        LOG.log(System.Logger.Level.INFO, "File name recovered after the whole cluster restarted: " + visible);
        for (LegioNode node : nodes) {
            assertOrders(node);
            assertTrue(node.node().blocks().blockCount() > 0, "the disk blocks are back");
            LegioFiles files = LegioFiles.on(node, "docs");
            assertEquals(visible, files.exists("report"));
            assertEquals(visible ? List.of("report") : List.of(), files.list(""));
            if (visible) {
                assertSameContent(generated(10_000, 1), 0, files.newInputStream("report"));
            } else {
                assertThrows(NoSuchFileException.class, () -> files.newInputStream("report"));
            }
        }
    }

    @Test
    void aNodeDownLongerThanTheTombstoneLifetimeStartsWithoutItsBlocks() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(local(ports[0], "a", ports).tombstoneTtl(Duration.ofMillis(500)));
        LegioNode b = start(local(ports[1], "b", ports).tombstoneTtl(Duration.ofMillis(500)));
        awaitMembers(2, a, b);
        LegioFiles.on(a, "docs").write("f", generated(5 * MB, 1));
        assertEquals(2, a.node().blocks().blockCount());
        a.node().crash();
        started.remove(a);
        awaitMembers(1, b);
        Thread.sleep(1000);
        LegioNode again = start(local(ports[0], "a", ports).tombstoneTtl(Duration.ofMillis(500)));
        assertEquals(0, again.node().blocks().blockCount(), "discarded: deletions it missed may be forgotten");
        awaitMembers(2, again, b);
        await("copies back", () -> again.clusterInfo().join().redundancy() == Redundancy.SAFE);
        assertEquals(2, again.node().blocks().blockCount());
        assertSameContent(generated(5 * MB, 1), 0, LegioFiles.on(again, "docs").newInputStream("f"));
    }

    @Test
    void aNodeDownLongerThanTheTombstoneLifetimeDiscardsItsBlocksButKeepsItsPersistentMaps() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(persistent(ports[0], "a", ports));
        awaitServing(a);
        fillOrders(a);
        LegioFiles.on(a, "docs").write("f", generated(10_000, 1));
        assertTrue(a.node().blocks().blockCount() > 0, "a holds blocks on disk");
        shutdown(a);
        Thread.sleep(STOPPED_PAST_TTL.toMillis());
        LegioNode again = start(persistent(ports[0], "a", ports));
        assertEquals(0, again.node().blocks().blockCount(), "discarded: deletions it missed may be forgotten");
        awaitServing(again);
        assertOrders(again);
    }

    @Test
    void aNodeWithoutBlocksDownLongerThanTheTombstoneLifetimeKeepsItsPersistentMaps() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(persistent(ports[0], "a", ports));
        awaitServing(a);
        fillOrders(a);
        assertEquals(0, a.node().blocks().blockCount());
        shutdown(a);
        Thread.sleep(STOPPED_PAST_TTL.toMillis());
        LegioNode again = start(persistent(ports[0], "a", ports));
        awaitServing(again);
        assertEquals(0, again.node().blocks().blockCount());
        assertOrders(again);
    }

    @Test
    void aWholeClusterDownLongerThanTheTombstoneLifetimeKeepsItsPersistentMaps() throws Exception {
        int[] ports = TestPorts.free(3);
        String[] names = {"a", "b", "c"};
        LegioNode[] nodes = new LegioNode[3];
        for (int i = 0; i < 3; i++) {
            nodes[i] = start(persistent(ports[i], names[i], ports));
        }
        awaitMembers(3, nodes);
        for (LegioNode n : nodes) {
            awaitServing(n);
        }
        fillOrders(nodes[0]);
        LegioFiles.on(nodes[0], "docs").write("f", generated(10_000, 1));
        long held = 0;
        for (LegioNode n : nodes) {
            held += n.node().blocks().blockCount();
        }
        assertTrue(held > 0, "the members hold blocks on disk");
        for (LegioNode n : nodes) {
            shutdown(n);
        }
        Thread.sleep(STOPPED_PAST_TTL.toMillis());
        for (int i = 0; i < 3; i++) {
            nodes[i] = start(persistent(ports[i], names[i], ports));
        }
        awaitMembers(3, nodes);
        for (LegioNode n : nodes) {
            awaitServing(n);
            assertEquals(0, n.node().blocks().blockCount(), "discarded: deletions it missed may be forgotten");
        }
        for (LegioNode n : nodes) {
            assertOrders(n);
        }
    }

    @Test
    void aFullDiskPublishesNothingAndKeepsThePreviousContent() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(local(ports[0], "a", ports).backupCount(0).fileStorageMaxBytes(14 * MB));
        LegioFiles docs = LegioFiles.on(a, "docs");
        docs.write("kept", generated(6 * MB, 1));
        IOException full = assertThrows(IOException.class, () -> docs.write("big", generated(12 * MB, 2)));
        assertTrue(full.getMessage().contains("full"), full.getMessage());
        assertFalse(docs.exists("big"));
        IOException replace = assertThrows(IOException.class, () -> docs.write("kept", generated(12 * MB, 3)));
        assertTrue(replace.getMessage().contains("full"), replace.getMessage());
        assertSameContent(generated(6 * MB, 1), 0, docs.newInputStream("kept"));
        assertEquals(2, a.node().blocks().blockCount(), "the blocks of the failed writes are gone");
        assertEquals(0, docs.sweep(Duration.ZERO), "nothing left behind");
        docs.write("small", generated(MB, 4));
        assertSameContent(generated(MB, 4), 0, docs.newInputStream("small"));
    }

    /**
     * A caller of the generation before {@link Refused} does not know that answer: its request says
     * so, and it gets a {@link Failure} with the same reason instead.
     */
    @Test
    void aRefusedWriteReachesACallerOfThePreviousGenerationAsAFailure() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(local(ports[0], "a", ports[0]).backupCount(0).fileStorageMaxBytes(MB));
        await("ready", a::isReady);
        ThreadScheduler scheduler = new ThreadScheduler();
        TcpTransport transport = new TcpTransport("127.0.0.1", ports[1], false, Duration.ofSeconds(2));
        Messenger caller = new Messenger(
                transport,
                scheduler,
                Duration.ofSeconds(5),
                new HybridClock(SystemClock.INSTANCE, Duration.ofSeconds(5)));
        caller.register(MapRequest.TYPE);
        caller.register(MapResponse.TYPE);
        caller.register(Refused.TYPE);
        caller.start();
        try {
            Address primary = new Address("127.0.0.1", ports[0]);
            String blocks = "__legio.binary:files/docs/@blocks";
            MapOperation tooBig = new MapOperation.Put(new byte[2 * MB]);

            Message previous =
                    scheduler.await(caller.request(primary, new MapRequest(blocks, new byte[] {1}, tooBig, false)));
            Failure failure = assertInstanceOf(Failure.class, previous);
            assertTrue(failure.message().startsWith("Write to " + blocks + " refused: "), failure.message());
            assertTrue(failure.message().contains("full"), failure.message());

            Message current = scheduler.await(caller.request(primary, new MapRequest(blocks, new byte[] {2}, tooBig)));
            assertTrue(assertInstanceOf(Refused.class, current).reason().contains("full"));
        } finally {
            transport.close();
            scheduler.close();
        }
    }

    @Test
    void damagedBlocksAreReadFromAnotherCopyAndRepaired() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(local(ports[0], "a", ports).antiEntropyInterval(Duration.ofMillis(300)));
        LegioNode b = start(local(ports[1], "b", ports).antiEntropyInterval(Duration.ofMillis(300)));
        awaitMembers(2, a, b);
        await("copies ready", () -> a.clusterInfo().join().redundancy() == Redundancy.SAFE);
        LegioFiles.on(a, "docs").write("f", generated(14 * MB, 1));
        Path blocks = tmp.resolve("a").resolve("blocks");
        List<Path> files;
        try (Stream<Path> walk = Files.walk(blocks)) {
            files = walk.filter(Files::isRegularFile)
                    .filter(p -> p.getParent().getFileName().toString().matches("\\d+"))
                    .toList();
        }
        assertEquals(4, files.size());
        for (Path file : files) {
            try (RandomAccessFile raw = new RandomAccessFile(file.toFile(), "rw")) {
                raw.seek(raw.length() / 2);
                int v = raw.read();
                raw.seek(raw.length() / 2);
                raw.write(v ^ 0x40);
            }
        }
        // Read from both nodes: a's primaries fall back on b's copies, b's primaries are sound.
        assertSameContent(generated(14 * MB, 1), 0, LegioFiles.on(a, "docs").newInputStream("f"));
        assertSameContent(generated(14 * MB, 1), 0, LegioFiles.on(b, "docs").newInputStream("f"));
        // Reads found a's damaged primaries, the scrub finds the damaged backups nobody read; the
        // comparison of copies restores them all.
        await("a holds 4 sound blocks again", () -> blocksReadable(a, files));
        assertEquals(4, a.node().damagedBlocks(), "each damaged block reported once");
        assertSameContent(generated(14 * MB, 1), 0, LegioFiles.on(a, "docs").newInputStream("f"));
        assertEquals(4, a.node().damagedBlocks(), "the copies back on a are sound");
        try (Stream<Path> corrupt = Files.list(blocks.resolve("corrupt"))) {
            assertEquals(4, corrupt.count(), "set aside for inspection");
        }
    }

    /** Every damaged block was found and replaced by a sound copy. */
    private static boolean blocksReadable(LegioNode node, List<Path> files) {
        if (node.node().blocks().blockCount() != files.size()) {
            return false;
        }
        for (Path file : files) {
            if (!Files.isRegularFile(file)) {
                return false;
            }
        }
        return node.node().damagedBlocks() == files.size();
    }

    @Test
    void movingADirectoryRewritesNoBlockAndTheSweepFreesWhatADeadWriterLeft() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(local(ports[0], "a", ports).backupCount(0));
        LegioFiles docs = LegioFiles.on(a, "docs");
        docs.createDirectories("from/sub");
        docs.write("from/sub/f", generated(9 * MB, 1));
        docs.createDirectory("to");
        Map<Path, FileTime> before = blockFiles(tmp.resolve("a").resolve("blocks"));
        assertEquals(3, before.size());
        docs.move("from", "to/moved");
        assertEquals(before, blockFiles(tmp.resolve("a").resolve("blocks")), "same block files, untouched");
        assertSameContent(generated(9 * MB, 1), 0, docs.newInputStream("to/moved/sub/f"));

        // A writer that dies after two blocks: its blocks are on disk, nothing is published.
        OutputStream dead = docs.newOutputStream("to/never");
        generated(9 * MB, 2).transferTo(dead);
        long used = a.node().blocks().usedBytes();
        assertEquals(5, a.node().blocks().blockCount());
        assertEquals(1, docs.sweep(Duration.ZERO));
        assertEquals(3, a.node().blocks().blockCount());
        assertTrue(a.node().blocks().usedBytes() < used - 8 * MB, "the space is back");
        assertFalse(docs.exists("to/never"));
    }

    private static Map<Path, FileTime> blockFiles(Path dir) throws IOException {
        Map<Path, FileTime> times = new HashMap<>();
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                if (p.getParent().getFileName().toString().matches("\\d+")) {
                    times.put(p, Files.getLastModifiedTime(p));
                }
            }
        }
        return times;
    }

    /**
     * Writes and reads back, byte for byte, more file bytes than the heap can hold, in a plain and in
     * an encrypted tree, on one node with blocks on disk.
     */
    @Test
    void filesLargerThanTheHeapGoThrough() throws Exception {
        long heap = Runtime.getRuntime().maxMemory();
        long total = heap + 64L * MB;
        int fileSize = 64 * MB;
        int count = (int) ((total + fileSize - 1) / fileSize);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        new SplittableRandom(5).nextBytes(key);
        new SplittableRandom(6).nextBytes(hmac);
        int[] ports = TestPorts.free(1);
        LegioNode a = start(local(ports[0], "a", ports)
                .backupCount(0)
                .keyProvider(KeyProvider.builder()
                        .key("k", key)
                        .current("k")
                        .hmacKey(hmac)
                        .build())
                .storagePolicy("vault", FileTreeConfig.builder().encrypted(true).build()));
        for (String tree : List.of("docs", "vault")) {
            LegioFiles files = LegioFiles.on(a, tree);
            long start = System.nanoTime();
            for (int i = 0; i < count; i++) {
                files.write("f" + i, generated(fileSize, i));
            }
            double writeSeconds = (System.nanoTime() - start) / 1e9;
            long heapAfterWrite = usedHeap();
            start = System.nanoTime();
            for (int i = 0; i < count; i++) {
                assertSameContent(generated(fileSize, i), 0, files.newInputStream("f" + i));
            }
            double readSeconds = (System.nanoTime() - start) / 1e9;
            long bytes = (long) count * fileSize;
            LOG.log(
                    System.Logger.Level.INFO,
                    String.format(
                            "%s: %d MiB written in %.1f s (%.0f MiB/s), read in %.1f s (%.0f MiB/s); heap %d MiB of"
                                    + " %d MiB after the writes, %d MiB of blocks on disk",
                            tree,
                            bytes / MB,
                            writeSeconds,
                            bytes / MB / writeSeconds,
                            readSeconds,
                            bytes / MB / readSeconds,
                            heapAfterWrite / MB,
                            heap / MB,
                            a.node().blocks().usedBytes() / MB));
            assertTrue(heapAfterWrite < heap / 2, "the blocks are not on the heap: " + heapAfterWrite / MB + " MiB");
            for (int i = 0; i < count; i++) {
                files.delete("f" + i);
            }
        }
        assertEquals(0, a.node().blocks().blockCount());
    }

    private static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        System.gc();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    // --- helpers ------------------------------------------------------------------------------

    private LegioNode[] startDiskCluster(int[] ports) {
        LegioNode[] nodes = new LegioNode[ports.length];
        for (int i = 0; i < nodes.length; i++) {
            nodes[i] = start(local(ports[i], "node-" + i, ports)
                    .persistentMaps("*")
                    .persistenceSync(LegioConfig.PersistenceSync.ALWAYS));
        }
        awaitMembers(nodes.length, nodes);
        for (LegioNode node : nodes) {
            awaitServing(node);
        }
        await("copies ready", () -> nodes[0].clusterInfo().join().redundancy() == Redundancy.SAFE);
        return nodes;
    }

    private LegioNode start(int port, String name, int... seedPorts) {
        return start(local(port, name, seedPorts));
    }

    private LegioNode start(LegioConfig.Builder builder) {
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    /** {@link #local} with the persistent map {@code orders} and a short tombstone lifetime. */
    private LegioConfig.Builder persistent(int port, String name, int... seedPorts) {
        return local(port, name, seedPorts)
                .persistentMaps("orders")
                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                .tombstoneTtl(SHORT_TTL);
    }

    private void shutdown(LegioNode legio) {
        started.remove(legio);
        legio.shutdown();
    }

    private static void fillOrders(LegioNode legio) {
        Map<Integer, String> orders = legio.memberMap("orders");
        for (int i = 0; i < ORDERS; i++) {
            orders.put(i, "v" + i);
        }
    }

    private static void assertOrders(LegioNode legio) {
        Map<Integer, String> orders = legio.memberMap("orders");
        assertEquals(ORDERS, orders.size(), "entries of the persistent map after the restart");
        for (int i = 0; i < ORDERS; i++) {
            assertEquals("v" + i, orders.get(i));
        }
    }

    private static void awaitServing(LegioNode legio) {
        await(
                "persistent maps served",
                () -> legio.isReady() && legio.persistence().phase() == PersistenceInfo.Phase.SERVING);
    }

    /** A node of the cluster with its data directory {@code <tmp>/<name>} and its blocks on disk. */
    private LegioConfig.Builder local(int port, String name, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .dataDir(tmp.resolve(name))
                .fileStorage(LegioConfig.FileStorage.DISK)
                .fileStorageScrubRate(64L * MB)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return builder;
    }

    /** {@code size} pseudo-random bytes from {@code seed}, produced as read: never all in memory. */
    private static InputStream generated(long size, long seed) {
        return new InputStream() {
            private final SplittableRandom random = new SplittableRandom(seed);
            private long left = size;
            private long word;
            private int inWord;

            private int next() {
                if (inWord == 0) {
                    word = random.nextLong();
                    inWord = 8;
                }
                inWord--;
                int b = (int) (word & 0xff);
                word >>>= 8;
                return b;
            }

            @Override
            public int read() {
                if (left == 0) {
                    return -1;
                }
                left--;
                return next();
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (left == 0) {
                    return -1;
                }
                int n = (int) Math.min(len, left);
                for (int i = 0; i < n; i++) {
                    b[off + i] = (byte) next();
                }
                left -= n;
                return n;
            }
        };
    }

    /** Checks that {@code actual} gives what {@code expected} gives after its first {@code skip} bytes. */
    private static void assertSameContent(InputStream expected, long skip, InputStream actual) throws IOException {
        try (expected;
                actual) {
            expected.skipNBytes(skip);
            byte[] e = new byte[256 * 1024];
            byte[] a = new byte[256 * 1024];
            long offset = skip;
            while (true) {
                int n = expected.readNBytes(e, 0, e.length);
                int m = actual.readNBytes(a, 0, n == 0 ? 1 : n);
                if (n == 0) {
                    assertEquals(0, m, "longer than expected, from byte " + offset);
                    return;
                }
                assertEquals(n, m, "shorter than expected, at byte " + offset);
                if (!java.util.Arrays.equals(e, 0, n, a, 0, n)) {
                    fail("different bytes between " + offset + " and " + (offset + n));
                }
                offset += n;
            }
        }
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
