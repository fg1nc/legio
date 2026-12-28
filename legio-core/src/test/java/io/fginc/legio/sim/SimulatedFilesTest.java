package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.files.api.FileTreeConfig;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.data.BlockCopies;
import io.fginc.legio.internal.store.MemoryBlockStore;
import io.fginc.legio.spi.KeyProvider;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Files on simulated nodes, over many seeds ({@link Seeds}): blocks survive the crash of the node
 * that wrote them, a reader opened before a rewrite keeps reading what it opened, and directories
 * written and moved by several nodes at once, one of which dies, keep every name exactly once.
 */
class SimulatedFilesTest {

    /** Two blocks of 4 MiB and a bit: enough to spread a file over partitions, small enough for 200 seeds. */
    private static final int SIZE = 2 * 4 * 1024 * 1024 + 1000;

    private static Simulation.Builder files(Simulation.Builder sim) {
        return sim.nodes(c -> c.service(LegioFiles.SERVICE));
    }

    @Test
    void aSeedReplaysTheSameRun() {
        long first = Seeds.runOne(7, SimulatedFilesTest::files, SimulatedFilesTest::crashDuringReads);
        long again = Seeds.runOne(7, SimulatedFilesTest::files, SimulatedFilesTest::crashDuringReads);
        assertEquals(first, again, "same seed, same steps");
    }

    @Test
    void filesSurviveTheWritersCrashAndReadersKeepTheirContent() {
        Seeds.check(SimulatedFilesTest::files, SimulatedFilesTest::crashDuringReads);
    }

    private static void crashDuringReads(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        try {
            LegioFiles onA = a.files("docs");
            onA.write("f", uniform(1));
            InputStream pinned = b.files("docs").newInputStream("f");
            assertEquals(1, pinned.read());

            onA.write("f", uniform(2));
            a.crash();
            // Asked before the crash is detected: waits for the dead member's removal, then reads.
            assertEquals(2, readUniform(c.files("docs").newInputStream("f")));
            sim.awaitMembers(2, b, c);
            byte[] rest = pinned.readAllBytes();
            pinned.close();
            assertEquals(SIZE - 1, rest.length);
            assertTrue(Arrays.equals(rest, filled(rest.length, 1)), "the pinned reader saw only the first content");
            assertEquals(List.of("f"), b.files("docs").list(""));
            assertEquals(2, readUniform(b.files("docs").newInputStream("f")));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void everyConfirmedUploadSurvivesACrashAmongThem() {
        Seeds.check(SimulatedFilesTest::files, SimulatedFilesTest::crashAmongUploads);
    }

    /** One node uploads while another dies at a moment the seed picks: what was confirmed is read whole. */
    private static void crashAmongUploads(Simulation sim) throws Exception {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        List<Integer> confirmed = Collections.synchronizedList(new ArrayList<>());
        boolean[] done = {false};
        a.run("uploads", () -> {
            for (int i = 0; i < 30; i++) {
                try {
                    a.files("docs").write("f" + i, small(i));
                    confirmed.add(i);
                } catch (IOException | RuntimeException refused) {
                    // not confirmed: nothing is promised
                }
            }
            done[0] = true;
        });
        sim.await("some uploads", () -> confirmed.size() >= 3, Duration.ofMinutes(1));
        b.crash();
        sim.await("the uploads end", () -> done[0], Duration.ofMinutes(5));
        sim.awaitMembers(2, a, c);
        for (int i : confirmed) {
            assertTrue(
                    Arrays.equals(
                            small(i).readAllBytes(),
                            c.files("docs").newInputStream("f" + i).readAllBytes()),
                    "f" + i + " was confirmed");
        }
        assertTrue(confirmed.contains(29), "uploads pass again once the crash is seen");
        sim.runFor(BlockCopies.PERIOD.multipliedBy(3)); // the count sees the members as they are now
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        assertEquals(a.node().blocks().blockCount(), c.node().blocks().blockCount(), "SAFE: both hold every block");
    }

    @Test
    void concurrentCreatesAndMovesKeepEveryNameOnceThroughACrash() {
        Seeds.check(SimulatedFilesTest::files, SimulatedFilesTest::createsAndMovesDuringACrash);
    }

    @Test
    void theSameInAnEncryptedTree() {
        Seeds.check(SimulatedFilesTest::encryptedDocs, SimulatedFilesTest::createsAndMovesDuringACrash);
    }

    /** Every node encrypts the tree {@code docs}: names and paths are sealed values under HMAC keys. */
    private static Simulation.Builder encryptedDocs(Simulation.Builder sim) {
        java.util.Random random = new java.util.Random(47);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        return sim.nodes(c -> c.service(LegioFiles.SERVICE)
                .keyProvider(keys)
                .storagePolicy("docs", FileTreeConfig.builder().encrypted(true).build()));
    }

    /**
     * Six writers (two per node) create files in one directory while four movers carry four
     * non-empty directories between two parents, back and forth; a node dies in the middle, with its
     * tasks. The survivors' files are all listed, each moved directory is in exactly one place with
     * its file, every listed name resolves; after the sweep, no move, mark, closed directory or
     * unreachable node is left.
     */
    private static void createsAndMovesDuringACrash(Simulation sim) throws Exception {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        LegioFiles onB = b.files("docs");
        onB.createDirectory("inbox");
        onB.createDirectory("left");
        onB.createDirectory("right");
        for (int p = 0; p < 4; p++) {
            onB.createDirectory("left/p" + p);
            onB.write("left/p" + p + "/data", small(p));
        }
        List<String> written = Collections.synchronizedList(new ArrayList<>());
        List<String> failures = Collections.synchronizedList(new ArrayList<>());
        int[] survivorsDone = {0};
        for (SimNode n : List.of(a, b, c)) {
            for (int w = 0; w < 2; w++) {
                String prefix = "inbox/" + n.host() + "-" + w + "-";
                n.run("writer " + prefix, () -> {
                    try {
                        for (int i = 0; i < 6; i++) {
                            n.files("docs").write(prefix + i, small(i));
                            written.add(prefix.substring("inbox/".length()) + i);
                        }
                    } catch (IOException | RuntimeException e) {
                        failures.add(n + " writer: " + e);
                    } finally {
                        if (n != a) {
                            survivorsDone[0]++;
                        }
                    }
                });
            }
        }
        for (int p = 0; p < 4; p++) {
            SimNode mover = p % 2 == 0 ? a : c;
            String name = "p" + p;
            mover.run("mover " + name, () -> {
                try {
                    for (int k = 0; k < 4; k++) {
                        LegioFiles files = mover.files("docs");
                        String from = files.exists("left/" + name) ? "left/" : "right/";
                        String to = from.equals("left/") ? "right/" : "left/";
                        files.move(from + name, to + name);
                    }
                } catch (IOException | RuntimeException e) {
                    failures.add(mover + " mover " + name + ": " + e);
                } finally {
                    if (mover != a) {
                        survivorsDone[0]++;
                    }
                }
            });
        }
        sim.runFor(Duration.ofMillis(1 + sim.seed() % 30));
        a.crash();
        sim.await("the survivors' tasks end", () -> survivorsDone[0] == 4 + 2, Duration.ofMinutes(5));
        sim.awaitMembers(2, b, c);
        assertTrue(
                failures.stream().allMatch(f -> f.startsWith(a.host())),
                "only the dead node's tasks fail: " + failures);

        List<String> inbox = onB.list("inbox");
        for (String name : written) {
            assertTrue(inbox.contains(name), name + " is listed");
        }
        for (String name : inbox) {
            assertTrue(onB.exists("inbox/" + name), name + " resolves");
        }
        for (int p = 0; p < 4; p++) {
            String name = "p" + p;
            boolean left = onB.exists("left/" + name);
            assertTrue(left != onB.exists("right/" + name), name + " is in exactly one place");
            String at = (left ? "left/" : "right/") + name;
            assertEquals(List.of("data"), c.files("docs").list(at));
            assertTrue(Arrays.equals(
                    small(p).readAllBytes(), onB.newInputStream(at + "/data").readAllBytes()));
        }

        sim.runFor(Duration.ofMinutes(11));
        onB.sweep();
        assertEquals(0, b.map("__legio.binary:files/docs/moves").size(), "no move left");
        long[] reachable = {0, 0}; // nodes, files
        walk(onB, "", reachable);
        assertEquals(reachable[0], b.map("__legio.binary:files/docs/meta").size(), "every node is reachable");
        assertEquals(reachable[1], b.map("__legio.binary:files/docs/contents").size(), "a content per file");
    }

    @Test
    void aRestartedNodeBringsBackItsBlocksAndLostOnesAreRepaired() {
        Seeds.check(s -> files(s).persistentBlocks(), SimulatedFilesTest::restartWithBlocks);
    }

    /**
     * Three nodes keep their blocks across restarts. Writers on every node write files while the
     * first node crashes and restarts with its blocks; then two of its blocks are lost, as on a
     * failing disk. Every published file reads back right from every node, and once the copies
     * settle and the sweep ran, each live block is held exactly twice, nothing else. Files of the
     * same content share their block.
     */
    private static void restartWithBlocks(Simulation sim) throws Exception {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        List<String> written = Collections.synchronizedList(new ArrayList<>());
        int[] done = {0};
        for (SimNode n : List.of(b, c)) {
            n.run("writer " + n.host(), () -> {
                try {
                    for (int i = 0; i < 8; i++) {
                        String name = n.host() + "-" + i;
                        n.files("docs").write(name, small(i));
                        written.add(name);
                    }
                } catch (IOException | RuntimeException e) {
                    throw new IllegalStateException(n + " writer failed", e);
                } finally {
                    done[0]++;
                }
            });
        }
        SimNode onA = a;
        a.run("writer " + a.host(), () -> {
            try {
                for (int i = 0; i < 8; i++) {
                    String name = onA.host() + "-" + i;
                    onA.files("docs").write(name, small(i));
                    written.add(name);
                }
            } catch (IOException | RuntimeException e) {
                // dies with its node
            }
        });
        sim.runFor(Duration.ofMillis(1 + sim.seed() % 20));
        a.crash();
        sim.runFor(Duration.ofMillis(sim.seed() % 3000));
        SimNode again = sim.start(a.host());
        sim.await("the writers end", () -> done[0] == 2, Duration.ofMinutes(5));
        sim.awaitMembers(3, again, b, c);

        MemoryBlockStore disk = sim.blocks(a.host());
        List<String> held = new ArrayList<>();
        for (int p = 0; p < 271; p++) {
            int partition = p;
            disk.headers(p, (id, header) -> held.add(partition + "/" + id));
        }
        Collections.sort(held);
        java.util.SplittableRandom pick = new java.util.SplittableRandom(sim.seed());
        for (int k = 0; k < 2 && !held.isEmpty(); k++) {
            String lost = held.remove(pick.nextInt(held.size()));
            int slash = lost.indexOf('/');
            disk.delete(Integer.parseInt(lost.substring(0, slash)), lost.substring(slash + 1));
        }

        for (SimNode n : List.of(again, b, c)) {
            for (String name : written) {
                int i = Integer.parseInt(name.substring(name.lastIndexOf('-') + 1));
                assertTrue(
                        Arrays.equals(
                                small(i).readAllBytes(),
                                n.files("docs").newInputStream(name).readAllBytes()),
                        name + " read on " + n);
            }
        }
        // Every task ended: what a dead writer left is stale after a short delay.
        sim.runFor(Duration.ofSeconds(3));
        b.files("docs").sweep(Duration.ofSeconds(2));
        sim.runFor(Duration.ofSeconds(35)); // a comparison of copies, every 30 s
        int files = b.files("docs").list("").size();
        assertTrue(files >= written.size(), files + " files, " + written.size() + " written");
        assertEquals(files, b.map("__legio.binary:files/docs/contents").size(), "a content per file");
        long distinct = b.files("docs").list("").stream()
                .map(name -> name.substring(name.lastIndexOf('-') + 1))
                .distinct()
                .count();
        long blocks = 0;
        for (SimNode n : List.of(again, b, c)) {
            blocks += sim.blocks(n.host()).blockCount();
        }
        assertEquals(2L * distinct, blocks, "each distinct block twice, and nothing else");
    }

    @Test
    void sharedBlocksSurviveConcurrentWritersDeletesAndACrash() {
        Seeds.check(SimulatedFilesTest::files, SimulatedFilesTest::sharedBlocksDuringACrash);
    }

    /**
     * Writers on three nodes write, rewrite and delete files that share most of their bytes: a
     * 4 MiB block drawn from two values, then a short tail of their own. One node dies in the
     * middle, with its writer. Every file left reads back right; after the sweep, each distinct
     * block of the files left is stored once (with its backup), each has one ref and each block of
     * each file one manifest entry: no block was lost under a reader, none leaked.
     */
    private static void sharedBlocksDuringACrash(Simulation sim) throws Exception {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        List<String> failures = Collections.synchronizedList(new ArrayList<>());
        int[] survivorsDone = {0};
        for (SimNode n : List.of(a, b, c)) {
            n.run("writer " + n.host(), () -> {
                try {
                    LegioFiles files = n.files("docs");
                    for (int k = 0; k < 6; k++) {
                        files.write(n.host() + "-" + (k % 3), shared(k % 2, n.host() + " " + k));
                        if (k == 4) {
                            files.delete(n.host() + "-0");
                        }
                    }
                } catch (IOException | RuntimeException e) {
                    failures.add(n + " writer: " + e);
                } finally {
                    if (n != a) {
                        survivorsDone[0]++;
                    }
                }
            });
        }
        sim.runFor(Duration.ofMillis(1 + sim.seed() % 40));
        a.crash();
        sim.await("the survivors' writers end", () -> survivorsDone[0] == 2, Duration.ofMinutes(5));
        sim.awaitMembers(2, b, c);
        assertTrue(failures.stream().allMatch(f -> f.startsWith(a.host())), "only the dead writer fails: " + failures);

        LegioFiles onB = b.files("docs");
        List<String> names = onB.list("");
        java.util.Set<String> distinct = new java.util.HashSet<>();
        long fileBlocks = 0;
        for (String name : names) {
            byte[] read = c.files("docs").newInputStream(name).readAllBytes();
            String tail = new String(read, SHARED, read.length - SHARED, java.nio.charset.StandardCharsets.UTF_8);
            int k = Integer.parseInt(tail.substring(tail.lastIndexOf(' ') + 1));
            assertTrue(Arrays.equals(shared(k % 2, tail).readAllBytes(), read), name + " reads back right");
            distinct.add(java.util.HexFormat.of()
                    .formatHex(
                            java.security.MessageDigest.getInstance("SHA-256").digest(Arrays.copyOf(read, SHARED))));
            distinct.add(tail);
            fileBlocks += 2;
        }

        sim.runFor(Duration.ofSeconds(3));
        onB.sweep(Duration.ofSeconds(2));
        assertEquals(names.size(), b.map("__legio.binary:files/docs/contents").size(), "a content per file");
        assertEquals(
                fileBlocks,
                b.map("__legio.binary:files/docs/manifests").size(),
                "a manifest entry per block of a file");
        assertEquals(distinct.size(), b.map("__legio.binary:files/docs/refs").size(), "a ref per distinct block");
        assertEquals(
                distinct.size(), b.map("__legio.binary:files/docs/@blocks").size(), "each distinct block stored once");
    }

    /** One block (a whole 4 MiB block) of {@code value}, then {@code tail}. */
    private static InputStream shared(int value, String tail) {
        byte[] t = tail.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] all = Arrays.copyOf(filled(SHARED, value), SHARED + t.length);
        System.arraycopy(t, 0, all, SHARED, t.length);
        return new ByteArrayInputStream(all);
    }

    /** The size of one block. */
    private static final int SHARED = 4 * 1024 * 1024;

    /** Counts the nodes and files below {@code dir}, checking that each takes a new file (none is left closed). */
    private static void walk(LegioFiles files, String dir, long[] counts) throws IOException {
        String probe = dir + "probe";
        files.write(probe, small(0));
        files.delete(probe);
        for (String name : files.list(dir)) {
            String path = dir + name;
            counts[0]++;
            if (files.attributes(path).isDirectory()) {
                walk(files, path + "/", counts);
            } else {
                counts[1]++;
            }
        }
    }

    private static InputStream small(int value) {
        return new ByteArrayInputStream(("file " + value).getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static InputStream uniform(int value) {
        return new ByteArrayInputStream(filled(SIZE, value));
    }

    private static byte[] filled(int size, int value) {
        byte[] b = new byte[size];
        Arrays.fill(b, (byte) value);
        return b;
    }

    private static int readUniform(InputStream in) throws IOException {
        try (in) {
            byte[] all = in.readAllBytes();
            assertEquals(SIZE, all.length);
            assertTrue(Arrays.equals(all, filled(SIZE, all[0])), "one content, not a mix");
            return all[0];
        }
    }
}
