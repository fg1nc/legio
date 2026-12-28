package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Files on real nodes on 127.0.0.1, with 4 MiB blocks; contents are generated and checked as streams. */
class LegioFilesTest {

    private static final int MB = 1024 * 1024;

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "files-" + UUID.randomUUID();

    @TempDir
    Path tmp;

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aSingleNodeWritesAndReadsALargeFileAsAStream() throws IOException {
        LegioNode a = start(TestPorts.free(1));
        LegioFiles docs = LegioFiles.on(a, "docs");
        assertSame(docs, LegioFiles.on(a, "docs"));

        try (OutputStream out = docs.newOutputStream("big.bin")) {
            generated(20 * MB + 123, 1).transferTo(out);
        }
        assertEquals(20 * MB + 123, docs.size("big.bin"));
        assertSameContent(generated(20 * MB + 123, 1), docs.newInputStream("big.bin"));
        BasicFileAttributes attrs = docs.attributes("big.bin");
        assertTrue(attrs.isRegularFile());
        assertFalse(attrs.creationTime()
                .toInstant()
                .isAfter(attrs.lastModifiedTime().toInstant()));
        assertEquals(6, a.memberMap(blocks("docs")).size(), "20 MiB + 123 bytes = 6 blocks of 4 MiB");

        assertEquals(5 * MB, docs.write("big.bin", generated(5 * MB, 2)));
        assertSameContent(generated(5 * MB, 2), docs.newInputStream("big.bin"));
        assertEquals(2, a.memberMap(blocks("docs")).size(), "the replaced content's blocks are gone");
        docs.delete("big.bin");
        assertEquals(0, a.memberMap(blocks("docs")).size());
        assertFalse(docs.exists("big.bin"));
    }

    @Test
    void threeNodesShareFilesAndKeepThemWhenTheWriterCrashes() throws IOException {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);

        LegioFiles onA = LegioFiles.on(a, "docs");
        onA.createDirectories("reports/2026");
        assertEquals(22 * MB, onA.write("reports/2026/q4.bin", generated(22 * MB, 3)));
        onA.write("reports/2026/small.txt", stream("hello"));

        LegioFiles onB = LegioFiles.on(b, "docs");
        assertSameContent(generated(22 * MB, 3), onB.newInputStream("reports/2026/q4.bin"));
        assertEquals(List.of("q4.bin", "small.txt"), onB.list("reports/2026"));

        a.node().crash();
        LegioFiles onC = LegioFiles.on(c, "docs");
        // Asked before the crash is detected: waits for the dead member's removal, then reads every block.
        assertSameContent(generated(22 * MB, 3), onC.newInputStream("reports/2026/q4.bin"));
        awaitMembers(2, b, c);
        assertSameContent(generated(22 * MB, 3), onC.newInputStream("reports/2026/q4.bin"));
        assertEquals(
                "hello",
                new String(onC.newInputStream("reports/2026/small.txt").readAllBytes(), StandardCharsets.UTF_8));

        onC.move("reports/2026/q4.bin", "reports/q4.bin");
        assertEquals(List.of("2026", "q4.bin"), onB.list("reports"));
        assertSameContent(generated(22 * MB, 3), onB.newInputStream("reports/q4.bin"));
        assertThrows(DirectoryNotEmptyException.class, () -> onB.delete("reports/2026"));
        onB.delete("reports/2026/small.txt");
        onB.delete("reports/2026");
        assertThrows(NoSuchFileException.class, () -> onC.delete("reports/2026"));
        assertEquals(List.of("q4.bin"), onC.list("reports"));
        assertEquals(0, onC.sweep(), "a normal life leaves nothing to sweep");
    }

    @Test
    void readersDuringRewritesSeeTheOldOrTheNewContentNeverAMix() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        int size = 9 * MB; // 3 blocks
        LegioFiles.on(a, "docs").write("f", uniform(size, 0));

        AtomicBoolean writing = new AtomicBoolean(true);
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<Integer> writer = pool.submit(() -> {
                int version = 0;
                try {
                    while (version < 12) {
                        version++;
                        LegioFiles.on(a, "docs").write("f", uniform(size, version));
                    }
                } finally {
                    writing.set(false);
                }
                return version;
            });
            List<Future<List<Integer>>> readers = new ArrayList<>();
            for (LegioNode node : List.of(b, c)) {
                readers.add(pool.submit(() -> {
                    List<Integer> seen = new ArrayList<>();
                    while (writing.get()) {
                        seen.add(readUniform(LegioFiles.on(node, "docs").newInputStream("f"), size));
                    }
                    return seen;
                }));
            }
            assertEquals(12, writer.get());
            int reads = 0;
            for (Future<List<Integer>> r : readers) {
                List<Integer> seen = r.get();
                reads += seen.size();
                for (int i = 1; i < seen.size(); i++) {
                    assertTrue(seen.get(i) >= seen.get(i - 1), "a reader never goes back in time: " + seen);
                }
            }
            assertTrue(reads > 0, "readers read while the file was rewritten");
        } finally {
            pool.shutdownNow();
        }
        assertEquals(12, readUniform(LegioFiles.on(c, "docs").newInputStream("f"), size));
        // two full blocks of the same bytes are stored once: one 4 MiB block and the 1 MiB tail
        assertEquals(2, a.memberMap(blocks("docs")).size(), "only the last content's blocks are left");

        // A reader opened before a rewrite and a delete keeps reading what it opened.
        InputStream pinned = LegioFiles.on(b, "docs").newInputStream("f");
        assertEquals(12, pinned.read());
        LegioFiles.on(a, "docs").write("f", uniform(size, 13));
        assertEquals(13, readUniform(LegioFiles.on(c, "docs").newInputStream("f"), size));
        LegioFiles.on(a, "docs").delete("f");
        byte[] rest = pinned.readAllBytes();
        pinned.close();
        assertEquals(size - 1, rest.length);
        for (byte x : rest) {
            assertEquals(12, x);
        }
        assertEquals(0, a.memberMap(blocks("docs")).size(), "its last reader removed the old content");
    }

    @Test
    void aNonEmptyDirectoryMovesAtomicallyWhileOtherNodesListIt() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        LegioFiles onA = LegioFiles.on(a, "docs");
        onA.createDirectories("project/sub");
        onA.createDirectory("archive");
        for (int i = 0; i < 50; i++) {
            onA.write("project/f" + i, stream("file " + i));
        }
        for (int i = 0; i < 10; i++) {
            onA.write("project/sub/g" + i, stream("sub " + i));
        }
        Path project = onA.path("project");
        Path archived = onA.path("archive/project");

        AtomicBoolean moving = new AtomicBoolean(true);
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<?> mover = pool.submit(() -> {
                try {
                    for (int i = 0; i < 20; i++) {
                        Files.move(project, archived, StandardCopyOption.ATOMIC_MOVE);
                        Files.move(archived, project, StandardCopyOption.ATOMIC_MOVE);
                    }
                } finally {
                    moving.set(false);
                }
                return null;
            });
            List<Future<Integer>> listers = new ArrayList<>();
            for (LegioNode node : List.of(b, c)) {
                listers.add(pool.submit(() -> {
                    int complete = 0;
                    while (moving.get()) {
                        for (String at : List.of("project", "archive/project")) {
                            try {
                                List<String> names = LegioFiles.on(node, "docs").list(at);
                                assertEquals(51, names.size(), "the whole directory or nothing: " + names);
                                complete++;
                            } catch (NoSuchFileException elsewhere) {
                                // moved away between the two listings
                            }
                        }
                    }
                    return complete;
                }));
            }
            mover.get();
            for (Future<Integer> lister : listers) {
                assertTrue(lister.get() > 0, "listings ran during the moves");
            }
        } finally {
            pool.shutdownNow();
        }
        LegioFiles onC = LegioFiles.on(c, "docs");
        assertFalse(onC.exists("archive/project"));
        assertEquals(List.of("g" + 0, "g1", "g2", "g3", "g4", "g5", "g6", "g7", "g8", "g9"), onC.list("project/sub"));
        assertEquals("file 42", new String(onC.newInputStream("project/f42").readAllBytes(), StandardCharsets.UTF_8));
        try (Stream<Path> walk = Files.walk(LegioFiles.on(c, "docs").path(""))) {
            assertEquals(1 + 2 + 50 + 1 + 10, walk.count(), "root, archive, project, 50 files, sub, 10 files");
        }
        assertEquals(0, a.memberMap("__legio.binary:files/docs/moves").size(), "every move cleared its record");
    }

    @Test
    void writersOnThreeNodesInOneDirectoryLoseNoName() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        LegioFiles.on(a, "docs").createDirectory("shared");
        for (int i = 0; i < 40; i++) {
            LegioFiles.on(a, "docs").write("shared/old-" + i, stream("old"));
        }
        List<String> expected = new CopyOnWriteArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(13);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (LegioNode node : List.of(a, b, c)) {
                for (int t = 0; t < 4; t++) {
                    String prefix = node.localMember().address() + "-" + t + "-";
                    tasks.add(pool.submit(() -> {
                        LegioFiles files = LegioFiles.on(node, "docs");
                        for (int i = 0; i < 25; i++) {
                            files.write("shared/" + prefix + "f" + i, stream("x"));
                            expected.add(prefix + "f" + i);
                            if (i % 5 == 0) {
                                files.createDirectory("shared/" + prefix + "d" + i);
                                expected.add(prefix + "d" + i);
                            }
                        }
                        return null;
                    }));
                }
            }
            tasks.add(pool.submit(() -> {
                for (int i = 0; i < 40; i++) {
                    LegioFiles.on(c, "docs").delete("shared/old-" + i);
                }
                return null;
            }));
            for (Future<?> task : tasks) {
                task.get();
            }
        } finally {
            pool.shutdownNow();
        }
        List<String> sorted = new ArrayList<>(expected);
        sorted.sort(null);
        assertEquals(3 * 4 * (25 + 5), sorted.size());
        assertEquals(sorted, LegioFiles.on(b, "docs").list("shared"), "every name created, none deleted, once each");
    }

    @Test
    void twoDirectoriesMovedIntoEachOtherAtOnceNeverDisappear() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        LegioFiles.on(a, "docs").createDirectory("x");
        LegioFiles.on(a, "docs").createDirectory("y");
        LegioFiles.on(a, "docs").write("x/fx", stream("x"));
        LegioFiles.on(a, "docs").write("y/fy", stream("y"));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<Integer>> movers = new ArrayList<>();
            for (LegioNode node : List.of(a, b)) {
                String me = node == a ? "x" : "y";
                String other = node == a ? "y" : "x";
                movers.add(pool.submit(() -> {
                    LegioFiles files = LegioFiles.on(node, "docs");
                    int done = 0;
                    for (int i = 0; i < 40; i++) {
                        try {
                            files.move(me, other + "/" + me);
                            files.move(other + "/" + me, me);
                            done++;
                        } catch (java.nio.file.FileSystemException refused) {
                            // the other directory was moved first, possibly under this one
                            restore(files);
                        }
                    }
                    return done;
                }));
            }
            for (Future<Integer> mover : movers) {
                mover.get();
            }
        } finally {
            pool.shutdownNow();
        }
        LegioFiles files = LegioFiles.on(b, "docs");
        restore(files);
        assertEquals(List.of("x", "y"), files.list(""));
        assertEquals(List.of("fx"), files.list("x"));
        assertEquals(List.of("fy"), files.list("y"));
    }

    /** Brings x and y back to the root, wherever the movers left them. */
    private static void restore(LegioFiles files) throws IOException {
        for (String[] nested : new String[][] {{"y/x", "x"}, {"x/y", "y"}}) {
            try {
                files.move(nested[0], nested[1]);
            } catch (NoSuchFileException | FileAlreadyExistsException notThere) {
                // already at the root
            }
        }
    }

    @Test
    void javaNioFilesWorkOnLegioUris() throws IOException {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);

        Path local = tmp.resolve("a.pdf");
        try (OutputStream out = Files.newOutputStream(local)) {
            generated(9 * MB + 5, 4).transferTo(out);
        }
        Path remote = Path.of(URI.create("legio:/docs/a.pdf"));
        assertEquals(URI.create("legio://" + cluster + "/docs/a.pdf"), remote.toUri());
        assertEquals(remote, Path.of(remote.toUri()));
        assertFalse(Files.exists(remote));

        Files.copy(local, remote);
        assertTrue(Files.exists(remote));
        assertEquals(9 * MB + 5, Files.size(remote));
        assertThrows(FileAlreadyExistsException.class, () -> Files.copy(local, remote));
        assertEquals(LegioFiles.on(b, "docs").path("a.pdf").toUri(), remote.toUri());
        assertSameContent(
                Files.newInputStream(local),
                Files.newInputStream(LegioFiles.on(b, "docs").path("a.pdf")));

        Path back = tmp.resolve("back.pdf");
        Files.copy(remote, back);
        assertEquals(-1, Files.mismatch(local, back));

        Path dir = Path.of(URI.create("legio:/docs/archive"));
        Files.createDirectories(dir.resolve("2026"));
        assertTrue(Files.isDirectory(dir));
        Files.move(remote, dir.resolve("2026/a.pdf"));
        assertFalse(Files.exists(remote));
        Files.writeString(dir.resolve("note.txt"), "bonjour");
        assertEquals("bonjour", Files.readString(dir.resolve("note.txt")));
        try (Stream<Path> list = Files.list(dir)) {
            assertEquals(
                    List.of(dir.resolve("2026"), dir.resolve("note.txt")),
                    list.sorted().toList());
        }
        try (Stream<Path> walk = Files.walk(Path.of(URI.create("legio:/docs")))) {
            assertEquals(5, walk.count(), "docs, archive, 2026, a.pdf, note.txt");
        }
        try (Stream<Path> trees = Files.list(Path.of(URI.create("legio:/")))) {
            assertEquals(
                    List.of("docs"), trees.map(p -> p.getFileName().toString()).toList());
        }
        Path moved = dir.resolve("2026/a.pdf");
        BasicFileAttributes attrs = Files.readAttributes(moved, BasicFileAttributes.class);
        assertEquals(9 * MB + 5, attrs.size());
        assertNotNull(attrs.fileKey());
        assertEquals(9L * MB + 5, Files.getAttribute(moved, "basic:size"));
        Files.copy(moved, dir.resolve("copy.pdf"), StandardCopyOption.COPY_ATTRIBUTES);
        assertEquals(attrs.lastModifiedTime(), Files.getLastModifiedTime(dir.resolve("copy.pdf")));
        assertSameContent(generated(9 * MB + 5, 4), Files.newInputStream(dir.resolve("copy.pdf")));

        assertThrows(DirectoryNotEmptyException.class, () -> Files.delete(dir));
        Files.delete(dir.resolve("copy.pdf"));
        Files.delete(moved);
        assertFalse(Files.deleteIfExists(moved));
        assertEquals(1, a.memberMap(blocks("docs")).size(), "only note.txt is left");

        // Through the node's own file system, whatever the class loader.
        Path viaNode = LegioFiles.fileSystem(a).getPath("/docs/archive/note.txt");
        assertEquals("bonjour", Files.readString(viaNode));
    }

    @Test
    void aNonEmptyDirectoryMovedToAnotherTreeIsRefusedBeforeAnythingIsWritten() throws IOException {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(ports[0], ports);
        LegioFiles source = LegioFiles.on(a, "from");
        LegioFiles target = LegioFiles.on(a, "to");
        source.createDirectories("src/inner");
        Files.writeString(source.path("src/inner/f.txt"), "f");
        Files.writeString(target.path("precious.txt"), "precious");

        assertThrows(DirectoryNotEmptyException.class, () -> Files.move(source.path("src"), target.path("moved")));
        assertFalse(target.exists("moved"), "nothing left behind: " + target.list(""));
        assertThrows(
                DirectoryNotEmptyException.class,
                () -> Files.move(source.path("src"), target.path("precious.txt"), StandardCopyOption.REPLACE_EXISTING));
        assertEquals("precious", Files.readString(target.path("precious.txt")), "the target survives");
        assertEquals("f", Files.readString(source.path("src/inner/f.txt")));

        // A file and an empty directory still move across trees.
        Files.move(source.path("src/inner/f.txt"), target.path("f.txt"));
        Files.move(source.path("src/inner"), target.path("inner"));
        assertEquals("f", Files.readString(target.path("f.txt")));
        assertTrue(target.exists("inner"));
        assertEquals(List.of("src"), source.list(""));
    }

    @Test
    void aUriWithoutClusterNeedsExactlyOneRunningCluster() throws IOException {
        assertThrows(FileSystemNotFoundException.class, () -> Path.of(URI.create("legio:/docs/a")));
        LegioNode a = start(TestPorts.free(1));
        LegioFiles.on(a, "docs").write("a", stream("x"));
        assertEquals("x", Files.readString(Path.of(URI.create("legio:/docs/a"))));

        LegioNode other = LegioNode.start(local(TestPorts.free(1)[0])
                .clusterName("other-" + UUID.randomUUID())
                .build());
        started.add(other);
        assertThrows(FileSystemNotFoundException.class, () -> Path.of(URI.create("legio:/docs/a")));
        assertEquals("x", Files.readString(Path.of(URI.create("legio://" + cluster + "/docs/a"))));

        other.shutdown();
        assertEquals("x", Files.readString(Path.of(URI.create("legio:/docs/a"))));
        a.node().crash();
        assertThrows(FileSystemNotFoundException.class, () -> Path.of(URI.create("legio:/docs/a")));
    }

    // --- helpers ------------------------------------------------------------------------------

    private static String blocks(String tree) {
        return "__legio.binary:files/" + tree + "/@blocks";
    }

    /** {@code size} pseudo-random bytes from {@code seed}, produced as read: never all in memory. */
    private static InputStream generated(long size, long seed) {
        return new InputStream() {
            private final SplittableRandom random = new SplittableRandom(seed);
            private long left = size;

            @Override
            public int read() {
                if (left == 0) {
                    return -1;
                }
                left--;
                return random.nextInt(256);
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (left == 0) {
                    return -1;
                }
                int n = (int) Math.min(len, left);
                for (int i = 0; i < n; i++) {
                    b[off + i] = (byte) random.nextInt(256);
                }
                left -= n;
                return n;
            }
        };
    }

    /** {@code size} bytes all equal to {@code value}. */
    private static InputStream uniform(long size, int value) {
        return new InputStream() {
            private long left = size;

            @Override
            public int read() {
                if (left == 0) {
                    return -1;
                }
                left--;
                return value;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (left == 0) {
                    return -1;
                }
                int n = (int) Math.min(len, left);
                Arrays.fill(b, off, off + n, (byte) value);
                left -= n;
                return n;
            }
        };
    }

    /** Reads a file written by {@link #uniform}: checks its size and that every byte is the same. */
    private static int readUniform(InputStream in, int size) throws IOException {
        try (in) {
            byte[] buf = new byte[256 * 1024];
            int value = -1;
            long total = 0;
            int n;
            while ((n = in.read(buf)) > 0) {
                for (int i = 0; i < n; i++) {
                    int v = buf[i] & 0xff;
                    if (value < 0) {
                        value = v;
                    } else if (v != value) {
                        fail("mixed content: byte " + (total + i) + " is " + v + ", the first was " + value);
                    }
                }
                total += n;
            }
            assertEquals(size, total);
            return value;
        }
    }

    private static InputStream stream(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertSameContent(InputStream expected, InputStream actual) throws IOException {
        try (expected;
                actual) {
            byte[] e = new byte[64 * 1024];
            byte[] a = new byte[64 * 1024];
            long offset = 0;
            while (true) {
                int n = expected.readNBytes(e, 0, e.length);
                int m = actual.readNBytes(a, 0, n == 0 ? 1 : n);
                if (n == 0) {
                    assertEquals(0, m, "longer than expected, from byte " + offset);
                    return;
                }
                assertEquals(n, m, "shorter than expected, at byte " + offset);
                if (!Arrays.equals(e, 0, n, a, 0, n)) {
                    assertArrayEquals(Arrays.copyOf(e, n), Arrays.copyOf(a, n), "from byte " + offset);
                }
                offset += n;
            }
        }
    }

    private LegioNode start(int[] ports) {
        return start(ports[0], ports);
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = local(port).clusterName(cluster);
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static LegioConfig.Builder local(int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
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
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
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
