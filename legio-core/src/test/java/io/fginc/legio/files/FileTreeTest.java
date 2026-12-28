package io.fginc.legio.files;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.files.api.FileTreeStats;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.files.InMemoryMaps;
import io.fginc.legio.internal.node.EngineBinaryMaps;
import io.fginc.legio.spi.Clock;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The file tree's logic on {@link InMemoryMaps}, with 1000-byte blocks and a hand-driven clock. */
class FileTreeTest {

    private static final int BLOCK = 1000;

    final InMemoryMaps stored = new InMemoryMaps();
    private final Maps maps = maps(stored);
    final ManualClock clock = new ManualClock();
    private final FileTrees trees = new FileTrees(
            new EngineBinaryMaps(maps, io.fginc.legio.files.api.LegioFiles.SERVICE),
            clock,
            () -> UUID.randomUUID().toString(),
            BLOCK);

    /** The maps the trees use, on top of {@code stored}: {@code stored} itself here. */
    Maps maps(InMemoryMaps stored) {
        return stored;
    }

    final FileTree tree = trees.tree("docs");

    @Test
    void filesOfAnySizeReadBackByteForByte() throws IOException {
        for (int size : new int[] {0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 5 * BLOCK + 500}) {
            byte[] content = random(size, size);
            write("f" + size, content);
            assertArrayEquals(content, read("f" + size), "size " + size);
            assertEquals(size, tree.attributes("f" + size).size());
            assertEquals(blocksOf(size), blockCount() - blocksBefore(size), "blocks of size " + size);
        }
        assertEquals(List.of("docs"), trees.names());
    }

    @Test
    void identicalBlocksAreStoredOnceAndGoWithTheirLastHolder() throws IOException {
        byte[] content = random(3 * BLOCK + 10, 1);
        write("a", content);
        write("b", content);
        byte[] block = random(BLOCK, 2);
        byte[] repeated = java.util.Arrays.copyOf(block, 3 * BLOCK);
        System.arraycopy(block, 0, repeated, BLOCK, BLOCK);
        System.arraycopy(block, 0, repeated, 2 * BLOCK, BLOCK);
        write("c", repeated);
        assertEquals(4 + 1, blockCount(), "a and b share 4 blocks, c repeats 1");
        assertEquals(4 + 4 + 3, maps.size(map("manifests")));
        FileTreeStats stats = tree.stats();
        assertEquals(new FileTreeStats(11, 5, 4, 0), stats, "c's repeated block has one holder: not shared");
        assertEquals(11 / 5.0, stats.deduplicationRatio());

        assertTrue(tree.delete("a"));
        assertArrayEquals(content, read("b"));
        assertEquals(5, blockCount(), "b still holds them");
        assertTrue(tree.delete("b"));
        assertEquals(1, blockCount(), "gone with their last holder");
        assertArrayEquals(repeated, read("c"));
        assertTrue(tree.delete("c"));
        assertEquals(0, blockCount());
        assertEquals(0, maps.size(map("refs")));
        assertEquals(0, maps.size(map("manifests")));
        assertEquals(FileTreeStats.EMPTY, tree.stats());
        assertEquals(1.0, tree.stats().deduplicationRatio());
    }

    @Test
    void withoutDeduplicationEachContentStoresItsOwnBlocks() throws IOException {
        FileTree plain = new FileTrees(
                        new EngineBinaryMaps(maps, io.fginc.legio.files.api.LegioFiles.SERVICE),
                        clock,
                        () -> UUID.randomUUID().toString(),
                        BLOCK,
                        t -> false,
                        FileTree::sleep)
                .tree("plain");
        byte[] content = random(2 * BLOCK, 1);
        write(plain, "a", content);
        write(plain, "b", content);
        assertEquals(4, maps.size(FileTrees.MAP_PREFIX + "plain/@blocks"));
        assertEquals(new FileTreeStats(4, 4, 0, 0), plain.stats());
        assertEquals(1.0, plain.stats().deduplicationRatio());
        assertArrayEquals(content, readAll(plain.openRead("b")));
        plain.delete("a");
        plain.delete("b");
        assertEquals(0, maps.size(FileTrees.MAP_PREFIX + "plain/@blocks"));
    }

    @Test
    void aBlockWhoseDeletionFailedIsNeverReusedAndTheSweepDeletesIt() throws IOException {
        byte[] content = random(BLOCK, 1);
        write("a", content);
        stored.failOn(m -> m.endsWith("/@blocks"));
        try {
            tree.delete("a");
        } catch (IOException expected) {
            // the block could not be deleted: its generation stays dead
        }
        stored.failOn(m -> false);
        assertEquals(1, tree.stats().pendingGenerations(), "the retired copy waits for deletion");
        write("b", content);
        assertArrayEquals(content, read("b"));
        assertEquals(1, tree.stats().storedBlocks(), "b stores a new generation");
        assertEquals(1, tree.stats().pendingGenerations());
        clock.advance(Duration.ofMinutes(11));
        tree.sweep();
        assertEquals(new FileTreeStats(1, 1, 0, 0), tree.stats(), "the sweep deleted it");
        assertArrayEquals(content, read("b"));
        assertEquals(1, blockCount(), "the dead copy is deleted, b's is kept");
        assertEquals(1, maps.size(map("refs")));
    }

    @Test
    void aChannelReadsAnyPosition() throws IOException {
        byte[] content = random(4 * BLOCK + 10, 1);
        write("f", content);
        try (BlockReader r = tree.openRead("f")) {
            ByteBuffer buf = ByteBuffer.allocate(20);
            r.position(2 * BLOCK - 10);
            assertEquals(20, r.read(buf));
            assertArrayEquals(java.util.Arrays.copyOfRange(content, 2 * BLOCK - 10, 2 * BLOCK + 10), buf.array());
            r.position(content.length - 5);
            buf.clear();
            assertEquals(5, r.read(buf));
            buf.clear();
            assertEquals(-1, r.read(buf));
            assertEquals(content.length, r.size());
        }
    }

    @Test
    void aFileAppearsOnlyWhenItsStreamCloses() throws IOException {
        BlockWriter w = tree.openWrite("f", false, true);
        w.write(ByteBuffer.wrap(random(3 * BLOCK, 2)));
        assertFalse(tree.exists("f"));
        assertEquals(3, blockCount());
        w.close();
        assertTrue(tree.exists("f"));
        assertEquals(3 * BLOCK, tree.attributes("f").size());
    }

    @Test
    void aReplacedFileKeepsItsOldContentUntilTheNewOneIsComplete() throws IOException {
        byte[] v1 = random(3 * BLOCK, 1);
        byte[] v2 = random(2 * BLOCK + 7, 2);
        write("f", v1);
        BlockWriter w = tree.openWrite("f", false, true);
        w.write(ByteBuffer.wrap(v2));
        assertArrayEquals(v1, read("f"));
        w.close();
        assertArrayEquals(v2, read("f"));
        assertEquals(3, blockCount(), "the replaced content's blocks are removed at once");
    }

    @Test
    void aReaderKeepsReadingTheContentItOpenedAndItsLastReaderFreesIt() throws IOException {
        byte[] v1 = random(3 * BLOCK, 1);
        byte[] v2 = random(3 * BLOCK, 2);
        write("f", v1);
        BlockReader pinned = tree.openRead("f");
        ByteBuffer first = ByteBuffer.allocate(BLOCK);
        pinned.read(first);

        write("f", v2);
        assertArrayEquals(v2, read("f"));
        assertEquals(6, blockCount(), "v1 is still read");

        ByteBuffer rest = ByteBuffer.allocate(2 * BLOCK);
        while (rest.hasRemaining() && pinned.read(rest) > 0) {
            // reads the end of v1
        }
        pinned.close();
        byte[] seen = new byte[3 * BLOCK];
        System.arraycopy(first.array(), 0, seen, 0, BLOCK);
        System.arraycopy(rest.array(), 0, seen, BLOCK, 2 * BLOCK);
        assertArrayEquals(v1, seen);
        assertEquals(3, blockCount(), "v1 freed by its last reader");

        BlockReader beforeDelete = tree.openRead("f");
        assertTrue(tree.delete("f"));
        assertFalse(tree.exists("f"));
        assertArrayEquals(v2, readAll(beforeDelete));
        assertEquals(0, blockCount());
        assertEquals(0, maps.size(map("contents")));
    }

    @Test
    void twoWritersOfOneFileBothSucceedAndTheLastToCloseWins() throws IOException {
        BlockWriter a = tree.openWrite("f", false, true);
        BlockWriter b = tree.openWrite("f", false, true);
        a.write(ByteBuffer.wrap(random(2 * BLOCK, 1)));
        b.write(ByteBuffer.wrap(random(2 * BLOCK, 2)));
        b.close();
        a.close();
        assertArrayEquals(random(2 * BLOCK, 1), read("f"));
        assertEquals(2, blockCount());
    }

    @Test
    void createNewIsCheckedAgainWhenPublishing() throws IOException {
        BlockWriter a = tree.openWrite("f", true, true);
        a.write(ByteBuffer.wrap(random(2 * BLOCK, 1)));
        write("f", random(10, 2));
        assertThrows(FileAlreadyExistsException.class, a::close);
        assertArrayEquals(random(10, 2), read("f"));
        assertEquals(1, blockCount());
        assertThrows(FileAlreadyExistsException.class, () -> tree.openWrite("f", true, true));
        assertThrows(NoSuchFileException.class, () -> tree.openWrite("g", false, false));
    }

    @Test
    void aFailingSourcePublishesNothing() throws IOException {
        write("f", random(10, 1));
        InputStream failing = new InputStream() {
            private int left = 3 * BLOCK;

            @Override
            public int read() throws IOException {
                if (left <= 0) {
                    throw new IOException("source broke");
                }
                left--;
                return 7;
            }
        };
        assertThrows(IOException.class, () -> tree.write("f", failing, false));
        assertArrayEquals(random(10, 1), read("f"));
        assertEquals(1, blockCount());
        assertEquals(1, maps.size(map("contents")));
    }

    @Test
    void aBlockThatCannotBeStoredPublishesNothing() throws IOException {
        BlockWriter w = tree.openWrite("f", false, true);
        w.write(ByteBuffer.wrap(random(BLOCK, 1)));
        stored.failOn(m -> m.endsWith("/@blocks"));
        assertThrows(IOException.class, () -> w.write(ByteBuffer.wrap(random(BLOCK, 2))));
        stored.failOn(m -> false);
        assertThrows(IOException.class, w::close);
        assertFalse(tree.exists("f"));
        assertEquals(0, blockCount());
    }

    @Test
    void directoriesListMoveAndDelete() throws IOException {
        assertThrows(NoSuchFileException.class, () -> tree.createDirectory("a/b"));
        assertThrows(NoSuchFileException.class, () -> tree.openWrite("a/f", false, true));
        tree.createDirectories("a/b/c");
        tree.createDirectories("a/b/c");
        assertThrows(FileAlreadyExistsException.class, () -> tree.createDirectory("a/b"));
        write("a/f1", random(5, 1));
        write("a/b/f2", random(5, 2));
        assertEquals(List.of("a"), tree.list(""));
        assertEquals(List.of("b", "f1"), tree.list("/a/"));
        assertEquals(List.of("c", "f2"), tree.list("a/b"));
        assertThrows(NotDirectoryException.class, () -> tree.list("a/f1"));
        assertThrows(NoSuchFileException.class, () -> tree.list("zz"));
        assertThrows(FileSystemException.class, () -> tree.openWrite("a/b", false, true));
        assertThrows(FileSystemException.class, () -> tree.openRead("a"));

        assertThrows(DirectoryNotEmptyException.class, () -> tree.delete("a/b"));
        tree.move("a/b/c", "a/c", false);
        assertEquals(List.of("b", "c", "f1"), tree.list("a"));
        assertTrue(tree.attributes("a/c").isDirectory());
        assertTrue(tree.delete("a/c"));
        assertFalse(tree.delete("a/c"));
        assertThrows(FileSystemException.class, () -> tree.delete(""));
    }

    @Test
    void moveKeepsContentAndDatesWithoutCopyingBlocks() throws IOException {
        tree.createDirectory("in");
        tree.createDirectory("out");
        byte[] content = random(3 * BLOCK, 1);
        write("in/f", content);
        long created = tree.attributes("in/f").creationTime().toMillis();
        clock.advance(Duration.ofSeconds(5));

        tree.move("in/f", "out/g", false);
        assertFalse(tree.exists("in/f"));
        assertArrayEquals(content, read("out/g"));
        assertEquals(created, tree.attributes("out/g").creationTime().toMillis());
        assertEquals(3, blockCount());

        write("in/h", random(10, 2));
        assertThrows(FileAlreadyExistsException.class, () -> tree.move("in/h", "out/g", false));
        tree.move("in/h", "out/g", true);
        assertArrayEquals(random(10, 2), read("out/g"));
        assertEquals(1, blockCount(), "the replaced target's blocks are removed");
        assertThrows(NoSuchFileException.class, () -> tree.move("in/h", "out/z", false));
        assertThrows(FileSystemException.class, () -> tree.move("in", "in/sub", false));
        assertEquals(
                1,
                ContentRecord.decode(maps.entries(map("contents")).get(0).value())
                        .nodes()
                        .size(),
                "one node points to the content");
    }

    @Test
    void sweepRemovesAWriteWhoseWriterVanished() throws IOException {
        BlockWriter vanished = tree.openWrite("f", false, true);
        vanished.write(ByteBuffer.wrap(random(3 * BLOCK + 1, 1)));
        assertEquals(3, blockCount());
        assertEquals(0, tree.sweep(Duration.ofMinutes(10)), "too recent");
        clock.advance(Duration.ofMinutes(11));
        assertEquals(1, tree.sweep(Duration.ofMinutes(10)));
        assertEquals(0, blockCount());
        assertEquals(0, maps.size(map("contents")));
        IOException e = assertThrows(IOException.class, vanished::close);
        assertTrue(e.getMessage().contains("abandoned"), e.getMessage());
        assertFalse(tree.exists("f"));
    }

    @Test
    void aWriterThatKeepsWritingIsNotSwept() throws IOException {
        BlockWriter slow = tree.openWrite("f", false, true);
        for (int i = 0; i < 12; i++) {
            clock.advance(Duration.ofMinutes(2));
            slow.write(ByteBuffer.wrap(random(BLOCK, i)));
            assertEquals(0, tree.sweep(Duration.ofMinutes(10)));
        }
        slow.close();
        assertEquals(12 * BLOCK, tree.attributes("f").size());
    }

    @Test
    void sweepRemovesAContentWhoseLastReaderVanished() throws IOException {
        write("f", random(2 * BLOCK, 1));
        BlockReader vanished = tree.openRead("f");
        vanished.read(ByteBuffer.allocate(10));
        assertTrue(tree.delete("f"));
        assertEquals(2, blockCount(), "pinned by the reader");
        assertEquals(0, tree.sweep());
        clock.advance(FileTree.LEASE.plusSeconds(1));
        assertEquals(1, tree.sweep());
        assertEquals(0, blockCount());
        assertThrows(FileSystemException.class, () -> vanished.read(ByteBuffer.allocate(2 * BLOCK)));
    }

    @Test
    void aReaderRenewsItsLeaseWhileReading() throws IOException {
        write("f", random(5 * BLOCK, 1));
        BlockReader reader = tree.openRead("f");
        tree.delete("f");
        ByteBuffer buf = ByteBuffer.allocate(BLOCK);
        for (int i = 0; i < 5; i++) {
            clock.advance(Duration.ofSeconds(90));
            tree.sweep();
            buf.clear();
            assertEquals(BLOCK, reader.read(buf), "block " + i);
        }
        reader.close();
        assertEquals(0, blockCount());
    }

    @Test
    void sweepRemovesAContentNoPathPointsToAfterACrash() throws IOException {
        write("f", random(2 * BLOCK, 1));
        // A node died between removing the file's entry and releasing its content.
        String node = ContentRecord.decode(maps.entries(map("contents")).get(0).value())
                .nodes()
                .get(0);
        maps.invoke(
                map("meta"),
                node.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                new io.fginc.legio.internal.data.MapOperation.Remove());
        assertEquals(0, tree.sweep());
        clock.advance(Duration.ofMinutes(11));
        write("g", random(BLOCK, 2));
        assertEquals(1, tree.sweep());
        assertEquals(1, blockCount(), "g is kept");
        assertArrayEquals(random(BLOCK, 2), read("g"));
    }

    @Test
    void pathsAreNormalized() throws IOException {
        assertEquals("a/b", FileTree.normalize("/a/b/"));
        assertEquals("", FileTree.normalize("/"));
        for (String bad : new String[] {"a//b", "a/./b", "../a", "a/..", "a\0b"}) {
            assertThrows(InvalidPathException.class, () -> FileTree.normalize(bad), bad);
        }
        assertThrows(IllegalArgumentException.class, () -> trees.tree("a/b"));
        assertTrue(tree.attributes("").isDirectory());
    }

    @Test
    void aNonEmptyDirectoryMovesWithEverythingBelowWithoutCopying() throws IOException {
        tree.createDirectories("projects/alpha/src");
        tree.createDirectory("archive");
        write("projects/alpha/readme", random(3 * BLOCK, 1));
        write("projects/alpha/src/main", random(BLOCK + 7, 2));
        long blocks = blockCount();
        long nodes = maps.size(map("meta"));
        long created = tree.attributes("projects/alpha").creationTime().toMillis();

        tree.move("projects/alpha", "archive/alpha-2026", false);
        assertFalse(tree.exists("projects/alpha"));
        assertEquals(List.of(), tree.list("projects"));
        assertEquals(List.of("alpha-2026"), tree.list("archive"));
        assertEquals(List.of("readme", "src"), tree.list("archive/alpha-2026"));
        assertArrayEquals(random(3 * BLOCK, 1), read("archive/alpha-2026/readme"));
        assertArrayEquals(random(BLOCK + 7, 2), read("archive/alpha-2026/src/main"));
        assertEquals(blocks, blockCount(), "no block copied");
        assertEquals(nodes, maps.size(map("meta")), "no entry added");
        assertEquals(
                created, tree.attributes("archive/alpha-2026").creationTime().toMillis());
        assertEquals(0, maps.size(map("moves")), "the move record goes once the move is done");

        tree.move("archive/alpha-2026", "archive/alpha", false);
        tree.move("archive/alpha", "alpha", false);
        assertEquals(List.of("alpha", "archive", "projects"), tree.list(""));
        assertArrayEquals(random(BLOCK + 7, 2), read("alpha/src/main"));

        assertThrows(FileSystemException.class, () -> tree.move("alpha", "alpha/src/inside", false));
        assertThrows(NoSuchFileException.class, () -> tree.move("nothing", "archive/x", false));
        assertThrows(NoSuchFileException.class, () -> tree.move("alpha", "nowhere/alpha", false));
        assertThrows(NotDirectoryException.class, () -> tree.move("archive", "alpha/src/main/x", false));
    }

    @Test
    void anExpiredMoverCannotCommitAfterAnOppositeMove() throws IOException {
        tree.createDirectory("a");
        tree.createDirectory("b");
        // Pause after the cycle check, before either name is marked.
        stored.failOn(map -> {
            if (map.endsWith("meta") && stored.size(map("moves")) == 2) {
                stored.failOn(ignored -> false);
                clock.advance(MoveLock.LEASE.plusSeconds(1));
                org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> tree.move("b", "a/b", false));
            }
            return false;
        });
        assertThrows(NoSuchFileException.class, () -> tree.move("a", "b/a", false));
        assertEquals(List.of("a"), tree.list(""));
        assertEquals(List.of("b"), tree.list("a"));
        assertEquals(0, maps.size(map("moves")));
    }

    @Test
    void aMoveReplacesAFileOrAnEmptyDirectoryOnlyWhenAsked() throws IOException {
        tree.createDirectories("a/sub");
        write("a/sub/f", random(10, 1));
        tree.createDirectory("empty");
        tree.createDirectories("full/x");
        write("file", random(2 * BLOCK, 2));
        assertThrows(FileAlreadyExistsException.class, () -> tree.move("a/sub", "empty", false));
        assertThrows(DirectoryNotEmptyException.class, () -> tree.move("a/sub", "full", true));

        tree.move("a/sub", "empty", true);
        assertEquals(List.of("f"), tree.list("empty"));
        assertEquals(List.of(), tree.list("a"));
        tree.move("empty", "file", true);
        assertTrue(tree.attributes("file").isDirectory());
        assertEquals(1, blockCount(), "the replaced file's blocks are removed");
        assertThrows(DirectoryNotEmptyException.class, () -> tree.move("file", "full", true));
        write("full/x/g", random(5, 3));
        assertEquals(List.of("g"), tree.list("full/x"), "a directory a move failed to replace still takes children");
        assertEquals(List.of("a", "file", "full"), tree.list(""));
    }

    @Test
    void listingReadsTheDirectoryAloneNeverTheWholeTree() throws IOException {
        tree.createDirectories("big/small");
        for (int i = 0; i < 200; i++) {
            write("big/f" + i, new byte[0]);
        }
        write("big/small/a", new byte[0]);
        long scans = stored.scans();
        assertEquals(List.of("a"), tree.list("big/small"));
        assertEquals(201, tree.list("big").size());
        assertTrue(tree.exists("big/f150"));
        assertEquals(scans, stored.scans(), "no map was scanned");
    }

    /** One operation of {@link #aCrashAtAnyStepLeavesATreeTheSweepRepairs}, and what it must leave. */
    private record Step(String name, Action action, Check outcome) {}

    @FunctionalInterface
    private interface Action {
        void run(FileTree tree) throws IOException;
    }

    @FunctionalInterface
    private interface Check {
        /** Asserts the tree shows the operation done, or not done, as a whole. */
        void check(FileTree tree) throws IOException;
    }

    /**
     * Each operation is cut at each of its map operations in turn, as if its node died there; the
     * tree must show it all done or not done at all, never a broken name, and the sweep must leave
     * no closed directory, unfinished move, unreachable node or unused block.
     */
    @Test
    void aCrashAtAnyStepLeavesATreeTheSweepRepairs() throws IOException {
        List<Step> steps = List.of(
                new Step("create a file", t -> write(t, "d1/new", random(2 * BLOCK, 9)), t -> {
                    if (t.exists("d1/new")) {
                        assertArrayEquals(random(2 * BLOCK, 9), readAll(t.openRead("d1/new")));
                    }
                }),
                new Step("overwrite a file", t -> write(t, "d1/f1", random(BLOCK, 9)), t -> {
                    byte[] now = readAll(t.openRead("d1/f1"));
                    assertTrue(java.util.Arrays.equals(now, random(BLOCK, 9))
                            || java.util.Arrays.equals(now, random(2 * BLOCK, 1)));
                }),
                new Step("delete a file", t -> t.delete("d1/f2"), t -> {}),
                new Step("delete a directory", t -> t.delete("d2"), t -> {}),
                new Step("create a directory", t -> t.createDirectory("d2/x"), t -> {}),
                new Step("rename a file", t -> t.move("d1/f1", "d1/f9", false), t -> exactlyOne(t, "d1/f1", "d1/f9")),
                new Step("move a file", t -> t.move("d1/f1", "d3/f1", false), t -> exactlyOne(t, "d1/f1", "d3/f1")),
                new Step("move a directory", t -> t.move("d1", "d2/d1", false), t -> {
                    exactlyOne(t, "d1", "d2/d1");
                    String at = t.exists("d1") ? "d1" : "d2/d1";
                    assertEquals(List.of("f1", "f2", "s"), t.list(at));
                    assertEquals(List.of("g"), t.list(at + "/s"));
                }),
                new Step("move a file over another", t -> t.move("d3/h", "d1/f1", true), t -> {
                    byte[] f1 = readAll(t.openRead("d1/f1"));
                    assertEquals(t.exists("d3/h"), java.util.Arrays.equals(f1, random(2 * BLOCK, 1)));
                }),
                new Step("move a directory over an empty one", t -> t.move("d1/s", "d2", true), t -> {
                    exactlyOne(t, "d1/s", "d2/g");
                    assertTrue(t.attributes("d2").isDirectory());
                }),
                new Step("write a content stored already", t -> write(t, "d2/again", random(2 * BLOCK, 1)), t -> {
                    if (t.exists("d2/again")) {
                        assertArrayEquals(random(2 * BLOCK, 1), readAll(t.openRead("d2/again")));
                    }
                }),
                new Step("rewrite a file with its own content", t -> write(t, "d1/f1", random(2 * BLOCK, 1)), t -> {
                    assertArrayEquals(random(2 * BLOCK, 1), readAll(t.openRead("d1/f1")));
                }),
                new Step("delete one of two files sharing their blocks", t -> t.delete("d3/copy"), t -> {
                    assertArrayEquals(random(2 * BLOCK, 1), readAll(t.openRead("d1/f1")));
                }),
                new Step("delete a file whose blocks repeat", t -> t.delete("d3/twice"), t -> {}),
                new Step(
                        "delete both files sharing their blocks",
                        t -> {
                            t.delete("d1/f1");
                            t.delete("d3/copy");
                        },
                        t -> {}));
        for (Step step : steps) {
            for (int crashAt = 0; ; crashAt++) {
                InMemoryMaps store = new InMemoryMaps();
                Maps layer = maps(store);
                FileTree t = new FileTrees(
                                new EngineBinaryMaps(layer, io.fginc.legio.files.api.LegioFiles.SERVICE),
                                clock,
                                () -> UUID.randomUUID().toString(),
                                BLOCK)
                        .tree("docs");
                t.createDirectories("d1/s");
                t.createDirectory("d2");
                t.createDirectory("d3");
                write(t, "d1/f1", random(2 * BLOCK, 1));
                write(t, "d1/f2", random(BLOCK, 2));
                write(t, "d1/s/g", random(10, 3));
                write(t, "d3/h", random(5, 4));
                write(t, "d3/copy", random(2 * BLOCK, 1));
                byte[] half = random(BLOCK, 6);
                byte[] twice = java.util.Arrays.copyOf(half, 2 * BLOCK);
                System.arraycopy(half, 0, twice, BLOCK, BLOCK);
                write(t, "d3/twice", twice);
                store.failAfter(crashAt);
                boolean crashed = false;
                try {
                    step.action().run(t);
                } catch (IOException died) {
                    crashed = true;
                }
                store.failAfter(Long.MAX_VALUE);
                String what = step.name() + ", cut after " + crashAt + " operations";
                try {
                    step.outcome().check(t);
                    assertReadable(t, "");
                    clock.advance(Duration.ofMinutes(11));
                    t.sweep();
                    step.outcome().check(t);
                    assertRepaired(layer, t);
                } catch (AssertionError | IOException e) {
                    throw new AssertionError(what + ": " + e, e);
                }
                if (!crashed) {
                    break;
                }
            }
        }
    }

    private static void exactlyOne(FileTree t, String a, String b) throws IOException {
        assertTrue(t.exists(a) != t.exists(b), "at " + a + " or at " + b + ", not both nor neither");
    }

    /** Every name listed resolves, every file reads to its size. */
    private static void assertReadable(FileTree t, String dir) throws IOException {
        for (String name : t.list(dir)) {
            String path = dir.isEmpty() ? name : dir + "/" + name;
            java.nio.file.attribute.BasicFileAttributes a = t.attributes(path);
            if (a.isDirectory()) {
                assertReadable(t, path);
            } else {
                assertEquals(a.size(), readAll(t.openRead(path)).length, path);
            }
        }
    }

    /**
     * No move left, no closed directory, every node reachable, every directory takes a new file, and
     * the contents, manifest entries, refs and blocks are exactly those of the reachable files: one
     * stored block per distinct block.
     */
    private static void assertRepaired(Maps layer, FileTree t) throws IOException {
        assertEquals(0, layer.size(prefixed("moves")), "no move left");
        java.util.Set<String> reachable = new java.util.HashSet<>();
        java.util.Set<String> contents = new java.util.HashSet<>();
        java.util.Set<String> blocks = new java.util.HashSet<>();
        long manifests = 0;
        java.util.Deque<String> dirs = new java.util.ArrayDeque<>(List.of(Namespace.ROOT));
        while (!dirs.isEmpty()) {
            String dir = dirs.poll();
            byte[] raw = get(layer, "dirs", dir);
            if (raw == null) {
                assertEquals(Namespace.ROOT, dir, "a linked directory has a record");
                continue;
            }
            DirectoryRecord r = DirectoryRecord.decode(raw);
            assertFalse(r.closed(), "no directory left closed");
            assertFalse(r.hasMoves(), "no move mark left");
            for (DirectoryRecord.Child c : r.children().values()) {
                reachable.add(c.node());
                FileEntry e = FileEntry.decode(get(layer, "meta", c.node()));
                if (c.directory()) {
                    dirs.add(c.node());
                } else {
                    if (contents.add(e.contentId())) {
                        for (int i = 0; i < e.blockCount(); i++) {
                            blocks.add(new String(
                                    get(layer, "manifests", e.contentId() + ":" + i),
                                    java.nio.charset.StandardCharsets.UTF_8));
                            manifests++;
                        }
                    }
                }
            }
        }
        assertEquals(reachable.size(), layer.size(prefixed("meta")), "every node is reachable");
        assertEquals(
                reachable.size() - contents.size(),
                layer.size(prefixed("dirs")) - (get(layer, "dirs", Namespace.ROOT) == null ? 0 : 1),
                "a record per directory");
        assertEquals(contents.size(), layer.size(prefixed("contents")), "a content per file");
        assertEquals(manifests, layer.size(prefixed("manifests")), "the manifests of the files and no other");
        assertEquals(blocks.size(), layer.size(prefixed("refs")), "a ref per distinct block");
        assertEquals(blocks.size(), layer.size(prefixed("blocks")), "the blocks of the files and no other");
        writeEverywhere(t, "");
    }

    private static void writeEverywhere(FileTree t, String dir) throws IOException {
        String probe = (dir.isEmpty() ? "" : dir + "/") + "probe";
        write(t, probe, random(3, 5));
        assertTrue(t.delete(probe));
        for (String name : t.list(dir)) {
            String path = dir.isEmpty() ? name : dir + "/" + name;
            if (t.attributes(path).isDirectory()) {
                writeEverywhere(t, path);
            }
        }
    }

    private static byte[] get(Maps layer, String kind, String key) {
        return layer.invoke(
                        prefixed(kind),
                        key.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        new io.fginc.legio.internal.data.MapOperation.Get())
                .value();
    }

    private static String prefixed(String kind) {
        return map(kind);
    }

    @Test
    void outputStreamsPublishOnClose() throws IOException {
        byte[] content = random(2 * BLOCK + 3, 9);
        try (OutputStream out = Channels.newOutputStream(tree.openWrite("f", false, true))) {
            for (byte b : content) {
                out.write(b);
            }
        }
        assertArrayEquals(content, read("f"));
        assertEquals(content.length, tree.write("g", new ByteArrayInputStream(content), true));
        assertArrayEquals(content, read("g"));
    }

    // --- helpers ------------------------------------------------------------------------------

    void write(String path, byte[] content) throws IOException {
        write(tree, path, content);
    }

    private static void write(FileTree tree, String path, byte[] content) throws IOException {
        tree.write(path, new ByteArrayInputStream(content), false);
    }

    private byte[] read(String path) throws IOException {
        return readAll(tree.openRead(path));
    }

    private static byte[] readAll(BlockReader reader) throws IOException {
        try (InputStream in = Channels.newInputStream(reader)) {
            return in.readAllBytes();
        }
    }

    private long blockCount() {
        return maps.size(map("blocks"));
    }

    /** Blocks of the files written before {@code size} in {@link #filesOfAnySizeReadBackByteForByte}. */
    private static long blocksBefore(int size) {
        long n = 0;
        for (int s : new int[] {0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 5 * BLOCK + 500}) {
            if (s == size) {
                return n;
            }
            n += blocksOf(s);
        }
        throw new IllegalArgumentException();
    }

    private static long blocksOf(int size) {
        return (size + BLOCK - 1) / BLOCK;
    }

    private static String map(String kind) {
        return FileTrees.MAP_PREFIX + "docs/" + (kind.equals("blocks") ? "@blocks" : kind);
    }

    private static byte[] random(int size, long seed) {
        byte[] b = new byte[size];
        new Random(seed).nextBytes(b);
        return b;
    }

    static final class ManualClock implements Clock {
        private final AtomicLong millis = new AtomicLong(1_000_000);

        void advance(Duration d) {
            millis.addAndGet(d.toMillis());
        }

        @Override
        public long millis() {
            return millis.get();
        }

        @Override
        public long nanos() {
            return millis.get() * 1_000_000;
        }
    }
}
