package io.fginc.legio.persistence;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.spi.CorruptBlockException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskBlockStoreTest {

    @TempDir
    Path dir;

    private static byte[] bytes(int size, long seed) {
        byte[] b = new byte[size];
        new SplittableRandom(seed).nextBytes(b);
        return b;
    }

    @Test
    void closeKeepsTheDirectoryLockedUntilTheLastWriteIsPublished() throws Exception {
        assumeTrue(
                dir.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "directories are synced on POSIX only");
        var writing = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var closing = new CountDownLatch(1);
        var store = DiskBlockStore.open(dir, 1000, true, path -> {
            if (!path.equals(dir) || writing.getCount() == 0) return;
            writing.countDown();
            try {
                if (!resume.await(10, TimeUnit.SECONDS)) throw new IOException("writer was not released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        });
        try (store;
                var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = workers.submit(() -> {
                store.write(1, "a", new byte[0], new byte[] {1});
                return null;
            });
            try {
                assertTrue(writing.await(5, TimeUnit.SECONDS));
                // A different partition can still make progress while the first is syncing.
                workers.submit(() -> {
                            store.write(2, "b", new byte[0], new byte[] {2});
                            return null;
                        })
                        .get(5, TimeUnit.SECONDS);
                Runnable closeStore = store::close;
                var closed = workers.submit(() -> {
                    closing.countDown();
                    closeStore.run();
                });
                assertTrue(closing.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> closed.get(200, TimeUnit.MILLISECONDS));
                assertThrows(IOException.class, () -> DiskBlockStore.open(dir, 1000, false));
                resume.countDown();
                first.get(5, TimeUnit.SECONDS);
                closed.get(5, TimeUnit.SECONDS);
            } finally {
                resume.countDown();
            }
        }
        try (var reopened = DiskBlockStore.open(dir, 1000, false)) {
            assertArrayEquals(new byte[] {1}, reopened.read(1, "a"));
            assertArrayEquals(new byte[] {2}, reopened.read(2, "b"));
        }
    }

    @Test
    void aLateTaskCannotChangeTheReopenedDirectory() throws IOException {
        var old = DiskBlockStore.open(dir, 1000, false);
        old.close();
        try (var current = DiskBlockStore.open(dir, 1000, false)) {
            current.write(1, "a", new byte[0], new byte[] {2});
            current.markAlive(200);
            assertThrows(IOException.class, () -> old.write(1, "a", new byte[0], new byte[] {1}));
            assertThrows(IOException.class, () -> old.delete(1, "a"));
            assertThrows(IOException.class, () -> old.clear(1));
            assertThrows(IOException.class, () -> old.read(1, "a"));
            assertThrows(IOException.class, () -> old.headers(1, (id, header) -> {}));
            old.markAlive(100);
            old.close();
            assertEquals(0, old.lastAlive());
            assertEquals(200, current.lastAlive());
            assertArrayEquals(new byte[] {2}, current.read(1, "a"));
        }
    }

    @Test
    void closingFromAHeaderCallbackFailsWithoutReleasingTheDirectory() throws IOException {
        try (var store = DiskBlockStore.open(dir, 1000, false)) {
            store.write(1, "a", new byte[0], new byte[] {1});
            Runnable closeStore = store::close;
            assertThrows(IllegalStateException.class, () -> store.headers(1, (id, header) -> closeStore.run()));
            assertThrows(IOException.class, () -> DiskBlockStore.open(dir, 1000, false));
            assertArrayEquals(new byte[] {1}, store.read(1, "a"));
        }
    }

    @Test
    void blocksSurviveAReopenAndAReplaceIsAtomic() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            store.write(3, "a", new byte[] {1}, bytes(1000, 1));
            store.write(3, "b", new byte[] {2}, bytes(10, 2));
            store.write(3, "a", new byte[] {3}, bytes(500, 3));
            assertEquals(2, store.blockCount());
        }
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            assertEquals(2, store.blockCount());
            assertArrayEquals(bytes(500, 3), store.read(3, "a"));
            assertArrayEquals(bytes(10, 2), store.read(3, "b"));
            assertNull(store.read(3, "c"));
            assertNull(store.read(4, "a"));
            List<String> headers = new ArrayList<>();
            store.headers(3, (id, header) -> headers.add(id + "=" + header[0]));
            headers.sort(null);
            assertEquals(List.of("a=3", "b=2"), headers);
            long used = store.usedBytes();
            store.delete(3, "b");
            assertEquals(1, store.blockCount());
            assertTrue(store.usedBytes() < used);
            store.clear(3);
            assertEquals(0, store.blockCount());
            assertEquals(0, store.usedBytes());
            assertNull(store.read(3, "a"));
        }
    }

    @Test
    void theFirstBlockForcesThePartitionEntryThenTheRenameEvenInAnExistingDirectory() throws IOException {
        assumeTrue(
                dir.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "directories are synced on POSIX only");
        Path folder = dir.resolve("3");
        List<Path> synced = new ArrayList<>();
        for (boolean existing : List.of(false, true)) {
            if (existing) {
                Files.createDirectory(folder);
            }
            synced.clear();
            try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true, path -> {
                assertTrue(Files.isDirectory(folder));
                assertEquals(path.equals(folder), Files.exists(folder.resolve("a")), "rename precedes partition sync");
                synced.add(path);
            })) {
                store.write(3, "a", new byte[0], bytes(10, 1));
                assertEquals(List.of(dir, folder), synced);
                store.write(3, "b", new byte[0], bytes(10, 2));
                assertEquals(List.of(dir, folder, folder), synced);
                store.clear(3);
                store.write(3, "a", new byte[0], bytes(10, 1));
                assertEquals(List.of(dir, folder, folder, dir, folder), synced);
            }
            try (DiskBlockStore reopened = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
                assertArrayEquals(bytes(10, 1), reopened.read(3, "a"));
                reopened.clear(3);
            }
        }
    }

    @Test
    void newStoreDirectoriesAreSyncedBeforeUseAndAnOpenFailureIsRetriable() throws IOException {
        assumeTrue(
                dir.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "directories are synced on POSIX only");
        Path root = dir.resolve("new/blocks");
        assertThrows(
                IOException.class,
                () -> DiskBlockStore.open(root, 100, true, path -> {
                    throw new IOException("parent sync failed");
                }));
        List<Path> synced = new ArrayList<>();
        try (DiskBlockStore store = DiskBlockStore.open(root, 100, true, synced::add)) {
            store.write(1, "a", new byte[0], bytes(10, 1));
        }
        assertEquals(List.of(dir, dir.resolve("new"), root, root.resolve("1")), synced);
    }

    @Test
    void failedParentSyncMustBeRetriedBeforeAcknowledgingTheFirstBlock() throws IOException {
        assumeTrue(
                dir.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "directories are synced on POSIX only");
        List<Path> synced = new ArrayList<>();
        try (DiskBlockStore store = DiskBlockStore.open(dir, 100, true, path -> {
            synced.add(path);
            if (synced.size() == 1) {
                throw new IOException("parent sync failed");
            }
        })) {
            assertThrows(IOException.class, () -> store.write(1, "a", new byte[0], bytes(80, 1)));
            assertEquals(0, store.blockCount());
            assertEquals(0, store.usedBytes());
            assertNull(store.read(1, "a"));
            store.write(1, "a", new byte[0], bytes(80, 1));
            assertEquals(List.of(dir, dir, dir.resolve("1")), synced);
        }
    }

    @Test
    void failedRenameSyncRestoresThePreviousBytesAndQuota() throws IOException {
        assumeTrue(
                dir.getFileSystem().supportedFileAttributeViews().contains("posix"),
                "directories are synced on POSIX only");
        Path folder = dir.resolve("1");
        try (DiskBlockStore store = DiskBlockStore.open(dir, 100, true, path -> {
            if (path.equals(folder) && Files.exists(folder.resolve("b"))) {
                throw new IOException("rename sync failed");
            }
            if (path.equals(folder) && Files.size(folder.resolve("a")) > 50) {
                throw new IOException("replacement sync failed");
            }
        })) {
            store.write(1, "a", new byte[0], bytes(10, 1));
            long used = store.usedBytes();
            assertThrows(IOException.class, () -> store.write(1, "b", new byte[0], bytes(10, 2)));
            assertThrows(IOException.class, () -> store.write(1, "a", new byte[0], bytes(80, 3)));
            assertEquals(1, store.blockCount());
            assertEquals(used, store.usedBytes());
            assertArrayEquals(bytes(10, 1), store.read(1, "a"));
            assertNull(store.read(1, "b"));
            try (var files = Files.list(folder)) {
                assertEquals(List.of(folder.resolve("a")), files.toList());
            }
        }
        try (DiskBlockStore reopened = DiskBlockStore.open(dir, 100, true)) {
            assertEquals(1, reopened.blockCount());
            assertArrayEquals(bytes(10, 1), reopened.read(1, "a"));
        }
    }

    @Test
    void disablingSyncAlsoSkipsDirectorySyncs() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir.resolve("new/blocks"), 100, false, path -> {
            throw new AssertionError("unexpected sync of " + path);
        })) {
            store.write(1, "a", new byte[0], bytes(10, 1));
            store.write(1, "a", new byte[0], bytes(10, 2));
            assertArrayEquals(bytes(10, 2), store.read(1, "a"));
        }
    }

    @Test
    void anInterruptedWriteLeavesThePreviousBlock() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            store.write(0, "a", new byte[0], bytes(100, 1));
        }
        // A crash between creating the temporary file and renaming it.
        Files.write(dir.resolve("0").resolve("a.tmp"), bytes(37, 9));
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            assertTrue(Files.notExists(dir.resolve("0").resolve("a.tmp")), "removed at open");
            assertArrayEquals(bytes(100, 1), store.read(0, "a"));
            assertEquals(1, store.blockCount());
        }
    }

    @Test
    void aFlippedBitIsDetectedAndTheBlockSetAside() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            store.write(1, "a", new byte[] {7}, bytes(4096, 1));
            Path file = dir.resolve("1").resolve("a");
            try (RandomAccessFile raw = new RandomAccessFile(file.toFile(), "rw")) {
                raw.seek(2000);
                int b = raw.read();
                raw.seek(2000);
                raw.write(b ^ 0x10);
            }
            CorruptBlockException e = assertThrows(CorruptBlockException.class, () -> store.read(1, "a"));
            assertTrue(e.getMessage().contains("checksum"), e.getMessage());
            assertNull(store.read(1, "a"), "set aside: missing from then on");
            assertEquals(0, store.blockCount());
            assertEquals(1, store.setAsideCount());
            try (var corrupt = Files.list(dir.resolve("corrupt"))) {
                assertEquals(1, corrupt.count(), "kept for inspection");
            }
        }
    }

    @Test
    void aTruncatedBlockIsSkippedWhenListingAndRefusedWhenRead() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            store.write(1, "a", new byte[] {7}, bytes(4096, 1));
            store.write(1, "b", new byte[] {8}, bytes(4096, 2));
        }
        try (RandomAccessFile raw =
                new RandomAccessFile(dir.resolve("1").resolve("a").toFile(), "rw")) {
            raw.setLength(1000);
        }
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, true)) {
            List<String> ids = new ArrayList<>();
            store.headers(1, (id, header) -> ids.add(id));
            assertEquals(List.of("b"), ids);
            assertNull(store.read(1, "a"));
            store.write(1, "c", new byte[0], bytes(10, 3));
            assertThrows(CorruptBlockException.class, () -> {
                try (RandomAccessFile raw =
                        new RandomAccessFile(dir.resolve("1").resolve("c").toFile(), "rw")) {
                    raw.setLength(raw.length() - 1);
                }
                store.read(1, "c");
            });
        }
    }

    @Test
    void aFullStoreRefusesTheWriteAndKeepsThePreviousBlock() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, 10_000, true)) {
            store.write(0, "a", new byte[0], bytes(4000, 1));
            store.write(0, "b", new byte[0], bytes(4000, 2));
            IOException full = assertThrows(IOException.class, () -> store.write(0, "c", new byte[0], bytes(4000, 3)));
            assertTrue(full.getMessage().contains("full"), full.getMessage());
            assertThrows(IOException.class, () -> store.write(0, "a", new byte[0], bytes(8000, 4)));
            assertArrayEquals(bytes(4000, 1), store.read(0, "a"));
            assertNull(store.read(0, "c"));
            assertEquals(2, store.blockCount());
            try (var files = Files.list(dir.resolve("0"))) {
                assertEquals(2, files.count(), "no temporary file left");
            }
            store.write(0, "a", new byte[0], bytes(100, 5));
            store.write(0, "c", new byte[0], bytes(4000, 3));
            assertArrayEquals(bytes(4000, 3), store.read(0, "c"));
        }
    }

    @Test
    void aDirectoryServesOneStoreAtATime() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, false)) {
            IOException e = assertThrows(IOException.class, () -> DiskBlockStore.open(dir, Long.MAX_VALUE, false));
            assertTrue(e.getMessage().contains("in use"), e.getMessage());
            store.write(0, "a", new byte[0], new byte[1]);
        }
        DiskBlockStore.open(dir, Long.MAX_VALUE, false).close();
    }

    @Test
    void idsAreSafeFileNames() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, false)) {
            for (String bad : List.of("", "../x", "a/b", "a.tmp", "x".repeat(129))) {
                assertThrows(IllegalArgumentException.class, () -> store.write(0, bad, new byte[0], new byte[1]), bad);
            }
        }
    }

    @Test
    void recordsWhenItsNodeWasLastAlive() throws IOException {
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, false)) {
            assertEquals(0, store.lastAlive());
            store.markAlive(1234);
        }
        try (DiskBlockStore store = DiskBlockStore.open(dir, Long.MAX_VALUE, false)) {
            assertEquals(1234, store.lastAlive());
        }
    }
}
