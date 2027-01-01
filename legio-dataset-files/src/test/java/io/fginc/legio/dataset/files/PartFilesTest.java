package io.fginc.legio.dataset.files;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartFilesTest {

    private static final String EXTENSION = ".txt";

    @TempDir
    Path dir;

    /// In an archive, which takes these names whatever the locale.
    @Test
    void listsFilesInAnOrderThatNoSystemChanges() throws IOException {
        var names = List.of("B.txt", "a.txt", "\uD83D\uDE00.txt", "\uFF21.txt");
        try (var archive = FileSystems.newFileSystem(dir.resolve("files.zip"), Map.of("create", "true"))) {
            var root = archive.getPath("/");
            for (String name : names.reversed()) Files.writeString(root.resolve(name), name);
            var found = PartFiles.files(root, EXTENSION);
            assertEquals(
                    names,
                    found.stream().map(file -> file.getFileName().toString()).toList());
        }
    }

    @Test
    void theFirstAttemptWinsAndTheCommitShowsOnlyItsWrite() throws IOException {
        PartFiles.prepare(dir, "w", 1, EXTENSION, false);
        assertTrue(attempt("w", "first"));
        assertFalse(attempt("w", "second"));
        assertTrue(attempt("late", "other write"));
        assertEquals(List.of(), PartFiles.files(dir, EXTENSION), "nothing shows before the commit");

        PartFiles.finish(dir, "w", 1, EXTENSION);

        Path part = dir.resolve("part-00000.txt");
        assertEquals(List.of(part), PartFiles.files(dir, EXTENSION));
        assertEquals("first", Files.readString(part));
        try (var left = Files.list(dir)) {
            assertEquals(2, left.count(), "the part and _SUCCESS");
        }
    }

    @Test
    void aMissingPartitionShowsNoFile() throws IOException {
        PartFiles.prepare(dir, "w", 2, EXTENSION, false);
        assertTrue(attempt("w", "only one"));
        assertThrows(IOException.class, () -> PartFiles.finish(dir, "w", 2, EXTENSION));
        assertEquals(List.of(), PartFiles.files(dir, EXTENSION));
    }

    @Test
    void aWriteIdCannotLeaveTheDirectory() {
        assertThrows(IllegalArgumentException.class, () -> PartFiles.written(dir, "../w", 0, EXTENSION));
    }

    @Test
    void theSameIdWithAnotherExtensionIsRefused() throws IOException {
        PartFiles.prepare(dir, "w", 1, EXTENSION, false);
        assertThrows(IllegalStateException.class, () -> PartFiles.prepare(dir, "w", 1, ".csv", true));
        attempt("w", "x");
        PartFiles.finish(dir, "w", 1, EXTENSION);
        assertThrows(IllegalStateException.class, () -> PartFiles.prepare(dir, "w", 1, ".csv", true));
        assertThrows(IOException.class, () -> PartFiles.finish(dir, "w", 2, EXTENSION));
    }

    @Test
    void theCommitKeepsAwayFromTheFilesOfAnotherOne() throws IOException {
        PartFiles.prepare(dir, "a", 1, EXTENSION, false);
        PartFiles.prepare(dir, "b", 1, EXTENSION, true);
        attempt("a", "from a");
        attempt("b", "from b");
        PartFiles.finish(dir, "a", 1, EXTENSION);

        assertThrows(IOException.class, () -> PartFiles.finish(dir, "b", 1, EXTENSION));
        // Even though it overwrites: a finished after b was prepared.
        assertThrows(IllegalStateException.class, () -> PartFiles.prepare(dir, "b", 1, EXTENSION, true));
        assertEquals("from a", Files.readString(dir.resolve("part-00000.txt")));
        assertEquals("a 1 .txt written\nb 1 .txt replaced\n", Files.readString(dir.resolve("_SUCCESS")));
    }

    @Test
    void filesOfAnotherToolAreOnlyReplacedOnDemand() throws IOException {
        Files.writeString(dir.resolve("part-00000-abc.txt"), "spark");
        Files.writeString(dir.resolve("_SUCCESS"), "{\"name\": \"a committer\"}");
        Files.writeString(dir.resolve("notes.txt"), "kept");
        assertThrows(IllegalStateException.class, () -> PartFiles.prepare(dir, "w", 1, EXTENSION, false));
        assertEquals("spark", Files.readString(dir.resolve("part-00000-abc.txt")));

        PartFiles.prepare(dir, "w", 1, EXTENSION, true);
        attempt("w", "legio");
        PartFiles.finish(dir, "w", 1, EXTENSION);
        assertEquals(List.of(dir.resolve("notes.txt"), dir.resolve("part-00000.txt")), PartFiles.files(dir, EXTENSION));
        assertEquals("w 1 .txt written\n", Files.readString(dir.resolve("_SUCCESS")));
    }

    @Test
    void aDirectoryRemembersALimitedNumberOfWrites() throws IOException {
        for (int i = 0; i <= PartFiles.REMEMBERED + 1; i++) {
            PartFiles.prepare(dir, "w" + i, 1, EXTENSION, true);
            attempt("w" + i, "" + i);
            PartFiles.finish(dir, "w" + i, 1, EXTENSION);
        }
        List<String> lines = Files.readAllLines(dir.resolve("_SUCCESS"));
        assertEquals(PartFiles.REMEMBERED + 1, lines.size());
        assertEquals("w" + (PartFiles.REMEMBERED + 1) + " 1 .txt written", lines.getFirst());
        assertEquals("w1 1 .txt written", lines.getLast());
        PartFiles.prepare(dir, "w1", 1, EXTENSION, true);
        assertEquals("" + (PartFiles.REMEMBERED + 1), Files.readString(dir.resolve("part-00000.txt")));
    }

    @Test
    void runsOfOneWriteAtTheSameTimeDoNotBlockIt() throws Exception {
        for (int round = 0; round < 500; round++) {
            Path directory = dir.resolve("round-" + round);
            stage(directory, "a");
            Callable<Void> finish = () -> {
                PartFiles.finish(directory, "a", 2, EXTENSION);
                return null;
            };
            atTheSameTime(List.of(finish, finish, finish));

            PartFiles.prepare(directory, "a", 2, EXTENSION, false);
            PartFiles.finish(directory, "a", 2, EXTENSION);
            assertEquals(List.of("a", "a"), shown(directory), "round " + round);
            assertEquals("a 2 .txt written\n", Files.readString(directory.resolve("_SUCCESS")));
        }
    }

    @Test
    void twoWritesFinishingAtTheSameTimeAreNeitherMixedNorBlocked() throws Exception {
        for (int round = 0; round < 500; round++) {
            Path directory = dir.resolve("round-" + round);
            stage(directory, "a");
            stage(directory, "b");
            Callable<Void> finishA = () -> {
                PartFiles.finish(directory, "a", 2, EXTENSION);
                return null;
            };
            Callable<Void> finishB = () -> {
                PartFiles.finish(directory, "b", 2, EXTENSION);
                return null;
            };
            atTheSameTime(List.of(finishA, finishB, finishA));

            // Both may have refused the other; run alone, the first one completes unless the other did.
            String expected = "a";
            try {
                PartFiles.finish(directory, "a", 2, EXTENSION);
            } catch (IOException refused) {
                PartFiles.finish(directory, "b", 2, EXTENSION);
                expected = "b";
            }
            assertEquals(List.of(expected, expected), shown(directory), "round " + round);
            assertTrue(Files.readString(directory.resolve("_SUCCESS")).startsWith(expected + " 2 .txt written\n"));
        }
    }

    @Test
    void aWriteThatFindsTheUndecidedCommitOfAnotherIsRefused() throws IOException {
        stage(dir, "a");
        stage(dir, "b");
        // Both stopped after saying they wanted the directory: neither may guess that the other gave up.
        Files.createFile(dir.resolve(".committing.a." + UUID.randomUUID()));
        Files.createFile(dir.resolve(".committing.b." + UUID.randomUUID()));

        assertThrows(IOException.class, () -> PartFiles.finish(dir, "a", 2, EXTENSION));
        assertThrows(IOException.class, () -> PartFiles.finish(dir, "b", 2, EXTENSION));
        assertEquals(List.of(), shown(dir));

        PartFiles.prepare(dir, "a", 2, EXTENSION, true);
        PartFiles.finish(dir, "a", 2, EXTENSION);
        assertEquals(List.of("a", "a"), shown(dir));
    }

    /** Prepares write {@code id} of two partitions in {@code directory}, each holding the id. */
    private static void stage(Path directory, String id) throws IOException {
        PartFiles.prepare(directory, id, 2, EXTENSION, false);
        for (int p = 0; p < 2; p++) {
            Path temporary = PartFiles.temporary(directory, id, p, EXTENSION);
            Files.writeString(temporary, id);
            PartFiles.commit(temporary, PartFiles.written(directory, id, p, EXTENSION));
        }
    }

    private static List<String> shown(Path directory) throws IOException {
        List<String> texts = new ArrayList<>();
        for (Path file : PartFiles.files(directory, EXTENSION)) {
            texts.add(Files.readString(file));
        }
        return texts;
    }

    /** Runs {@code calls} together; any of them may lose a race and fail. */
    private static void atTheSameTime(List<Callable<Void>> calls) throws InterruptedException {
        CyclicBarrier start = new CyclicBarrier(calls.size());
        try (ExecutorService threads = Executors.newFixedThreadPool(calls.size())) {
            threads.invokeAll(calls.stream()
                    .<Callable<Void>>map(call -> () -> {
                        start.await();
                        return call.call();
                    })
                    .toList());
        }
    }

    private boolean attempt(String writeId, String text) throws IOException {
        Path temporary = PartFiles.temporary(dir, writeId, 0, EXTENSION);
        Files.writeString(temporary, text);
        return PartFiles.commit(temporary, PartFiles.written(dir, writeId, 0, EXTENSION));
    }
}
