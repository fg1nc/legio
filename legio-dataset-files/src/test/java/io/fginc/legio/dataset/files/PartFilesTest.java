package io.fginc.legio.dataset.files;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.testing.InterruptedFiles;
import io.fginc.legio.dataset.testing.Interruptions;
import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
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

    @Test
    void theEarlierFilesStayUntilTheWriteThatReplacesThemIsComplete() throws IOException {
        stage(dir, "earlier", 3, false);
        PartFiles.finish(dir, "earlier", 3, EXTENSION);

        PartFiles.prepare(dir, "failed", 2, EXTENSION, true);
        attempt("failed", "one of two");
        assertThrows(IOException.class, () -> PartFiles.finish(dir, "failed", 2, EXTENSION));
        assertEquals(List.of("earlier", "earlier", "earlier"), shown(dir));
        assertEquals("earlier 3 .txt written\n", Files.readString(dir.resolve("_SUCCESS")));
        // Another format does not take its place either.
        PartFiles.prepare(dir, "parquet", 1, ".parquet", true);
        assertEquals("earlier 3 .txt written\n", Files.readString(dir.resolve("_SUCCESS")));

        stage(dir, "next", 1, true);
        assertEquals(List.of("earlier", "earlier", "earlier"), shown(dir));
        PartFiles.finish(dir, "next", 1, EXTENSION);
        assertEquals(List.of("next"), shown(dir));
        assertEquals(Set.of("_SUCCESS", "part-00000.txt"), names(dir), "nothing of the failed writes is left");
        assertThrows(IllegalStateException.class, () -> PartFiles.prepare(dir, "failed", 2, EXTENSION, true));
    }

    @Test
    void anEarlierWriteRunAgainLeavesTheOneThatWillReplaceIt() throws IOException {
        stage(dir, "earlier", 2, false);
        PartFiles.finish(dir, "earlier", 2, EXTENSION);
        stage(dir, "next", 2, true);

        PartFiles.prepare(dir, "earlier", 2, EXTENSION, true);
        PartFiles.finish(dir, "earlier", 2, EXTENSION);
        assertEquals(List.of("earlier", "earlier"), shown(dir));

        PartFiles.finish(dir, "next", 2, EXTENSION);
        assertEquals(List.of("next", "next"), shown(dir));
    }

    @Test
    void aFileThatAppearsAfterThePreparationIsNotReplaced() throws IOException {
        stage(dir, "earlier", 1, false);
        PartFiles.finish(dir, "earlier", 1, EXTENSION);
        stage(dir, "next", 1, true);
        Files.writeString(dir.resolve("part-00001-abc.txt"), "another tool");

        assertThrows(IOException.class, () -> PartFiles.finish(dir, "next", 1, EXTENSION));
        assertEquals(List.of("earlier", "another tool"), shown(dir));
        PartFiles.prepare(dir, "next", 1, EXTENSION, true);
        PartFiles.finish(dir, "next", 1, EXTENSION);
        assertEquals(List.of("next"), shown(dir));
    }

    @Test
    void aDirectoryNamedLikeAPartitionIsRefusedBeforeTheWrite() throws IOException {
        Files.createDirectories(dir.resolve("part-00000.txt"));
        assertThrows(IOException.class, () -> PartFiles.prepare(dir, "w", 1, EXTENSION, true));
    }

    /** Whatever the numbers of files, a stop at any step leaves one write in sight, and a way to finish. */
    @Test
    void aReplacementStoppedAtAnyStepIsFinishedByWhoeverComesNext() throws IOException {
        for (int earlier : new int[] {1, 2, 4}) {
            for (After after : After.values()) {
                for (int effect = 1; replacementStopped(earlier, after, effect); effect++) {}
            }
        }
    }

    /** What happens after the stop. */
    private enum After {
        THE_SAME_WRITE,
        ANOTHER_WRITE,
        ANOTHER_WRITE_THAT_FAILS,
        THE_EARLIER_WRITE
    }

    /** {@code false} when the commit has fewer effects than {@code effect}. */
    private boolean replacementStopped(int earlier, After after, int effect) throws IOException {
        String when = earlier + " files, stopped after effect " + effect + ", then " + after;
        Path real = dir.resolve(when.replace(" ", "-"));
        stage(real, "earlier", earlier, false);
        PartFiles.finish(real, "earlier", earlier, EXTENSION);
        stage(real, "next", 2, true);

        Interruptions interruptions = new Interruptions();
        Path cut = PartFiles.path(InterruptedFiles.location(real, interruptions));
        interruptions.stopAfter(effect);
        boolean stopped = false;
        try {
            PartFiles.finish(cut, "next", 2, EXTENSION);
        } catch (Interruptions.Stopped e) {
            stopped = true;
        }
        assertOneWrite(real, earlier, when);

        switch (after) {
            case THE_SAME_WRITE -> {}
            case ANOTHER_WRITE -> {
                stage(real, "third", 3, true);
                assertOneWrite(real, earlier, when);
                PartFiles.finish(real, "third", 3, EXTENSION);
                assertEquals(List.of("third", "third", "third"), shown(real), when);
                assertEquals(4, names(real).size(), when + ": " + names(real));
                return stopped;
            }
            case ANOTHER_WRITE_THAT_FAILS -> {
                PartFiles.prepare(real, "third", 3, EXTENSION, true);
                assertThrows(IOException.class, () -> PartFiles.finish(real, "third", 3, EXTENSION), when);
            }
            case THE_EARLIER_WRITE -> {
                PartFiles.prepare(real, "earlier", earlier, EXTENSION, false);
                PartFiles.finish(real, "earlier", earlier, EXTENSION);
            }
        }
        // Another member may finish it, from what the directory says alone.
        PartFiles.finish(real, "next", 2, EXTENSION);
        assertEquals(List.of("next", "next"), shown(real), when);
        assertTrue(Files.readString(real.resolve("_SUCCESS")).startsWith("next 2 .txt written\n"), when);
        if (after == After.THE_SAME_WRITE) {
            assertEquals(Set.of("_SUCCESS", "part-00000.txt", "part-00001.txt"), names(real), when);
        }
        return stopped;
    }

    /** The files in sight are those of one write, all of them when {@code _SUCCESS} is there. */
    private static void assertOneWrite(Path directory, int earlier, String when) throws IOException {
        List<String> shown = shown(directory);
        assertTrue(Set.copyOf(shown).size() <= 1, when + ": " + shown);
        Path success = directory.resolve("_SUCCESS");
        if (Files.exists(success)) {
            boolean next = Files.readString(success).startsWith("next");
            assertEquals(Collections.nCopies(next ? 2 : earlier, next ? "next" : "earlier"), shown, when);
        }
    }

    @Test
    void runsOfOneReplacementAtTheSameTimeLoseNoFile() throws Exception {
        for (int round = 0; round < 500; round++) {
            Path directory = dir.resolve("round-" + round);
            stage(directory, "earlier", 3, false);
            PartFiles.finish(directory, "earlier", 3, EXTENSION);
            stage(directory, "a", 2, true);
            Callable<Void> finish = () -> {
                PartFiles.finish(directory, "a", 2, EXTENSION);
                return null;
            };
            atTheSameTime(List.of(finish, finish, finish));

            PartFiles.finish(directory, "a", 2, EXTENSION);
            assertEquals(List.of("a", "a"), shown(directory), "round " + round);
            assertTrue(Files.readString(directory.resolve("_SUCCESS")).startsWith("a 2 .txt written\n"));
        }
    }

    @Test
    void twoReplacementsAtTheSameTimeLeaveACompleteResult() throws Exception {
        for (int round = 0; round < 500; round++) {
            Path directory = dir.resolve("round-" + round);
            stage(directory, "earlier", 2, false);
            PartFiles.finish(directory, "earlier", 2, EXTENSION);
            stage(directory, "a", 2, true);
            stage(directory, "b", 2, true);
            atTheSameTime(List.of(
                    () -> {
                        PartFiles.finish(directory, "a", 2, EXTENSION);
                        return null;
                    },
                    () -> {
                        PartFiles.finish(directory, "b", 2, EXTENSION);
                        return null;
                    }));

            List<String> shown = shown(directory);
            assertEquals(2, shown.size(), "round " + round);
            assertEquals(shown.getFirst(), shown.getLast(), "round " + round);
            assertTrue(
                    Files.readString(directory.resolve("_SUCCESS")).startsWith(shown.getFirst() + " 2 .txt written\n"));
        }
    }

    /** A write whose commit was cut short goes on while another one, prepared since, replaces it. */
    @Test
    void aCommitThatGoesOnIsNotMixedWithTheOneThatReplacesIt() throws Exception {
        for (int round = 0; round < 500; round++) {
            Path directory = dir.resolve("round-" + round);
            stage(directory, "cut", 2, false);
            Interruptions interruptions = new Interruptions();
            Path interrupted = PartFiles.path(InterruptedFiles.location(directory, interruptions));
            interruptions.stopAfter(5); // its first file is in sight
            assertThrows(Interruptions.Stopped.class, () -> PartFiles.finish(interrupted, "cut", 2, EXTENSION));
            assertEquals(List.of("cut"), shown(directory));
            stage(directory, "b", 2, true);
            assertEquals(List.of("cut"), shown(directory));
            atTheSameTime(List.of(
                    () -> {
                        PartFiles.finish(directory, "cut", 2, EXTENSION);
                        return null;
                    },
                    () -> {
                        PartFiles.finish(directory, "b", 2, EXTENSION);
                        return null;
                    }));

            // When each refused the other, either can go on alone.
            if (!Files.exists(directory.resolve("_SUCCESS"))) {
                PartFiles.finish(directory, round % 2 == 0 ? "b" : "cut", 2, EXTENSION);
            }
            List<String> shown = shown(directory);
            assertEquals(2, shown.size(), "round " + round);
            assertEquals(shown.getFirst(), shown.getLast(), "round " + round);
            assertTrue(
                    Files.readString(directory.resolve("_SUCCESS")).startsWith(shown.getFirst() + " 2 .txt written\n"));
        }
    }

    private static Set<String> names(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            return files.map(p -> p.getFileName().toString()).collect(Collectors.toSet());
        }
    }

    /** Prepares write {@code id} of two partitions in {@code directory}, each holding the id. */
    private static void stage(Path directory, String id) throws IOException {
        stage(directory, id, 2, false);
    }

    private static void stage(Path directory, String id, int partitions, boolean overwrite) throws IOException {
        PartFiles.prepare(directory, id, partitions, EXTENSION, overwrite);
        for (int p = 0; p < partitions; p++) {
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
