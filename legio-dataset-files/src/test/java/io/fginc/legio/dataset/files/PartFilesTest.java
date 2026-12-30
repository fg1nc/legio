package io.fginc.legio.dataset.files;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartFilesTest {

    private static final String EXTENSION = ".txt";

    @TempDir
    Path dir;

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
        assertEquals(
                List.of(dir.resolve("notes.txt"), dir.resolve("part-00000.txt")), PartFiles.files(dir, EXTENSION));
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

    private boolean attempt(String writeId, String text) throws IOException {
        Path temporary = PartFiles.temporary(dir, writeId, 0, EXTENSION);
        Files.writeString(temporary, text);
        return PartFiles.commit(temporary, PartFiles.written(dir, writeId, 0, EXTENSION));
    }
}
