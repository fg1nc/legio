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

    private boolean attempt(String writeId, String text) throws IOException {
        Path temporary = PartFiles.temporary(dir, writeId, 0, EXTENSION);
        Files.writeString(temporary, text);
        return PartFiles.commit(temporary, PartFiles.written(dir, writeId, 0, EXTENSION));
    }
}
