package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import org.jline.terminal.impl.DumbTerminal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LineEditorTest {

    @TempDir
    Path home;

    private final ByteArrayOutputStream warnings = new ByteArrayOutputStream();

    private LineEditor editor(String input) throws IOException {
        var stream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
        var terminal =
                new DumbTerminal("legio", "xterm", stream, OutputStream.nullOutputStream(), StandardCharsets.UTF_8);
        return new LineEditor(
                terminal, home.resolve(".legio_history"), new PrintStream(warnings, true, StandardCharsets.UTF_8));
    }

    private List<String> warningLines() {
        String text = warnings.toString(StandardCharsets.UTF_8);
        return text.isEmpty() ? List.of() : List.of(text.split("\\R"));
    }

    @Test
    void anUnsafeHistoryIsReportedOnceAndAPrivateOneSilently() throws IOException {
        assumeTrue(
                home.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        Path history = home.resolve(".legio_history");
        try (var editor = editor("use cities\r")) {
            assertEquals("use cities", editor.readLine(""));
        }
        assertEquals(List.of(), warningLines(), "a private history says nothing");

        Files.setPosixFilePermissions(history, PosixFilePermissions.fromString("rw-r-----"));
        try (var editor = editor("put cities FR Paris\r")) {
            assertEquals("put cities FR Paris", editor.readLine(""));
        }
        List<String> shared = warningLines();
        assertEquals(1, shared.size(), shared.toString());
        assertTrue(shared.get(0).startsWith("History not saved: "), shared.get(0));
        assertTrue(shared.get(0).contains(".legio_history is readable"), shared.get(0));
        assertTrue(shared.get(0).contains("chmod 600"), shared.get(0));

        warnings.reset();
        Path other = Files.createTempFile(home, "other", ".txt");
        Files.delete(history);
        Files.createSymbolicLink(history, other);
        try (var editor = editor("use cities\r")) {
            assertEquals("use cities", editor.readLine(""));
        }
        List<String> link = warningLines();
        assertEquals(1, link.size(), link.toString());
        assertTrue(link.get(0).contains("is a symbolic link"), link.get(0));
    }

    @Test
    void historyIsPrivateAndAnExistingSharedFileIsLeftAlone() throws IOException {
        assumeTrue(
                home.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        Path history = home.resolve(".legio_history");
        try (var editor = editor("use cities\r")) {
            assertEquals("use cities", editor.readLine(""));
        }
        assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(history)));
        String before = Files.readString(history);
        Files.setPosixFilePermissions(history, PosixFilePermissions.fromString("rw-r--r--"));
        try (var editor = editor("put cities FR Paris\r")) {
            assertEquals("put cities FR Paris", editor.readLine(""));
        }
        assertEquals(before, Files.readString(history));
        assertEquals("rw-r--r--", PosixFilePermissions.toString(Files.getPosixFilePermissions(history)));
    }

    @Test
    void historyDoesNotFollowASymbolicLinkEvenWhenChangedBeforeClose() throws IOException {
        assumeTrue(
                home.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        Path history = home.resolve(".legio_history");
        Path other = Files.createTempFile(home, "other", ".txt");
        try (var editor = editor("put cities FR Paris\r")) {
            assertEquals("put cities FR Paris", editor.readLine(""));
            Files.deleteIfExists(history);
            Files.createSymbolicLink(history, other);
        }
        try (var editor = editor("use cities\r")) {
            assertEquals("use cities", editor.readLine(""));
        }
        assertTrue(Files.isSymbolicLink(history));
        assertEquals("", Files.readString(other));
    }

    @Test
    void tabCompletesCommandsAndMapNamesAndControlCClearsTheLine() throws IOException {
        try (var editor = editor("oops\003us\tci\t\rus\t\"ne\t\r\004")) {
            editor.addCompleter(LineEditor.completer(
                    (words, index) -> index == 0 ? List.of("use", "put") : List.of("cities", "new york")));
            assertEquals("use cities", editor.readLine("legio> ").stripTrailing());
            assertEquals("use \"new york\"", editor.readLine("legio:cities> ").stripTrailing());
            assertNull(editor.readLine("legio> "));
        }
    }

    @Test
    void upRecallsHistoryAcrossSessionsWithoutTokens() throws IOException {
        try (var editor = editor("use cities\r--token secret\rinfo --token=secret\r--to\"ken\"=secret\r")) {
            assertEquals("use cities", editor.readLine(""));
            assertEquals("--token secret", editor.readLine(""));
            assertEquals("info --token=secret", editor.readLine(""));
            assertEquals("--to\"ken\"=secret", editor.readLine(""));
        }
        String history = Files.readString(home.resolve(".legio_history"));
        assertTrue(history.contains("use cities"));
        assertFalse(history.contains("secret"));
        try (var editor = editor("\033OA\r")) {
            assertEquals("use cities", editor.readLine(""));
        }
    }
}
