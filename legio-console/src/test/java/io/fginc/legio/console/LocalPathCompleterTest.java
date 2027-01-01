package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.jline.reader.Candidate;
import org.jline.reader.Parser;
import org.jline.reader.impl.DefaultParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class LocalPathCompleterTest {
    @TempDir
    Path dir;

    private List<Candidate> complete(String command, String prefix) {
        String line = command + " \"" + dir.toString().replace('\\', '/') + "/" + prefix;
        var parsed = new DefaultParser().parse(line, line.length(), Parser.ParseContext.COMPLETE);
        var candidates = new ArrayList<Candidate>();
        new LocalPathCompleter(new CommandLine(new ConsoleShell.Root())).complete(null, parsed, candidates);
        return candidates;
    }

    @Test
    void offersLocalFilesOnlyOnTheLocalSideOfATransfer() throws IOException {
        Files.createFile(dir.resolve("sales report.csv"));
        for (String command : List.of("upload", "download remote")) {
            var matches = complete(command, "sal");
            assertEquals(1, matches.size());
            var file = matches.getFirst();
            assertEquals("sales report.csv", file.displ());
            assertEquals(dir.toString().replace('\\', '/') + "/sales report.csv", file.value());
            assertTrue(file.complete());
        }
        assertTrue(complete("download", "sal").isEmpty());
        assertTrue(complete("upload local", "sal").isEmpty());
    }

    @Test
    void aDirectoryKeepsCompletionOpenAndHiddenNamesNeedADot() throws IOException {
        Files.createDirectory(dir.resolve("orders"));
        Files.createFile(dir.resolve(".hidden"));
        var visible = complete("upload", "");
        assertEquals(1, visible.size());
        assertEquals("orders/", visible.getFirst().displ());
        assertFalse(visible.getFirst().complete());
        assertEquals(".hidden", complete("upload", ".").getFirst().displ());
        assertTrue(complete("upload", "missing/").isEmpty());
    }
}
