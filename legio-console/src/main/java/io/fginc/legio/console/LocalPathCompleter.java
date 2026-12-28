package io.fginc.legio.console;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.LineReader;
import org.jline.reader.ParsedLine;
import picocli.CommandLine;
import picocli.CommandLine.Model.PositionalParamSpec;

/**
 * Tab completion of local files and directories for the positional parameters of type {@link Path}
 * ({@code upload <local file>}, {@code download <path> <local file>}); {@code ~/} is the home
 * directory. Cluster paths are strings and are not completed. Command names and options are
 * completed by picocli's completer, next to this one.
 */
final class LocalPathCompleter implements Completer {

    private final CommandLine root;

    LocalPathCompleter(CommandLine root) {
        this.root = root;
    }

    @Override
    public void complete(LineReader reader, ParsedLine line, List<Candidate> candidates) {
        if (line.wordIndex() == 0) {
            return;
        }
        String name = line.words().getFirst();
        if ((name.equals("upload") && line.wordIndex() == 1) || (name.equals("download") && line.wordIndex() == 2)) {
            complete(line.word().substring(0, line.wordCursor()), candidates);
            return;
        }
        CommandLine command = root.getSubcommands().get(line.words().get(0));
        if (command == null) {
            return;
        }
        int position = 0;
        for (int i = 1; i < line.wordIndex(); i++) {
            if (!line.words().get(i).startsWith("-")) {
                position++;
            }
        }
        for (PositionalParamSpec param : command.getCommandSpec().positionalParameters()) {
            if (param.index().contains(position) && param.type() == Path.class) {
                complete(line.word().substring(0, line.wordCursor()), candidates);
                return;
            }
        }
    }

    /** Entries of the typed directory whose name starts with the typed rest; directories end with {@code /}. */
    static void complete(String typed, List<Candidate> candidates) {
        int slash = typed.lastIndexOf('/');
        String dirPart = slash < 0 ? "" : typed.substring(0, slash + 1);
        String namePrefix = typed.substring(slash + 1);
        Path dir = dirPart.isEmpty() ? Path.of("") : Path.of(expandHome(dirPart));
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir.toAbsolutePath())) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                if (!name.startsWith(namePrefix) || (name.startsWith(".") && !namePrefix.startsWith("."))) {
                    continue;
                }
                boolean directory = Files.isDirectory(entry);
                String value = dirPart + name + (directory ? "/" : "");
                candidates.add(new Candidate(value, name + (directory ? "/" : ""), null, null, null, null, !directory));
            }
        } catch (IOException | RuntimeException e) {
            // Nothing to offer: a missing or unreadable directory completes to nothing.
        }
    }

    private static String expandHome(String path) {
        return path.startsWith("~/") ? System.getProperty("user.home") + path.substring(1) : path;
    }
}
