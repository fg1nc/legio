package io.fginc.legio.cli;

import java.io.Closeable;
import java.io.Console;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.jline.keymap.KeyMap;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.Reference;
import org.jline.reader.UserInterruptException;
import org.jline.reader.impl.DefaultParser;
import org.jline.reader.impl.history.DefaultHistory;
import org.jline.terminal.Attributes;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.jline.terminal.spi.SystemStream;
import org.jline.terminal.spi.TerminalProvider;

/** JLine editing, history and completion for both the HTTP shell and an embedded node. */
public final class LineEditor implements Closeable {
    private final Terminal terminal;
    private final DefaultParser parser =
            new DefaultParser().quoteChars(new char[] {'"'}).escapeChars(new char[0]);
    private final List<Completer> completers = new ArrayList<>();
    private final LineReader reader;
    private final PrintStream warnings;
    private boolean warned;

    LineEditor(Terminal terminal, Path history) {
        this(terminal, history, System.err);
    }

    LineEditor(Terminal terminal, Path history, PrintStream warnings) {
        this.terminal = terminal;
        this.warnings = warnings;
        // Ctrl-C cancels the current input. A node must never exit without handing its data over.
        Attributes attributes = terminal.getAttributes();
        attributes.setLocalFlag(Attributes.LocalFlag.ISIG, false);
        terminal.setAttributes(attributes);
        var builder = LineReaderBuilder.builder()
                .terminal(terminal)
                .appName("legio")
                .parser(parser)
                .completer((r, line, candidates) -> completers.forEach(c -> c.complete(r, line, candidates)))
                .history(new DefaultHistory() {
                    @Override
                    public void save() throws IOException {
                        if (privateHistory(history)) super.save();
                    }

                    @Override
                    public void add(Instant time, String line) {
                        // History is updated before parsing, including rejected commands and pasted lines.
                        if (!line.replace("\"", "").contains("--token")) super.add(time, line);
                    }
                })
                .option(LineReader.Option.DISABLE_EVENT_EXPANSION, true)
                .option(LineReader.Option.HISTORY_IGNORE_DUPS, true);
        if (privateHistory(history)) builder.variable(LineReader.HISTORY_FILE, history);
        reader = builder.build();
        reader.getKeyMaps().get(LineReader.MAIN).bind(new Reference(LineReader.KILL_WHOLE_LINE), KeyMap.ctrl('C'));
    }

    /**
     * JLine creates new files owner-only on POSIX. An unsafe existing file is left untouched: the
     * session keeps its history in memory and says so once on the error output.
     */
    private boolean privateHistory(Path path) {
        String problem = historyProblem(path);
        if (problem != null && !warned) {
            warned = true;
            warnings.println("History not saved: " + shown(path) + " " + problem + ".");
            warnings.flush();
        }
        return problem == null;
    }

    /** Why {@code path} cannot hold the history; {@code null} when it can. */
    private static String historyProblem(Path path) {
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return null;
        if (Files.isSymbolicLink(path)) return "is a symbolic link (replace it with a regular file to save it again)";
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) return "is not a regular file";
        try {
            return Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)
                            .containsAll(Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS))
                    ? null
                    : "is readable or writable by others (chmod 600 to save it again)";
        } catch (UnsupportedOperationException nonPosix) {
            return null;
        } catch (IOException unavailable) {
            return "cannot be checked (" + unavailable.getMessage() + ")";
        }
    }

    /** {@code path} with the home directory written {@code ~}. */
    private static String shown(Path path) {
        Path home = Path.of(System.getProperty("user.home"));
        return path.startsWith(home) && !path.equals(home) ? "~/" + home.relativize(path) : path.toString();
    }

    /** Test stdout independently, including a shell fed from a pipe. */
    static boolean outputIsTerminal() {
        if (isTerminal()) return true;
        for (String provider : List.of("ffm", "exec")) {
            try {
                return TerminalProvider.load(provider).isSystemStream(SystemStream.Output);
            } catch (IOException | RuntimeException | LinkageError unavailable) {
                // Try the same fallback as the line editor.
            }
        }
        return false;
    }

    /// {@return whether neither standard input nor output has been redirected}
    public static boolean isTerminal() {
        // Even redirected streams can have a Console: it tells whether it is a terminal.
        Console console = System.console();
        return console != null && console.isTerminal();
    }

    /// Opens the system terminal. Completion can also be added later with [#addCompleter].
    ///
    /// @param history path used to persist the command history
    /// @param complete function producing completion candidates for a token position
    /// @return an editor attached to the system terminal
    /// @throws IOException if the terminal cannot be opened
    public static LineEditor open(Path history, BiFunction<List<String>, Integer, List<String>> complete)
            throws IOException {
        Terminal terminal = TerminalBuilder.builder()
                .name("legio")
                .system(true)
                .providers("ffm,exec")
                .dumb(false)
                .build();
        try {
            LineEditor editor = new LineEditor(terminal, history);
            if (complete != null) editor.addCompleter(completer(complete));
            return editor;
        } catch (RuntimeException | Error failure) {
            terminal.close();
            throw failure;
        }
    }

    /// Adapts the command session's word suggestions to JLine.
    ///
    /// @param complete function producing completion candidates for a token position
    /// @return a JLine adapter for the completion function
    public static Completer completer(BiFunction<List<String>, Integer, List<String>> complete) {
        return (reader, line, candidates) -> {
            for (String value : complete.apply(line.words(), line.wordIndex())) {
                candidates.add(new Candidate(value));
            }
        };
    }

    /// Adds a source of Tab completions before the first read.
    ///
    /// @param completer additional provider of completion candidates
    public void addCompleter(Completer completer) {
        completers.add(completer);
    }

    /// {@return the terminal for a JLine command registry}
    public Terminal terminal() {
        return terminal;
    }

    /// {@return the parser for a JLine command registry}
    public DefaultParser parser() {
        return parser;
    }

    /// {@return the JLine reader, for a screen that edits its own command line but shares this editor's
    /// history, parser and completion (the full-screen console)}
    public LineReader reader() {
        return reader;
    }

    /// One edited line, or null on Ctrl-D.
    ///
    /// @param prompt text shown before accepting input
    /// @return the entered line, or `null` at end of input
    public String readLine(String prompt) {
        try {
            // Percent signs in a map name are literal, not JLine prompt directives.
            return reader.readLine(prompt.replace("%", "%%"));
        } catch (UserInterruptException e) {
            return "";
        } catch (EndOfFileException e) {
            return null;
        }
    }

    /** Ctrl-C belongs to the foreground stream. Join it before letting the shell reuse the client. */
    static void follow(Terminal terminal, Command.Feed feed, LegioClient client, Consumer<String> output)
            throws IOException, InterruptedException {
        var task = new FutureTask<Void>(() -> {
            feed.follow(client, output);
            return null;
        });
        Attributes previous = terminal.enterRawMode();
        try {
            Thread worker = Thread.startVirtualThread(task);
            try {
                while (!task.isDone()) {
                    int key = terminal.reader().read(100);
                    if (key == 3 || key == 4 || key == -1) return;
                }
                task.get();
            } catch (ExecutionException failed) {
                switch (failed.getCause()) {
                    case IOException e -> throw e;
                    case InterruptedException e -> throw e;
                    case RuntimeException e -> throw e;
                    case Error e -> throw e;
                    default -> throw new IOException(failed.getCause());
                }
            } finally {
                worker.interrupt();
                worker.join();
            }
        } finally {
            terminal.setAttributes(previous);
        }
    }

    /// Writes above any line being edited, preserving the input and cursor.
    ///
    /// @param line notification to show without disrupting the current input
    public void printAbove(String line) {
        reader.printAbove(line);
    }

    /// Saves the history and restores the terminal.
    ///
    /// @throws IOException if the terminal cannot be opened
    @Override
    public void close() throws IOException {
        try {
            reader.getHistory().save();
        } finally {
            terminal.close();
        }
    }
}
