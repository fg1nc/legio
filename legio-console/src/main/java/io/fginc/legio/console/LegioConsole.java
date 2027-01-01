package io.fginc.legio.console;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cli.CommandSession;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.cli.LegioClient;
import io.fginc.legio.cli.LineEditor;
import io.fginc.legio.reports.LauncherOptions;
import io.fginc.legio.reports.UpdateCheck;
import io.fginc.legio.reports.WebTheme;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

/**
 * Console of a Legio node: run it on two machines of the same network and type
 * {@code put}/{@code get}, {@code upload}/{@code download}/{@code ls}, or run tasks next to the data
 * ({@code fill}, {@code total}, {@code top}, {@code where}, {@code nodes}), on either.
 *
 * <p>Shared commands use {@link CommandSession}, embedded extras use picocli. Results go to the
 * screen ({@link ConsoleOutput}). The node's logs go to a file, {@value #DEFAULT_LOG_FILE} in the
 * working directory or {@code LEGIO_CONSOLE_LOG}; only warnings and errors also reach the screen,
 * one short line each, and {@code logs on} shows every record live. On an interactive terminal the
 * console edits lines with JLine ({@link JLineTerminal}, history in {@code ~/.legio_history}); with
 * standard input or output redirected ({@code ./gradlew console}, a script) it reads plain lines
 * ({@link PlainTerminal}) and the warnings go to standard error.
 */
public final class LegioConsole {

    /** The variable naming the log file. */
    static final String LOG_FILE_VARIABLE = "LEGIO_CONSOLE_LOG";

    /** The log file when {@value #LOG_FILE_VARIABLE} is not set, relative to the working directory. */
    static final String DEFAULT_LOG_FILE = "legio-console.log";

    private static final String KEYS =
            "Keys: Up/Down history, Ctrl-R search the history, Tab complete," + " Ctrl-C clear the line, Ctrl-D quit";

    /** Why {@code tui} refuses to start. */
    static final String NOT_A_TERMINAL = "needs an interactive terminal (standard input and output not redirected);"
            + " run legio-console or legio-console shell for plain lines";

    /** What {@code logs} switches to. */
    enum Switch {
        ON,
        OFF
    }

    private final LegioNode legio;
    private final ConsoleLogs logs;
    private final Path logFile;
    private final ConsoleOutput out;
    private final ConsoleShell shell;
    private final CommandSession session;

    /** The terminal {@link #run} reads, for {@code tui}; null in one-shot mode. */
    private volatile ConsoleTerminal terminal;

    /** What an interactive {@link #run} does once it has greeted. */
    private Runnable greeted = () -> {};

    /**
     * @param legio the local node
     * @param logs the screen's log appender, from {@link ConsoleLogs#install}
     * @param logFile the file every log record goes to
     * @param out where results go
     */
    LegioConsole(LegioNode legio, ConsoleLogs logs, Path logFile, ConsoleOutput out) {
        this(legio, new EmbeddedClient(legio), logs, logFile, out);
    }

    /** With the client the shared commands run on: the full-screen console watches it. */
    LegioConsole(LegioNode legio, LegioClient client, ConsoleLogs logs, Path logFile, ConsoleOutput out) {
        this.legio = legio;
        this.logs = logs;
        this.logFile = logFile;
        this.out = out;
        this.session = new CommandSession(client, out::println, out::error);
        this.shell = new ConsoleShell(
                session,
                List.of(
                        new ComputeCommands(legio, session, out).group(),
                        new CommandGroup(
                                "Console",
                                new NetworkCommand(legio::info, legio::probe, out),
                                new LogTail(legio::info, () -> terminal, out, System.getenv()),
                                new Logs(),
                                new FullScreen())),
                KEYS,
                out);
    }

    /** The commands, for Tab completion and tests. */
    ConsoleShell shell() {
        return shell;
    }

    /** The shared commands' session: the map {@code use} selected, and whether {@code quit} ran. */
    CommandSession session() {
        return session;
    }

    /**
     * The full-screen console on {@code terminal}, until {@code q}, Ctrl-D or {@code quit}.
     *
     * @throws IllegalArgumentException without line editing: input or output redirected
     */
    int tui(ConsoleTerminal terminal) throws IOException {
        LineEditor editor = terminal == null ? null : terminal.editor();
        if (editor == null) {
            throw new IllegalArgumentException(NOT_A_TERMINAL);
        }
        Tui screen = new Tui(
                legio,
                editor.terminal(),
                editor.reader(),
                logs,
                out.color(),
                (client, output) -> new LegioConsole(legio, client, logs, logFile, output));
        return screen.run();
    }

    @Command(name = "tui", description = "full screen: members, partitions, maps, structures, applications, logs")
    final class FullScreen implements ConsoleCommand {
        @Override
        public void run() throws IOException {
            tui(terminal);
        }
    }

    /** Greets, then reads and runs commands until {@code quit} or the end of the input. */
    int run(ConsoleTerminal terminal) throws IOException {
        this.terminal = terminal;
        if (terminal.editor() != null) session.terminal(terminal.editor().terminal());
        int status = 0;
        if (terminal.interactive()) {
            out.println(ClusterCommands.summary(legio.info(), out));
            out.println("Logs in " + out.name(logFile.toAbsolutePath()) + ", warnings also here (logs on: all)");
            out.println("Type help for the commands, quit or Ctrl-D to leave");
            greeted.run();
        }
        while (!session.finished()) {
            String line = terminal.readLine(session.prompt());
            if (line == null) break;
            if (!line.isBlank()) status = shell.execute(line);
        }
        return terminal.interactive() ? 0 : status;
    }

    @Command(name = "logs", description = "show every node log here (on), or warnings and errors only (off)")
    final class Logs implements ConsoleCommand {
        @Parameters(paramLabel = "on|off", arity = "0..1", description = "without it: the current state")
        Switch state;

        @Override
        public void run() {
            if (state != null) {
                logs.showAll(state == Switch.ON);
            }
            boolean all = logs.showsAll();
            out.println((all ? "logs on: every record shown here" : "logs off: warnings and errors shown here")
                    + ", all of them in " + out.name(logFile.toAbsolutePath()));
        }
    }

    /**
     * Starts a node, runs a command or opens a shell, then leaves the cluster before exiting.
     */
    public static void main(String[] args) throws IOException {
        if (args.length > 0 && args[0].equals("--trust-admin")) {
            if (args.length != 1) throw new IllegalArgumentException("Use LEGIO_AUTHORITY_DIR with --trust-admin");
            TrustAdmin.serve(System.out);
            return;
        }
        Map<String, String> env;
        LegioConfig config;
        WebTheme theme;
        JdbcTables databases;
        boolean updates;
        ConsoleOptions line = consoleOptions(args);
        String information = line.options().information(LineEditor.isTerminal());
        if (information != null) {
            System.out.print(information);
            System.out.flush();
            return;
        }
        try {
            env = line.options().environment();
            config = line.config(env);
            theme = WebTheme.of(env.get(WebTheme.VARIABLE));
            databases = line.web() == null ? JdbcTables.NONE : JdbcTables.of(env);
            updates = UpdateCheck.enabled(env, true);
        } catch (IllegalArgumentException e) {
            refuse(line.options().explain(e.getMessage()));
            return;
        }
        // Read by the file commands, which cannot see the options.
        if (line.options().given("LEGIO_FILE_TREE")) {
            System.setProperty("LEGIO_FILE_TREE", env.get("LEGIO_FILE_TREE"));
        }
        WebOptions web = line.web();
        args = line.options().arguments().toArray(String[]::new);
        boolean tui = args.length == 1 && args[0].equals("tui");
        boolean shell = tui || args.length == 0 || (args.length == 1 && args[0].equals("shell"));
        boolean interactive = shell && LineEditor.isTerminal();
        if (tui && !interactive) {
            // Before the node starts: nothing to hand over.
            System.err.println("legio-console tui " + NOT_A_TERMINAL);
            System.exit(ExitCode.USAGE.code());
        }
        boolean color = Colors.enabled(env, interactive);
        Path logFile = logFile(env);
        LineSink errors = LineSink.of(System.err);
        ConsoleLogs logs = ConsoleLogs.install(logFile, errors, color);
        int status;
        try (LegioNode legio = start(config, line.options())) {
            legio.setMemberAttribute("legio.type", "Console");
            // With the page, closing the terminal or killing the process leaves the cluster too.
            if (web != null) Runtime.getRuntime().addShutdownHook(new Thread(legio::shutdown, "legio-console-leave"));
            if (shell) {
                try (ConsoleTerminal terminal = open(interactive)) {
                    LineSink screen = terminal.sink();
                    if (terminal.ownsLogs()) logs.setSink(screen);
                    ConsoleOutput out = new ConsoleOutput(screen, terminal.ownsLogs() ? screen : errors, color);
                    if (terminal.interactive() && config.banner() && !tui)
                        out.println(legio.banner(color).stripTrailing());
                    LegioConsole console = new LegioConsole(
                            legio,
                            new EmbeddedClient(
                                    legio,
                                    new MaintenanceClient(legio, config.trustDirectory(), true, System.getenv())),
                            logs,
                            logFile,
                            out);
                    console.session().systemOutput();
                    terminal.complete(console.shell());
                    if (updates) {
                        console.greeted = () -> UpdateCheck.start(legio.info().version(), out::println);
                    }
                    if (tui) {
                        console.terminal = terminal;
                        status = console.shell().execute("tui");
                    } else {
                        status = web == null
                                ? console.run(terminal)
                                : withPage(
                                        legio, web, console, terminal, out, config.trustDirectory(), theme, databases);
                    }
                } finally {
                    logs.setSink(errors);
                }
            } else {
                ConsoleOutput out = new ConsoleOutput(LineSink.of(System.out), errors, color);
                LegioConsole console = new LegioConsole(
                        legio,
                        new EmbeddedClient(
                                legio, new MaintenanceClient(legio, config.trustDirectory(), true, System.getenv())),
                        logs,
                        logFile,
                        out);
                console.session().systemOutput();
                status = console.shell().execute(List.of(args), System.in);
            }
        }
        if (status != 0) System.exit(status);
    }

    /** The options and the command; a wrong option ends the process. */
    private static ConsoleOptions consoleOptions(String[] args) {
        try {
            return ConsoleOptions.parse(List.of(args), System.getenv());
        } catch (IllegalArgumentException e) {
            refuse(e.getMessage());
            throw e;
        }
    }

    /** The node, or the end of the process with the reason, such as a missing cluster secret. */
    private static LegioNode start(LegioConfig config, LauncherOptions options) {
        try {
            return LegioNode.start(config);
        } catch (LegioException e) {
            System.err.println("legio-console: " + options.explain(e.getMessage()));
            System.exit(ExitCode.SERVER.code());
            throw e;
        }
    }

    /** Ends the process before a node starts, saying why. */
    private static void refuse(String message) {
        System.err.println("legio-console: " + message);
        System.err.println("Run 'legio-console --help' for the options.");
        System.err.flush();
        // Not exit(): the JDK logs it, and the logs are not set up yet. No hook to run either.
        Runtime.getRuntime().halt(ExitCode.USAGE.code());
    }

    /**
     * Runs the shell with the web page next to it ({@link WebConsole}). Quitting the page ends the
     * process, and the shutdown hook leaves the cluster. On a terminal, {@code quit} or Ctrl-D ends
     * both; with a redirected input the page outlives its end, until the page quits.
     */
    private static int withPage(
            LegioNode legio,
            WebOptions options,
            LegioConsole console,
            ConsoleTerminal terminal,
            ConsoleOutput out,
            Path profile,
            WebTheme theme,
            JdbcTables databases)
            throws IOException {
        WebConsole page;
        try {
            page = WebConsole.open(legio, options, out, () -> System.exit(0), profile, theme, databases);
        } catch (IOException e) {
            out.error("Cannot serve the web console on " + options.address() + ": " + e.getMessage());
            return ExitCode.SERVER.code();
        }
        try (page) {
            int status = console.run(terminal);
            if (!terminal.interactive() && !console.session.finished()) page.awaitClosed();
            return status;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        }
    }

    /** {@value #LOG_FILE_VARIABLE}, or {@value #DEFAULT_LOG_FILE} in the working directory. */
    static Path logFile(Map<String, String> env) {
        String file = env.get(LOG_FILE_VARIABLE);
        return Path.of(file == null || file.isBlank() ? DEFAULT_LOG_FILE : file);
    }

    /** JLine on a terminal, plain lines otherwise or when JLine cannot drive the terminal. */
    private static ConsoleTerminal open(boolean interactive) {
        if (interactive) {
            try {
                return new JLineTerminal(
                        LineEditor.open(Path.of(System.getProperty("user.home"), ".legio_history"), null));
            } catch (IOException | RuntimeException e) {
                System.getLogger(LegioConsole.class.getName())
                        .log(System.Logger.Level.WARNING, "No line editing, plain input instead: {0}", e.toString());
            }
        }
        return new PlainTerminal(System.in, System.out, interactive);
    }
}
