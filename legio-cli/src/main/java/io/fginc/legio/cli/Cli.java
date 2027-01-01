package io.fginc.legio.cli;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** HTTP launcher. Only the interactive shell opens the system terminal or reads history. */
public final class Cli {
    static final String HELP = """
            Usage: legio [options] [command [arguments]]

            Commands:
              cluster                  Manage Trusted Nodes (cluster --help)
              shell                    Open the interactive shell (default)
            """ + Commands.commands() + """

            legio help <command> lists the options of a command.
            In the shell, use <map> selects a default map. In a single put command, "-" reads standard input.

            Options:
              --server <url>   HTTP API of a node (default: $LEGIO_SERVER, else http://localhost:8080)
              --token-file <path>
                               File with the bearer token (default: $LEGIO_TOKEN, else the file
                               $LEGIO_TOKEN_FILE)
              --token <token>  The token itself: other users see it in the process list
              -h, --help       Print this help
              -V, --version    Print the version, the build time and the runtime
              --               End of options: a key or a value may then start with "-"

            Structure commands accept --json. A queue poll or peek on an empty queue exits with 1.
            Exit status: 0 done, 1 absent, 2 usage error, 3 server unreachable or failed,
            4 token refused (401, 403), 5 doctor found a problem, 6 job failed or was cancelled,
            7 invalid workflow file or values. Incomplete diagnosis exits with 3 or 4.
            """;

    private final Map<String, String> env;
    private final InputStream in;
    private final PrintStream out;
    private final PrintStream err;
    private final boolean systemOutput;

    /// Creates a command runner with the supplied environment and input, output and error streams.
    ///
    /// @param env environment variables used for command defaults
    /// @param in standard input for scripts and command data
    /// @param out destination for normal command output
    /// @param err destination for diagnostics
    public Cli(Map<String, String> env, InputStream in, PrintStream out, PrintStream err) {
        this(env, in, out, err, out == System.out);
    }

    Cli(Map<String, String> env, InputStream in, PrintStream out, PrintStream err, boolean systemOutput) {
        this.systemOutput = systemOutput;
        this.env = Map.copyOf(env);
        this.in = in;
        this.out = out;
        this.err = err;
    }

    /// Runs one command, or reads commands until EOF or quit.
    ///
    /// @param args command-line options and positional arguments
    /// @return the exit code for the invoking process
    public ExitCode run(String... args) {
        if (args.length > 0 && args[0].equals("cluster"))
            return TrustCommands.run(List.of(args).subList(1, args.length), env, out, err);
        Invocation invocation;
        try {
            invocation = CommandLineParser.parse(List.of(args), env);
        } catch (UsageException e) {
            error("legio: " + e.getMessage() + "\nRun 'legio help' for usage.");
            return ExitCode.USAGE;
        }
        if (invocation.command() instanceof Command.Help help && help.topic() == null) {
            out.print(color() ? colored(HELP) : HELP);
            out.flush();
            return ExitCode.OK;
        }
        if (invocation.token() != null && clearToAnotherMachine(invocation.server())) {
            error("legio: warning: the token goes unencrypted to "
                    + invocation.server().getHost() + " over http://: use https://");
        }
        try (HttpBackend client = new HttpBackend(invocation.server(), invocation.token(), env)) {
            CommandSession session = new CommandSession(client, this::print, this::error);
            if (systemOutput) session.systemOutput();
            if (color()) session.color();
            if (invocation.command() instanceof Command.Shell) return shell(session);
            return session.execute(invocation.command(), in);
        } catch (IOException e) {
            error("legio: " + e.getMessage());
            return ExitCode.SERVER;
        }
    }

    private boolean color() {
        return systemOutput
                && LineEditor.isTerminal()
                && env.getOrDefault("NO_COLOR", "").isEmpty();
    }

    /** Titles in bold, options and commands in yellow and bold, as the other launchers' help. */
    static String colored(String help) {
        return help.replaceAll("(?m)^(Usage:|[A-Z][a-z ]+:$)", "\u001b[1m$1\u001b[0m")
                .replaceAll("(?m)^(  +(?:-h, )?(?:-V, )?)(--[a-z-]+)", "$1\u001b[33m$2\u001b[0m")
                .replaceAll("(?m)^  ([a-zA-Z]+)(?= )", "  \u001b[1m$1\u001b[0m");
    }

    private ExitCode shell(CommandSession session) throws IOException {
        boolean terminal = in == System.in && LineEditor.isTerminal();
        try (LineEditor editor = terminal ? openEditor(session) : null) {
            if (editor != null) session.terminal(editor.terminal());
            var lines = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            ExitCode last = ExitCode.OK;
            while (!session.finished()) {
                if (terminal && editor == null) {
                    out.print(session.prompt());
                    out.flush();
                }
                String line = editor == null ? lines.readLine() : editor.readLine(session.prompt());
                if (line == null) break;
                List<String> words = CommandSession.split(line);
                if (!words.isEmpty()) last = session.execute(words);
            }
            return terminal ? ExitCode.OK : last;
        }
    }

    private LineEditor openEditor(CommandSession session) {
        try {
            return LineEditor.open(Path.of(System.getProperty("user.home"), ".legio_history"), session::complete);
        } catch (IOException | RuntimeException e) {
            error("legio: no line editing, using plain input: " + e.getMessage());
            return null;
        }
    }

    private void print(String message) {
        out.print(message + '\n');
        out.flush();
    }

    /** Plain HTTP to a host other than this machine's loopback: whoever is on the path reads the token. */
    static boolean clearToAnotherMachine(java.net.URI server) {
        if (!"http".equals(server.getScheme())) return false;
        String host = server.getHost();
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        if (host.equalsIgnoreCase("localhost")) return false;
        try {
            return !java.net.InetAddress.ofLiteral(host).isLoopbackAddress();
        } catch (IllegalArgumentException name) {
            return true;
        }
    }

    private void error(String message) {
        err.print(message + '\n');
        err.flush();
    }
}
