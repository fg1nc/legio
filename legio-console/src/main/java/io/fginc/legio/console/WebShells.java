package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.CommandSession;
import java.util.List;

/**
 * Runs the page's commands through the shell's own layers: {@link CommandSession} for the shared
 * commands, {@link ConsoleShell} for the node's (files, compute, cluster), each writing text to a
 * buffer instead of the screen. The page's forms build the words of a command ({@code put},
 * {@code stats --json}, {@code fill}...) and its terminal sends typed lines: there is no other
 * code path to the cluster for them. Words are parsed as in the shell; the forms put {@code --}
 * before what was typed, so that {@code --help} or {@code -42} there is a value, not an option.
 *
 * <p>The terminal has one session, so that {@code use} holds between lines; its lines run one at a
 * time. Each form request gets a fresh shell so selections never leak and a long
 * {@code fill} or {@code queue poll --wait} does not hold the others back.
 */
final class WebShells {

    /**
     * What a command printed.
     *
     * @param code its exit status, as the shell's ({@code 0} done, {@code 1} absent, {@code 2} usage...)
     * @param output its results, lines separated by {@code \n}, empty when none
     * @param errors its error messages, the same way
     * @param finished true after {@code quit} or {@code exit}: the console leaves the cluster
     * @param prompt the terminal's prompt after the command, {@code legio:<map>> } after {@code use}
     */
    record Result(int code, String output, String errors, boolean finished, String prompt) {}

    private final LegioNode legio;
    private final MaintenanceClient maintenance;
    private final Shell terminal;
    private final Object terminalTurn = new Object();
    private volatile String prompt;

    WebShells(LegioNode legio) {
        this(legio, new MaintenanceClient(legio, null, true, System.getenv()));
    }

    WebShells(LegioNode legio, MaintenanceClient maintenance) {
        this.maintenance = maintenance;
        this.legio = legio;
        this.terminal = new Shell();
        this.prompt = terminal.session.prompt();
    }

    /** Runs one command given as words: no quoting, a value may hold spaces or quotes. */
    Result run(List<String> words) {
        return new Shell().run(words);
    }

    /** Runs a line typed in the page's terminal, quoted as in the shell. */
    Result terminal(String line) {
        synchronized (terminalTurn) {
            Result result = terminal.run(CommandSession.split(line));
            prompt = result.prompt();
            return result;
        }
    }

    /** The terminal's prompt, without waiting for a line that runs. */
    String prompt() {
        return prompt;
    }

    /** One session and its shell, used by one request at a time. */
    private final class Shell {
        private final StringBuilder output = new StringBuilder();
        private final StringBuilder errors = new StringBuilder();
        private final CommandSession session;
        private final ConsoleShell shell;

        Shell() {
            ConsoleOutput out = new ConsoleOutput(text -> append(output, text), text -> append(errors, text), false);
            session = new CommandSession(new EmbeddedClient(legio, maintenance), out::println, out::error);
            session.disableStreams();
            shell = new ConsoleShell(
                    session,
                    List.of(
                            new ComputeCommands(legio, session, out).group(),
                            new CommandGroup("Console", new LogTail(legio::info, () -> null, out, System.getenv()))),
                    "",
                    out);
        }

        Result run(List<String> words) {
            synchronized (this) {
                output.setLength(0);
                errors.setLength(0);
            }
            int code = shell.execute(words, null);
            synchronized (this) {
                return new Result(code, strip(output), strip(errors), session.finished(), session.prompt());
            }
        }

        private synchronized void append(StringBuilder buffer, String text) {
            buffer.append(text).append('\n');
        }

        private static String strip(StringBuilder buffer) {
            int end = buffer.length();
            return end > 0 && buffer.charAt(end - 1) == '\n' ? buffer.substring(0, end - 1) : buffer.toString();
        }
    }
}
