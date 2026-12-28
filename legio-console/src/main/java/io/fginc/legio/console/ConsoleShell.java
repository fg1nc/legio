package io.fginc.legio.console;

import io.fginc.legio.cli.CommandSession;
import io.fginc.legio.cli.ExitCode;
import java.io.InputStream;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Help;
import picocli.CommandLine.Model.ArgSpec;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Model.PositionalParamSpec;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.ParseResult;
import picocli.CommandLine.UnmatchedArgumentException;

/**
 * Dispatches shared commands to the session and embedded extensions to picocli. Renders {@code help}
 * (every command, grouped and aligned), {@code help <command>} and {@code <command> --help}.
 * Errors never stop the console; they are written in red on the {@link ConsoleOutput}:
 * <ul>
 *   <li>unknown command: {@code unknown command: <word>, type help for the list of commands}</li>
 *   <li>bad or missing argument: {@code <command>: <picocli message>; usage: <synopsis>}</li>
 *   <li>{@link IllegalArgumentException} from the command: {@code <command>: <message>}</li>
 *   <li>a class missing on the node that ran a task ({@link ClassNotFoundException} or
 *       {@link NoClassDefFoundError} anywhere in the causes): {@code <command> failed: a member
 *       cannot load class <name>...}, with what to check, rather than the bare exception</li>
 *   <li>any other exception: {@code <command> failed: <Type>: <message>}, the cause of an
 *       {@link ExecutionException} or {@link CompletionException} rather than the wrapper</li>
 * </ul>
 */
final class ConsoleShell {

    /** The root command: only a holder for the subcommands; {@code help} alone prints its usage. */
    @Command(name = "", subcommands = CommandLine.HelpCommand.class)
    static final class Root implements Runnable {
        @Override
        public void run() {}
    }

    private final CommandSession session;
    private final CommandLine root;
    private final List<CommandGroup> groups;
    private final String footer;
    private final ConsoleOutput out;

    /** Standalone picocli commands. */
    ConsoleShell(List<CommandGroup> groups, String footer, ConsoleOutput out) {
        this(null, groups, footer, out);
    }

    /**
     * @param session the shared commands, or null for a standalone group
     * @param groups the commands, grouped for {@code help}
     * @param footer a last line for {@code help}, e.g. the editing keys
     * @param out where results, help and errors go
     */
    ConsoleShell(CommandSession session, List<CommandGroup> groups, String footer, ConsoleOutput out) {
        this.session = session;
        this.groups = List.copyOf(groups);
        this.footer = footer;
        this.out = out;
        this.root = new CommandLine(new Root());
        for (CommandGroup group : this.groups) {
            for (ConsoleCommand command : group.commands()) {
                CommandLine sub = new CommandLine(command);
                sub.getCommandSpec()
                        .addOption(OptionSpec.builder("-h", "--help")
                                .usageHelp(true)
                                .description("show this help")
                                .build());
                // The picocli synopsis would start with the root's empty name: " put".
                sub.getCommandSpec().usageMessage().customSynopsis(synopsis(sub.getCommandSpec()));
                root.addSubcommand(sub);
            }
        }
        // Set after the subcommands are added: picocli copies these settings to them.
        root.setOut(new PrintWriter(new SinkWriter(out::println), true));
        root.setErr(new PrintWriter(new SinkWriter(out::error), true));
        root.setColorScheme(Help.defaultColorScheme(out.color() ? Help.Ansi.ON : Help.Ansi.OFF));
        root.setCaseInsensitiveEnumValuesAllowed(true);
        root.setParameterExceptionHandler(this::parameterError);
        root.setExecutionExceptionHandler(this::executionError);
        // On the root's own usage message only: CommandLine.setHelpSectionKeys would also change the
        // subcommands' help.
        CommandLine.Model.UsageMessageSpec usage = root.getCommandSpec().usageMessage();
        usage.sectionKeys(List.of(CommandLine.Model.UsageMessageSpec.SECTION_KEY_COMMAND_LIST));
        usage.sectionMap().put(CommandLine.Model.UsageMessageSpec.SECTION_KEY_COMMAND_LIST, help -> commandList());
    }

    /** The picocli command line, for Tab completion. */
    CommandLine commandLine() {
        return root;
    }

    /** Runs one typed line, including quoted values, without consuming any further input. */
    int execute(String line) {
        return execute(CommandSession.split(line), null);
    }

    /** In one-shot mode only, {@code stdin} supplies the value of {@code put ... -}. */
    int execute(List<String> words, InputStream stdin) {
        if (words.isEmpty()) return 0;
        String command = words.getFirst();
        if (session != null) {
            if (words.size() == 1 && (command.equals("help") || command.equals("--help") || command.equals("-h"))) {
                out.println(session.help());
                out.println(commandList().stripTrailing());
                return 0;
            }
            boolean extensionHelp = command.equals("help")
                    && words.size() > 1
                    && root.getSubcommands().containsKey(words.get(1));
            // The shared "log" sets levels; the console adds "log tail" to it, and help shows both.
            if (extensionHelp && session.handles(words.get(1))) session.execute(words, stdin);
            boolean tail =
                    words.size() > 1 && command.equals("log") && words.get(1).equals("tail");
            if (!extensionHelp && !tail && session.handles(command)) {
                return session.execute(words, stdin).code();
            }
        }
        return root.execute(words.toArray(String[]::new));
    }

    /** Also complete map names in the embedded commands that accept an optional map. */
    List<String> complete(List<String> words, int wordIndex) {
        if (session == null) return List.of();
        if (wordIndex == 1 && List.of("where", "nodes").contains(words.getFirst())) {
            return session.completeMaps();
        }
        return session.complete(words, wordIndex);
    }

    /** What {@code help} prints: every group and its commands, descriptions aligned, then the footer. */
    String commandList() {
        List<String[]> rows = new ArrayList<>();
        for (CommandGroup group : groups) {
            rows.add(new String[] {group.title(), null});
            for (ConsoleCommand command : group.commands()) {
                CommandSpec spec = CommandLine.Model.CommandSpec.forAnnotatedObject(command);
                String description = String.join(" ", spec.usageMessage().description());
                rows.add(new String[] {synopsis(spec), description});
            }
        }
        int width = rows.stream()
                .filter(r -> r[1] != null)
                .mapToInt(r -> r[0].length())
                .max()
                .orElse(0);
        StringBuilder text = new StringBuilder(session == null ? "Commands:" : "Embedded commands:");
        for (String[] row : rows) {
            if (row[1] == null) {
                text.append("\n  ").append(row[0]);
            } else {
                text.append("\n    ")
                        .append(String.format("%-" + width + "s", row[0]))
                        .append("  ")
                        .append(row[1]);
            }
        }
        text.append("\nhelp <command> or <command> --help: its arguments and options");
        if (!footer.isEmpty()) {
            text.append('\n').append(footer);
        }
        return text.append('\n').toString();
    }

    /**
     * A short synopsis: the name, options other than {@code --help} as {@code [--name=<label>]},
     * then positional parameters ({@code [<label>]} when optional, {@code ...} when repeated).
     */
    static String synopsis(CommandSpec spec) {
        StringBuilder text = new StringBuilder(spec.name());
        for (OptionSpec option : spec.options()) {
            if (option.usageHelp() || option.versionHelp() || option.hidden()) {
                continue;
            }
            text.append(" [").append(option.longestName());
            if (option.arity().max() > 0) {
                text.append('=').append(option.paramLabel());
            }
            text.append(']');
        }
        for (PositionalParamSpec param : spec.positionalParameters()) {
            if (param.hidden()) {
                continue;
            }
            String label = param.paramLabel() + (param.arity().max() > 1 ? "..." : "");
            text.append(' ').append(required(param) ? label : "[" + label + "]");
        }
        return text.toString();
    }

    private static boolean required(ArgSpec param) {
        return param.arity().min() > 0;
    }

    private int parameterError(ParameterException e, String[] args) {
        CommandLine command = e.getCommandLine();
        if (command == root && e instanceof UnmatchedArgumentException) {
            out.error("unknown command: " + args[0] + ", type help for the list of commands");
        } else {
            out.error(command.getCommandName() + ": " + e.getMessage() + "; usage: "
                    + synopsis(command.getCommandSpec()));
        }
        return ExitCode.USAGE.code();
    }

    private int executionError(Exception e, CommandLine command, ParseResult parsed) {
        Throwable cause = (e instanceof ExecutionException || e instanceof CompletionException) && e.getCause() != null
                ? e.getCause()
                : e;
        String name = command.getCommandName();
        if (cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            out.error(name + " interrupted");
        } else if (cause instanceof IllegalArgumentException) {
            out.error(name + ": " + cause.getMessage());
        } else if (missingClass(cause) instanceof String missing) {
            out.error(name + " failed: a member cannot load class " + missing
                    + "; every member must run the same version of Legio, and the classes of a task must"
                    + " be on its classpath or deployed with it");
        } else {
            out.error(name + " failed: " + cause.getClass().getSimpleName()
                    + (cause.getMessage() == null ? "" : ": " + cause.getMessage()));
        }
        return (cause instanceof IllegalArgumentException ? ExitCode.USAGE : ExitCode.SERVER).code();
    }

    /** The name of the class a {@link ClassNotFoundException} or {@link NoClassDefFoundError} in the causes names. */
    private static String missingClass(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof ClassNotFoundException || t instanceof NoClassDefFoundError) {
                return t.getMessage() == null ? "(unnamed)" : t.getMessage().replace('/', '.');
            }
        }
        return null;
    }
}
