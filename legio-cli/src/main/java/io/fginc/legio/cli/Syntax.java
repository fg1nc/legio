package io.fginc.legio.cli;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import picocli.CommandLine;
import picocli.CommandLine.Help.Ansi;
import picocli.CommandLine.MissingParameterException;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Model.PositionalParamSpec;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.ParseResult;
import picocli.CommandLine.UnmatchedArgumentException;

/**
 * What one command accepts, for picocli to parse and document: its arguments, its options and its
 * action, or its verbs. A command with verbs has an action only if it also runs without one.
 *
 * @param name        the words that select it, such as {@code counter add}; empty for {@code legio} itself
 * @param arguments   {@code <required>} then {@code [optional]} arguments, separated by spaces; the last one may
 *                    be {@code [repeated]...}
 * @param options     the options it accepts, besides those of every command
 * @param description one line for the help
 */
record Syntax(
        String name, String arguments, Set<Option> options, String description, Action action, List<Syntax> verbs) {

    @FunctionalInterface
    interface Action {
        Command command(Arguments arguments) throws UsageException;
    }

    static Syntax command(String name, String arguments, Set<Option> options, String description, Action action) {
        return new Syntax(name, arguments, options, description, action, List.of());
    }

    static Syntax group(String name, String description, Action action, Collection<Syntax> verbs) {
        var options = new LinkedHashSet<Option>();
        verbs.forEach(verb -> options.addAll(verb.options));
        return new Syntax(name, "", options, description, action, List.copyOf(verbs));
    }

    /** The last word of the name: what is typed after the command for a verb. */
    String word() {
        return name.substring(name.lastIndexOf(' ') + 1);
    }

    /** The verb {@code word}, or null. */
    Syntax verb(String word) {
        return verbs.stream().filter(v -> v.word().equals(word)).findFirst().orElse(null);
    }

    /** The same command once its first argument is known. */
    Syntax withoutFirstArgument() {
        int space = arguments.indexOf(' ');
        return new Syntax(name, space < 0 ? "" : arguments.substring(space + 1), options, description, action, verbs);
    }

    /** The arguments, or every verb with its own: {@code get <name> | add <name> <delta>}. */
    String synopsis() {
        if (verbs.isEmpty()) return arguments;
        String all = String.join(" | ", forms());
        return action == null ? all : "[" + all + "]";
    }

    /** The verbs, those with the same arguments together. */
    private List<String> forms() {
        var forms = new ArrayList<String>();
        for (int i = 0; i < verbs.size(); i++) {
            String shared = verbs.get(i).arguments;
            var words = new StringBuilder(verbs.get(i).word());
            while (i + 1 < verbs.size() && verbs.get(i + 1).arguments.equals(shared))
                words.append('|').append(verbs.get(++i).word());
            forms.add((words + " " + shared).strip());
        }
        return forms;
    }

    UsageException usage() {
        return new UsageException(("usage: legio " + name + " " + synopsis()).strip());
    }

    /** The usage, the description and the options of this command. */
    String help() {
        var lines = new ArrayList<String>();
        if (action != null) lines.add(("  legio " + name + " " + arguments).stripTrailing());
        forms().forEach(form -> lines.add("  legio " + name + " " + form));
        CommandSpec spec = CommandSpec.create().name("legio " + name);
        spec.usageMessage()
                .synopsisHeading("Usage:%n")
                .customSynopsis(lines.toArray(String[]::new))
                .width(100)
                .description(description)
                .sortOptions(false);
        options.forEach(option -> spec.addOption(option.spec()));
        return new CommandLine(spec)
                .getUsageMessage(Ansi.OFF)
                .replace("\r\n", "\n")
                .strip();
    }

    /**
     * Reads the options up to the first argument, to find the verb behind them. What follows is
     * {@link #operands}, unread.
     */
    ParseResult start(List<String> args) throws UsageException {
        CommandSpec spec = spec();
        spec.addPositional(PositionalParamSpec.builder()
                .index("0..*")
                .arity("0..*")
                .type(List.class)
                .auxiliaryTypes(String.class)
                .build());
        return read(new CommandLine(spec).setStopAtPositional(true), args);
    }

    /** Reads every option and argument of a command without verbs. */
    ParseResult parse(List<String> args) throws UsageException {
        CommandSpec spec = spec();
        String[] labels = arguments.isEmpty() ? new String[0] : arguments.split(" ");
        for (int i = 0; i < labels.length; i++) {
            if (labels[i].endsWith("...")) {
                spec.addPositional(PositionalParamSpec.builder()
                        .index(i + "..*")
                        .arity("0..*")
                        .paramLabel(labels[i])
                        .type(List.class)
                        .auxiliaryTypes(String.class)
                        .build());
                continue;
            }
            spec.addPositional(PositionalParamSpec.builder()
                    .index(Integer.toString(i))
                    .arity(labels[i].startsWith("[") ? "0..1" : "1")
                    .required(!labels[i].startsWith("["))
                    .paramLabel(labels[i])
                    .type(String.class)
                    .build());
        }
        ParseResult line = read(new CommandLine(spec), args);
        // Picocli takes a negative number as an argument. Only an increment may do without "--".
        if (!arguments.endsWith("<delta>")) refuseNumbers(args, operands(line));
        return line;
    }

    private static void refuseNumbers(List<String> args, List<String> operands) throws UsageException {
        int end = args.indexOf("--");
        int afterEnd = end < 0 ? 0 : args.size() - end - 1;
        for (String operand : operands.subList(0, Math.max(0, operands.size() - afterEnd))) {
            if (operand.length() > 1 && operand.startsWith("-")) throw new UsageException("unknown option " + operand);
        }
    }

    /** The arguments read by {@link #start}, or by {@link #parse} in their order. */
    static List<String> operands(ParseResult line) {
        var operands = new ArrayList<String>();
        for (PositionalParamSpec argument : line.matchedPositionals()) {
            Object value = argument.getValue();
            if (value instanceof List<?> several) several.forEach(one -> operands.add((String) one));
            else operands.add((String) value);
        }
        return operands;
    }

    private CommandSpec spec() {
        CommandSpec spec = CommandSpec.create().name("legio");
        options.forEach(option -> spec.addOption(option.spec()));
        Option.EVERYWHERE.forEach(option -> spec.addOption(option.spec()));
        return spec;
    }

    private ParseResult read(CommandLine line, List<String> args) throws UsageException {
        line.setExpandAtFiles(false)
                .setPosixClusteredShortOptionsAllowed(false)
                .setOverwrittenOptionsAllowed(!name.equals("query"));
        try {
            return line.parseArgs(args.toArray(String[]::new));
        } catch (UnmatchedArgumentException e) {
            if (!e.isUnknownOption()) throw usage();
            // Never the value: it may be a token behind a misspelt option.
            String option = e.getUnmatched().getFirst().replaceFirst("=.*", "");
            if (!name.isEmpty() && Option.exists(option))
                throw new UsageException(option + " does not apply to " + name);
            throw new UsageException("unknown option " + option);
        } catch (MissingParameterException e) {
            String options = e.getMissing().stream()
                    .filter(OptionSpec.class::isInstance)
                    .map(option -> ((OptionSpec) option).longestName())
                    .collect(Collectors.joining(", "));
            throw options.isEmpty() ? usage() : new UsageException(options + " needs a value");
        } catch (ParameterException e) {
            throw new UsageException(e.getMessage());
        }
    }
}
