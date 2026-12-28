package io.fginc.legio.cli;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import picocli.CommandLine.ParseResult;

/**
 * Finds the command among the arguments of {@code legio}, then lets picocli read the rest as its
 * {@link Syntax} says. Options may come before or after the command; {@code --} ends them, so that a
 * key or a value may start with {@code -}. A lone {@code -} is an argument (the value of {@code put}
 * read from standard input). Long options take their value as the next argument or after {@code =}.
 */
final class CommandLineParser {
    /** The server when neither {@code --server} nor {@code LEGIO_SERVER} gives one. */
    static final String DEFAULT_SERVER = "http://localhost:8080";

    private CommandLineParser() {}

    /**
     * @param env the environment, for {@code LEGIO_SERVER}, {@code LEGIO_TOKEN} and
     *            {@code LEGIO_TOKEN_FILE} (a file holding the token); an empty variable counts as unset
     */
    static Invocation parse(List<String> args, Map<String, String> env) throws UsageException {
        Parsed parsed = parse(args, false, null);
        String server = parsed.option(Option.SERVER);
        String token = parsed.option(Option.TOKEN);
        String tokenFile = parsed.option(Option.TOKEN_FILE);
        if (token != null && tokenFile != null) throw new UsageException("give --token or --token-file, not both");
        return new Invocation(
                parsed.command(),
                server(server != null ? server : env.get("LEGIO_SERVER")),
                token(token, tokenFile, env));
    }

    /** In a running session the connection is fixed and only shell commands may change the map. */
    static Command local(List<String> args, boolean shell, String currentMap) throws UsageException {
        Parsed parsed = parse(args, shell, currentMap);
        for (Option option : Option.CONNECTION) {
            if (parsed.option(option) != null)
                throw new UsageException("set " + option.longName() + " when starting legio");
        }
        return parsed.command();
    }

    private record Parsed(Command command, ParseResult line) {
        String option(Option option) {
            return line.matchedOptionValue(option.longName(), null);
        }
    }

    private static Parsed parse(List<String> args, boolean shell, String currentMap) throws UsageException {
        Syntax syntax = Commands.LEGIO;
        while (!syntax.verbs().isEmpty()) {
            ParseResult start = syntax.start(args);
            List<String> operands = Syntax.operands(start);
            if (operands.isEmpty()) return new Parsed(withoutVerb(syntax, start, shell), start);
            Syntax verb = syntax.verb(operands.getFirst());
            if (verb == null) {
                throw syntax == Commands.LEGIO
                        ? new UsageException("unknown command " + operands.getFirst())
                        : syntax.usage();
            }
            // The options before the verb belong to it.
            var rest = new ArrayList<>(args.subList(0, args.size() - operands.size()));
            rest.addAll(operands.subList(1, operands.size()));
            args = rest;
            syntax = verb;
        }
        ParseResult line;
        List<String> operands;
        try {
            line = syntax.parse(args);
            operands = Syntax.operands(line);
        } catch (UsageException e) {
            // Without a map, the selected one. It is not a verb's, nor what use selects.
            if (currentMap == null
                    || !Commands.startsWithMap(syntax.name())
                    || syntax.name().equals("use")) throw e;
            try {
                line = syntax.withoutFirstArgument().parse(args);
            } catch (UsageException again) {
                throw e;
            }
            operands = Syntax.operands(line);
            operands.addFirst(currentMap);
        }
        Command information = information(syntax, line);
        if (information != null) return new Parsed(information, line);
        return new Parsed(syntax.action().command(new Arguments(syntax, line, operands, shell)), line);
    }

    private static Command withoutVerb(Syntax syntax, ParseResult line, boolean shell) throws UsageException {
        Command information = information(syntax, line);
        if (information != null) return information;
        if (syntax == Commands.LEGIO
                && syntax.options().stream().anyMatch(option -> line.hasMatchedOption(option.longName())))
            throw new UsageException("missing command");
        if (syntax.action() == null) throw syntax.usage();
        return syntax.action().command(new Arguments(syntax, line, List.of(), shell));
    }

    /** {@code --help} or {@code --version}, or null without them. */
    private static Command information(Syntax syntax, ParseResult line) {
        if (line.isUsageHelpRequested())
            return new Command.Help(
                    syntax == Commands.LEGIO ? null : syntax.name().split(" ")[0]);
        return line.isVersionHelpRequested() ? new Command.Version() : null;
    }

    private static URI server(String text) throws UsageException {
        if (text == null || text.isEmpty()) text = DEFAULT_SERVER;
        try {
            URI uri = new URI(text);
            if (("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) && uri.getHost() != null) {
                return uri;
            }
        } catch (URISyntaxException e) {
            // reported below
        }
        // Even a malformed URL can contain credentials.
        String shown = text.contains("@") || text.contains("?") || text.contains("#") ? "[redacted]" : text;
        throw new UsageException("invalid server URL " + shown + " (expected http://host:port or https://...)");
    }

    static String token(String option, String fileOption, Map<String, String> env) throws UsageException {
        String token = option != null ? option : fileOption != null ? null : env.get("LEGIO_TOKEN");
        String file = fileOption != null ? fileOption : env.get("LEGIO_TOKEN_FILE");
        if ((token == null || token.isEmpty()) && file != null && !file.isEmpty()) {
            try {
                token = java.nio.file.Files.readString(java.nio.file.Path.of(file))
                        .strip();
            } catch (java.io.IOException | RuntimeException e) {
                throw new UsageException("cannot read the token file " + file
                        + (fileOption != null ? " (--token-file)" : " (LEGIO_TOKEN_FILE)"));
            }
        }
        return token == null || token.isEmpty() ? null : token;
    }
}
