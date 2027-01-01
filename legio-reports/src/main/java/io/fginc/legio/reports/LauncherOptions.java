package io.fginc.legio.reports;

import io.fginc.legio.operations.LegioBanner;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import picocli.CommandLine;
import picocli.CommandLine.Help;
import picocli.CommandLine.Model.ArgGroupSpec;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Model.PositionalParamSpec;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.TypeConversionException;
import picocli.CommandLine.UnmatchedArgumentException;

/**
 * The options before a launcher's command, on top of its environment, parsed and documented by
 * picocli from a table of {@link Setting}s. An option wins over its variable. Options are checked
 * before a member starts: an unknown one, a missing value or a secret typed on the command line is
 * refused. They stop at the first other argument, or after {@code --}: what follows belongs to the
 * command.
 */
public final class LauncherOptions {
    private static final String FILE = "_FILE";
    private static final int WIDTH = 100;

    /**
     * What the help says about a launcher.
     *
     * @param program the command's name
     * @param summary one line on what it does
     * @param usage the arguments, one line for each form
     * @param settings every option; sections come in order of appearance
     * @param examples arguments, one line for each example
     */
    public record Launcher(
            String program, String summary, List<String> usage, List<Setting> settings, List<String> examples) {
        /** Copies the lists. */
        public Launcher {
            usage = List.copyOf(usage);
            settings = List.copyOf(settings);
            examples = List.copyOf(examples);
        }
    }

    private final Launcher launcher;
    private final Map<String, String> environment;
    /** The options given that set a variable: the variable, then the option. */
    private final Map<String, String> given = new LinkedHashMap<>();

    private final List<String> own = new ArrayList<>();
    private List<String> arguments = List.of();
    private boolean help;
    private boolean helpAll;
    private boolean version;

    private LauncherOptions(Launcher launcher, Map<String, String> env) {
        this.launcher = launcher;
        this.environment = new HashMap<>(env);
    }

    /**
     * Reads the leading options of {@code args}.
     *
     * @throws IllegalArgumentException for a wrong option; the message is meant for the user and
     *                                  never holds a secret
     */
    public static LauncherOptions parse(Launcher launcher, List<String> args, Map<String, String> env) {
        var options = new LauncherOptions(launcher, env);
        CommandLine line = new CommandLine(spec(launcher, launcher.settings(), true))
                .setStopAtPositional(true)
                .setExpandAtFiles(false);
        CommandLine.ParseResult result;
        try {
            result = line.parseArgs(args.toArray(String[]::new));
        } catch (UnmatchedArgumentException e) {
            String unknown = e.getUnmatched().getFirst();
            int equals = unknown.indexOf('=');
            // Never the value: it may be a secret behind a misspelt option.
            String name = equals < 0 ? unknown : unknown.substring(0, equals);
            List<String> near = e.getSuggestions().stream().limit(3).toList();
            throw new IllegalArgumentException("unknown option " + name
                    + (near.isEmpty() ? "" : "; did you mean " + String.join(" or ", near) + "?"));
        } catch (ParameterException e) {
            throw new IllegalArgumentException(e.getMessage());
        }
        options.helpAll = result.hasMatchedOption("--help-all");
        options.help = options.helpAll || result.isUsageHelpRequested();
        options.version = result.isVersionHelpRequested();
        for (Setting setting : launcher.settings()) {
            if (result.hasMatchedOption(setting.option())) {
                options.set(setting, result.matchedOption(setting.option()));
            }
        }
        if (result.hasMatchedPositional(0))
            options.arguments = List.copyOf(result.matchedPositionalValue(0, List.of()));
        return options;
    }

    /** The environment with the options applied and each {@code LEGIO_*_FILE} read ({@link SecretFiles}). */
    public Map<String, String> environment() {
        return SecretFiles.resolve(environment);
    }

    /** Whether an option set {@code variable}. */
    public boolean given(String variable) {
        return given.containsKey(variable);
    }

    /** The options without variable, as {@code --name} or {@code --name=value}. */
    public List<String> own() {
        return List.copyOf(own);
    }

    /** What follows the options: the command and its arguments. */
    public List<String> arguments() {
        return arguments;
    }

    /**
     * What {@code --help}, {@code --help-all} or {@code --version} prints, or null without them. The
     * first line of the version is {@code <program> <version>}; the banner follows.
     *
     * @param terminal whether it goes to a terminal: colored, unless {@code LEGIO_LOG_COLOR} or
     *                 {@code NO_COLOR} says otherwise, and as wide as the terminal
     */
    public String information(boolean terminal) {
        if (version)
            return LegioBanner.version(
                            launcher.program(), version(), color(environment, terminal), Banner.startupFields())
                    + System.lineSeparator();
        return help ? help(helpAll, color(environment, terminal), terminal) : null;
    }

    /** {@code message} about a variable, naming instead the option that set it. */
    public String explain(String message) {
        String text = String.valueOf(message);
        for (String variable : given.keySet().stream()
                .sorted(Comparator.comparingInt(String::length).reversed())
                .toList()) {
            text = text.replaceAll(
                    "\\b" + Pattern.quote(variable) + "\\b", Matcher.quoteReplacement(given.get(variable)));
        }
        return text;
    }

    private void set(Setting setting, OptionSpec option) {
        if (setting.kind() == Setting.Kind.KEYS) {
            Map<String, String> keys = option.getValue();
            keys.forEach((id, path) -> {
                String variable = setting.variable() + id;
                // Key ids ignore case, so do their variables.
                environment.keySet().removeIf(v -> v.equalsIgnoreCase(variable) || v.equalsIgnoreCase(variable + FILE));
                environment.put(variable + FILE, path);
                given.put(variable + FILE, setting.option() + " " + id);
            });
            return;
        }
        String value = String.valueOf(option.<Object>getValue());
        if (setting.variable() == null) {
            own.add(setting.kind() == Setting.Kind.FLAG ? setting.option() : setting.option() + "=" + value);
            return;
        }
        // The variable may be set in its other form, which would contradict the option.
        environment.remove(setting.variable());
        environment.remove(setting.variable() + FILE);
        String variable = setting.kind() == Setting.Kind.SECRET ? setting.variable() + FILE : setting.variable();
        environment.put(variable, value);
        given.put(variable, setting.option());
    }

    private String help(boolean all, boolean color, boolean terminal) {
        List<Setting> shown =
                launcher.settings().stream().filter(s -> all || s.common()).toList();
        CommandSpec spec = spec(launcher, shown, false);
        String program = launcher.program();
        var usage = spec.usageMessage();
        usage.header("@|bold " + program + "|@ " + version(), launcher.summary());
        usage.synopsisHeading("%n@|bold Usage|@%n");
        usage.customSynopsis(
                launcher.usage().stream().map(u -> "  " + program + " " + u).toArray(String[]::new));
        var footer = new ArrayList<String>();
        for (String example : launcher.examples()) footer.add("  " + program + " " + example);
        footer.add("");
        footer.add("Each setting also has a variable: --public-address is LEGIO_PUBLIC_ADDRESS. The option wins.");
        footer.add("Sizes accept the suffixes k, m, g and t.");
        int hidden = launcher.settings().size() - shown.size();
        if (hidden > 0) footer.add(hidden + " more settings: " + program + " --help-all");
        usage.footerHeading("%n@|bold Examples|@%n");
        usage.footer(footer.toArray(String[]::new));
        usage.width(WIDTH).autoWidth(terminal).longOptionsMaxWidth(38);
        return new CommandLine(spec).getUsageMessage(color ? Help.Ansi.ON : Help.Ansi.OFF);
    }

    /** The picocli command; {@code parsing} adds what is accepted or refused but never shown. */
    private static CommandSpec spec(Launcher launcher, List<Setting> settings, boolean parsing) {
        CommandSpec spec = CommandSpec.create().name(launcher.program());
        spec.usageMessage().sortOptions(false);
        var sections = new LinkedHashMap<String, ArgGroupSpec.Builder>();
        int order = 0;
        for (Setting setting : settings) {
            section(sections, setting.group())
                    .addArg(option(setting).order(order++).build());
            if (parsing && setting.kind() == Setting.Kind.SECRET) spec.addOption(refused(setting));
        }
        section(sections, "Help")
                .addArg(OptionSpec.builder("-h", "--help")
                        .usageHelp(true)
                        .description("Show the common options")
                        .order(order++)
                        .build())
                .addArg(OptionSpec.builder("--help-all")
                        .type(boolean.class)
                        .description("Show every option")
                        .order(order++)
                        .build())
                .addArg(OptionSpec.builder("-V", "--version")
                        .versionHelp(true)
                        .description("Show the version, the build time and the runtime")
                        .order(order)
                        .build());
        // Sections are for the help only: in a group, picocli accepts the same option twice.
        if (!parsing) {
            sections.values().forEach(section -> spec.addArgGroup(section.build()));
        } else {
            sections.values().forEach(section -> section.args().forEach(arg -> spec.addOption((OptionSpec) arg)));
            spec.addPositional(PositionalParamSpec.builder()
                    .index("0..*")
                    .arity("0..*")
                    .type(List.class)
                    .auxiliaryTypes(String.class)
                    .build());
        }
        return spec;
    }

    private static ArgGroupSpec.Builder section(Map<String, ArgGroupSpec.Builder> sections, String title) {
        return sections.computeIfAbsent(
                title,
                t -> ArgGroupSpec.builder()
                        .heading("%n@|bold " + t + "|@%n")
                        .order(sections.size())
                        .validate(false));
    }

    private static OptionSpec.Builder option(Setting setting) {
        OptionSpec.Builder option = OptionSpec.builder(setting.option()).description(setting.description());
        return switch (setting.kind()) {
            case FLAG -> option.type(boolean.class).arity("0");
            case BOOLEAN ->
                option.type(Boolean.class).arity("0..1").fallbackValue("true").paramLabel(setting.value());
            case KEYS ->
                option.type(Map.class)
                        .auxiliaryTypes(String.class, String.class)
                        .arity("1")
                        .paramLabel(setting.value());
            case TEXT, CHOICE, SECRET ->
                option.type(String.class)
                        .arity("1")
                        .paramLabel(setting.value())
                        .converters(value -> checked(setting, value));
        };
    }

    private static String checked(Setting setting, String value) {
        if (value.isBlank()) throw new TypeConversionException("it needs a value");
        if (setting.kind() != Setting.Kind.CHOICE) return value;
        List<String> choices = List.of(setting.value().split("\\|"));
        String choice = value.strip().toLowerCase(Locale.ROOT);
        if (choices.contains(choice)) return choice;
        throw new TypeConversionException("expected " + String.join(" or ", choices) + ", not '" + value + "'");
    }

    /** {@code --cluster-secret} itself: other users see the command line in the process list. */
    private static OptionSpec refused(Setting secret) {
        String option = secret.option().substring(0, secret.option().length() - "-file".length());
        return OptionSpec.builder(option)
                .type(String.class)
                .arity("0..1")
                .fallbackValue("")
                .hidden(true)
                .converters(value -> {
                    throw new TypeConversionException("the process list would show the secret; use " + secret.option()
                            + " <path> or the variable " + secret.variable());
                })
                .build();
    }

    private static boolean color(Map<String, String> env, boolean terminal) {
        return switch (env.getOrDefault("LEGIO_LOG_COLOR", "").strip().toLowerCase(Locale.ROOT)) {
            case "always" -> true;
            case "never" -> false;
            default -> terminal && env.getOrDefault("NO_COLOR", "").isEmpty();
        };
    }

    private static String version() {
        String version = io.fginc.legio.LegioNode.class.getPackage().getImplementationVersion();
        return version == null ? "dev" : version;
    }
}
