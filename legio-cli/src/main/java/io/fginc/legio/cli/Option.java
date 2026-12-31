package io.fginc.legio.cli;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.TypeConversionException;

/** Every option of {@code legio}. {@link Commands} says which command accepts which. */
enum Option {
    MEMBER("Member UUID or unique prefix", "<id>", text -> text, "--member"),
    FOR("Duration, default 10m", "<duration>", text -> text, "--for"),
    HEAP("Java heap of the restarted server, such as 8g", "<size>", Option::heap, "--heap"),
    JSON("JSON output", "--json"),
    REPLICATED("Local replica (no TTL, consistency, stats or conditional writes)", "--replicated"),
    CONSISTENCY("ONE, QUORUM or ALL members must answer", "<level>", Option::level, "--consistency"),
    TTL("Expire the entry after this time", "<seconds>", number(0, Integer.MAX_VALUE), "--ttl"),
    OFFSET("Skip the first entries", "<n>", number(0, Integer.MAX_VALUE), "--offset"),
    LIMIT("Entries to print, 50 by default", "<n>", number(1, 500), "--limit"),
    CAPACITY("Capacity chosen when the structure was created", "<n>", number(1, Integer.MAX_VALUE), "--capacity"),
    WAIT("Wait for an element", "<seconds>", number(0, 300), "--wait"),
    TREE("File tree, instead of the selected one", "<name>", text -> text, "--tree"),
    SELECT("Fields to print", "<fields>", text -> text, "--select"),
    AGGREGATE("Function, with its field after a colon", "<fn[:field]>", text -> text, "--aggregate"),
    GROUP_BY("One aggregate for each value of this field", "<field>", text -> text, "--group-by"),
    CLUSTER("Accepted for older scripts", "-c", "--cluster"),
    SERVER("HTTP API of a node", "<url>", text -> text, "--server"),
    TOKEN("Bearer token", "<token>", text -> text, "--token"),
    TOKEN_FILE("File with the bearer token", "<path>", text -> text, "--token-file"),
    HELP("Print the help", "-h", "--help"),
    VERSION("Print the version, the build time and the runtime", "-V", "--version");

    /** The connection, fixed when legio starts. */
    static final List<Option> CONNECTION = List.of(SERVER, TOKEN, TOKEN_FILE);

    /** Read with every command, and explained in the general help only. */
    static final Set<Option> EVERYWHERE = Set.of(SERVER, TOKEN, TOKEN_FILE, HELP, VERSION);

    private final String description;
    private final String label;
    private final ITypeConverter<?> converter;
    private final String[] names;

    /** A flag. */
    Option(String description, String... names) {
        this(description, null, null, names);
    }

    Option(String description, String label, ITypeConverter<?> converter, String... names) {
        this.description = description;
        this.label = label;
        this.converter = converter;
        this.names = names;
    }

    /** The long name. */
    String longName() {
        return names[names.length - 1];
    }

    static boolean exists(String name) {
        return Arrays.stream(values()).anyMatch(o -> List.of(o.names).contains(name));
    }

    /** A new picocli option: it holds the value it reads. */
    OptionSpec spec() {
        var spec = OptionSpec.builder(names).description(description).hidden(this == CLUSTER);
        if (label == null)
            spec.type(boolean.class).arity("0").usageHelp(this == HELP).versionHelp(this == VERSION);
        else spec.type(Object.class).converters(converter).arity("1").paramLabel(label);
        return spec.build();
    }

    private static ITypeConverter<Integer> number(int min, int max) {
        return text -> {
            try {
                int value = Integer.parseInt(text);
                if (value >= min && value <= max) return value;
            } catch (NumberFormatException ignored) {
                // Report the range for both malformed and out-of-range values.
            }
            throw new TypeConversionException("expected an integer in " + min + ".." + max);
        };
    }

    private static String heap(String text) {
        if (text.matches("[1-9][0-9]*[mMgG]")) return text;
        throw new TypeConversionException("expected a size such as 512m or 8g");
    }

    private static String level(String text) {
        String level = text.toUpperCase(Locale.ROOT);
        if (List.of("ONE", "QUORUM", "ALL").contains(level)) return level;
        throw new TypeConversionException("expected ONE, QUORUM or ALL");
    }
}
