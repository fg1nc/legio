package io.fginc.legio.console;

import java.util.Locale;
import java.util.Map;

/**
 * Whether the console colors its screen (results, banner, warnings), from {@code LEGIO_LOG_COLOR}:
 * {@code auto} (default) only on an interactive terminal and without a non-empty {@code NO_COLOR}
 * (<a href="https://no-color.org">no-color.org</a>), {@code always}, or {@code never}. The log file
 * never gets colors.
 */
final class Colors {

    /** The variable that selects the mode. */
    static final String VARIABLE = "LEGIO_LOG_COLOR";

    private static final String RESET = "\u001b[0m";

    /** Errors. */
    static final String RED = "\u001b[31m";

    /** Warnings. */
    static final String YELLOW = "\u001b[33m";

    /** Names: keys, paths, members. */
    static final String CYAN = "\u001b[36m";

    private Colors() {}

    /**
     * Whether to color.
     *
     * @param env the environment, read for {@code LEGIO_LOG_COLOR} and {@code NO_COLOR}
     * @param terminal whether the console runs on an interactive terminal
     * @throws IllegalArgumentException when {@code LEGIO_LOG_COLOR} is not auto, always or never
     */
    static boolean enabled(Map<String, String> env, boolean terminal) {
        String mode = env.getOrDefault(VARIABLE, "").strip().toLowerCase(Locale.ROOT);
        return switch (mode) {
            case "", "auto" -> {
                String noColor = env.get("NO_COLOR");
                yield terminal && (noColor == null || noColor.isEmpty());
            }
            case "always" -> true;
            case "never" -> false;
            default ->
                throw new IllegalArgumentException(
                        VARIABLE + " must be auto, always or never, not '" + env.get(VARIABLE) + "'");
        };
    }

    /** {@code text} wrapped in {@code code}; unchanged when {@code color} is false. */
    static String style(String code, String text, boolean color) {
        return color ? code + text + RESET : text;
    }
}
