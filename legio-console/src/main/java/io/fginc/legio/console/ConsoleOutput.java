package io.fginc.legio.console;

/**
 * Where commands write their results: plain lines, without timestamp nor level, through a
 * {@link LineSink} (the line editor's {@code printAbove} on a terminal, standard output
 * otherwise). Colors only help reading: names (keys, paths, members) in cyan, errors in red;
 * numbers and values stay plain. Thread-safe as long as the sink is.
 */
final class ConsoleOutput {

    private final LineSink sink;
    private final LineSink errors;
    private final boolean color;

    /**
     * @param sink where the lines go
     * @param color whether to add ANSI colors, from {@code LEGIO_LOG_COLOR} and {@code NO_COLOR}
     *     ({@link Colors})
     */
    ConsoleOutput(LineSink sink, boolean color) {
        this(sink, sink, color);
    }

    /** With a pipe or in one-shot mode errors go to standard error. */
    ConsoleOutput(LineSink sink, LineSink errors, boolean color) {
        this.sink = sink;
        this.errors = errors;
        this.color = color;
    }

    /** Writes a result line (or several, separated by {@code \n}). */
    void println(String text) {
        sink.println(text);
    }

    /** Writes an error line, in red. */
    void error(String text) {
        errors.println(Colors.style(Colors.RED, text, color));
    }

    /** Whether lines get ANSI colors. */
    boolean color() {
        return color;
    }

    /** {@code name} in cyan, to embed in a line: a key, a path, a member. */
    String name(Object name) {
        return Colors.style(Colors.CYAN, String.valueOf(name), color);
    }
}
