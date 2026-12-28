package io.fginc.legio.console;

/**
 * Where the console writes its lines: standard output or error, or a line editor that keeps its
 * prompt below them (JLine's {@code LineReader.printAbove}). Implementations must be thread-safe:
 * node logs arrive from any thread.
 */
@FunctionalInterface
interface LineSink {

    /**
     * Writes {@code text} followed by a line break.
     *
     * @param text one line, or several separated by {@code \n}, without a trailing line break
     */
    void println(String text);

    /** {@code stream}, flushed after each line; locked on it so that lines never interleave. */
    static LineSink of(java.io.PrintStream stream) {
        return text -> {
            synchronized (stream) {
                stream.println(text);
                stream.flush();
            }
        };
    }
}
