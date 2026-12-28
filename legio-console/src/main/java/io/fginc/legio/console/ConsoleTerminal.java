package io.fginc.legio.console;

import io.fginc.legio.cli.LineEditor;
import java.io.IOException;

/**
 * Where the console reads its commands and writes its lines: {@link JLineTerminal} on an
 * interactive terminal, {@link PlainTerminal} when standard input or output is redirected.
 */
interface ConsoleTerminal extends AutoCloseable {

    /**
     * Shows {@code prompt} and reads one line.
     *
     * @return the line, empty when the user cancelled it (Ctrl-C), null at the end of the input
     *     (Ctrl-D, end of a script)
     */
    String readLine(String prompt) throws IOException;

    /** Where command results go; async lines written here do not break the line being typed. */
    LineSink sink();

    /**
     * Whether this terminal shows node logs itself: true for a line editor, which must own every
     * write to the screen; false when the logs keep going to standard error.
     */
    boolean ownsLogs();

    /** Show prompts on a terminal even if editing is unavailable. */
    default boolean interactive() {
        return ownsLogs();
    }

    /** Completes command names, options and local paths with Tab from {@code shell}; nothing without line editing. */
    default void complete(ConsoleShell shell) {}

    /** The line editor, whose terminal the full-screen console takes over; null without line editing. */
    default LineEditor editor() {
        return null;
    }

    @Override
    void close() throws IOException;
}
