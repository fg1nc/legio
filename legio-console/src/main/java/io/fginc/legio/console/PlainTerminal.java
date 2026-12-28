package io.fginc.legio.console;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/** UTF-8 commands without editing. Prompts are only shown on a terminal. */
final class PlainTerminal implements ConsoleTerminal {
    private final BufferedReader in;
    private final LineSink sink;
    private final PrintStream prompts;

    PlainTerminal(InputStream in, PrintStream out, boolean interactive) {
        this.prompts = interactive ? out : null;
        this.in = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        this.sink = LineSink.of(out);
    }

    @Override
    public String readLine(String prompt) throws IOException {
        if (prompts != null) {
            prompts.print(prompt);
            prompts.flush();
        }
        return in.readLine();
    }

    @Override
    public LineSink sink() {
        return sink;
    }

    @Override
    public boolean interactive() {
        return prompts != null;
    }

    @Override
    public boolean ownsLogs() {
        return false;
    }

    /** Leaves both streams open: they belong to the caller. */
    @Override
    public void close() {}
}
