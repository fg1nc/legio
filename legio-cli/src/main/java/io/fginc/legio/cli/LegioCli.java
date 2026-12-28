package io.fginc.legio.cli;

import java.io.BufferedOutputStream;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/** Entry point of the {@code legio} command; see {@link Cli} and {@code legio help}. */
public final class LegioCli {
    private LegioCli() {}

    /// Runs the command with the process environment and UTF-8 output, then exits with the command's
    /// status code.
    ///
    /// @param args command-line options and positional arguments
    public static void main(String[] args) {
        // UTF-8 whatever the locale: values are UTF-8 text on the server, and scripts pipe them.
        var out = new PrintStream(
                new BufferedOutputStream(new FileOutputStream(FileDescriptor.out)), false, StandardCharsets.UTF_8);
        var err = new PrintStream(new FileOutputStream(FileDescriptor.err), true, StandardCharsets.UTF_8);
        ExitCode code = new Cli(System.getenv(), System.in, out, err, true).run(args);
        out.flush();
        err.flush();
        System.exit(code.code());
    }
}
