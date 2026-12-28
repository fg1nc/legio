package io.fginc.legio.console;

import java.util.concurrent.Callable;

/**
 * A console command: a picocli {@code @Command} class whose {@code @Parameters} and {@code @Option}
 * fields picocli fills before each {@link #run()}. Results go to the {@link ConsoleOutput} the
 * command was built with. A bad argument is reported by throwing {@link IllegalArgumentException}
 * (shown as {@code <command>: <message>}); any other exception is shown as {@code <command> failed:
 * <Type>: <message>} (see {@link ConsoleShell}).
 */
interface ConsoleCommand extends Callable<Integer> {

    /** Does the work, once the fields are set. */
    void run() throws Exception;

    /** Runs the command for picocli; a successful invocation exits with zero. */
    @Override
    default Integer call() throws Exception {
        run();
        return 0;
    }
}
