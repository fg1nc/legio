package io.fginc.legio.cli;

/** The status the {@code legio} command exits with; scripts test it with {@code $?}. */
public enum ExitCode {
    /** The command did what was asked. */
    OK(0),
    /** {@code get} or {@code del}: the key is not in the map; {@code undeploy}: no such application. Nothing is printed. */
    ABSENT(1),
    /** Wrong command line or unreadable standard input; the command did not reach the server. */
    USAGE(2),
    /** The server could not be reached, timed out or answered with an error. */
    SERVER(3),
    /** The server refused the token: missing or unknown (401), or without the right (403). */
    AUTH(4),
    /** Doctor completed all checks and found a problem. */
    DEGRADED(5),
    /** {@code job result}: the job failed or was cancelled, so it has no result. The message gives its error. */
    JOB_FAILED(6),
    /** {@code workflow check} and {@code workflow submit}: the file or its values have something to correct. */
    INVALID(7);

    private final int code;

    ExitCode(int code) {
        this.code = code;
    }

    /// {@return the process exit status}
    public int code() {
        return code;
    }
}
