package io.fginc.legio.engine;

import io.fginc.legio.api.LegioException;

/**
 * The user code of a task threw. {@link #exception()} is the exception serialized by the
 * task runtime of the member that ran it, {@code null} when it could not be serialized;
 * the message is its text.
 */
public final class TaskFailure extends LegioException {

    private final transient byte[] exception;

    public TaskFailure(String message, byte[] exception) {
        super(message);
        this.exception = exception;
    }

    public byte[] exception() {
        return exception;
    }
}
