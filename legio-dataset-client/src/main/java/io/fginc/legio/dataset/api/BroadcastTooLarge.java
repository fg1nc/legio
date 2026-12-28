package io.fginc.legio.dataset.api;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.TaskFailure;

/**
 * Failure of a job because a shuffle that one of its stages reads whole on each member is larger than its limit. In the
 * job's state, its exception is a single byte, which no serialized exception is.
 */
public final class BroadcastTooLarge extends LegioException {

    private static final long serialVersionUID = 1L;

    private final boolean resultStarted;

    private BroadcastTooLarge(String message, boolean resultStarted) {
        super(message);
        this.resultStarted = resultStarted;
    }

    /** Whether tasks of the result stage may have run, with the effects of the job's action. */
    public boolean resultStarted() {
        return resultStarted;
    }

    /** What the job's state holds as its exception. */
    public static byte[] encoded(boolean resultStarted) {
        return new byte[] {(byte) (resultStarted ? 1 : 0)};
    }

    /** The failure of a job, from the text and the exception in its state. */
    public static LegioException failure(String error, byte[] exception) {
        if (exception == null) {
            return new LegioException(error);
        }
        return exception.length == 1
                ? new BroadcastTooLarge(error, exception[0] != 0)
                : new TaskFailure(error, exception);
    }
}
