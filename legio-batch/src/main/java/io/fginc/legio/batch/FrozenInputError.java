package io.fginc.legio.batch;

/// A frozen source could not be read. An error rather than an exception, so that it stops the packet
/// instead of becoming the result of an index. Do not catch it in a [DurableBatch.Function].
public final class FrozenInputError extends Error {
    private static final long serialVersionUID = 1L;

    FrozenInputError(String message, Throwable cause) {
        super(message, cause);
    }
}
