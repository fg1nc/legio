package io.fginc.legio.dataset.api;

import io.fginc.legio.api.LegioException;

/** A bounded {@link Dataset#collect(long, long)} exceeded a limit. No partial list is returned. */
public final class CollectLimitException extends LegioException {
    /** Which budget ran out. */
    public enum Limit {
        /** The result exceeded the allowed number of rows. */
        ROWS,
        /** The result exceeded the byte budget for collection. */
        BYTES
    }

    private final Limit limit;
    private final long maximum;

    CollectLimitException(Limit limit, long maximum) {
        super("Dataset collection exceeds " + (limit == Limit.ROWS ? "maxRows" : "maxBytes") + "=" + maximum);
        this.limit = limit;
        this.maximum = maximum;
    }

    /// {@return which budget ran out}
    public Limit limit() {
        return limit;
    }

    /// {@return the inclusive limit passed by the caller}
    public long maximum() {
        return maximum;
    }
}
