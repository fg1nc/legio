package io.fginc.legio.dataset.api;

/**
 * How large the small side of a {@linkplain KeyedDataset#broadcastJoin(KeyedDataset, BroadcastLimit) broadcast join} may
 * be, and what happens beyond. The size is that of its keys and values once serialized, plus 8 bytes an entry. It is
 * known before the first task of the join: a side that is too large is never copied to the members.
 *
 * <p>Each member that runs tasks of the join holds one copy, on its heap, until the job ends: the size counted here plus
 * up to 20 bytes an entry to find them by key. Jobs running at the same time each hold their own.
 *
 * <pre>{@code
 * orders.broadcastJoin(countries);                                          // 16 MiB at most, or the action fails
 * orders.broadcastJoin(products, BroadcastLimit.bytes(100L << 20));         // 100 MiB at most
 * orders.broadcastJoin(products, BroadcastLimit.DEFAULT.withFallback(true)); // an ordinary join beyond 16 MiB
 * }</pre>
 *
 * @param maxBytes most bytes of the small side, from 1 to {@link #MAX_BYTES}
 * @param fallback beyond, whether the action runs again as an ordinary join instead of failing
 */
public record BroadcastLimit(long maxBytes, boolean fallback) {

    /** The largest limit: 1 GiB. */
    public static final long MAX_BYTES = 1L << 30;

    /** 16 MiB; the action fails beyond. */
    public static final BroadcastLimit DEFAULT = bytes(16L << 20);

    /// Checks the limit.
    ///
    /// @param maxBytes most bytes of the small side, from 1 to [#MAX_BYTES]
    /// @param fallback whether a larger side is joined by shuffling both sides instead of failing
    /// @throws IllegalArgumentException if `maxBytes` is out of range
    public BroadcastLimit {
        if (maxBytes < 1 || maxBytes > MAX_BYTES) {
            throw new IllegalArgumentException("A broadcast limit is from 1 to " + MAX_BYTES + " bytes: " + maxBytes);
        }
    }

    /// At most `maxBytes`; the action fails beyond.
    ///
    /// @param maxBytes most bytes of the small side, from 1 to [#MAX_BYTES]
    /// @return a limit without fallback
    public static BroadcastLimit bytes(long maxBytes) {
        return new BroadcastLimit(maxBytes, false);
    }

    /// The same limit, with another answer to a side that is too large. Falling back computes the small side
    /// twice. An action that writes to a [DataSink] still fails when the side outgrows the limit after its
    /// first tasks: that takes a source that changes and a member lost during the job.
    ///
    /// @param fallback `true` to run the action again as an ordinary join
    /// @return a limit of the same size
    public BroadcastLimit withFallback(boolean fallback) {
        return new BroadcastLimit(maxBytes, fallback);
    }
}
