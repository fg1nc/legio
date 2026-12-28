package io.fginc.legio.stream.api;

import java.io.Serializable;
import java.time.Instant;

/**
 * What a window of a {@link KeyedStream} gives when it fires: the key, the window's bounds and the
 * result of its elements. Its event time downstream is {@code end - 1}.
 *
 * @param key   the key the window belongs to
 * @param start the window's start, in milliseconds since the epoch (inclusive)
 * @param end   the window's end, in milliseconds since the epoch (exclusive)
 * @param value the reduction or aggregation of the window's elements
 * @param <K>   type of the keys
 * @param <R>   type of the result
 */
public record WindowResult<K, R>(K key, long start, long end, R value) implements Serializable {

    /// [#start()] as an instant.
    ///
    /// @return the start of this window as an instant
    public Instant startInstant() {
        return Instant.ofEpochMilli(start);
    }

    /// [#end()] as an instant.
    ///
    /// @return the end of this window as an instant
    public Instant endInstant() {
        return Instant.ofEpochMilli(end);
    }
}
