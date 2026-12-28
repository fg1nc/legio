package io.fginc.legio.spi;

import java.util.Objects;

/**
 * A stored value with the date and author of its write.
 *
 * <p>When two copies of a key differ, the one that {@link #supersedes} the other is kept, on
 * every node: the later {@code timestamp}, then, for equal timestamps, the greater {@code writer}.
 * The {@code expiry} travels with the version but plays no part in that choice.
 *
 * @param value     serialized value; {@code null} marks a removed key (kept to propagate the removal)
 * @param timestamp hybrid logical clock timestamp of the write: physical milliseconds in the upper
 *                  48 bits, a logical counter in the lower 16; compare as plain {@code long}s
 * @param writer    id of the member that made the write; breaks timestamp ties
 * @param expiry    when the value stops being visible; {@link Expiry#NONE} for removal markers
 */
public record Versioned(byte[] value, long timestamp, String writer, Expiry expiry) {

    private static final int LOGICAL_BITS = 16;

    /// Associates a value or removal marker with its timestamp, writer and expiry policy.
    ///
    /// @param value serialized value; `null` marks a removed key (kept to propagate the removal)
    /// @param timestamp hybrid logical clock timestamp of the write: physical milliseconds in the upper 48
    ///     bits, a logical counter in the lower 16; compare as plain `long`s
    /// @param writer id of the member that made the write; breaks timestamp ties
    /// @param expiry when the value stops being visible; [Expiry#NONE] for removal markers
    public Versioned {
        Objects.requireNonNull(writer, "writer");
        Objects.requireNonNull(expiry, "expiry");
    }

    /// A version that never expires.
    ///
    /// @param value serialized value; `null` marks a removed key (kept to propagate the removal)
    /// @param timestamp hybrid logical clock timestamp of the write: physical milliseconds in the upper 48
    ///     bits, a logical counter in the lower 16; compare as plain `long`s
    /// @param writer id of the member that made the write; breaks timestamp ties
    public Versioned(byte[] value, long timestamp, String writer) {
        this(value, timestamp, writer, Expiry.NONE);
    }

    /// {@return whether this version marks a deletion, represented by a null value}
    public boolean removed() {
        return value == null;
    }

    /// Physical part of the timestamp: when the write happened, in milliseconds since the epoch.
    ///
    /// @return the write time in epoch milliseconds
    public long writeMillis() {
        return timestamp >>> LOGICAL_BITS;
    }

    /// {@return the removal marker of this same version: what an expired entry becomes, so that an older
    /// copy of the key arriving later cannot bring a value back}
    public Versioned asRemoved() {
        return new Versioned(null, timestamp, writer, Expiry.NONE);
    }

    /// Whether this version wins over `other`; false for the same version.
    ///
    /// @param other competing version for the same key
    /// @return whether this version takes precedence over the other version
    public boolean supersedes(Versioned other) {
        int byTime = Long.compare(timestamp, other.timestamp);
        return byTime != 0 ? byTime > 0 : writer.compareTo(other.writer) > 0;
    }
}
