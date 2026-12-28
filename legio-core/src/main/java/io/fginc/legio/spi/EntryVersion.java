package io.fginc.legio.spi;

import java.util.Objects;

/**
 * One entry of a partition without its value bytes: what scans that only judge versions need
 * (expiry, statistics, comparison of copies). See {@link PartitionStore#forEachVersion}.
 *
 * @param map       the map the entry belongs to
 * @param key       its serialized key
 * @param timestamp hybrid logical clock timestamp of the write, as in {@link Versioned#timestamp()}
 * @param writer    id of the member that made the write
 * @param expiry    when the value stops being visible; {@link Expiry#NONE} for removal markers
 * @param removed   true for a removal marker
 * @param length    number of value bytes; 0 for a removal marker
 * @param digest    SHA-256 of the value bytes when the store keeps it, else {@code null} (always
 *                  {@code null} for a removal marker)
 */
public record EntryVersion(
        String map,
        byte[] key,
        long timestamp,
        String writer,
        Expiry expiry,
        boolean removed,
        int length,
        byte[] digest) {

    /** Length of a {@link #digest}. */
    public static final int DIGEST_BYTES = 32;

    /// Records the metadata needed to compare a partition entry without loading its value.
    ///
    /// @param map the map the entry belongs to
    /// @param key its serialized key
    /// @param timestamp hybrid logical clock timestamp of the write, as in [Versioned#timestamp()]
    /// @param writer id of the member that made the write
    /// @param expiry when the value stops being visible; [Expiry#NONE] for removal markers
    /// @param removed true for a removal marker
    /// @param length number of value bytes; 0 for a removal marker
    /// @param digest SHA-256 of the value bytes when the store keeps it, else `null` (always `null` for a
    ///     removal marker)
    public EntryVersion {
        Objects.requireNonNull(map, "map");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(writer, "writer");
        Objects.requireNonNull(expiry, "expiry");
        if (digest != null && digest.length != DIGEST_BYTES) {
            throw new IllegalArgumentException("a digest has " + DIGEST_BYTES + " bytes: " + digest.length);
        }
    }

    /// The version of `entry`, without digest.
    ///
    /// @param entry stored entry providing the key and version metadata
    /// @return the version metadata without the value payload
    public static EntryVersion of(StoredEntry entry) {
        Versioned v = entry.value();
        return new EntryVersion(
                entry.map(),
                entry.key(),
                v.timestamp(),
                v.writer(),
                v.expiry(),
                v.removed(),
                v.removed() ? 0 : v.value().length,
                null);
    }

    /// Physical part of the timestamp, as [Versioned#writeMillis()].
    ///
    /// @return the write time in epoch milliseconds
    public long writeMillis() {
        return timestamp >>> 16;
    }

    /// {@return the removal marker of this same version, as {@link Versioned#asRemoved()}}
    public Versioned asRemoved() {
        return new Versioned(null, timestamp, writer, Expiry.NONE);
    }
}
