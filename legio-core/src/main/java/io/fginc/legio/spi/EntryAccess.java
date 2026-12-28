package io.fginc.legio.spi;

/**
 * How an entry has been used on one node. Node-local bookkeeping, never replicated: a backup that
 * becomes primary starts from what it knows.
 *
 * @param lastAccessMillis last time the entry was read on this node ({@link Clock#millis()});
 *                         0 when it never was. Eviction and max idle take the later of this and
 *                         the entry's write time.
 * @param hits             reads served by this node since the entry was first stored here
 */
public record EntryAccess(long lastAccessMillis, long hits) {

    /** Never read on this node. */
    public static final EntryAccess NONE = new EntryAccess(0, 0);
}
