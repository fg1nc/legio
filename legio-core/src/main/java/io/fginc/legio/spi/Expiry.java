package io.fginc.legio.spi;

/**
 * When an entry stops being visible. The primary decides it when it writes the entry and the
 * entry carries it to every copy, so primary and backups judge the time to live the same way.
 *
 * <p>Times are physical milliseconds since the epoch, compared to {@link Clock#millis()}: the
 * nodes' clocks must be synchronized (NTP) well within the shortest time to live in use.
 *
 * @param expiresAtMillis the entry is expired from this instant on; 0 means no time to live
 * @param maxIdleMillis   the entry expires once it has been neither read nor written for this
 *                        long; 0 means no limit
 */
public record Expiry(long expiresAtMillis, long maxIdleMillis) {

    /** Never expires. Removal markers always carry it. */
    public static final Expiry NONE = new Expiry(0, 0);

    /// Sets non-negative expiry and idle limits. Zero disables the corresponding limit.
    ///
    /// @param expiresAtMillis the entry is expired from this instant on; 0 means no time to live
    /// @param maxIdleMillis the entry expires once it has been neither read nor written for this long; 0
    ///     means no limit
    public Expiry {
        if (expiresAtMillis < 0 || maxIdleMillis < 0) {
            throw new IllegalArgumentException("negative expiry: " + expiresAtMillis + ", " + maxIdleMillis);
        }
    }

    /// {@return whether the entry can never expire}
    public boolean none() {
        return expiresAtMillis == 0 && maxIdleMillis == 0;
    }

    /// Whether the time to live has run out at `nowMillis`.
    ///
    /// @param nowMillis time of the expiry check in epoch milliseconds
    /// @return whether the absolute expiry deadline has passed or been reached
    public boolean ttlExpired(long nowMillis) {
        return expiresAtMillis != 0 && nowMillis >= expiresAtMillis;
    }

    /// Whether the entry is expired at `nowMillis`, given the last time it was read or written
    /// (`lastAccessMillis`).
    ///
    /// @param nowMillis time of the expiry check in epoch milliseconds
    /// @param lastAccessMillis most recent read or write in epoch milliseconds
    /// @return whether the time-to-live or idle deadline has been reached
    public boolean expired(long nowMillis, long lastAccessMillis) {
        return ttlExpired(nowMillis) || maxIdleMillis != 0 && nowMillis - lastAccessMillis >= maxIdleMillis;
    }
}
