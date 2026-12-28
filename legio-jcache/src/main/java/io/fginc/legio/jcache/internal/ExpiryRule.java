package io.fginc.legio.jcache.internal;

import java.io.Serializable;
import java.time.Duration;
import javax.cache.expiry.AccessedExpiryPolicy;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.EternalExpiryPolicy;
import javax.cache.expiry.ExpiryPolicy;
import javax.cache.expiry.ModifiedExpiryPolicy;
import javax.cache.expiry.TouchedExpiryPolicy;

/**
 * The durations of one of the standard expiry policies of {@code javax.cache.expiry}, which answer
 * the same at every call: they can travel to the primary of a key instead of the policy.
 *
 * @param creation milliseconds after a creation, {@link #ETERNAL} or 0 (expired at once)
 * @param access   milliseconds after a read, {@link #UNCHANGED} or {@link #ETERNAL}
 * @param update   milliseconds after an update, {@link #UNCHANGED} or {@link #ETERNAL}
 */
public record ExpiryRule(long creation, long access, long update) implements Serializable {

    /** The expiry stays as it was. */
    public static final long UNCHANGED = -1;

    /** Never expires. */
    public static final long ETERNAL = Long.MAX_VALUE;

    /** The rule of a standard policy; {@code null} for any other policy, asked at each operation. */
    public static ExpiryRule of(ExpiryPolicy policy) {
        Class<?> type = policy.getClass();
        if (type != CreatedExpiryPolicy.class
                && type != AccessedExpiryPolicy.class
                && type != ModifiedExpiryPolicy.class
                && type != TouchedExpiryPolicy.class
                && type != EternalExpiryPolicy.class) {
            return null;
        }
        long creation = code(policy.getExpiryForCreation());
        return new ExpiryRule(
                creation == UNCHANGED ? ETERNAL : creation,
                code(policy.getExpiryForAccess()),
                code(policy.getExpiryForUpdate()));
    }

    private static long code(javax.cache.expiry.Duration duration) {
        if (duration == null) return UNCHANGED;
        if (duration.isEternal()) return ETERNAL;
        return duration.getTimeUnit().toMillis(duration.getDurationAmount());
    }

    /** When an entry expires that was written at {@code now} with {@code code}, not {@link #UNCHANGED}. */
    public static long at(long code, long now) {
        if (code == ETERNAL) return Long.MAX_VALUE;
        long at = now + code;
        return at < now ? Long.MAX_VALUE : at;
    }

    /** The expiry after {@code code}: {@code current} when unchanged. */
    public static long after(long code, long now, long current) {
        return code == UNCHANGED ? current : at(code, now);
    }

    /** Whether a create and an update give the same expiry, whatever the entry held. */
    public boolean symmetric() {
        return creation != 0 && (creation == update || creation == ETERNAL && update == UNCHANGED);
    }

    /** The time to live of a Legio entry that expires at {@code expiresAt}: zero for never. */
    public static Duration ttl(long expiresAt, long now) {
        return expiresAt == Long.MAX_VALUE ? Duration.ZERO : Duration.ofMillis(Math.max(1, expiresAt - now));
    }
}
