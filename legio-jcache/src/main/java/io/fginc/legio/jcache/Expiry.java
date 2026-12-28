package io.fginc.legio.jcache;

import io.fginc.legio.jcache.internal.ExpiryRule;
import javax.cache.expiry.Duration;
import javax.cache.expiry.ExpiryPolicy;

/**
 * Asks the cache's expiry policy when an entry expires. A policy that throws, or answers
 * {@code null} for a creation, leaves the entry as the specification says: eternal on creation,
 * unchanged on a read or an update.
 */
final class Expiry {

    private final ExpiryPolicy policy;
    private final ExpiryRule rule;

    Expiry(ExpiryPolicy policy) {
        this.policy = policy;
        this.rule = ExpiryRule.of(policy);
    }

    ExpiryPolicy policy() {
        return policy;
    }

    /** The durations of a standard policy, {@code null} for any other one. */
    ExpiryRule rule() {
        return rule;
    }

    /** When an entry created at {@code now} expires; at or before {@code now}: not stored. */
    long creation(long now) {
        try {
            Duration d = policy.getExpiryForCreation();
            return d == null ? CachedValue.NEVER : d.getAdjustedTime(now);
        } catch (Throwable ignored) {
            return CachedValue.NEVER;
        }
    }

    /** When an entry read at {@code now} expires. */
    long access(long now, long current) {
        try {
            Duration d = policy.getExpiryForAccess();
            return d == null ? current : d.getAdjustedTime(now);
        } catch (Throwable ignored) {
            return current;
        }
    }

    /** When an entry updated at {@code now} expires. */
    long update(long now, long current) {
        try {
            Duration d = policy.getExpiryForUpdate();
            return d == null ? current : d.getAdjustedTime(now);
        } catch (Throwable ignored) {
            return current;
        }
    }
}
