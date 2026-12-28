package io.fginc.legio;

import java.time.Duration;

/// Aggregate counters and the policy of the JVM serving a map comparison. No entries are read.
///
/// @param name exact map name
/// @param stats cluster statistics, or `null` when a data member could not answer
/// @param timeToLive default TTL configured in this JVM, zero for no default expiry
/// @param nearCache counters from this JVM only, or `null` if no near cache is configured here
public record MapSummary(String name, MapStats stats, Duration timeToLive, NearCacheStats nearCache) {
    /// Maximum number of maps compared in one request to each data member.
    public static final int LIMIT = 20;
}
