package io.fginc.legio.spi;

/**
 * Chooses which entry leaves a map that is over its maximum size. The primary samples a few
 * entries of the partition at random and evicts the one this policy ranks first, as Redis and
 * Hazelcast do: eviction is approximate, not an exact LRU or LFU order.
 *
 * <p>Implementations must be stateless and give the same answer on every node.
 */
@FunctionalInterface
public interface EvictionPolicy {

    /** Least recently used first: the oldest last access goes. Default policy. */
    EvictionPolicy LRU = (a, b) -> Long.compare(a.lastAccessMillis(), b.lastAccessMillis());

    /** Least frequently used first: the fewest reads go, the least recently used among equals. */
    EvictionPolicy LFU = (a, b) -> {
        int byHits = Long.compare(a.hits(), b.hits());
        return byHits != 0 ? byHits : LRU.compare(a, b);
    };

    /// Negative when the entry used as `a` should be evicted before the one used as `b`, positive for the
    /// reverse, 0 when either will do. `lastAccessMillis` is never before the entry's write time.
    ///
    /// @param a first candidate for eviction
    /// @param b second candidate for eviction
    /// @return a negative value when the first entry should be evicted first, positive for the second,
    ///     zero on a tie
    int compare(EntryAccess a, EntryAccess b);
}
