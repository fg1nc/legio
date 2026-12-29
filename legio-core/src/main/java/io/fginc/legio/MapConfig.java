package io.fginc.legio;

import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.EvictionPolicy;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Settings of one map, given by name in {@link LegioConfig.Builder#map(String, MapConfig)}. A map
 * without settings uses {@link #DEFAULT}: entries never expire and the map has no size limit.
 *
 * <pre>{@code
 * LegioConfig.builder()
 *     .map("sessions", MapConfig.builder().maxIdle(Duration.ofMinutes(30)).build())
 *     .map("cache-*", MapConfig.builder().timeToLive(Duration.ofMinutes(5)).maxSize(100_000).build())
 * }</pre>
 *
 * <p>Give every node the same settings: the primary of a key applies them, and any node can
 * become primary.
 */
public final class MapConfig {

    /** No expiry, no size limit. */
    public static final MapConfig DEFAULT = builder().build();

    private final Duration timeToLive;
    private final Duration maxIdle;
    private final int maxSize;
    private final EvictionPolicy evictionPolicy;
    private final boolean encrypted;
    private final boolean encryptKeys;
    private final MapStoreConfig store;
    private final Map<String, IndexType> indexes;
    private final NearCacheConfig nearCache;
    private final int minClusterSize;
    private final QuorumOn quorumOn;
    private final ConflictResolver<?, ?> conflictResolver;
    private final boolean persistent;
    private final Storage storage;

    /** Where a data member keeps the entries of the map; see {@link Builder#storage}. */
    public enum Storage {
        /** On the Java heap (default). */
        HEAP,
        /**
         * In native memory, outside the heap: the garbage collector never sees the entries. Needs the
         * {@code legio-offheap} module on every data member.
         */
        OFF_HEAP
    }

    /** Which operations {@link Builder#minClusterSize} protects; see {@link Builder#quorumOn}. */
    public enum QuorumOn {
        /** Writes only (default): reads still answer, from the side of the split they run on. */
        WRITES,
        /** Reads only: writes are accepted on any side, reads refused on a side that is too small. */
        READS,
        /** Reads and writes. */
        READS_AND_WRITES;

        /// {@return whether reads are refused without quorum}
        public boolean reads() {
            return this != WRITES;
        }

        /// {@return whether writes (entry processors and {@code clear()} included) are refused without
        /// quorum}
        public boolean writes() {
            return this != READS;
        }
    }

    /** How an index finds entries by an attribute; see {@link Builder#index}. */
    public enum IndexType {
        /** By equality: {@code equal} and {@code in} conditions. */
        HASH,
        /** By order: equality and ranges ({@code greaterThan}, {@code between}...). */
        SORTED
    }

    private MapConfig(Builder b) {
        this.timeToLive = b.timeToLive;
        this.maxIdle = b.maxIdle;
        this.maxSize = b.maxSize;
        this.evictionPolicy = b.evictionPolicy;
        this.encrypted = b.encrypted;
        this.encryptKeys = b.encryptKeys;
        this.store = b.store;
        this.indexes = Collections.unmodifiableMap(new LinkedHashMap<>(b.indexes));
        this.nearCache = b.nearCache;
        this.minClusterSize = b.minClusterSize;
        this.quorumOn = b.quorumOn;
        this.conflictResolver = b.conflictResolver;
        this.persistent = b.persistent;
        this.storage = b.storage;
        if (encrypted && !indexes.isEmpty()) {
            throw new IllegalArgumentException(
                    "An encrypted map cannot have indexes: the members only hold sealed values");
        }
        if (encrypted && !ConflictResolver.isLatestWins(conflictResolver)) {
            throw new IllegalArgumentException(
                    "An encrypted map cannot have a conflict resolver: the members only hold sealed values");
        }
    }

    /// Starts a map policy with no entry expiry and no size limit.
    ///
    /// @return a new builder with the default policy
    public static Builder builder() {
        return new Builder();
    }

    /// {@return A builder holding these settings, to derive a variant}
    public Builder toBuilder() {
        return new Builder()
                .timeToLive(timeToLive)
                .maxIdle(maxIdle)
                .maxSize(maxSize)
                .evictionPolicy(evictionPolicy)
                .encrypted(encrypted)
                .encryptKeys(encryptKeys)
                .store(store)
                .indexes(indexes)
                .nearCache(nearCache)
                .minClusterSize(minClusterSize)
                .quorumOn(quorumOn)
                .conflictResolver(conflictResolver)
                .persistent(persistent)
                .storage(storage);
    }

    /// {@return time to live of an entry written without one; {@link Duration#ZERO}: never expires}
    public Duration timeToLive() {
        return timeToLive;
    }

    /// An entry expires once neither read nor written for this long; [Duration#ZERO]: never.
    ///
    /// @return the maximum time between accesses, or zero for no idle limit
    public Duration maxIdle() {
        return maxIdle;
    }

    /// {@return maximum number of entries each data member holds as primary; 0: no limit}
    public int maxSize() {
        return maxSize;
    }

    /// {@return which entry goes when the map is over {@link #maxSize()}}
    public EvictionPolicy evictionPolicy() {
        return evictionPolicy;
    }

    /// {@return whether values are encrypted in the JVM that writes them; see {@link Builder#encrypted}}
    public boolean encrypted() {
        return encrypted;
    }

    /// {@return whether an encrypted map stores the HMAC of each key rather than the key; see {@link
    /// Builder#encryptKeys}}
    public boolean encryptKeys() {
        return encryptKeys;
    }

    /// {@return the external store behind the map; {@code null} when it has none} See {@link
    /// Builder#store}.
    public MapStoreConfig store() {
        return store;
    }

    /// {@return the indexes of the map, by attribute path; see {@link Builder#index}}
    public Map<String, IndexType> indexes() {
        return indexes;
    }

    /// {@return the near cache of the map in this JVM; {@code null} (default): none} See {@link
    /// Builder#nearCache}.
    public NearCacheConfig nearCache() {
        return nearCache;
    }

    /// Data members a member must see for the protected operations; 0: no protection. See
    /// [Builder#minClusterSize].
    ///
    /// @return the number of data members required for protected operations
    public int minClusterSize() {
        return minClusterSize;
    }

    /// {@return the operations {@link #minClusterSize()} protects}
    public QuorumOn quorumOn() {
        return quorumOn;
    }

    /// {@return how two differing copies of an entry are settled; {@link ConflictResolver#latestWins()} by
    /// default} See {@link Builder#conflictResolver}.
    public ConflictResolver<?, ?> conflictResolver() {
        return conflictResolver;
    }

    /// Whether the map's entries are kept on disk across restarts; see [Builder#persistent].
    ///
    /// @return whether the matching map is stored on disk
    public boolean persistent() {
        return persistent;
    }

    /// {@return where data members keep the map's entries; see {@link Builder#storage}}
    public Storage storage() {
        return storage;
    }

    @Override
    public String toString() {
        return "MapConfig[timeToLive=" + timeToLive + ", maxIdle=" + maxIdle + ", maxSize=" + maxSize
                + (persistent ? ", persistent" : "")
                + (storage == Storage.HEAP ? "" : ", " + storage)
                + (encrypted ? ", encrypted" + (encryptKeys ? "" : ", keys in clear") : "")
                + (store == null ? "" : ", " + store)
                + (indexes.isEmpty() ? "" : ", indexes=" + indexes)
                + (minClusterSize == 0 ? "" : ", minClusterSize=" + minClusterSize + " on " + quorumOn)
                + (nearCache == null ? "" : ", nearCache=" + nearCache)
                + (ConflictResolver.isLatestWins(conflictResolver) ? "" : ", conflictResolver=" + conflictResolver)
                + "]";
    }

    /** Configures a distributed map's storage, expiry, indexes and consistency requirements. */
    public static final class Builder {
        private Duration timeToLive = Duration.ZERO;
        private Duration maxIdle = Duration.ZERO;
        private int maxSize;
        private EvictionPolicy evictionPolicy = EvictionPolicy.LRU;
        private boolean encrypted;
        private boolean encryptKeys = true;
        private MapStoreConfig store;
        private final Map<String, IndexType> indexes = new LinkedHashMap<>();
        private NearCacheConfig nearCache;
        private int minClusterSize;
        private QuorumOn quorumOn = QuorumOn.WRITES;
        private ConflictResolver<?, ?> conflictResolver = ConflictResolver.latestWins();
        private boolean persistent;
        private Storage storage = Storage.HEAP;

        private Builder() {}

        /// Where every data member keeps the map's entries (default [Storage#HEAP]). [Storage#OFF_HEAP]
        /// puts keys, values, versions and access records in native memory, which the garbage collector
        /// neither scans nor copies: a map of gigabytes with a small heap and short pauses. It needs the
        /// `legio-offheap` module on the class or module path; the native memory of a member is bounded by
        /// [LegioConfig.Builder#offHeapMaxBytes]. Reads copy the value to the heap as usual. Combines with
        /// [#persistent]: the journal stays on disk, the copy in memory is native. Give every data member
        /// the same setting.
        ///
        /// @param v memory backend for map entries
        /// @return this builder for chaining
        public Builder storage(Storage v) {
            storage = Objects.requireNonNull(v, "storage");
            return this;
        }

        /// `true` keeps the map on the disk of every data member that holds a copy, primary
        /// and backups (default `false`: in memory only). Each change is appended to a journal
        /// of its partition before it is applied, and the journals are folded into snapshots; a
        /// member restarted on the same {@link LegioConfig.Builder#dataDir data directory} finds its
        /// copies again. When a change is on the disk: [LegioConfig.Builder#persistenceSync].
        ///
        /// What the disk holds is exactly what the copy holds: removal markers, expiries and
        /// evictions included (an evicted entry does not come back). An [#encrypted] map is
        /// kept sealed, as the members hold it. The queue of a {@link MapStoreConfig#writeBehind()
        /// write-behind} store is kept with its map. Entry access records (idle time, hits) are not:
        /// after a restart, idleness counts from the restart. Give every data member the same setting.
        ///
        /// @param v whether entries survive restarts through the local journal
        /// @return this builder for chaining
        public Builder persistent(boolean v) {
            persistent = v;
            return this;
        }

        /// Keeps, in each JVM that reads the map with these settings, a copy of the entries it read
        /// (`null`, the default: none). A read found there needs no network call; the primaries send
        /// invalidations when keys change. Only reads of one key use it (`get`, `containsKey`, at the
        /// default level or [io.fginc.legio.api.Consistency#ONE]). Queries, iterations, entry processors
        /// and `QUORUM`/`ALL` reads go to the members. A read served here neither counts on the
        /// primary ([MapStats#hits()])
        /// nor refreshes the entry's idle time there. An encrypted map caches the sealed values: each hit
        /// opens the value again, no plain value stays in memory. See [NearCacheConfig] for the
        /// consistency it gives.
        ///
        /// @param v local cache settings for readers of the map
        /// @return this builder for chaining
        public Builder nearCache(NearCacheConfig v) {
            nearCache = v;
            return this;
        }

        /// Time to live of the entries written without an explicit one (default [Duration#ZERO]: no
        /// expiry). Every write without a time to live starts this delay again, replacing the entry's
        /// previous time to live. Counted in milliseconds from the write.
        ///
        /// @param v lifetime after a write, or zero to disable time-based expiry
        /// @return this builder for chaining
        public Builder timeToLive(Duration v) {
            timeToLive = nonNegative(v, "timeToLive");
            return this;
        }

        /// An entry not read nor written for this long expires (default [Duration#ZERO]: never). Reads are
        /// tracked on the key's primary. After the primary changes (crash, departure), the new one counts
        /// idleness from the moment it took over: an idle entry may then live up to `maxIdle` longer,
        /// never shorter.
        ///
        /// @param v maximum idle duration, or zero to disable idle expiry
        /// @return this builder for chaining
        public Builder maxIdle(Duration v) {
            maxIdle = nonNegative(v, "maxIdle");
            return this;
        }

        /// Maximum number of entries each data member holds as primary (default 0: no limit). Writes
        /// beyond it evict entries chosen by [#evictionPolicy]. The bound is kept per partition (`maxSize`
        /// divided by the number of partitions the member owns), so a member may stay somewhat below it.
        /// Set it well above the partition count (271 by default): every partition keeps at least one
        /// entry. When ownership changes the bound can be exceeded temporarily. The background sweep trims
        /// the excess even if no more writes arrive.
        ///
        /// @param v entry count at which the configured eviction policy applies
        /// @return this builder for chaining
        public Builder maxSize(int v) {
            if (v < 0) {
                throw new IllegalArgumentException("maxSize must be >= 0: " + v);
            }
            maxSize = v;
            return this;
        }

        /// [EvictionPolicy#LRU] by default, or [EvictionPolicy#LFU], or your own.
        ///
        /// @param v policy for selecting entries to evict at the limit
        /// @return this builder for chaining
        public Builder evictionPolicy(EvictionPolicy v) {
            evictionPolicy = Objects.requireNonNull(v, "evictionPolicy");
            return this;
        }

        /// `true` encrypts the map end to end (default `false`): each value is sealed
        /// with AES-256-GCM in the JVM that writes it, before it leaves, and opened in the JVM that
        /// reads it; the members store only sealed bytes and never hold a key. Needs a
        /// {@link LegioConfig.Builder#keyProvider key provider} on every JVM that uses the map, and
        /// only there: data members that just store it need neither the setting nor the keys.
        ///
        /// Every [LegioMap] operation works, conditional ones included. Code that runs on the
        /// members cannot read the map: [ClusterExecutor#aggregate], {@link
        /// ClusterExecutor#submitToKeyOwner} and [TaskContext#map] refuse it. Time to live,
        /// idle time, eviction and statistics work as usual. Each value grows by about 30 bytes, plus
        /// the key when keys are encrypted.
        ///
        /// @param v whether to encrypt the stored contents
        /// @return this builder for chaining
        public Builder encrypted(boolean v) {
            encrypted = v;
            return this;
        }

        /// For an [#encrypted] map: `true` (default) stores HMAC-SHA256 of each key instead of the key,
        /// and the key itself sealed with the value, so the members see neither; `false` leaves keys in
        /// clear, which keeps [LegioMap#localKeySet()] working and saves the key's bytes in each value.
        ///
        /// @param v whether to protect the serialized keys as well as the values
        /// @return this builder for chaining
        public Builder encryptKeys(boolean v) {
            encryptKeys = v;
            return this;
        }

        /// Backs the map with an external store (default `null`: none): read-through on misses, and
        /// write-through or write-behind when the implementation is a [io.fginc.legio.spi.MapStore]. See
        /// [MapStoreConfig]. Expiry, eviction and `clear()` drop entries from memory only, never from the
        /// store. For an [#encrypted] map the store sees sealed bytes only; give this map
        /// `encrypted(true)` on every data member too, so that they hand the store bytes rather than try
        /// to decode them.
        ///
        /// @param v read-through and write policy for the external store
        /// @return this builder for chaining
        public Builder store(MapStoreConfig v) {
            store = v;
            return this;
        }

        /// Keeps an index of `attribute` on each member, for the entries it is primary for, so
        /// that queries with `io.fginc.legio.query.Predicates` on it look up their candidates instead of
        /// testing every entry. Without index, queries give the same results, by scanning.
        ///
        /// `attribute` is a path: a record component, a getter (`name()`,
        /// `getName()`, `isName()`), a public field or a [java.util.Map] key of the
        /// value, dot-separated for nested values (`"address.city"`); `"__key"` for the
        /// key, `"__key.id"` for an attribute of the key.
        ///
        /// Cost: each write to the map deserializes the value on its primary to update the index,
        /// and the members need the value's classes (as for queries). A member builds the index of a
        /// partition when it becomes its primary, within a second or at the first query that needs
        /// it, and drops it when it no longer is. Give every data member the same indexes: a member
        /// without one scans.
        ///
        /// @param attribute path of the attribute to index
        /// @param type [IndexType#HASH] for equality, [IndexType#SORTED] for equality and ranges
        /// @return this builder for chaining
        public Builder index(String attribute, IndexType type) {
            Objects.requireNonNull(attribute, "attribute");
            Objects.requireNonNull(type, "type");
            if (attribute.isBlank()) {
                throw new IllegalArgumentException("Blank index attribute");
            }
            indexes.put(attribute, type);
            return this;
        }

        /// Split-brain protection: the map's operations chosen by [#quorumOn] (writes by
        /// default) are refused, with a [QuorumException], on a member that sees fewer than
        /// `n` data members (default 0: no protection). After a network split, only the side
        /// that still sees `n` members keeps writing, so the other side cannot acknowledge
        /// writes that the heal would then mix with the first side's.
        ///
        /// What a member sees is its own member list: the data members (lite members do not count)
        /// it holds alive or suspected, itself included. A member drops out of it only once declared
        /// dead, {@link LegioConfig.Builder#suspicionTimeout suspicionTimeout} after it stopped
        /// answering, or sooner when its process was killed: during that delay, both sides of a
        /// fresh split still count each other and accept writes. The protection counts again as
        /// soon as the members are seen back.
        ///
        /// Use a strict majority of the data members (`3` of 5): two sides of a split can
        /// then never both have it. A map also refuses until `n` data members have joined, at
        /// startup. The member that applies an operation checks too, under the partition lock: a
        /// write is only stored by a primary that sees enough members. Give every member the same
        /// setting; replication, migrations, repairs and expiry are never refused.
        ///
        /// @param n minimum number of data members for protected operations
        /// @return this builder for chaining
        public Builder minClusterSize(int n) {
            if (n < 0) {
                throw new IllegalArgumentException("minClusterSize must be >= 0: " + n);
            }
            minClusterSize = n;
            return this;
        }

        /// The operations [#minClusterSize] protects: [QuorumOn#WRITES] (default), [QuorumOn#READS] or
        /// [QuorumOn#READS_AND_WRITES]. Reads are `get`, `containsKey`, `size`, iteration and queries;
        /// writes are every change, entry processors (even those that only read) and `clear()`. Statistics
        /// and listeners are never refused.
        ///
        /// @param v operations subject to the minimum cluster size
        /// @return this builder for chaining
        public Builder quorumOn(QuorumOn v) {
            quorumOn = Objects.requireNonNull(v, "quorumOn");
            return this;
        }

        /// How two copies of an entry holding different values are settled (default {@link
        /// ConflictResolver#latestWins()}: the latest write wins). Copies differ after a network
        /// split without {@link #minClusterSize protection}, after writes during the few seconds a
        /// crash takes to be detected, or when a copy missed writes. {@link
        /// ConflictResolver#highest} keeps the greatest value, [ConflictResolver#merging] merges
        /// both (a union of sets, a maximum). Read [ConflictResolver] for the rules a resolver
        /// must follow, removals and the version of a merged value.
        ///
        /// Give every data member the same resolver: it runs on the members, which need the
        /// classes of the values. An [#encrypted] map cannot have one. A merge that changes a
        /// member's copy publishes no entry event (listeners do not see it; near caches drop the
        /// partition) and, for a {@link MapStoreConfig#writeBehind() write-behind} map, queues the
        /// merged value for the store.
        ///
        /// @param v policy used to reconcile diverging copies
        /// @return this builder for chaining
        public Builder conflictResolver(ConflictResolver<?, ?> v) {
            conflictResolver = Objects.requireNonNull(v, "conflictResolver");
            return this;
        }

        private Builder indexes(Map<String, IndexType> all) {
            indexes.clear();
            indexes.putAll(all);
            return this;
        }

        /// Creates the map settings to register with the node configuration.
        ///
        /// @return a configuration capturing the selected settings
        public MapConfig build() {
            return new MapConfig(this);
        }

        private static Duration nonNegative(Duration v, String name) {
            Objects.requireNonNull(v, name);
            if (v.isNegative()) {
                throw new IllegalArgumentException(name + " must not be negative: " + v);
            }
            return v;
        }
    }
}
