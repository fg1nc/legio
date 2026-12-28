package io.fginc.legio.spi;

import java.util.Comparator;
import java.util.Objects;
import java.util.function.BinaryOperator;

/**
 * Settles two copies of one map entry that hold different values, where the default keeps the
 * latest write ({@link #latestWins()}). Set it per map with {@code MapConfig.Builder.conflictResolver}.
 *
 * <p><b>When it runs.</b> Wherever two copies of a key are reconciled: when a member pulls the copies
 * of a partition it takes over (after a network split heals, after a crash or a join), when a
 * member hands its copy over, during the periodic comparison of copies, and during the read repair
 * of a {@code QUORUM} or {@code ALL} read. A write sent by the primary to its backups is not a
 * conflict: it replaces the backup's copy, as every write replaces the value it was made on.
 *
 * <p><b>Rules every resolver must follow</b>, or the copies stop converging:
 * <ul>
 *   <li><b>associative</b> and <b>idempotent</b>: copies meet two by two, in any order, some of them
 *       several times; {@code resolve(a, resolve(b, c))} must equal {@code resolve(resolve(a, b), c)},
 *       and {@code resolve(a, a)} must be {@code a};</li>
 *   <li><b>deterministic</b>: the same answer on every member, from its arguments only (no clock,
 *       no random, no member state);</li>
 *   <li>its result must <b>serialize to the same bytes</b> on every member: prefer records, sorted
 *       collections ({@code TreeSet}, {@code TreeMap}) or lists to hash-ordered ones.</li>
 * </ul>
 * Commutativity is not required: Legio always passes the two versions in the same order, the older
 * write first (by hybrid logical clock, then by writer), so a tie can be broken toward the newer one.
 * A merge function ({@link #merging}) that is a join (set union, maximum, per-member counters)
 * satisfies all of these.
 *
 * <p><b>The version of the result.</b> A result equal ({@link Object#equals}) to one of the two values
 * keeps that version as it is. A new value takes the version of the newer one: the merged entry is
 * dated like the latest write it contains, so a later write still supersedes it. When a resolver throws,
 * or a value cannot be read, the latest write wins and a warning is logged.
 *
 * <p><b>Removals.</b> A removed key is not passed to the resolver: with a resolver, a live value wins
 * over a removal, whatever their dates (the removal is the empty value of the merge), except the
 * removal marker of the very same write (an expiry), which wins. So a key removed on one side of a
 * split comes back if the other side still holds it; likewise an overwrite with a smaller value is
 * merged with a copy that missed it. Writes that only grow the value (with {@code merge} or
 * {@code compute} on the map) never lose anything; to remove inside a merged value, keep the
 * removal in the value (an observed-remove set).
 *
 * <p><b>Limits.</b> Every data member must have the same resolver for the map: a member without
 * one keeps the latest write and the copies may differ. An encrypted map cannot have one: the
 * members only hold sealed values. A resolver runs on the members, under a partition lock: keep it
 * fast and never call the cluster from it.
 *
 * @param <K> type of the map's keys
 * @param <V> type of the map's values
 */
@FunctionalInterface
public interface ConflictResolver<K, V> {

    /// The value to keep for `key`; never `null`.
    ///
    /// @param key key shared by both versions
    /// @param older the version written first (lower timestamp, then lower writer)
    /// @param newer the version written last
    /// @return the value to retain after reconciliation
    V resolve(K key, Version<V> older, Version<V> newer);

    /**
     * One copy of the entry, as stored.
     *
     * @param value     the value, never {@code null}
     * @param timestamp hybrid logical clock timestamp of the write: milliseconds in the upper 48
     *                  bits, a logical counter in the lower 16
     * @param writer    id of the member that wrote it ({@code Member.uuid()})
     */
    record Version<V>(V value, long timestamp, String writer) {
        /// Associates a candidate value with the timestamp and member that wrote it.
        ///
        /// @param value the value, never `null`
        /// @param timestamp hybrid logical clock timestamp of the write: milliseconds in the upper 48
        ///     bits, a logical counter in the lower 16
        /// @param writer id of the member that wrote it (`Member.uuid()`)
        public Version {
            Objects.requireNonNull(value, "value");
            Objects.requireNonNull(writer, "writer");
        }

        /// {@return when the write happened, in milliseconds since the epoch}
        public long writeMillis() {
            return timestamp >>> 16;
        }
    }

    /// The default: the latest write wins, as if the map had no resolver. Identified by [#isLatestWins].
    ///
    /// @param <K> type of the key whose versions conflict
    /// @param <V> type of the competing values
    /// @return a policy choosing the newest version
    @SuppressWarnings("unchecked")
    static <K, V> ConflictResolver<K, V> latestWins() {
        return (ConflictResolver<K, V>) LatestWins.INSTANCE;
    }

    /// Whether `resolver` is [#latestWins()]: the map settles its conflicts without calling it.
    ///
    /// @param resolver conflict policy to inspect
    /// @return whether the policy uses the built-in latest-wins rule
    static boolean isLatestWins(ConflictResolver<?, ?> resolver) {
        return resolver == LatestWins.INSTANCE;
    }

    /// Keeps the greater value by `order`, the newer one when they compare equal (a version count, a
    /// "highest bid wins").
    ///
    /// @param <K> type of the key whose versions conflict
    /// @param <V> type of the competing values
    /// @param order comparator ranking the competing values
    /// @return a policy choosing the higher ranked value
    static <K, V> ConflictResolver<K, V> highest(Comparator<? super V> order) {
        Objects.requireNonNull(order, "order");
        return (key, older, newer) -> order.compare(older.value(), newer.value()) > 0 ? older.value() : newer.value();
    }

    /// Keeps `merge(older, newer)`: give a join, such as a set union or a maximum, so that every copy ends
    /// with all the values it met.
    ///
    /// @param <K> type of the key whose versions conflict
    /// @param <V> type of the competing values
    /// @param merge function combining the two competing values
    /// @return a policy combining the two values
    static <K, V> ConflictResolver<K, V> merging(BinaryOperator<V> merge) {
        Objects.requireNonNull(merge, "merge");
        return (key, older, newer) -> merge.apply(older.value(), newer.value());
    }
}
