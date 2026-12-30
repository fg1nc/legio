package io.fginc.legio;

import java.util.Optional;
import java.util.Set;

/**
 * A map of the common contract, opened on a member: the operations of
 * {@link io.fginc.legio.api.LegioMap}, which a client offers too, and those that read this JVM's memory
 * or its view of the placement, which only a member has.
 *
 * <pre>{@code
 * MemberMap<Integer, Long> stock = node.map("stock", Codec.INTEGER, Codec.LONG);
 * for (Integer item : stock.localKeySet()) check(item, stock.get(item));   // no network call
 * }</pre>
 *
 * <p>Keys and values are stored as text, readable by every client. For values stored as Java objects, the
 * {@link java.util.concurrent.ConcurrentMap} views, entry processors and queries, open the
 * {@link LegioMap} of {@link LegioNode#memberMap(String)}.
 *
 * @param <K> key type
 * @param <V> value type
 */
public interface MemberMap<K, V> extends io.fginc.legio.api.LegioMap<K, V> {

    /// The keys this member is primary for, as [LegioMap#localKeySet()] gives them.
    ///
    /// @return a snapshot of the keys whose primary is this member; empty on a lite member
    /// @throws ClassCastException if [LegioNode#memberMap(String)] stored a key that is not text
    Set<K> localKeySet();

    /// The partition of `key`, computed without a network call: see [LegioMap#partitionOf(Object)].
    ///
    /// @param key non-null key, present or not
    /// @return the partition, from 0 to `partitionCount - 1`
    int partitionOf(K key);

    /// The member that is primary for `key`, as this member sees the cluster. A hint, not a lock.
    ///
    /// @param key non-null key, present or not
    /// @return the current primary, or empty if none is known
    Optional<Member> ownerOf(K key);

    /// The entries and counters of this member alone.
    ///
    /// @return this member's statistics of the map
    MapStats localStats();

    /// Calls `listener` for the changes of the keys this member is primary for: see
    /// [LegioMap#addLocalEntryListener(EntryListener, boolean)]. A change whose key or value the codecs
    /// cannot read is logged and skipped.
    ///
    /// @param listener callback receiving the changes
    /// @param includeValue whether the events carry the old and new values
    /// @return a registration to close when notifications are no longer needed
    ListenerRegistration addLocalEntryListener(EntryListener<K, V> listener, boolean includeValue);
}
