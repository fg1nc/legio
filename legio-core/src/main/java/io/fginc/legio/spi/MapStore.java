package io.fginc.legio.spi;

import java.util.Collection;
import java.util.Map;

/**
 * A {@link MapLoader} that also receives the writes of the map: <b>write-through</b> (the store is
 * written before the map, the write fails when the store fails) or <b>write-behind</b> (the writes
 * are queued, coalesced per key and written in batches later), as chosen by
 * {@link io.fginc.legio.MapStoreConfig.Builder#writeDelay}.
 *
 * <p>A write of the map stores the new value; a removal deletes the key. Expiry, eviction and
 * {@link io.fginc.legio.LegioMap#clear()} only drop entries from memory: they never delete from the store,
 * and a later miss loads the key again.
 *
 * <p><b>At least once.</b> A write may reach the store twice: a write the caller retries after a
 * lost answer, a write-behind batch retried after a failure or written again by a new primary after
 * a crash. Both methods must therefore be idempotent: {@link #store} an upsert, {@link #delete} of
 * an absent key a no-op. Per key, the calls follow the order of the writes; the last call for a key
 * carries its last value.
 *
 * @param <K> key type
 * @param <V> value type
 */
public interface MapStore<K, V> extends MapLoader<K, V> {

    /// Inserts or replaces the value of `key`.
    ///
    /// @param key key identifying a record in the backing store
    /// @param value value to persist under the specified key
    /// @throws Exception if the external store rejects the change
    void store(K key, V value) throws Exception;

    /// Deletes `key`; nothing happens when the store does not have it.
    ///
    /// @param key key identifying a record in the backing store
    /// @throws Exception if the external store rejects the change
    void delete(K key) throws Exception;

    /// Stores a batch of write-behind entries, one per key. When it throws, Legio retries the whole batch
    /// later, so a partly applied batch is applied again. The default calls [#store] for each entry, in
    /// order.
    ///
    /// @param entries mappings to persist together
    /// @throws Exception if the external store rejects the change
    default void storeAll(Map<K, V> entries) throws Exception {
        for (Map.Entry<K, V> e : entries.entrySet()) {
            store(e.getKey(), e.getValue());
        }
    }

    /// Deletes a batch of write-behind keys, retried whole as [#storeAll]. The default calls [#delete] for
    /// each key.
    ///
    /// @param keys keys to process in this batch
    /// @throws Exception if the external store rejects the change
    default void deleteAll(Collection<K> keys) throws Exception {
        for (K key : keys) {
            delete(key);
        }
    }
}
