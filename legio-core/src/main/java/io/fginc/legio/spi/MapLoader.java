package io.fginc.legio.spi;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads the entries of a map from an external store (a database, a service) when the map does not
 * hold them: <b>read-through</b>. Given per map by {@link io.fginc.legio.MapStoreConfig}; implement
 * {@link MapStore} as well for the writes to go back to the store.
 *
 * <p>Legio calls it on the primary of the key, never on the caller's JVM: the class must be on
 * the classpath of every data member, with the same configuration. A miss is an operation that
 * finds no live value in memory for its key (never stored, removed, expired or evicted) and needs
 * the current value: every operation but {@code set}. The loaded value becomes the entry (with the
 * map's time to live), replicated to the backups like a write, without publishing an event and
 * without being written back to the store. A key with a write still waiting for a
 * {@linkplain io.fginc.legio.MapStoreConfig.Builder#writeDelay write-behind} store is never loaded: the
 * pending value is the current one.
 *
 * <p>Calls run outside the partition lock, on the thread serving the operation, and may block.
 * An exception fails the operation that needed the value, with its message. A miss is not
 * remembered: reading a key the store does not have calls {@link #load} again.
 *
 * <p>Key and value types: the map's own, decoded from the stored bytes by the node's serializer,
 * the {@link io.fginc.legio.AffinityKey} itself for a key with an affinity. For an
 * {@linkplain io.fginc.legio.MapConfig.Builder#encrypted encrypted} map the members never hold the plain
 * keys and values: the store sees {@code byte[]} keys (the HMAC of the key, or the serialized key
 * when keys are left in clear) and {@code byte[]} values (the sealed bytes), and must give back
 * exactly what it was given.
 *
 * @param <K> key type
 * @param <V> value type
 */
public interface MapLoader<K, V> {

    /// The stored value of `key`, `null` when the store has none.
    ///
    /// @param key key identifying a record in the backing store
    /// @return the stored value, or `null` for a missing key
    /// @throws Exception if the external store cannot be read
    V load(K key) throws Exception;

    /// The stored values of `keys`; keys the store does not have are left out. Called for the missing keys
    /// of a batch (`executeOnKeys`, [io.fginc.legio.LegioMap#loadAll]). The default calls [#load] for each
    /// key.
    ///
    /// @param keys keys to process in this batch
    /// @return the mappings found in the backing store
    /// @throws Exception if the external store cannot be read
    default Map<K, V> loadAll(Collection<K> keys) throws Exception {
        Map<K, V> loaded = new LinkedHashMap<>();
        for (K key : keys) {
            V value = load(key);
            if (value != null) {
                loaded.put(key, value);
            }
        }
        return loaded;
    }

    /// {@return every key of the store, for {@link io.fginc.legio.LegioMap#loadAll()}, which loads them in
    /// the map ahead of their first use} The default has none: the map is loaded key by key, on misses.
    ///
    /// @throws Exception if the external store cannot be read
    default Iterable<K> loadAllKeys() throws Exception {
        return List.of();
    }
}
