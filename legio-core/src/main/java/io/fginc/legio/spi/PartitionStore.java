package io.fginc.legio.spi;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * The entries a node holds, by partition. Keys are compared by their bytes.
 *
 * <p>Concurrency: Legio never calls two methods for the same partition at the same time; calls
 * for different partitions may run concurrently.
 *
 * <p>The default methods are correct but scan the partition; a store meant for large maps
 * overrides them ({@link #liveCount} and {@link #sample} run on writes to a map with a maximum size;
 * {@link #maps}, {@link #liveCount} and {@link #liveBytes} on every statistics report; {@link #maps},
 * {@link #expiringCount}, {@link #removedCount}, {@link #liveCount} and the pass of {@link
 * #forEachVersion(int, String, long, int, Consumer)} every second or more often, for the background purge).
 */
public interface PartitionStore {

    /// The entry, removal markers included; `null` when the key was never stored.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @return the stored version, or `null` if absent
    Versioned get(int partition, String map, byte[] key);

    /// The version of the entry, as [#forEachVersion] gives it; `null` when the key was never stored. Called
    /// before writes: a store that keeps values away from the heap answers without reading them. The
    /// default goes through [#get].
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @return the version metadata, or `null` if absent
    default EntryVersion version(int partition, String map, byte[] key) {
        Versioned value = get(partition, map, key);
        return value == null ? null : EntryVersion.of(new StoredEntry(map, key, value));
    }

    /// Stores or replaces the entry. Replacing keeps its [EntryAccess].
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @param value version to store, including a possible removal marker
    void put(int partition, String map, byte[] key, Versioned value);

    /// Like [#put], but calls `beforePublish` once, after securing capacity and before
    /// changing the entry. The callback appends to the journal and must not modify the store; it may
    /// read it. If it throws, leave the entry unchanged and propagate the failure.
    ///
    /// The default is for stores that always have room. A store that can refuse a write with
    /// [StoreFullException] must override this method and refuse before calling the callback,
    /// so recovery never replays a refused write.
    ///
    /// An unchanged entry does not mean an empty journal: the callback may fail after the record
    /// reached the file, for instance when the journal syncs every change and the sync fails. The
    /// journal then marks where it stops being trusted, so that the record does not come back at the
    /// next start. The store only guarantees that a write it refuses itself is never journaled.
    ///
    /// A store that reserves capacity under a lock and holds it during the callback makes the
    /// callers of that lock wait for the journal, including its sync when every change is synced.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @param value version to store, including a possible removal marker
    /// @param beforePublish callback to run before exposing the new version
    default void putAfter(int partition, String map, byte[] key, Versioned value, Runnable beforePublish) {
        beforePublish.run();
        put(partition, map, key, value);
    }

    /// Every entry of the partition, all maps, removal markers included.
    ///
    /// @param partition zero-based partition holding the data
    /// @param action consumer invoked for each selected entry
    void forEach(int partition, Consumer<StoredEntry> action);

    /// Every entry of one map in the partition, removal markers included. The action may call [#get] and
    /// [#access] for the same partition.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param action consumer invoked for each selected entry
    void forEach(int partition, String map, Consumer<StoredEntry> action);

    /// The names of the maps with at least one entry (removal markers included) in the partition. The
    /// default scans the partition.
    ///
    /// @param partition zero-based partition holding the data
    /// @return the map names represented in this partition
    default Set<String> maps(int partition) {
        Set<String> names = new TreeSet<>();
        forEach(partition, e -> names.add(e.map()));
        return names;
    }

    /// The version of every entry of the partition, all maps, removal markers included, without the value
    /// bytes: what expiry, statistics and the comparison of copies need. A store that keeps values away
    /// from the heap answers without reading them, and gives their SHA-256 when it keeps it. The action
    /// may call [#get] and [#access] for the same partition. The default goes through [#forEach(int,
    /// Consumer)], without digests.
    ///
    /// @param partition zero-based partition holding the data
    /// @param action consumer invoked for each selected entry
    default void forEachVersion(int partition, Consumer<EntryVersion> action) {
        forEach(partition, e -> action.accept(EntryVersion.of(e)));
    }

    /// Part of a pass over the versions of one map in the partition, removal markers included, as
    /// [#forEachVersion(int, Consumer)] gives them: visits at most `limit` entries (see the
    /// default below) from
    /// `cursor` and returns the cursor of the next call, `0` when the pass is over. A pass
    /// starts at cursor `0`. Lets a caller hold the partition for a bounded time and go on later.
    ///
    /// Between two calls the partition may change. A pass then visits at least once every entry
    /// present and unchanged during the whole pass, as far as the store can: an entry written,
    /// removed or moved by the store meanwhile may be visited twice or not at all in that pass. A
    /// pass always ends. The action may call [#get] and [#access] for the same partition,
    /// nothing that modifies it.
    ///
    /// The cursor means what the store wants it to. The default ignores the limit: it visits the
    /// whole map in one call, through [#forEach(int, String, Consumer)], and ends the pass. A
    /// store meant for large maps overrides it.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param cursor previous continuation, or zero to begin a pass
    /// @param limit target maximum number of entries to visit in this call
    /// @param action consumer invoked for each selected entry
    /// @return the cursor to resume the scan, or zero when complete
    default long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit " + limit);
        }
        forEach(partition, map, e -> action.accept(EntryVersion.of(e)));
        return 0;
    }

    /// Removes the entries matching `filter`. The filter may call [#get] and [#access] for the same
    /// partition, nothing that modifies it.
    ///
    /// @param partition zero-based partition holding the data
    /// @param filter test selecting the entries to discard
    void removeIf(int partition, Predicate<StoredEntry> filter);

    /// Removes all entries of the named map from this partition, leaving other maps intact.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    void removeMap(int partition, String map);

    /// Discards every map's entries in this partition, including removal markers.
    ///
    /// @param partition zero-based partition holding the data
    void clear(int partition);

    /// Returns whether this partition contains no entries, including removal markers.
    ///
    /// @param partition zero-based partition holding the data
    /// @return whether the partition contains no records or removal markers
    boolean isEmpty(int partition);

    /// Runs `writes`, calls of this store for `partition`, as one unit of durability: a store that makes
    /// each change durable before returning (on disk, synced) may instead do it once for all of them,
    /// before this method returns. Legio wraps the changes of a migrated copy, a repair, an expiry sweep or
    /// the sets of a batch in it. Nested calls are allowed. When the changes cannot be made durable, the
    /// outermost call throws an `UncheckedIOException`; they may stay in memory. The default just runs them.
    ///
    /// @param partition zero-based partition holding the data
    /// @param writes group of updates to perform in the same partition
    default void inBatch(int partition, Runnable writes) {
        writes.run();
    }

    /// Like [#inBatch], for writes to confirm outside the lock of the partition: returns what to wait for
    /// before telling anyone that the changes of `writes` are made, or what the entry holds. A store that
    /// syncs each change lets the next callers of the partition go on meanwhile, and syncs their changes
    /// together.
    ///
    /// The changes are in memory at once, ahead of the disk. The result covers them or, when `writes`
    /// changed nothing, the last change of the entry, which another caller may still be waiting for. It
    /// completes with an `UncheckedIOException` when the disk did not keep them; they stay in memory, and
    /// every later call about the same entry gives a failed result too.
    ///
    /// Called inside a batch or another group, the outer one answers for the changes. The default is
    /// [#inBatch], after which there is nothing to wait for.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map of the entry, ignored without a key
    /// @param key serialized key of the entry `writes` reads or changes; `null` for any entry of the partition
    /// @param writes group of updates to perform in the same partition
    /// @return what to wait for once the lock is released, or `null` when everything is on the disk
    default CompletableFuture<Void> inGroup(int partition, String map, byte[] key, Runnable writes) {
        inBatch(partition, writes);
        return null;
    }

    /// Forgets the entry entirely, leaving no removal marker.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    default void remove(int partition, String map, byte[] key) {
        removeIf(partition, e -> e.map().equals(map) && Arrays.equals(e.key(), key));
    }

    /// Records a read of the entry on this node at `millis`: sets its last access, adds a hit. Nothing
    /// happens when the key is absent. The default keeps no record.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @param millis time of the read in epoch milliseconds
    default void touch(int partition, String map, byte[] key, long millis) {}

    /// What [#touch] recorded for the entry; [EntryAccess#NONE] when nothing was.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param key serialized entry key
    /// @return the stored access metadata, or [EntryAccess#NONE] if unavailable
    default EntryAccess access(int partition, String map, byte[] key) {
        return EntryAccess.NONE;
    }

    /// Number of entries of one map in the partition, removal markers excluded.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return the entry count excluding removal markers
    default int liveCount(int partition, String map) {
        int[] count = {0};
        forEach(partition, map, e -> {
            if (!e.value().removed()) {
                count[0]++;
            }
        });
        return count[0];
    }

    /// Number of entries of one map in the partition that can expire, removal markers excluded: those
    /// whose [Versioned#expiry()] is not [Expiry#NONE]. `-1` when the store does not keep that count, the
    /// default. With `0`, a count of the unexpired entries is [#liveCount] and needs no scan.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return the number of expirable entries, or -1 if untracked
    default int expiringCount(int partition, String map) {
        return -1;
    }

    /// Number of removal markers of one map in the partition. `-1` when the store does not keep that
    /// count, the default. With `0` here and in [#expiringCount], the background purge has nothing to look
    /// at in the map and skips it.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return the number of removal markers, or -1 if untracked
    default int removedCount(int partition, String map) {
        return -1;
    }

    /// Key and value bytes of one map's entries in the partition, removal markers excluded: the data the
    /// map holds, without what the store adds around it.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return the serialized key and value byte count excluding removal markers
    default long liveBytes(int partition, String map) {
        long[] bytes = {0};
        forEach(partition, map, e -> {
            if (!e.value().removed()) {
                bytes[0] += e.key().length + e.value().value().length;
            }
        });
        return bytes[0];
    }

    /// Estimated heap taken by one map's entries in the partition, removal markers included. The default
    /// counts the key and value bytes plus 64 bytes per entry.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @return estimated storage occupied by this map in the partition
    default long estimatedBytes(int partition, String map) {
        long[] bytes = {0};
        forEach(
                partition,
                map,
                e -> bytes[0] += 64
                        + e.key().length
                        + (e.value().removed() ? 0 : e.value().value().length));
        return bytes[0];
    }

    /// Up to `count` distinct entries of one map in the partition, removal markers excluded, picked at
    /// random. Fewer when the map has fewer entries.
    ///
    /// @param partition zero-based partition holding the data
    /// @param map name of the map within this partition
    /// @param count maximum number of distinct entries to select
    /// @param random generator used to select candidate entries
    /// @return the sampled entries excluding removal markers
    default List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        List<StoredEntry> reservoir = new ArrayList<>(count);
        int[] seen = {0};
        forEach(partition, map, e -> {
            if (e.value().removed()) {
                return;
            }
            int n = seen[0]++;
            if (n < count) {
                reservoir.add(e);
            } else {
                int slot = random.nextInt(n + 1);
                if (slot < count) {
                    reservoir.set(slot, e);
                }
            }
        });
        return reservoir;
    }
}
