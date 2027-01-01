package io.fginc.legio.query;

import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.QueryStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * The partition store with the indexes of the maps that have some ({@code MapConfig.index}): every
 * change of the store goes through here, whoever makes it (writes, backups, migrations, repairs,
 * expiry, eviction), so an index never misses one.
 *
 * <p>An index covers one map in one partition. It exists only once built ({@link #build}, while
 * the member is the partition's primary) and is then kept up to date with each change until
 * dropped ({@link #drop}). It holds, for each indexed attribute, the keys by attribute value, and,
 * for each key, its attribute values (to remove the key when it changes). Removal markers are not
 * indexed; expired entries stay until purged: a lookup gives candidates, which the reader filters.
 * An entry whose attributes cannot be read here (classes missing) is kept apart and is a candidate
 * of every lookup, so that the query, which tests every candidate, reports the error.
 *
 * <p>Locking: as the store, every method for one partition is called under that partition's lock.
 */
final class IndexedStore implements QueryStore<IndexType> {

    interface Reader {
        Object[] attributes(List<String> paths, byte[] key, byte[] value) throws Exception;

        Comparator<Object> order();

        Plan plan(IndexedStore indexes, String map, Object request);
    }

    @Override
    public Plan plan(String map, Object request) {
        return runtime.plan(this, map, request);
    }

    /** At least one whole partition per tick, then yield after this many entries. */
    static final int BUILD_BUDGET = 50_000;

    @Override
    public void maintain(Partitions partitions) {
        int budget = BUILD_BUDGET;
        for (int p = 0; p < partitions.count(); p++) {
            int partition = p;
            if (!partitions.primary(p)) {
                if (hasIndexes(p)) {
                    partitions.locked(p, false, () -> {
                        drop(partition);
                        return 0;
                    });
                }
                continue;
            }
            if (budget <= 0 || indexedMaps.isEmpty()) continue;
            for (String map : indexedMaps) {
                int built = partitions.locked(p, true, () -> isBuilt(partition, map) ? 0 : build(partition, map));
                budget -= Math.max(built, 0);
            }
        }
    }

    private static final System.Logger LOG = System.getLogger(IndexedStore.class.getName());

    private final PartitionStore store;
    private final Function<String, Map<String, IndexType>> definitions;
    private final Map<String, Map<String, IndexType>> definitionCache = new ConcurrentHashMap<>();
    /** By partition: the built index of each map. */
    private final List<Map<String, MapIndex>> built;
    /** Maps with indexes this store has written to: the candidates of {@link #build}. */
    private final Set<String> indexedMaps = ConcurrentHashMap.newKeySet();
    /** Attributes read by {@link #prepareWrite} out of the partition lock, by the value bytes they were read from. */
    private final Map<Identity, Read> prepared = new ConcurrentHashMap<>();

    private volatile Reader runtime;

    /**
     * @param store       the store holding the entries
     * @param definitions the indexes of a map, by attribute path (empty: none); asked once per map
     */
    public IndexedStore(
            PartitionStore store, int partitionCount, Function<String, Map<String, IndexType>> definitions) {
        this.store = store;
        this.definitions = definitions;
        List<Map<String, MapIndex>> perPartition = new ArrayList<>(partitionCount);
        for (int p = 0; p < partitionCount; p++) {
            perPartition.add(new ConcurrentHashMap<>());
        }
        this.built = List.copyOf(perPartition);
    }

    /** Installs what reads the attributes of an entry; indexes are built only once it is set. */
    void readAttributesWith(Reader queries) {
        this.runtime = queries;
    }

    /**
     * Reads the indexed attributes of a value about to be written, before the partition lock is
     * taken: the write, under the lock, then only files them. Deserializing a large value no longer
     * holds the partition. Running the cleanup drops what was read, whether the write took place
     * or not (refused, superseded). When the indexes changed in between, or the same bytes are
     * written under another key, the write reads the attributes again under the lock. Nothing is
     * read while the map has no index built in the partition.
     *
     * @param value the exact array the write will store ({@link Versioned#value()}), not a copy
     */
    @Override
    public Runnable prepareWrite(int partition, String map, byte[] key, byte[] value) {
        Reader queries = runtime;
        if (value == null || queries == null || !built.get(partition).containsKey(map)) {
            return NONE; // no index to file them in (a race only means reading under the lock)
        }
        Map<String, IndexType> types = definitions(map);
        List<String> paths = List.copyOf(types.keySet());
        Read read;
        try {
            read = new Read(paths, key, queries.attributes(paths, key, value), null);
        } catch (Exception | LinkageError e) {
            read = new Read(paths, key, null, e);
        }
        Identity id = new Identity(value);
        prepared.put(id, read);
        Read done = read;
        return () -> prepared.remove(id, done);
    }

    static final Runnable NONE = () -> {};

    /** Value bytes compared by identity: a preparation is for the very array written. */
    private record Identity(byte[] bytes) {
        @Override
        public boolean equals(Object o) {
            return o instanceof Identity i && i.bytes == bytes;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(bytes);
        }
    }

    /** Attributes read out of the lock, in the order of {@code paths}; {@code failure} when they could not be. */
    private record Read(List<String> paths, byte[] key, Object[] values, Throwable failure) {}

    /** What {@link #prepareWrite} read for these value bytes under these paths and key; {@code null} when nothing. */
    private Read preparedFor(List<String> paths, byte[] key, byte[] value) {
        Read read = prepared.get(new Identity(value));
        return read != null && read.paths.equals(paths) && Arrays.equals(read.key, key) ? read : null;
    }

    /** The indexes of {@code map}, by attribute path; empty when none. */
    @Override
    public Map<String, IndexType> definitions(String map) {
        return definitionCache.computeIfAbsent(map, definitions);
    }

    /** Maps with indexes this member has stored entries of. */
    Set<String> indexedMaps() {
        return indexedMaps;
    }

    /** Whether the index of {@code map} in {@code partition} is built. */
    boolean isBuilt(int partition, String map) {
        return built.get(partition).containsKey(map);
    }

    /**
     * Builds the index of {@code map} in {@code partition} from the stored entries; returns the
     * number of entries indexed, -1 when the map has no index or the runtime is not installed.
     * Caller holds the partition lock.
     */
    int build(int partition, String map) {
        Reader queries = runtime;
        Map<String, IndexType> types = definitions(map);
        if (queries == null || types.isEmpty()) {
            return -1;
        }
        MapIndex index = new MapIndex(queries, types, this::preparedFor);
        store.forEach(partition, map, e -> {
            if (!e.value().removed()) {
                index.add(e.key(), e.value().value());
            }
        });
        built.get(partition).put(map, index);
        return index.size();
    }

    /** Forgets every index of the partition. Caller holds the partition lock. */
    void drop(int partition) {
        built.get(partition).clear();
    }

    /** Whether some index of the partition is built. */
    boolean hasIndexes(int partition) {
        return !built.get(partition).isEmpty();
    }

    /**
     * The keys of {@code map} in {@code partition} that {@code lookup} finds, building the index
     * first if needed; {@code null} when there is no index to use (the caller scans). Caller holds
     * the partition lock.
     */
    Collection<byte[]> candidates(int partition, String map, IndexLookup lookup) {
        MapIndex index = built.get(partition).get(map);
        if (index == null) {
            if (build(partition, map) < 0) {
                return null;
            }
            index = built.get(partition).get(map);
        }
        Set<ByteBuffer> keys = index.find(lookup);
        if (keys == null) {
            return null;
        }
        List<byte[]> result = new ArrayList<>(keys.size());
        for (ByteBuffer key : keys) {
            result.add(key.array());
        }
        return result;
    }

    // --- changes: kept in the indexes ------------------------------------------------------------

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        store.put(partition, map, key, value);
        MapIndex index = built.get(partition).get(map);
        if (index != null) {
            index.remove(key);
            if (!value.removed()) {
                index.add(key, value.value());
            }
        } else if (!value.removed() && !definitions(map).isEmpty()) {
            indexedMaps.add(map);
        }
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        Map<String, MapIndex> indexes = built.get(partition);
        if (indexes.isEmpty()) {
            store.removeIf(partition, filter);
            return;
        }
        List<StoredEntry> removed = new ArrayList<>();
        store.removeIf(partition, e -> {
            boolean remove = filter.test(e);
            if (remove && indexes.containsKey(e.map())) {
                removed.add(e);
            }
            return remove;
        });
        for (StoredEntry e : removed) {
            MapIndex index = indexes.get(e.map());
            if (index != null) {
                index.remove(e.key());
            }
        }
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        store.remove(partition, map, key);
        MapIndex index = built.get(partition).get(map);
        if (index != null) {
            index.remove(key);
        }
    }

    @Override
    public void removeMap(int partition, String map) {
        store.removeMap(partition, map);
        built.get(partition).remove(map);
    }

    @Override
    public void clear(int partition) {
        store.clear(partition);
        built.get(partition).clear();
    }

    // --- everything else: the store as it is ----------------------------------------------------

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return store.get(partition, map, key);
    }

    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        return store.version(partition, map, key);
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        store.forEach(partition, action);
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        store.forEach(partition, map, action);
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        store.forEachVersion(partition, action);
    }

    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        return store.forEachVersion(partition, map, cursor, limit, action);
    }

    @Override
    public void inBatch(int partition, Runnable writes) {
        store.inBatch(partition, writes);
    }

    @Override
    public CompletableFuture<Void> inGroup(int partition, String map, byte[] key, Runnable writes) {
        return store.inGroup(partition, map, key, writes);
    }

    @Override
    public boolean isEmpty(int partition) {
        return store.isEmpty(partition);
    }

    @Override
    public Set<String> maps(int partition) {
        return store.maps(partition);
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        store.touch(partition, map, key, millis);
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return store.access(partition, map, key);
    }

    @Override
    public int liveCount(int partition, String map) {
        return store.liveCount(partition, map);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return store.expiringCount(partition, map);
    }

    @Override
    public int removedCount(int partition, String map) {
        return store.removedCount(partition, map);
    }

    @Override
    public long liveBytes(int partition, String map) {
        return store.liveBytes(partition, map);
    }

    @Override
    public long estimatedBytes(int partition, String map) {
        return store.estimatedBytes(partition, map);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        return store.sample(partition, map, count, random);
    }

    @Override
    public String toString() {
        return store.toString();
    }

    /** Where an index finds attributes read out of the lock. */
    @FunctionalInterface
    private interface Prepared {
        Read find(List<String> paths, byte[] key, byte[] value);
    }

    /** The indexes of one map in one partition. */
    private static final class MapIndex {

        private final Reader queries;
        private final Prepared prepared;
        private final List<String> paths;
        private final Map<String, AttributeIndex> byPath = new HashMap<>();
        private final AttributeIndex[] indexes;
        /** The attribute values of each indexed key, in the order of {@link #paths}. */
        private final Map<ByteBuffer, Object[]> attributes = new HashMap<>();
        /** Keys whose attributes could not be read: candidates of every lookup. */
        private final Set<ByteBuffer> unreadable = new HashSet<>();

        MapIndex(Reader queries, Map<String, IndexType> types, Prepared prepared) {
            this.queries = queries;
            this.prepared = prepared;
            this.paths = List.copyOf(types.keySet());
            this.indexes = new AttributeIndex[paths.size()];
            for (int i = 0; i < indexes.length; i++) {
                indexes[i] = types.get(paths.get(i)) == IndexType.SORTED
                        ? new AttributeIndex(new TreeMap<>(queries.order()))
                        : new AttributeIndex(new HashMap<>());
                byPath.put(paths.get(i), indexes[i]);
            }
        }

        int size() {
            return attributes.size() + unreadable.size();
        }

        void add(byte[] key, byte[] value) {
            ByteBuffer k = ByteBuffer.wrap(key);
            Object[] values;
            try {
                Read read = prepared.find(paths, key, value);
                if (read == null) {
                    values = queries.attributes(paths, key, value);
                } else if (read.failure() instanceof Exception failure) {
                    throw failure;
                } else if (read.failure() instanceof LinkageError failure) {
                    throw failure;
                } else {
                    values = read.values();
                }
                for (int i = 0; i < indexes.length; i++) {
                    indexes[i].add(values[i], k);
                }
            } catch (Exception | LinkageError e) {
                for (AttributeIndex index : indexes) {
                    index.removeKey(k);
                }
                unreadable.add(k);
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Entry not indexed, its attributes cannot be read: "
                                + e.getClass().getSimpleName());
                return;
            }
            attributes.put(k, values);
        }

        void remove(byte[] key) {
            ByteBuffer k = ByteBuffer.wrap(key);
            if (unreadable.remove(k)) {
                return;
            }
            Object[] values = attributes.remove(k);
            if (values != null) {
                for (int i = 0; i < indexes.length; i++) {
                    indexes[i].remove(values[i], k);
                }
            }
        }

        /** The keys the lookup finds, unreadable ones included; {@code null} when an index it names is missing. */
        Set<ByteBuffer> find(IndexLookup lookup) {
            Set<ByteBuffer> found = lookup(lookup);
            if (found == null) {
                return null;
            }
            if (!unreadable.isEmpty()) {
                found = new LinkedHashSet<>(found);
                found.addAll(unreadable);
            }
            return found;
        }

        private Set<ByteBuffer> lookup(IndexLookup lookup) {
            return switch (lookup) {
                case IndexLookup.Equal equal -> {
                    AttributeIndex index = byPath.get(equal.attribute());
                    yield index == null ? null : index.equal(equal.values());
                }
                case IndexLookup.Range range -> {
                    AttributeIndex index = byPath.get(range.attribute());
                    yield index == null || !(index.keys instanceof NavigableMap<?, ?>) ? null : index.range(range);
                }
                case IndexLookup.All all -> {
                    Set<ByteBuffer> smallest = null;
                    List<Set<ByteBuffer>> others = new ArrayList<>();
                    for (IndexLookup part : all.lookups()) {
                        Set<ByteBuffer> keys = lookup(part);
                        if (keys == null) {
                            continue; // the query tests that condition anyway
                        }
                        if (smallest == null || keys.size() < smallest.size()) {
                            if (smallest != null) others.add(smallest);
                            smallest = keys;
                        } else {
                            others.add(keys);
                        }
                    }
                    if (smallest == null) {
                        yield null;
                    }
                    Set<ByteBuffer> result = new LinkedHashSet<>();
                    for (ByteBuffer key : smallest) {
                        if (others.stream().allMatch(s -> s.contains(key))) {
                            result.add(key);
                        }
                    }
                    yield result;
                }
                case IndexLookup.Any any -> {
                    Set<ByteBuffer> result = new LinkedHashSet<>();
                    for (IndexLookup part : any.lookups()) {
                        Set<ByteBuffer> keys = lookup(part);
                        if (keys == null) {
                            yield null;
                        }
                        result.addAll(keys);
                    }
                    yield result;
                }
            };
        }
    }

    /** One attribute: the keys of each value; values that are {@code null} are left out (they match nothing). */
    private static final class AttributeIndex {

        final Map<Object, Set<ByteBuffer>> keys;

        AttributeIndex(Map<Object, Set<ByteBuffer>> keys) {
            this.keys = keys;
        }

        void add(Object value, ByteBuffer key) {
            if (value != null) {
                keys.computeIfAbsent(value, v -> new HashSet<>()).add(key);
            }
        }

        void remove(Object value, ByteBuffer key) {
            if (value == null) {
                return;
            }
            Set<ByteBuffer> set = keys.get(value);
            if (set != null && set.remove(key) && set.isEmpty()) {
                keys.remove(value);
            }
        }

        /** After a failed {@link #add} of some attributes of the key: removes it wherever it went. */
        void removeKey(ByteBuffer key) {
            keys.values().removeIf(set -> set.remove(key) && set.isEmpty());
        }

        Set<ByteBuffer> equal(List<Object> values) {
            Set<ByteBuffer> result = new HashSet<>();
            for (Object value : values) {
                Set<ByteBuffer> set = keys.get(value);
                if (set != null) {
                    result.addAll(set);
                }
            }
            return result;
        }

        Set<ByteBuffer> range(IndexLookup.Range range) {
            @SuppressWarnings("unchecked")
            NavigableMap<Object, Set<ByteBuffer>> sorted = (NavigableMap<Object, Set<ByteBuffer>>) keys;
            NavigableMap<Object, Set<ByteBuffer>> within = sorted;
            Comparator<? super Object> order = sorted.comparator();
            if (range.from() != null && range.to() != null && order.compare(range.from(), range.to()) > 0) {
                return new HashSet<>();
            }
            if (range.from() != null) {
                within = within.tailMap(range.from(), range.fromInclusive());
            }
            if (range.to() != null) {
                within = within.headMap(range.to(), range.toInclusive());
            }
            Set<ByteBuffer> result = new HashSet<>();
            within.values().forEach(result::addAll);
            return result;
        }
    }

    /** Publish the new definition before invalidating each partition under its own lock. */
    @Override
    public void change(String map, String path, IndexType type) {
        definitions(map);
        var next = definitionCache.computeIfPresent(map, (k, old) -> {
            var copy = new HashMap<>(old);
            if (type == null) copy.remove(path);
            else copy.put(path, type);
            return Map.copyOf(copy);
        });
        if (next.isEmpty()) indexedMaps.remove(map);
        else indexedMaps.add(map);
    }

    @Override
    public void invalidate(int partition, String map) {
        built.get(partition).remove(map);
    }
}
