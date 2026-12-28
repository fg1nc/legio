package io.fginc.legio.internal.store;

import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.KeyHash;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * Default store: per partition and per map, a hash index on the Java heap plus a list of the same
 * entries for random sampling. Counts, byte estimates, sampling and access records cost O(1).
 *
 * <p>Relies on the {@link PartitionStore} contract that one partition is never accessed by two
 * threads at the same time: the per-map structures are not thread-safe.
 */
public final class InMemoryPartitionStore implements PartitionStore {

    /**
     * Estimated heap cost of one entry beyond its key and value bytes: index node, slot, key
     * wrapper, two array headers, version record and its writer id.
     */
    static final int ENTRY_OVERHEAD = 192;

    /** Byte-array key with value equality; {@code hash} comes from the store's {@link KeyHash}. */
    private record Key(byte[] bytes, int hash) {

        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && hash == k.hash && Arrays.equals(bytes, k.bytes);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public String toString() {
            return "Key[" + bytes.length + " bytes]";
        }
    }

    /** One stored entry with its node-local access record and its position in the list. */
    private static final class Slot {
        final Key key;
        Versioned value;
        long lastAccess;
        long hits;
        int index;

        Slot(Key key, Versioned value) {
            this.key = key;
            this.value = value;
        }

        long bytes() {
            return ENTRY_OVERHEAD + key.bytes().length + (value.removed() ? 0 : value.value().length);
        }
    }

    /** The entries of one map in one partition. */
    private static final class Entries {
        final Map<Key, Slot> index = new HashMap<>();
        final List<Slot> slots = new ArrayList<>();
        int live;
        int expiring;
        int removed;
        long liveBytes;
        long bytes;

        void put(Key key, Versioned value) {
            Slot slot = index.get(key);
            if (slot == null) {
                slot = new Slot(key, value);
                slot.index = slots.size();
                slots.add(slot);
                index.put(key, slot);
            } else {
                account(slot, -1);
                slot.value = value;
            }
            account(slot, 1);
        }

        /** Removes the slot at {@code i}; the last slot takes its place. */
        void removeAt(int i) {
            Slot slot = slots.get(i);
            Slot last = slots.remove(slots.size() - 1);
            if (last != slot) {
                last.index = i;
                slots.set(i, last);
            }
            index.remove(slot.key);
            account(slot, -1);
        }

        private void account(Slot slot, int sign) {
            if (!slot.value.removed()) {
                live += sign;
                expiring += slot.value.expiry().none() ? 0 : sign;
                liveBytes += sign * (long) (slot.key.bytes().length + slot.value.value().length);
            } else {
                removed += sign;
            }
            bytes += sign * slot.bytes();
        }
    }

    /** Index = partition id; per partition: map name to entries. */
    private final List<Map<String, Entries>> partitions;
    /** Seeded: keys chosen to collide cannot be computed (see {@link KeyHash}). */
    private final KeyHash keyHash = KeyHash.random();

    public InMemoryPartitionStore(int partitionCount) {
        List<Map<String, Entries>> list = new ArrayList<>(partitionCount);
        for (int i = 0; i < partitionCount; i++) {
            list.add(new ConcurrentHashMap<>());
        }
        partitions = List.copyOf(list);
    }

    private Key key(byte[] bytes) {
        return new Key(bytes, keyHash.hash(bytes));
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        Slot slot = slot(partition, map, key);
        return slot == null ? null : slot.value;
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        partitions.get(partition).computeIfAbsent(map, n -> new Entries()).put(key(key), value);
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        partitions.get(partition).forEach((name, entries) -> forEach(name, entries, action));
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        Entries entries = partitions.get(partition).get(map);
        if (entries != null) {
            forEach(map, entries, action);
        }
    }

    private static void forEach(String map, Entries entries, Consumer<StoredEntry> action) {
        for (Slot slot : List.copyOf(entries.slots)) {
            action.accept(new StoredEntry(map, slot.key.bytes(), slot.value));
        }
    }

    /**
     * Visits the slots from the last one down: a removal moves the last slot into the freed
     * position, so an entry not yet visited never moves past the cursor. The cursor is the number of
     * slots left to visit; {@code 0} starts at the top.
     */
    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit " + limit);
        }
        Entries entries = partitions.get(partition).get(map);
        if (entries == null) {
            return 0;
        }
        int top = cursor == 0 ? entries.slots.size() : (int) Math.min(cursor, entries.slots.size());
        int bottom = Math.max(0, top - limit);
        List<Slot> visited = List.copyOf(entries.slots.subList(bottom, top));
        for (int i = visited.size() - 1; i >= 0; i--) {
            Slot slot = visited.get(i);
            action.accept(EntryVersion.of(new StoredEntry(map, slot.key.bytes(), slot.value)));
        }
        return bottom;
    }

    @Override
    public Set<String> maps(int partition) {
        Set<String> names = new TreeSet<>();
        partitions.get(partition).forEach((name, entries) -> {
            if (!entries.slots.isEmpty()) {
                names.add(name);
            }
        });
        return names;
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        partitions.get(partition).forEach((name, entries) -> {
            // Backwards: the slot moved into a freed position has already been tested.
            for (int i = entries.slots.size() - 1; i >= 0; i--) {
                Slot slot = entries.slots.get(i);
                if (filter.test(new StoredEntry(name, slot.key.bytes(), slot.value))) {
                    entries.removeAt(i);
                }
            }
        });
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        Entries entries = partitions.get(partition).get(map);
        Slot slot = entries == null ? null : entries.index.get(key(key));
        if (slot != null) {
            entries.removeAt(slot.index);
        }
    }

    @Override
    public void removeMap(int partition, String map) {
        partitions.get(partition).remove(map);
    }

    @Override
    public void clear(int partition) {
        partitions.get(partition).clear();
    }

    @Override
    public boolean isEmpty(int partition) {
        return partitions.get(partition).values().stream().allMatch(e -> e.slots.isEmpty());
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        Slot slot = slot(partition, map, key);
        if (slot != null) {
            slot.lastAccess = Math.max(slot.lastAccess, millis);
            slot.hits++;
        }
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        Slot slot = slot(partition, map, key);
        return slot == null ? EntryAccess.NONE : new EntryAccess(slot.lastAccess, slot.hits);
    }

    @Override
    public int liveCount(int partition, String map) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? 0 : entries.live;
    }

    @Override
    public int expiringCount(int partition, String map) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? 0 : entries.expiring;
    }

    @Override
    public int removedCount(int partition, String map) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? 0 : entries.removed;
    }

    @Override
    public long liveBytes(int partition, String map) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? 0 : entries.liveBytes;
    }

    @Override
    public long estimatedBytes(int partition, String map) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? 0 : entries.bytes;
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        Entries entries = partitions.get(partition).get(map);
        if (entries == null || entries.live == 0) {
            return List.of();
        }
        int wanted = Math.min(count, entries.live);
        List<Slot> picked = new ArrayList<>(wanted);
        // Removal markers are skipped; bounded attempts keep a map made mostly of them cheap.
        for (int attempt = 0; attempt < 4 * count && picked.size() < wanted; attempt++) {
            Slot slot = entries.slots.get(random.nextInt(entries.slots.size()));
            if (!slot.value.removed() && !picked.contains(slot)) {
                picked.add(slot);
            }
        }
        return picked.stream()
                .map(s -> new StoredEntry(map, s.key.bytes(), s.value))
                .toList();
    }

    private Slot slot(int partition, String map, byte[] key) {
        Entries entries = partitions.get(partition).get(map);
        return entries == null ? null : entries.index.get(key(key));
    }
}
