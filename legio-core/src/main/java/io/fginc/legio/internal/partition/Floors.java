package io.fginc.legio.internal.partition;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import java.util.function.UnaryOperator;

/**
 * The objects destroyed in each partition. The floor of an object is a removal marker in the reserved map
 * {@link #MAP}, dated by the destruction. It is replicated, repaired, copied, journaled and dropped as the
 * marker of any removed key.
 *
 * <p>Storing a floor removes the entries it covers, and a covered entry that arrives later, from any copy, is not
 * stored. An entry is covered:
 * <ul>
 *   <li>in a map of the application, when it was written no later than the destruction;</li>
 *   <li>in a map declared with {@link #declare}, whose entries hold the elements added by earlier writes, when the
 *       {@link #incarnation} it belongs to is older than the destruction, whatever the date of its last write.</li>
 * </ul>
 *
 * <p>In a declared map, a new entry says which destruction it follows only while its primary remembers it. The
 * members forget at different times, and one that comes back may still have the floor. So a floor of a declared
 * map covers nothing once {@code tombstoneTtl} old, and every copy keeps it a tenth longer, only to date the new
 * entries: when the first primary forgets it, no copy applies it any more. The tenth absorbs the difference
 * between the clocks. After that no copy takes it back.
 *
 * <p>Every method that takes a partition runs under the lock of that partition.
 */
public final class Floors {
    /** Holds one marker per destroyed object in each partition; no value. */
    public static final String MAP = LegioConfig.RESERVED_MAP_PREFIX + ".destroyed";

    private static final byte[] WHOLE_MAP = {};
    /** Bound the number of keys an off-heap store brings to the heap at once. */
    private static final int PAGE = 1_000;

    /** Lists the floors before the entries they may cover. */
    static final Comparator<EntryVersion> FIRST =
            Comparator.comparing(v -> !v.map().equals(MAP));

    /** Between the member and the incarnation, in the writer of a version. */
    private static final char INCARNATION = '@';

    private final PartitionStore store;
    private final LongSupplier millis;
    private final long tombstoneTtl;
    private final Map<String, UnaryOperator<byte[]>> declared = new ConcurrentHashMap<>();
    /** False until a floor is seen here, so that nobody pays for the look-ups. */
    private volatile boolean used;

    /**
     * @param millis       the wall clock, in milliseconds since the epoch
     * @param tombstoneTtl how long a removal is remembered, in milliseconds
     */
    public Floors(PartitionStore store, LongSupplier millis, long tombstoneTtl) {
        this.store = store;
        this.millis = millis;
        this.tombstoneTtl = tombstoneTtl;
    }

    /**
     * Declares a reserved map that holds many objects; the same on every member, before it starts.
     *
     * @param objectOf the object that a key belongs to
     */
    public void declare(String map, UnaryOperator<byte[]> objectOf) {
        declared.put(map, objectOf);
    }

    /** Whether {@code map} was declared with {@link #declare}. */
    public boolean declared(String map) {
        return declared.containsKey(map);
    }

    /** The key of a floor: the map, then the object in it, empty for a whole map. */
    public static byte[] key(String map, byte[] object) {
        byte[] name = map.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Integer.BYTES + name.length + object.length)
                .putInt(name.length)
                .put(name)
                .put(object)
                .array();
    }

    private byte[] objectOf(String map, byte[] key) {
        UnaryOperator<byte[]> objects = declared.get(map);
        return objects == null ? WHOLE_MAP : objects.apply(key);
    }

    /** The date of the last destruction of the object that {@code key} belongs to, 0 when none is known here. */
    public long of(int partition, String map, byte[] key) {
        if (!used || map.equals(MAP)) return 0;
        Versioned floor = store.get(partition, MAP, key(map, objectOf(map, key)));
        return floor == null ? 0 : floor.timestamp();
    }

    /** Whether {@code version} belongs to a destroyed object: this copy must not store it. */
    public boolean cover(int partition, String map, byte[] key, Versioned version) {
        long floor = of(partition, map, key);
        return floor != 0
                && applies(map, floor)
                && covered(map, floor, version.timestamp(), version.writer(), version.removed());
    }

    private boolean covered(String map, long floor, long timestamp, String writer, boolean removed) {
        if (!declared.containsKey(map)) return timestamp <= floor;
        return incarnation(writer) < floor && (!removed || timestamp <= floor);
    }

    /** Whether a floor of {@code map} still removes the entries it covers. */
    private boolean applies(String map, long floor) {
        return !declared.containsKey(map) || age(floor) <= tombstoneTtl;
    }

    private long age(long floor) {
        return millis.getAsLong() - HybridClock.physicalMillis(floor);
    }

    /**
     * Whether a copy drops the floor {@code key}, of that date. False for the floor of a map that is not declared:
     * it goes as any removal marker.
     */
    public boolean forgotten(byte[] key, long floor) {
        return declared.containsKey(map(key)) && age(floor) > tombstoneTtl + tombstoneTtl / 10;
    }

    /** Whether the floor {@code key} is the one of a declared map: only {@link #forgotten} tells when it goes. */
    public boolean ofDeclared(byte[] key) {
        return declared.containsKey(map(key));
    }

    /**
     * The destruction that the object of a version follows: its date, 0 for an object that was never destroyed as
     * far as its creator knew.
     */
    public static long incarnation(String writer) {
        int at = writer.lastIndexOf(INCARNATION);
        return at < 0 ? 0 : Long.parseUnsignedLong(writer, at + 1, writer.length(), Character.MAX_RADIX);
    }

    /**
     * The writer of a new version of a declared map's entry.
     *
     * @param incarnation the one of the entry it replaces, else the floor of a new entry
     */
    public static String writer(String member, long incarnation) {
        return incarnation == 0
                ? member
                : member + INCARNATION + Long.toUnsignedString(incarnation, Character.MAX_RADIX);
    }

    /**
     * Stores a floor unless this copy knows a later one or would forget it at once, and removes the entries it
     * covers.
     *
     * @return whether this copy changed
     */
    public boolean raise(int partition, byte[] key, Versioned floor) {
        Versioned known = store.get(partition, MAP, key);
        if (known != null && !floor.supersedes(known) || forgotten(key, floor.timestamp())) return false;
        used = true;
        store.inBatch(partition, () -> {
            store.put(partition, MAP, key, floor);
            purge(partition, key, floor.timestamp());
        });
        return true;
    }

    /** Applies again the floors that a member finds in its store when it starts. */
    public void recover(int partition) {
        List<StoredEntry> floors = new ArrayList<>();
        if (!store.maps(partition).contains(MAP)) return;
        store.forEach(partition, MAP, floors::add);
        used = true;
        for (StoredEntry floor : floors)
            purge(partition, floor.key(), floor.value().timestamp());
    }

    /** The map of a floor's {@link #key}. */
    private static String map(byte[] key) {
        return new String(key, Integer.BYTES, ByteBuffer.wrap(key).getInt(), StandardCharsets.UTF_8);
    }

    private void purge(int partition, byte[] key, long floor) {
        String map = map(key);
        if (!applies(map, floor) || !store.maps(partition).contains(map)) return;
        byte[] object =
                Arrays.copyOfRange(key, Integer.BYTES + ByteBuffer.wrap(key).getInt(), key.length);
        // A whole map normally goes in one operation. Even a late floor must keep
        // writes made after it, possibly already received by this copy.
        if (object.length == 0 && !declared(map)) {
            boolean[] newer = {false};
            forEach(partition, map, (owner, v) -> {
                if (v.timestamp() > floor) newer[0] = true;
            });
            if (!newer[0]) {
                store.removeMap(partition, map);
                return;
            }
        }
        // Remove after visiting each page. A deletion can move an entry past the cursor.
        List<byte[]> keys = new ArrayList<>();
        boolean removed;
        do {
            removed = false;
            long cursor = 0;
            do {
                cursor = store.forEachVersion(partition, map, cursor, PAGE, v -> {
                    if (Arrays.equals(object, objectOf(map, v.key()))
                            && covered(map, floor, v.timestamp(), v.writer(), v.removed())) keys.add(v.key());
                });
                for (byte[] k : keys) store.remove(partition, map, k);
                removed |= !keys.isEmpty();
                keys.clear();
            } while (cursor != 0);
        } while (removed);
    }

    /** Each version of {@code map} with the object it belongs to, removal markers included. */
    public void forEach(int partition, String map, BiConsumer<byte[], EntryVersion> action) {
        if (!store.maps(partition).contains(map)) return;
        long cursor = 0;
        do {
            cursor = store.forEachVersion(partition, map, cursor, PAGE, v -> action.accept(objectOf(map, v.key()), v));
        } while (cursor != 0);
    }
}
