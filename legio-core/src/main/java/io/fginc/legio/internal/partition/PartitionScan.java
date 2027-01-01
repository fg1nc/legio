package io.fginc.legio.internal.partition;

import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Versioned;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A pass over the entries of a partition that lets go of its lock between slices, and still ends with
 * what the partition holds at one instant, the last {@link #read}. {@link TrackedStore} opens it, and tells
 * it the keys changed meanwhile: they are read again until none is left.
 *
 * <pre>{@code
 * while (!lock(scan::read)) scan.hash();   // the values are hashed without the lock
 * }</pre>
 *
 * <p>A store may miss unchanged entries when it moves them between two slices: the count tells, and the
 * pass starts again. After {@link #CUT_PASSES} of them, or at once when the store does not count its entries,
 * one {@code read} makes the whole pass.
 */
final class PartitionScan {

    /** Most entries whose version is read under one hold of the lock. */
    static final int STEP = 1_000;

    /** Most value bytes read under one hold of the lock, past the first value. */
    static final int STEP_BYTES = Messenger.PIECE_BYTES;

    /** Passes, or readings of the keys changed meanwhile, cut in slices before one in a single call. */
    static final int CUT_PASSES = 3;

    private static final int CUT_CATCH_UPS = 20;

    private record Key(String map, byte[] bytes) {
        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && map.equals(k.map) && Arrays.equals(bytes, k.bytes);
        }

        @Override
        public int hashCode() {
            return 31 * map.hashCode() + Arrays.hashCode(bytes);
        }
    }

    private final TrackedStore tracked;
    private final int partition;
    private final boolean values;
    private final MessageDigest sha256 = MerkleTree.sha256();

    // Written by those who change the partition, under its lock.
    private Set<Key> changed = new HashSet<>();
    private boolean lost;

    // The pass: where it is, what is read and not yet kept, what is kept.
    private Deque<String> maps;
    private long cursor;
    private final Deque<EntryVersion> unread = new ArrayDeque<>();
    private final List<MerkleTree.Item> slice = new ArrayList<>();
    private final Map<Key, EntryVersion> kept = new HashMap<>();
    private RangeDigests digests = new RangeDigests();
    private int passes;
    private int catchUps;
    private boolean counted;
    private byte[] exact;

    /** @param values whether to hash the values too, for {@link #tree()} */
    PartitionScan(TrackedStore tracked, int partition, boolean values) {
        this.tracked = tracked;
        this.partition = partition;
        this.values = values;
    }

    /** The entry changed. Caller holds the lock. */
    void changed(String map, byte[] key) {
        changed.add(new Key(map, key));
    }

    /** Many entries changed at once: the pass starts again. Caller holds the lock. */
    void lost() {
        lost = true;
    }

    /**
     * Reads the next slice, for {@link #hash}; true when there is none left: {@link #digests} and {@link
     * #tree} are those of the partition at this instant, and the store now keeps the digests. Caller holds
     * the lock.
     */
    boolean read() {
        while (true) {
            if (lost || maps == null) restart();
            boolean over = next();
            if (over) {
                exact = digests.bytes();
                tracked.settle(partition, digests);
                return true;
            }
            if (counted && passes <= CUT_PASSES && catchUps <= CUT_CATCH_UPS) return false;
            hash();
        }
    }

    private void restart() {
        lost = false;
        counted = tracked.entries(partition) >= 0;
        passes++;
        catchUps = 0;
        cursor = 0;
        maps = new ArrayDeque<>(tracked.maps(partition));
        changed = new HashSet<>();
        unread.clear();
        slice.clear();
        kept.clear();
        digests = new RangeDigests();
    }

    private boolean next() {
        if (!unread.isEmpty()) {
            readValues();
            return false;
        }
        if (!maps.isEmpty()) {
            cursor = tracked.forEachVersion(partition, maps.getFirst(), cursor, STEP, this::take);
            if (cursor == 0) maps.removeFirst();
            return false;
        }
        if (!changed.isEmpty()) {
            catchUps++;
            Set<Key> again = changed;
            changed = new HashSet<>();
            for (Key key : again) {
                EntryVersion now = tracked.version(partition, key.map, key.bytes);
                if (now == null) keep(key, null);
                else take(now);
            }
            return changed.isEmpty() && unread.isEmpty() && slice.isEmpty() && whole();
        }
        return whole();
    }

    /** Whether no entry was missed; else the next call starts again. */
    private boolean whole() {
        if (counted && passes <= CUT_PASSES && tracked.entries(partition) != kept.size()) {
            lost = true;
            return false;
        }
        return true;
    }

    private void take(EntryVersion version) {
        if (values && !version.removed()) unread.add(version);
        else slice.add(new MerkleTree.Item(version, null));
    }

    private void readValues() {
        long bytes = 0;
        while (!unread.isEmpty() && (bytes == 0 || bytes + unread.getFirst().length() <= STEP_BYTES)) {
            EntryVersion v = unread.removeFirst();
            bytes += v.length() + 1L;
            Versioned value = tracked.get(partition, v.map(), v.key());
            // Changed since its version was read: read again at the end.
            if (value == null || value.removed()) continue;
            slice.add(new MerkleTree.Item(v, value.value()));
        }
    }

    /** Keeps the slice read, its values as their SHA-256. Needs no lock. */
    void hash() {
        for (MerkleTree.Item item : slice) {
            EntryVersion v = item.version();
            keep(
                    new Key(v.map(), v.key()),
                    item.value() == null
                            ? v
                            : new EntryVersion(
                                    v.map(),
                                    v.key(),
                                    v.timestamp(),
                                    v.writer(),
                                    v.expiry(),
                                    false,
                                    item.value().length,
                                    sha256.digest(item.value())));
        }
        slice.clear();
    }

    private void keep(Key key, EntryVersion now) {
        EntryVersion old = now == null ? kept.remove(key) : kept.put(key, now);
        digests.replace(key.map, key.bytes, old, now);
    }

    /** The {@link RangeDigests#bytes digests} of the whole partition; once {@link #read} returned true. */
    byte[] digests() {
        return exact;
    }

    /** The tree of the whole partition, values included; once {@link #read} returned true. */
    MerkleTree tree() {
        return new MerkleTree(
                kept.values().stream().map(v -> new MerkleTree.Item(v, null)).toList());
    }
}
