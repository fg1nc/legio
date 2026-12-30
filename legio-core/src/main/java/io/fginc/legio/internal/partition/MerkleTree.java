package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.StoredEntry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * A fixed fan-out Merkle tree over ranges of the map/key hash. A leaf is the SHA-256 of its
 * entries, sorted by map and key, each written as map, key, version (timestamp, writer, expiry,
 * removed) and the SHA-256 of its value: a value is hashed once, or not at all when the store keeps
 * its digest (blocks on disk are never read to compare copies). Snapshot entries are immutable;
 * sorting and hashing take place outside the partition lock. A tree can keep the leaves of an
 * earlier one for the ranges that did not change, and hash only the others.
 */
final class MerkleTree {
    static final int FANOUT = 64;
    private static final int WIDTH = 32;

    /**
     * One entry of a snapshot: its version, and its value when the version carries no digest
     * ({@code null} for a removal marker or when the digest is known).
     */
    record Item(EntryVersion version, byte[] value) {
        static Item of(StoredEntry e) {
            return new Item(EntryVersion.of(e), e.value().value());
        }
    }

    private final List<List<Item>> ranges = new ArrayList<>(FANOUT);
    private final byte[] leaves = new byte[FANOUT * WIDTH];
    private final byte[] root;

    static int range(StoredEntry e) {
        return range(e.map(), e.key());
    }

    static int range(String map, byte[] key) {
        // In the first range compared: a copy learns what was destroyed before it takes other entries.
        if (map.equals(Floors.MAP)) return 0;
        // Take the high bits of a multiplicative hash independent of partition placement.
        int hash = 31 * map.hashCode() + Arrays.hashCode(key);
        return (hash * 0x9e3779b9) >>> (Integer.SIZE - Integer.numberOfTrailingZeros(FANOUT));
    }

    MerkleTree(List<Item> items) {
        this(items, null, new boolean[FANOUT]);
    }

    /**
     * A tree whose leaves {@code i} with {@code kept[i]} are copied from {@code known}, the leaves of
     * an earlier tree, the other leaves hashed from {@code items}; items of a kept range are ignored.
     */
    MerkleTree(List<Item> items, byte[] known, boolean[] kept) {
        for (int i = 0; i < FANOUT; i++) ranges.add(new ArrayList<>());
        for (Item item : items) {
            int i = range(item.version().map(), item.version().key());
            if (!kept[i]) ranges.get(i).add(item);
        }
        MessageDigest digest = sha256();
        MessageDigest values = sha256();
        Comparator<Item> order = Comparator.comparing((Item i) -> i.version().map())
                .thenComparing(i -> i.version().key(), Arrays::compareUnsigned);
        byte[] empty = digest.digest();
        for (int i = 0; i < FANOUT; i++) {
            if (kept[i]) {
                System.arraycopy(known, i * WIDTH, leaves, i * WIDTH, WIDTH);
                continue;
            }
            var range = ranges.get(i);
            if (range.isEmpty()) {
                System.arraycopy(empty, 0, leaves, i * WIDTH, WIDTH);
                continue;
            }
            range.sort(order);
            for (Item item : range) {
                write(digest, values, item);
            }
            System.arraycopy(digest.digest(), 0, leaves, i * WIDTH, WIDTH);
        }
        root = digest.digest(leaves);
    }

    private static void write(MessageDigest digest, MessageDigest values, Item item) {
        EntryVersion v = item.version();
        byte[] map = v.map().getBytes(StandardCharsets.UTF_8);
        byte[] writer = v.writer().getBytes(StandardCharsets.UTF_8);
        ByteBuffer head = ByteBuffer.allocate(4 + map.length + 4 + v.key().length + 8 + 4 + writer.length + 8 + 8 + 1);
        head.putInt(map.length).put(map).putInt(v.key().length).put(v.key());
        head.putLong(v.timestamp()).putInt(writer.length).put(writer);
        head.putLong(v.expiry().expiresAtMillis()).putLong(v.expiry().maxIdleMillis());
        head.put((byte) (v.removed() ? 1 : 0));
        digest.update(head.array());
        if (!v.removed()) {
            digest.update(v.digest() != null ? v.digest() : values.digest(item.value()));
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    byte[] root() {
        return root;
    }

    byte[] leaves() {
        return leaves.clone();
    }

    /** The entries of range {@code i}, as snapshotted; none for a kept range. */
    List<EntryVersion> versions(int i) {
        return ranges.get(i).stream().map(Item::version).toList();
    }

    List<Integer> differences(byte[] remote) {
        if (remote.length != leaves.length) throw new IllegalArgumentException("Invalid leaf digest count");
        List<Integer> diff = new ArrayList<>();
        for (int i = 0; i < FANOUT; i++) {
            int start = i * WIDTH, end = start + WIDTH;
            if (!Arrays.equals(leaves, start, end, remote, start, end)) diff.add(i);
        }
        return diff;
    }
}
