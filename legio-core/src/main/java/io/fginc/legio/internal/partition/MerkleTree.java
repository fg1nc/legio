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
 * sorting and hashing take place outside the partition lock.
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
        for (int i = 0; i < FANOUT; i++) ranges.add(new ArrayList<>());
        for (Item item : items) {
            ranges.get(range(item.version().map(), item.version().key())).add(item);
        }
        MessageDigest digest = sha256();
        MessageDigest values = sha256();
        Comparator<Item> order = Comparator.comparing((Item i) -> i.version().map())
                .thenComparing(i -> i.version().key(), Arrays::compareUnsigned);
        byte[] empty = digest.digest();
        for (int i = 0; i < FANOUT; i++) {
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

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    byte[] leaves() {
        return leaves.clone();
    }

    List<Integer> differences(byte[] remote) {
        return differences(leaves, remote);
    }

    /** The ranges where two copies differ, given the digests of each range one after the other. */
    static List<Integer> differences(byte[] local, byte[] remote) {
        if (remote.length != local.length) throw new IllegalArgumentException("Invalid leaf digest count");
        int width = local.length / FANOUT;
        List<Integer> diff = new ArrayList<>();
        for (int i = 0; i < FANOUT; i++) {
            int start = i * width, end = start + width;
            if (!Arrays.equals(local, start, end, remote, start, end)) diff.add(i);
        }
        return diff;
    }
}
