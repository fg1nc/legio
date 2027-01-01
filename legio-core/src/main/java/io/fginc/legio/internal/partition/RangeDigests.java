package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.EntryVersion;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * What a partition holds, as one number per range of the comparison of copies ({@link MerkleTree#range}):
 * the sum of a 64-bit hash of each entry of the range, removal markers included. A write changes it without
 * reading the rest of the range: it takes the entry it replaces away and adds the new one. Two copies with
 * the same entries have the same sums, in whatever order they got them.
 *
 * <p>The hash covers the map, the key and the version (timestamp, writer, expiry, removal), not the value:
 * a write gives each value a version of its own, and hashing values would slow writes down. Two values
 * under the same version, one of them damaged, only show in the SHA-256 of a {@link PartitionScan}.
 */
final class RangeDigests {

    private static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private final long[] sums = new long[MerkleTree.FANOUT];
    private long entries;

    /** The entry of {@code map} at {@code key} goes from {@code old} to {@code now}; {@code null}: no entry. */
    void replace(String map, byte[] key, EntryVersion old, EntryVersion now) {
        int range = MerkleTree.range(map, key);
        long hash = hash(map, key);
        if (old != null) {
            sums[range] -= hash(hash, old);
            entries--;
        }
        if (now != null) {
            sums[range] += hash(hash, now);
            entries++;
        }
    }

    /** Entries counted in, removal markers included. */
    long entries() {
        return entries;
    }

    /** The sums, range after range, as {@link PartitionMessages.Compare} carries them. */
    byte[] bytes() {
        ByteBuffer bytes = ByteBuffer.allocate(MerkleTree.FANOUT * Long.BYTES);
        for (long sum : sums) bytes.putLong(sum);
        return bytes.array();
    }

    boolean matches(RangeDigests other) {
        return entries == other.entries && java.util.Arrays.equals(sums, other.sums);
    }

    private static long hash(String map, byte[] key) {
        long h = mix(map.hashCode() + ((long) key.length << 32));
        int i = 0;
        for (; i + Long.BYTES <= key.length; i += Long.BYTES) h = mix(h ^ (long) LONGS.get(key, i));
        long rest = 0;
        for (; i < key.length; i++) rest = rest << 8 | key[i] & 0xff;
        return mix(h ^ rest);
    }

    private static long hash(long key, EntryVersion v) {
        long h = mix(key ^ v.timestamp());
        h = mix(h ^ ((long) v.writer().hashCode() << 1 | (v.removed() ? 1 : 0)));
        h = mix(h ^ v.expiry().expiresAtMillis());
        return mix(h ^ v.expiry().maxIdleMillis());
    }

    /** A bijection of the longs that spreads each bit over all others; 0 does not stay 0. */
    private static long mix(long x) {
        x += 0x9e3779b97f4a7c15L;
        x = (x ^ x >>> 30) * 0xbf58476d1ce4e5b9L;
        x = (x ^ x >>> 27) * 0x94d049bb133111ebL;
        return x ^ x >>> 31;
    }
}
