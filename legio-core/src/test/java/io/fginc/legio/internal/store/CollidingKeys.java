package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Keys that all share one {@link Arrays#hashCode(byte[])}, as an attacker would choose them. */
public final class CollidingKeys {

    private CollidingKeys() {}

    /**
     * {@code count} distinct keys of 32 bytes with one {@link Arrays#hashCode(byte[])} (at most 65 536).
     * Each key is 16 blocks of {@code 01 00} or {@code 00 1f}: both add 31 times the same power of 31.
     */
    public static List<byte[]> of(int count) {
        if (count > 1 << 16) {
            throw new IllegalArgumentException("at most 65536 keys: " + count);
        }
        List<byte[]> keys = new ArrayList<>(count);
        for (int n = 0; n < count; n++) {
            byte[] key = new byte[32];
            for (int b = 0; b < 16; b++) {
                if ((n >>> b & 1) == 0) {
                    key[2 * b] = 1;
                } else {
                    key[2 * b + 1] = 31;
                }
            }
            keys.add(key);
        }
        return keys;
    }

    /** {@code count} ordinary keys of 32 bytes, for comparison. */
    public static List<byte[]> ordinary(int count) {
        List<byte[]> keys = new ArrayList<>(count);
        for (int n = 0; n < count; n++) {
            byte[] key = new byte[32];
            for (int b = 0; b < 4; b++) {
                key[b] = (byte) (n >>> (8 * b));
            }
            key[31] = 7;
            keys.add(key);
        }
        return keys;
    }

    /**
     * Inserts then reads 50 000 ordinary keys and 50 000 colliding keys into {@code store}, and
     * fails unless the colliding ones take about as long (within ten times, plus a second for a busy
     * machine). With an index on {@link Arrays#hashCode(byte[])}, they take hundreds of times longer.
     */
    public static void assertCollisionsCostNoMore(PartitionStore store) {
        int count = 50_000;
        Versioned value = new Versioned(new byte[] {1}, 1, "w", Expiry.NONE);
        time(store, "warm-up", ordinary(count), value);
        long ordinary = time(store, "ordinary", ordinary(count), value);
        long colliding = time(store, "colliding", of(count), value);
        assertTrue(
                colliding < 10 * ordinary + TimeUnit.SECONDS.toNanos(1),
                count + " colliding keys took " + TimeUnit.NANOSECONDS.toMillis(colliding) + " ms, ordinary ones "
                        + TimeUnit.NANOSECONDS.toMillis(ordinary) + " ms");
    }

    private static long time(PartitionStore store, String map, List<byte[]> keys, Versioned value) {
        long start = System.nanoTime();
        for (byte[] key : keys) {
            store.put(0, map, key, value);
        }
        for (byte[] key : keys) {
            assertNotNull(store.get(0, map, key));
        }
        return System.nanoTime() - start;
    }
}
