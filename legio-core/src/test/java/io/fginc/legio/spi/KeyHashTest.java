package io.fginc.legio.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import io.fginc.legio.internal.store.CollidingKeys;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class KeyHashTest {

    /** The key of the SipHash reference vectors: bytes 00 to 0f. */
    private static final KeyHash REFERENCE = KeyHash.seeded(0x0706050403020100L, 0x0f0e0d0c0b0a0908L);

    @Test
    void matchesTheSipHash24ReferenceVectors() {
        assertEquals(0x726fdb47dd0e0e31L, REFERENCE.hash64(message(0)));
        assertEquals(0x74f839c593dc67fdL, REFERENCE.hash64(message(1)));
        assertEquals(0xa129ca6149be45e5L, REFERENCE.hash64(message(15)));
    }

    @Test
    void keysThatCollideUnderArraysHashCodeDoNotCollideHere() {
        List<byte[]> keys = CollidingKeys.of(4096);
        Set<Integer> javaHashes = new HashSet<>();
        Set<Long> seeded = new HashSet<>();
        KeyHash hash = KeyHash.random();
        for (byte[] key : keys) {
            javaHashes.add(Arrays.hashCode(key));
            seeded.add(hash.hash64(key));
        }
        assertEquals(1, javaHashes.size());
        assertEquals(keys.size(), seeded.size());
    }

    @Test
    void twoInstancesHashDifferently() {
        byte[] key = {1, 2, 3};
        assertNotEquals(KeyHash.random().hash64(key), KeyHash.random().hash64(key));
    }

    private static byte[] message(int length) {
        byte[] m = new byte[length];
        for (int i = 0; i < length; i++) {
            m[i] = (byte) i;
        }
        return m;
    }
}
