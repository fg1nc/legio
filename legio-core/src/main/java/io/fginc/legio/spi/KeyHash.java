package io.fginc.legio.spi;

import java.security.SecureRandom;

/**
 * Seeded hash of key bytes, for the index of a {@link PartitionStore}: SipHash-2-4 under a 128-bit
 * key drawn at random for each instance.
 *
 * <p>Keys come from clients. With an unseeded hash such as {@link java.util.Arrays#hashCode(byte[])},
 * anyone can compute keys that share one hash and turn every operation on the index into a linear
 * scan. Without the seed, such keys cannot be computed, and the seed never leaves the instance.
 * The hash therefore differs from one instance to the next: use it only for in-memory structures,
 * never for what is stored or sent.
 *
 * <p>Thread-safe and immutable.
 */
public final class KeyHash {

    private final long k0;
    private final long k1;

    private KeyHash(long k0, long k1) {
        this.k0 = k0;
        this.k1 = k1;
    }

    /// {@return A hash under a fresh random seed}
    public static KeyHash random() {
        SecureRandom random = new SecureRandom();
        return new KeyHash(random.nextLong(), random.nextLong());
    }

    /// A hash under a given seed: for tests and reproducible structures only.
    ///
    /// @param k0 first half of the seed
    /// @param k1 second half of the seed
    /// @return a repeatable key hash for the given seed pair
    public static KeyHash seeded(long k0, long k1) {
        return new KeyHash(k0, k1);
    }

    /// The 32-bit hash of `bytes`.
    ///
    /// @param bytes serialized key to hash
    /// @return the 32-bit hash of the supplied key
    public int hash(byte[] bytes) {
        long h = hash64(bytes);
        return (int) (h ^ (h >>> 32));
    }

    /// SipHash-2-4 of `bytes`.
    ///
    /// @param bytes serialized key to hash
    /// @return the 64-bit hash of the supplied key
    public long hash64(byte[] bytes) {
        State s = new State(k0, k1);
        int length = bytes.length;
        int end = length - (length & 7);
        for (int i = 0; i < end; i += 8) {
            s.absorb(word(bytes, i));
        }
        long last = (long) length << 56;
        for (int i = end; i < length; i++) {
            last |= (bytes[i] & 0xFFL) << (8 * (i - end));
        }
        s.absorb(last);
        return s.finish();
    }

    /** The four SipHash lanes; short-lived, scalar-replaced by the JIT. */
    private static final class State {
        private long v0;
        private long v1;
        private long v2;
        private long v3;

        State(long k0, long k1) {
            v0 = 0x736f6d6570736575L ^ k0;
            v1 = 0x646f72616e646f6dL ^ k1;
            v2 = 0x6c7967656e657261L ^ k0;
            v3 = 0x7465646279746573L ^ k1;
        }

        /** Two compression rounds over one 8-byte word. */
        void absorb(long m) {
            v3 ^= m;
            round();
            round();
            v0 ^= m;
        }

        /** Four finalization rounds. */
        long finish() {
            v2 ^= 0xff;
            round();
            round();
            round();
            round();
            return v0 ^ v1 ^ v2 ^ v3;
        }

        private void round() {
            v0 += v1;
            v1 = Long.rotateLeft(v1, 13);
            v1 ^= v0;
            v0 = Long.rotateLeft(v0, 32);
            v2 += v3;
            v3 = Long.rotateLeft(v3, 16);
            v3 ^= v2;
            v0 += v3;
            v3 = Long.rotateLeft(v3, 21);
            v3 ^= v0;
            v2 += v1;
            v1 = Long.rotateLeft(v1, 17);
            v1 ^= v2;
            v2 = Long.rotateLeft(v2, 32);
        }
    }

    private static long word(byte[] b, int at) {
        return (b[at] & 0xFFL)
                | (b[at + 1] & 0xFFL) << 8
                | (b[at + 2] & 0xFFL) << 16
                | (b[at + 3] & 0xFFL) << 24
                | (b[at + 4] & 0xFFL) << 32
                | (b[at + 5] & 0xFFL) << 40
                | (b[at + 6] & 0xFFL) << 48
                | (b[at + 7] & 0xFFL) << 56;
    }
}
