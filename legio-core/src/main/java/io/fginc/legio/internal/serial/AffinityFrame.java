package io.fginc.legio.internal.serial;

import java.util.Arrays;

/**
 * The stored form of a map key with an affinity: the key's bytes behind a header that carries the
 * hash placing it, so that every member finds the key's partition from its bytes alone, without the
 * application's classes.
 *
 * <pre>
 * 0x3D (1 byte) | placement hash (int, big-endian) | its bitwise complement (int) | key bytes
 * </pre>
 *
 * <p>A key without affinity is stored as its bytes and placed by {@link Arrays#hashCode(byte[])} of
 * them; a framed key is placed by the hash in its header. Writing for a framed key the hash of
 * another key's plain bytes puts both in the same partition.
 *
 * <p>The first byte is the type id {@link DefaultSerializer#AFFINITY}, which the default serializer
 * never writes; the complement makes a frame recognizable among the bytes of any other serializer
 * and among the HMACs of encrypted keys: random bytes look like a frame with probability
 * 2<sup>-40</sup>.
 */
public final class AffinityFrame {

    /** Bytes before the key: type id, hash, complement. */
    public static final int HEADER_BYTES = 9;

    private AffinityFrame() {}

    /** The stored key for {@code key} placed by {@code hash}. */
    public static byte[] frame(int hash, byte[] key) {
        byte[] framed = new byte[HEADER_BYTES + key.length];
        framed[0] = DefaultSerializer.AFFINITY;
        putInt(framed, 1, hash);
        putInt(framed, 5, ~hash);
        System.arraycopy(key, 0, framed, HEADER_BYTES, key.length);
        return framed;
    }

    /** Whether {@code stored} is a framed key. */
    public static boolean isFramed(byte[] stored) {
        return stored.length >= HEADER_BYTES
                && stored[0] == DefaultSerializer.AFFINITY
                && getInt(stored, 1) == ~getInt(stored, 5);
    }

    /**
     * The hash that places {@code stored}: the one in its header when framed, otherwise the hash of
     * all its bytes. The partition is a function of this hash only.
     */
    public static int placementHash(byte[] stored) {
        return isFramed(stored) ? getInt(stored, 1) : Arrays.hashCode(stored);
    }

    /** The key bytes inside {@code stored}: without the header when framed, else {@code stored} itself. */
    public static byte[] key(byte[] stored) {
        return isFramed(stored) ? Arrays.copyOfRange(stored, HEADER_BYTES, stored.length) : stored;
    }

    private static void putInt(byte[] bytes, int at, int value) {
        bytes[at] = (byte) (value >>> 24);
        bytes[at + 1] = (byte) (value >>> 16);
        bytes[at + 2] = (byte) (value >>> 8);
        bytes[at + 3] = (byte) value;
    }

    private static int getInt(byte[] bytes, int at) {
        return (bytes[at] & 0xFF) << 24
                | (bytes[at + 1] & 0xFF) << 16
                | (bytes[at + 2] & 0xFF) << 8
                | bytes[at + 3] & 0xFF;
    }
}
