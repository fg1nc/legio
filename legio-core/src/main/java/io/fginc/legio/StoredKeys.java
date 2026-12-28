package io.fginc.legio;

import io.fginc.legio.internal.serial.AffinityFrame;
import io.fginc.legio.spi.Serializer;
import java.util.Objects;

/**
 * Map keys as the members store them: the serializer's bytes, framed with a placement hash when the
 * key is an {@link AffinityKey} with an affinity ({@link AffinityFrame}). Every path that turns a
 * map key into bytes or back goes through here, so that a key lands in the same partition however it
 * reaches the cluster.
 */
public final class StoredKeys {

    /** Most {@link AffinityKey}s followed from one key to the object that places it. */
    static final int MAX_STEPS = 16;

    private StoredKeys() {}

    /** The stored bytes of {@code key}. */
    public static byte[] encode(Serializer serializer, Object key) {
        Objects.requireNonNull(key, "key");
        byte[] bytes = serializer.toBytes(key);
        if (key instanceof AffinityKey affine) {
            Object affinity = affine.affinityKey();
            if (affinity != null) {
                return AffinityFrame.frame(placementHash(serializer, key, affinity), bytes);
            }
        }
        return bytes;
    }

    /** The key stored as {@code stored}. */
    public static Object decode(Serializer serializer, byte[] stored) {
        return serializer.fromBytes(AffinityFrame.key(stored));
    }

    /** The key stored as {@code stored} as text, by {@link Serializer#describe}. */
    static String describe(Serializer serializer, byte[] stored) {
        return serializer.describe(AffinityFrame.key(stored));
    }

    /** The hash placing {@code affinity}: that of its own stored bytes, after its affinities. */
    private static int placementHash(Serializer serializer, Object key, Object affinity) {
        Object current = affinity;
        for (int step = 0; step < MAX_STEPS; step++) {
            Object next = current instanceof AffinityKey affine ? affine.affinityKey() : null;
            if (next == null) {
                return AffinityFrame.placementHash(serializer.toBytes(current));
            }
            current = next;
        }
        throw new IllegalArgumentException("The affinity of key " + key + " goes through more than " + MAX_STEPS
                + " AffinityKeys: a key whose affinity leads back to itself has none to be placed by");
    }
}
