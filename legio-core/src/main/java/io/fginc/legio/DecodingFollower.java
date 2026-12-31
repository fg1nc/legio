package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Serializer;

/**
 * Hands to a follower the entries of its map, decoded. One that cannot be decoded here is left out.
 *
 * @param text whether an entry that is not text is left out too: the map may also hold Java objects
 */
record DecodingFollower<K, V>(Serializer serializer, MapFollower<K, V> follower, boolean text)
        implements Maps.FollowSink {

    private static final System.Logger LOG = System.getLogger(DecodingFollower.class.getName());

    @SuppressWarnings("unchecked")
    private K key(byte[] key) {
        Object decoded = StoredKeys.decode(serializer, key);
        return (K) (text ? String.class.cast(decoded) : decoded);
    }

    @SuppressWarnings("unchecked")
    private V value(byte[] value) {
        Object decoded = serializer.fromBytes(value);
        return (V) (text ? String.class.cast(decoded) : decoded);
    }

    @Override
    public void entry(int partition, byte[] key, byte[] value) {
        K decodedKey;
        V decoded;
        try {
            decodedKey = key(key);
        } catch (RuntimeException e) {
            leftOut(e);
            follower.onUnreadable(partition);
            return;
        }
        try {
            decoded = value(value);
        } catch (RuntimeException e) {
            leftOut(e);
            follower.onRemoved(partition, decodedKey); // the value given before, if any, is no longer true
            follower.onUnreadable(partition);
            return;
        }
        follower.onEntry(partition, decodedKey, decoded);
    }

    @Override
    public void removed(int partition, byte[] key) {
        K decoded;
        try {
            decoded = key(key);
        } catch (RuntimeException neverGiven) {
            return;
        }
        follower.onRemoved(partition, decoded);
    }

    @Override
    public void unreadable(int partition, byte[] key) {
        removed(partition, key);
        follower.onUnreadable(partition);
    }

    private static void leftOut(RuntimeException cause) {
        LOG.log(System.Logger.Level.DEBUG, "A followed entry cannot be read here: it is left out", cause);
    }

    @Override
    public void stale(int partition) {
        follower.onStale(partition);
    }

    @Override
    public void loaded(int partition, int remaining) {
        follower.onLoaded(partition, remaining);
    }

    @Override
    public void end(LegioException cause) {
        follower.onEnd(cause);
    }
}
