package io.fginc.legio.sim;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * A store whose large values stay off the heap, as blocks on disk would: a value of at least
 * {@link #LARGE} bytes is kept as its length and digest only, and read back by generating it again
 * ({@link #value}). Only values made by {@link #value} come back intact. {@link #forEachVersion}
 * reads no value and gives digests, like the block store; {@link #get} and {@link #forEach} build
 * the values on the heap, each time.
 */
final class LargeValueStore implements PartitionStore {

    static final int LARGE = 64 * 1024;

    private record Ref(int length, byte[] digest) {}

    private final InMemoryPartitionStore inner;
    /** Large values by partition, map and key; the inner store holds an empty value in their place. */
    private final Map<String, Ref> refs = new ConcurrentHashMap<>();

    LargeValueStore(int partitionCount) {
        inner = new InMemoryPartitionStore(partitionCount);
    }

    /** The value of {@code length} bytes the test writes for a key: random, so it does not compress. */
    static byte[] value(byte[] key, int length) {
        byte[] bytes = new byte[length];
        new SplittableRandom(ByteBuffer.wrap(key).hashCode()).nextBytes(bytes);
        return bytes;
    }

    private static String id(int partition, String map, byte[] key) {
        return partition + "/" + map + "/" + java.util.HexFormat.of().formatHex(key);
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Number of large values held. */
    int large() {
        return refs.size();
    }

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        Versioned held = inner.get(partition, map, key);
        if (held == null || held.removed()) return held;
        Ref ref = refs.get(id(partition, map, key));
        return ref == null
                ? held
                : new Versioned(value(key, ref.length()), held.timestamp(), held.writer(), held.expiry());
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        String id = id(partition, map, key);
        if (!value.removed() && value.value().length >= LARGE) {
            refs.put(id, new Ref(value.value().length, sha256(value.value())));
            inner.put(
                    partition, map, key, new Versioned(new byte[0], value.timestamp(), value.writer(), value.expiry()));
        } else {
            refs.remove(id);
            inner.put(partition, map, key, value);
        }
    }

    private StoredEntry full(int partition, StoredEntry e) {
        return new StoredEntry(e.map(), e.key(), get(partition, e.map(), e.key()));
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        inner.forEach(partition, e -> action.accept(full(partition, e)));
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        inner.forEach(partition, map, e -> action.accept(full(partition, e)));
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        inner.forEach(partition, e -> {
            Ref ref = e.value().removed() ? null : refs.get(id(partition, e.map(), e.key()));
            EntryVersion v = EntryVersion.of(e);
            action.accept(
                    ref == null
                            ? new EntryVersion(
                                    v.map(),
                                    v.key(),
                                    v.timestamp(),
                                    v.writer(),
                                    v.expiry(),
                                    v.removed(),
                                    v.length(),
                                    v.removed() ? null : sha256(e.value().value()))
                            : new EntryVersion(
                                    v.map(),
                                    v.key(),
                                    v.timestamp(),
                                    v.writer(),
                                    v.expiry(),
                                    false,
                                    ref.length(),
                                    ref.digest()));
        });
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        inner.removeIf(partition, e -> {
            boolean gone = filter.test(full(partition, e));
            if (gone) refs.remove(id(partition, e.map(), e.key()));
            return gone;
        });
    }

    @Override
    public void removeMap(int partition, String map) {
        refs.keySet().removeIf(id -> id.startsWith(partition + "/" + map + "/"));
        inner.removeMap(partition, map);
    }

    @Override
    public void clear(int partition) {
        refs.keySet().removeIf(id -> id.startsWith(partition + "/"));
        inner.clear(partition);
    }

    @Override
    public boolean isEmpty(int partition) {
        return inner.isEmpty(partition);
    }
}
