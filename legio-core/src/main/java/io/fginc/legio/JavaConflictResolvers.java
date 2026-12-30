package io.fginc.legio;

import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.data.StoreMarks;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.Versioned;

/**
 * Runs the {@link ConflictResolver}s of the configuration on this member: turns the stored key and
 * the two values into objects with the node's {@link Serializer}, and the kept value back into bytes.
 */
final class JavaConflictResolvers implements Maps.Resolvers {

    private final LegioConfig config;
    private final Serializer serializer;

    JavaConflictResolvers(LegioConfig config, Serializer serializer) {
        this.config = config;
        this.serializer = serializer;
    }

    @Override
    @SuppressWarnings("unchecked")
    public byte[] resolve(String map, byte[] key, Versioned older, Versioned newer) {
        var resolver = (ConflictResolver<Object, Object>) config.mapConfig(map).conflictResolver();
        Object first = serializer.fromBytes(older.value());
        Object last = serializer.fromBytes(newer.value());
        Object kept = resolver.resolve(
                StoredKeys.decode(serializer, key),
                new ConflictResolver.Version<>(first, older.timestamp(), StoreMarks.member(older)),
                new ConflictResolver.Version<>(last, newer.timestamp(), StoreMarks.member(newer)));
        if (kept == null) {
            throw new NullPointerException("The conflict resolver of map " + map + " returned null");
        }
        if (kept.equals(last)) {
            return newer.value();
        }
        if (kept.equals(first)) {
            return older.value();
        }
        return serializer.toBytes(kept);
    }
}
