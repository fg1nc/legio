package io.fginc.legio;

import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.SerialFilter;
import io.fginc.legio.spi.Serializer;

/**
 * Tests the {@link EntryPredicate}s of listeners on this node, as the primary of the changed keys:
 * Java serialization for the predicate, the node's {@link Serializer} for keys and values.
 */
final class JavaEventPredicates implements Maps.EventPredicates {

    private final Serializer serializer;
    private final SerialFilter filter;

    JavaEventPredicates(Serializer serializer, SerialFilter filter) {
        this.serializer = serializer;
        this.filter = filter;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Maps.EventPredicate prepare(byte[] bytes) throws Exception {
        if (!(TaskCodec.decode(bytes, filter) instanceof EntryPredicate<?, ?> predicate)) {
            throw new IllegalArgumentException("not an entry predicate");
        }
        return ((EntryPredicate<Object, Object>) predicate)::test;
    }

    @Override
    public Object key(byte[] key) {
        return StoredKeys.decode(serializer, key);
    }

    @Override
    public Object value(byte[] value) {
        return serializer.fromBytes(value);
    }
}
