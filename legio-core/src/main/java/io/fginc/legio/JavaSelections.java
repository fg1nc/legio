package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.SerialFilter;
import io.fginc.legio.spi.Serializer;
import java.io.Serial;
import java.io.Serializable;

/**
 * Tests, on this node as the primary of the entries, the {@link EntryPredicate}s that choose the entries of an
 * operation: Java serialization for the predicate, the node's {@link Serializer} for keys and values.
 */
final class JavaSelections implements Maps.Selections {

    /**
     * A predicate as it travels to the members.
     *
     * @param text whether the operation is for text: a matching entry whose key or value is not makes the test
     *             throw {@link ClassCastException}, so that it is left unchanged and reported
     */
    record Request(EntryPredicate<?, ?> predicate, boolean text) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    private final Serializer serializer;
    private final SerialFilter filter;

    JavaSelections(Serializer serializer, SerialFilter filter) {
        this.serializer = serializer;
        this.filter = filter;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Maps.Selection prepare(byte[] bytes) throws Exception {
        if (!(TaskCodec.decode(bytes, filter) instanceof Request(var condition, boolean text)) || condition == null) {
            throw new IllegalArgumentException("not an entry predicate");
        }
        var predicate = (EntryPredicate<Object, Object>) condition;
        return new Maps.Selection() {
            @Override
            public Object condition() {
                return predicate;
            }

            @Override
            public boolean test(byte[] key, byte[] value) throws Exception {
                Object k = StoredKeys.decode(serializer, key);
                Object v = serializer.fromBytes(value);
                if (!predicate.test(k, v)) return false;
                if (text && !(k instanceof String && v instanceof String)) {
                    throw new ClassCastException("A matching entry is not text");
                }
                return true;
            }
        };
    }

    @Override
    public byte[] encodeError(Throwable error) {
        try {
            return TaskCodec.encode(error);
        } catch (RuntimeException e) {
            return TaskCodec.encode(new LegioException("Predicate failed: " + error));
        }
    }
}
