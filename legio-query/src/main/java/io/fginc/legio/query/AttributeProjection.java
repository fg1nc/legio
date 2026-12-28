package io.fginc.legio.query;

import io.fginc.legio.Projection;
import java.io.Serial;

/** The projection of {@link Projection#attribute}: the attribute at a path. */
record AttributeProjection<K, V, R>(AttributePath path) implements Projection<K, V, R> {
    @Serial
    private static final long serialVersionUID = 1L;

    @Override
    @SuppressWarnings("unchecked")
    public R project(K key, V value) {
        return (R) path.read(key, value);
    }
}
