package io.fginc.legio;

import io.fginc.legio.spi.Serializer;
import java.util.Objects;

/** The type checks of the checked writes of {@link LegioMap} and {@link ReplicatedMap}. */
public final class TypeChecks {

    /** Tries of a checked write; each failed try means another write of the key came in between. */
    public static final int ATTEMPTS = 100;

    private TypeChecks() {}

    /** {@code value}, refused unless it is a {@code type}. */
    public static <V> V value(V value, Class<V> type) {
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(type, "type");
        if (!type.isInstance(value)) {
            throw new ClassCastException("The value is a " + value.getClass().getName() + ", not a " + type.getName());
        }
        return value;
    }

    /**
     * The stored value as a {@code type}. A value that cannot be read in this JVM (its class is
     * missing here, for example) cannot be shown to be one: refused the same way.
     */
    public static <V> V stored(Serializer serializer, byte[] stored, Class<V> type) {
        Object value;
        try {
            value = serializer.fromBytes(stored);
        } catch (RuntimeException e) {
            var refused = new ClassCastException(
                    "The current value cannot be read here, so it is not a " + type.getName() + ": " + e.getMessage());
            refused.initCause(e);
            throw refused;
        }
        if (!type.isInstance(value)) {
            throw new ClassCastException(
                    "The current value is a " + value.getClass().getName() + ", not a " + type.getName());
        }
        return type.cast(value);
    }
}
