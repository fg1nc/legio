package io.fginc.legio.spi;

import java.util.Optional;
import java.util.ServiceLoader;

/// Optional formatting for inspection of stored values. Shared across callers.
public interface ValueRenderer {
    /// A fresh visitor for one value, including its nested components.
    Writer writer();

    /// Convert one description to its map cell, leaving unrecognized descriptions unchanged.
    String display(String description);

    /// Structured events in storage order, with no class loading for records, enums or Java streams.
    interface Writer {
        /// Built-in leaf, including null, strings and byte arrays.
        void scalar(Object value);
        /// Application value read by an explicitly registered codec.
        void custom(Object value);

        void enumeration(String type, String constant);

        void javaStream(String type, int bytes);

        void emptyOptional();
        /// Opens a group. Only records supply a class name.
        void begin(Group group, String type);
        /// Between consecutive elements, entries or record components.
        void next();

        void component(String name);
        /// Between a map key and the corresponding value.
        void mapValue();

        void end(Group group);

        String result();
    }

    enum Group {
        RECORD,
        SEQUENCE,
        MAP,
        OPTIONAL
    }

    /// Resolve only when an inspection is requested.
    static ValueRenderer require() {
        return ValueRenderers.INSTANCE.orElseThrow(() -> new IllegalStateException(
                "Value inspection requires io.fginc.legio:legio-reports on the class path or module path"));
    }
}

final class ValueRenderers {
    private ValueRenderers() {}

    static final Optional<ValueRenderer> INSTANCE = ServiceLoader.load(
                    ValueRenderer.class, ValueRenderer.class.getClassLoader())
            .findFirst();
}
