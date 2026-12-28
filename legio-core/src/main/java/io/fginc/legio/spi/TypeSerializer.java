package io.fginc.legio.spi;

/**
 * Writes and reads one application type in Legio's compact format, without Java serialization.
 * Register it with {@link io.fginc.legio.LegioConfig.Builder#typeSerializer(TypeSerializer)} on every
 * JVM that writes or reads the type; members that only store the bytes do not need it.
 *
 * <p>Each value is written as its {@link #typeId()} followed by what {@link #write} produces; the
 * reader picks the serializer from that id. The id is part of the stored format: never reuse an
 * id for another type, never change a type's id while values written with it may still be read.
 *
 * <p>Records and enums need no code: {@link io.fginc.legio.LegioConfig.Builder#registerType(Class, int)}
 * gives them a compact form with schema evolution. Write a {@code TypeSerializer} for other
 * classes, or to control the format exactly.
 *
 * <p>For keys, {@link #write} must be deterministic: equal values must give equal bytes.
 *
 * @param <T> the exact class written; subclasses are not matched
 */
public interface TypeSerializer<T> {

    /** Smallest id an application may use; ids below are reserved for Legio's built-in types. */
    int FIRST_APPLICATION_ID = 64;

    /// Stable id of the type in the stored bytes, `>= FIRST_APPLICATION_ID`. Ids up to 127 take one byte,
    /// up to 16383 two bytes.
    ///
    /// @return the identifier used to select this codec during decoding
    int typeId();

    /// {@return the class this serializer writes; values of exactly this class use it}
    Class<T> type();

    /// Writes `value`'s state; `value` is never `null`.
    ///
    /// @param value value to encode at the current position
    /// @param out output receiving the fields in serialization order
    void write(T value, ValueWriter out);

    /// Reads back what [#write] wrote, in the same order.
    ///
    /// @param in input positioned at the first encoded field
    /// @return the reconstructed application value
    T read(ValueReader in);
}
