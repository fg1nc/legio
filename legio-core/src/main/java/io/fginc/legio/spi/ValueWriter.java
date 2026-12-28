package io.fginc.legio.spi;

/**
 * Where a {@link TypeSerializer} writes a value. Integers are variable-length (small numbers, of
 * either sign, take fewer bytes); nothing is labelled, so {@link ValueReader} must read the same
 * calls in the same order.
 */
public interface ValueWriter {

    /// Writes a boolean for [ValueReader#readBoolean].
    ///
    /// @param value value to encode at the current position
    void writeBoolean(boolean value);

    /// Variable length: 1 byte for -64..63, 5 bytes at most.
    ///
    /// @param value value to encode at the current position
    void writeInt(int value);

    /// Variable length: 1 byte for -64..63, 10 bytes at most.
    ///
    /// @param value value to encode at the current position
    void writeLong(long value);

    /// Writes a single-precision number for [ValueReader#readFloat].
    ///
    /// @param value value to encode at the current position
    void writeFloat(float value);

    /// Writes a double-precision number for [ValueReader#readDouble].
    ///
    /// @param value value to encode at the current position
    void writeDouble(double value);

    /// UTF-8 with its length; `value` must not be `null` (use [#writeValue] for that).
    ///
    /// @param value value to encode at the current position
    void writeString(String value);

    /// The bytes with their length; `value` must not be `null`.
    ///
    /// @param value value to encode at the current position
    void writeBytes(byte[] value);

    /// Any value Legio can serialize, `null` included, with its type: built-in types, registered types,
    /// records and enums, and `Serializable` objects when Java serialization is on. Use it for nested
    /// objects and collections.
    ///
    /// @param value value to encode at the current position
    void writeValue(Object value);
}
