package io.fginc.legio.spi;

/**
 * Turns map keys and values into bytes and back.
 *
 * <p>Two keys are the same key when their bytes are equal, so {@link #toBytes} must be
 * deterministic for keys: equal keys must always give the same bytes, on every node.
 *
 * <p>Keys that are {@code io.fginc.legio.AffinityKey}s are stored behind a 9-byte header: byte
 * {@code 0x3D}, an int, and its bitwise complement. Stored keys starting this way are read as such
 * a header, so a serializer must not write keys that do (the built-in one never does; random bytes
 * would with probability 2<sup>-40</sup>).
 */
public interface Serializer {

    /// Encodes a value for storage or transport. Keys require stable bytes so every member can locate the
    /// same entry.
    ///
    /// @param value value to encode at the current position
    /// @return the binary representation used for transport or storage
    byte[] toBytes(Object value);

    /// Decodes bytes produced by a compatible serializer into an application value.
    ///
    /// @param bytes encoded bytes produced by this serializer
    /// @return the decoded application object
    Object fromBytes(byte[] bytes);

    /// Stored bytes as readable text, for tools that show maps they did not write, such as the web console
    /// of `legio-server`: they may lack the application's classes. The default reads the value with
    /// [#fromBytes] and returns its `toString()`; the default serializer instead renders the stored
    /// structure with the optional legio-reports provider, without loading record or enum classes.
    ///
    /// @param bytes encoded bytes produced by this serializer
    /// @return a textual representation for inspection
    /// @throws RuntimeException when the bytes cannot be rendered; the message says why
    default String describe(byte[] bytes) {
        return String.valueOf(fromBytes(bytes));
    }
}
