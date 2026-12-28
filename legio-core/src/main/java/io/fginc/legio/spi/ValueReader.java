package io.fginc.legio.spi;

/**
 * Reads what a {@link ValueWriter} wrote, call for call. Reading past the end, or a value of
 * another type than expected, throws {@code io.fginc.legio.api.LegioException}.
 */
public interface ValueReader {

    /// {@return the next boolean written by {@link ValueWriter#writeBoolean}}
    boolean readBoolean();

    /// {@return the next variable-length integer written by {@link ValueWriter#writeInt}}
    int readInt();

    /// {@return the next variable-length long written by {@link ValueWriter#writeLong}}
    long readLong();

    /// {@return the next single-precision number written by {@link ValueWriter#writeFloat}}
    float readFloat();

    /// {@return the next double-precision number written by {@link ValueWriter#writeDouble}}
    double readDouble();

    /// {@return the next length-prefixed UTF-8 string written by {@link ValueWriter#writeString}}
    String readString();

    /// {@return the next length-prefixed byte array written by {@link ValueWriter#writeBytes}}
    byte[] readBytes();

    /// A value written by [ValueWriter#writeValue]; may be `null`.
    ///
    /// @return the decoded object, possibly `null`
    Object readValue();

    /// [#readValue()] checked against `type`; `null` stays `null`.
    ///
    /// @param <T> expected result type
    /// @param type class used to check the decoded object
    /// @return the decoded object, possibly `null`
    <T> T readValue(Class<T> type);
}
