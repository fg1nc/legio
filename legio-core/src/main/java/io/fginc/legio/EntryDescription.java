package io.fginc.legio;

import java.util.Objects;

/**
 * One entry of a map as text, for tools that show maps they did not write, such as the web console
 * of {@code legio-server}: see {@link LegioMap#describeEntries()}. Never fails because of one entry:
 * what cannot be rendered is reported in {@link #error()}.
 *
 * @param key        the key rendered by {@link io.fginc.legio.spi.Serializer#describe}; when it cannot be,
 *                   its stored bytes in hexadecimal, such as the HMAC that replaces the key of an
 *                   encrypted map
 * @param value      the value rendered the same way; empty when {@code encrypted} or unreadable
 * @param keyBytes   size of the stored key
 * @param valueBytes size of the stored value
 * @param encrypted  true when the value is sealed by client-side encryption and this JVM does not
 *                   hold the map's keys ({@link MapConfig.Builder#encrypted}); its key is then
 *                   usually an HMAC
 * @param error      why the key or value could not be rendered; {@code null} when both were, or
 *                   when only an encrypted entry's protected key was not
 */
public record EntryDescription(
        String key, String value, int keyBytes, int valueBytes, boolean encrypted, String error) {

    /// Pairs the descriptions of a stored key and its value for inspection.
    ///
    /// @param key the key rendered by [io.fginc.legio.spi.Serializer#describe]; when it cannot be, its stored
    ///     bytes in hexadecimal, such as the HMAC that replaces the key of an encrypted map
    /// @param value the value rendered the same way; empty when `encrypted` or unreadable
    /// @param keyBytes size of the stored key
    /// @param valueBytes size of the stored value
    /// @param encrypted true when the value is sealed by client-side encryption and this JVM does not hold
    ///     the map's keys ([MapConfig.Builder#encrypted]); its key is then usually an HMAC
    /// @param error why the key or value could not be rendered; `null` when both were, or when only an
    ///     encrypted entry's protected key was not
    public EntryDescription {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
    }
}
