package io.fginc.legio.api;

import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * A reversible, deterministic text representation shared by all users of one map.
 * Equal keys must produce identical text, distinct keys distinct text. Encoded keys
 * must satisfy {@link TextEntries#key}. Codecs execute in the caller's JVM.
 */
public interface Codec<T> {
    Codec<String> TEXT = of(Function.identity(), Function.identity());
    Codec<Integer> INTEGER = canonical(Integer::valueOf);
    Codec<Long> LONG = canonical(Long::valueOf);
    Codec<UUID> UUID_TEXT = canonical(UUID::fromString);

    String encode(T value);

    T decode(String text);

    private static <T> Codec<T> canonical(Function<String, T> parse) {
        return of(Object::toString, text -> {
            T value = parse.apply(text);
            if (!value.toString().equals(text)) throw new IllegalArgumentException("Non-canonical text");
            return value;
        });
    }

    static <T> Codec<T> of(Function<T, String> encode, Function<String, T> decode) {
        Objects.requireNonNull(encode);
        Objects.requireNonNull(decode);
        return new Codec<>() {
            public String encode(T value) {
                return encode.apply(value);
            }

            public T decode(String text) {
                return decode.apply(text);
            }
        };
    }
}
