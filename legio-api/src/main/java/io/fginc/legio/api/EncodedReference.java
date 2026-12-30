package io.fginc.legio.api;

import java.util.Objects;

record EncodedReference<T>(LegioReference<String> text, Codec<T> codec) implements LegioReference<T> {
    EncodedReference {
        Objects.requireNonNull(text);
        Objects.requireNonNull(codec);
    }

    private String encode(T value) {
        return value == null ? null : Objects.requireNonNull(codec.encode(value), "The codec returned null");
    }

    private T decode(String value) {
        return value == null ? null : codec.decode(value);
    }

    @Override
    public T get() {
        return decode(text.get());
    }

    @Override
    public void set(T value) {
        text.set(encode(value));
    }

    @Override
    public T getAndSet(T value) {
        return decode(text.getAndSet(encode(value)));
    }

    @Override
    public boolean compareAndSet(T expected, T update) {
        return text.compareAndSet(encode(expected), encode(update));
    }
}
