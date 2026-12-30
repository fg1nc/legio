package io.fginc.legio.api;

import java.time.Duration;
import java.util.Objects;

/** Typed view of a text ring buffer. The codec runs in the caller's JVM. */
record EncodedRingBuffer<E>(LegioRingBuffer<String> text, Codec<E> codec) implements LegioRingBuffer<E> {
    EncodedRingBuffer {
        Objects.requireNonNull(codec);
    }

    private Batch<E> decode(Batch<String> batch) {
        return new Batch<>(
                batch.elements().stream()
                        .map(e -> new Element<>(e.sequence(), Objects.requireNonNull(codec.decode(e.value()))))
                        .toList(),
                batch.next());
    }

    public String name() {
        return text.name();
    }

    public int capacity() {
        return text.capacity();
    }

    public long add(E element, Overflow overflow) {
        return text.add(TextEntries.value(codec.encode(Objects.requireNonNull(element))), overflow);
    }

    public Batch<E> read(long from, int max) {
        return decode(text.read(from, max));
    }

    public Batch<E> read(long from, int max, Duration timeout) throws InterruptedException {
        return decode(text.read(from, max, timeout));
    }

    public Bounds bounds() {
        return text.bounds();
    }
}
