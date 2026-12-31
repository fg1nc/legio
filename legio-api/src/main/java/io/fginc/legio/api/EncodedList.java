package io.fginc.legio.api;

import java.util.Objects;

/** Typed view of a text list. The codec runs in the caller's JVM. */
record EncodedList<E>(LegioList<String> text, Codec<E> codec) implements LegioList<E> {
    EncodedList {
        Objects.requireNonNull(codec);
    }

    private String encode(E element) {
        return TextEntries.value(codec.encode(Objects.requireNonNull(element)));
    }

    private E decode(String element) {
        return Objects.requireNonNull(codec.decode(element));
    }

    public String name() {
        return text.name();
    }

    public int add(E element) {
        return text.add(encode(element));
    }

    public void add(int index, E element) {
        text.add(index, encode(element));
    }

    public E get(int index) {
        return decode(text.get(index));
    }

    public E set(int index, E element) {
        return decode(text.set(index, encode(element)));
    }

    public E remove(int index) {
        return decode(text.remove(index));
    }

    public int size() {
        return text.size();
    }

    public Page<E> page(String cursor, int limit) {
        var page = text.page(cursor, limit);
        return new Page<>(page.elements().stream().map(this::decode).toList(), page.next());
    }
}
