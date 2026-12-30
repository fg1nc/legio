package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/** Typed views over the text services. Codecs run in the caller's JVM. */
final class EncodedServices {
    private EncodedServices() {}

    private static <E> String encode(Codec<E> codec, E value) {
        return TextEntries.value(codec.encode(Objects.requireNonNull(value)));
    }

    private static <E> E decode(Codec<E> codec, String text) {
        return text == null ? null : Objects.requireNonNull(codec.decode(text));
    }

    record Queue<E>(LegioQueue<String> text, Codec<E> codec) implements LegioQueue<E> {
        Queue {
            Objects.requireNonNull(codec);
        }

        public boolean offer(E value) throws IOException, InterruptedException {
            return text.offer(encode(codec, value));
        }

        @Override
        public boolean offer(E value, Duration timeout) throws IOException, InterruptedException {
            return text.offer(encode(codec, value), timeout);
        }

        public E peek() throws IOException, InterruptedException {
            return decode(codec, text.peek());
        }

        public E poll(Duration timeout) throws IOException, InterruptedException {
            return decode(codec, text.poll(timeout));
        }

        public int size() throws IOException, InterruptedException {
            return text.size();
        }
    }

    record Elements<E>(LegioSet<String> text, Codec<E> codec) implements LegioSet<E> {
        Elements {
            Objects.requireNonNull(codec);
        }

        public boolean add(E value) throws IOException, InterruptedException {
            return text.add(encode(codec, value));
        }

        public boolean remove(E value) throws IOException, InterruptedException {
            return text.remove(encode(codec, value));
        }

        @Override
        public boolean contains(E value) throws IOException, InterruptedException {
            return text.contains(encode(codec, value));
        }

        @Override
        public int size() throws IOException, InterruptedException {
            return text.size();
        }

        public List<E> values() throws IOException, InterruptedException {
            return text.values().stream()
                    .map(element -> {
                        E value = decode(codec, element);
                        // Otherwise remove(value) would miss the element it came from.
                        if (!encode(codec, value).equals(element))
                            throw new IllegalArgumentException("Non-canonical set element");
                        return value;
                    })
                    .toList();
        }
    }

    record Topic<E>(LegioTopic<String> text, Codec<E> codec) implements LegioTopic<E> {
        Topic {
            Objects.requireNonNull(codec);
        }

        public long publish(E message) throws IOException, InterruptedException {
            return text.publish(encode(codec, message));
        }

        public LegioFeed<E> subscribe(long next) throws IOException, InterruptedException {
            return new Feed<>(text.subscribe(next), codec);
        }
    }

    private record Feed<E>(LegioFeed<String> text, Codec<E> codec) implements LegioFeed<E> {
        public Message<E> poll() throws IOException, InterruptedException {
            var event = text.poll();
            return event == null
                    ? null
                    : new Decoded<>(event.cursor(), event.kind(), decode(codec, event.value()), event.count());
        }

        public void close() {
            text.close();
        }
    }

    private record Decoded<E>(long cursor, Services.Kind kind, E value, long count) implements LegioFeed.Message<E> {}

    record Entries<K, V>(Coordination session, String name, Codec<K> keyCodec, Codec<V> valueCodec)
            implements SessionMap<K, V> {
        Entries {
            TextEntries.mapName(name);
            Objects.requireNonNull(keyCodec);
            Objects.requireNonNull(valueCodec);
        }

        private String key(K key) {
            return TextEntries.key(keyCodec.encode(Objects.requireNonNull(key)));
        }

        private String optional(V value) {
            return value == null ? null : encode(valueCodec, value);
        }

        public V get(K key) throws IOException, InterruptedException {
            return decode(valueCodec, session.mapGet(name, key(key)));
        }

        public V put(K key, V value) throws IOException, InterruptedException {
            return decode(valueCodec, session.mapPut(name, key(key), encode(valueCodec, value)));
        }

        public V remove(K key) throws IOException, InterruptedException {
            return decode(valueCodec, session.mapRemove(name, key(key)));
        }

        public boolean compareAndSet(K key, V expected, V update) throws IOException, InterruptedException {
            return session.mapCompareAndSet(name, key(key), optional(expected), optional(update));
        }

        public int size() throws IOException, InterruptedException {
            return session.mapSize(name);
        }

        public List<K> keys() throws IOException, InterruptedException {
            return session.mapKeys(name).stream()
                    .map(text -> {
                        K key = Objects.requireNonNull(keyCodec.decode(text));
                        if (!key(key).equals(text)) throw new IllegalArgumentException("Non-canonical map key");
                        return key;
                    })
                    .toList();
        }

        public Coordination.Update update(K key, V expected, V value) {
            return new Coordination.Update(name, key(key), optional(expected), optional(value));
        }
    }
}
