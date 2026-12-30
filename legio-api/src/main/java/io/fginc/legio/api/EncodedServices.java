package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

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

        @Override
        public Registration addItemListener(ItemListener<E> listener, boolean includeValue)
                throws IOException, InterruptedException {
            return text.addItemListener(new Items<>(listener, codec), includeValue);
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

        @Override
        public Registration addItemListener(ItemListener<E> listener, boolean includeValue)
                throws IOException, InterruptedException {
            return text.addItemListener(new Items<>(listener, codec), includeValue);
        }
    }

    /** An element that the codec cannot read is reported lost. */
    private record Items<E>(ItemListener<E> listener, Codec<E> codec) implements ItemListener<String> {
        Items {
            Objects.requireNonNull(listener, "listener");
        }

        @Override
        public void onEvent(ItemEvent<String> event) {
            E value;
            try {
                value = decode(codec, event.value());
            } catch (RuntimeException unreadable) {
                listener.onLost(1);
                return;
            }
            listener.onEvent(new ItemEvent<>(event.type(), value));
        }

        @Override
        public void onLost(long count) {
            listener.onLost(count);
        }

        @Override
        public void onEnd(LegioException cause) {
            listener.onEnd(cause);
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

        private List<String> encoded(List<? extends E> messages) {
            return messages.stream().map(message -> encode(codec, (E) message)).toList();
        }

        @Override
        public long publishAll(List<? extends E> messages) throws IOException, InterruptedException {
            return text.publishAll(encoded(messages));
        }

        @Override
        public CompletableFuture<Long> publishAsync(E message) {
            return text.publishAsync(encode(codec, message));
        }

        @Override
        public CompletableFuture<Long> publishAllAsync(List<? extends E> messages) {
            return text.publishAllAsync(encoded(messages));
        }

        @Override
        public Registration addMessageListener(long next, TopicListener<E> listener)
                throws IOException, InterruptedException {
            return text.addMessageListener(next, new Listener<>(listener, codec));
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

    private record Listener<E>(TopicListener<E> typed, Codec<E> codec) implements TopicListener<String> {
        Listener {
            Objects.requireNonNull(typed);
        }

        @Override
        public void onMessage(TopicMessage<String> message) {
            E value;
            try {
                value = decode(codec, message.value());
            } catch (RuntimeException unreadable) {
                typed.onLost(message.cursor(), 1);
                return;
            }
            typed.onMessage(new TopicMessage<>(message.sequence(), value));
        }

        @Override
        public void onLost(long cursor, long count) {
            typed.onLost(cursor, count);
        }

        @Override
        public void onEnd(LegioException cause) {
            typed.onEnd(cause);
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

        @Override
        public V putIfAbsent(K key, V value) throws IOException, InterruptedException {
            return decode(valueCodec, session.mapPutIfAbsent(name, key(key), encode(valueCodec, value)));
        }

        @Override
        public void set(K key, V value) throws IOException, InterruptedException {
            session.mapSet(name, key(key), encode(valueCodec, value));
        }

        @Override
        public void delete(K key) throws IOException, InterruptedException {
            session.mapDelete(name, key(key));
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
