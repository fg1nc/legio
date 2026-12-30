package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

/** Services of the selected member. Values are UTF-8 strings. Each write is sent once. */
public interface Services {
    Observation observe();

    Administration admin();

    Counter counter(String name);

    StringSet crdtSet(String name);

    /** The same set for elements of another type: equal elements must give the same text. */
    default <E> LegioSet<E> crdtSet(String name, Codec<E> codec) {
        return new EncodedServices.Elements<>(crdtSet(name), codec);
    }

    Queue queue(String name, int capacity);

    default Queue queue(String name) {
        return queue(name, Integer.MAX_VALUE);
    }

    /**
     * The same queue for elements of another type. An element that the codec cannot read is taken by
     * {@code poll} all the same, and the caller gets the codec's exception.
     */
    default <E> LegioQueue<E> queue(String name, int capacity, Codec<E> codec) {
        return new EncodedServices.Queue<>(queue(name, capacity), codec);
    }

    default <E> LegioQueue<E> queue(String name, Codec<E> codec) {
        return queue(name, Integer.MAX_VALUE, codec);
    }

    Topic topic(String name, int capacity);

    /** The same topic for messages of another type. */
    default <E> LegioTopic<E> topic(String name, int capacity, Codec<E> codec) {
        return new EncodedServices.Topic<>(topic(name, capacity), codec);
    }

    String nextId() throws IOException, InterruptedException;
    /** A null key selects all entries. A reconnect signals a possible gap. */
    Feed watch(String map, String key) throws IOException, InterruptedException;

    interface Counter {
        long get() throws IOException, InterruptedException;

        long addAndGet(long delta) throws IOException, InterruptedException;

        default long incrementAndGet() throws IOException, InterruptedException {
            return addAndGet(1);
        }

        default long decrementAndGet() throws IOException, InterruptedException {
            return addAndGet(-1);
        }
    }

    /** Observed-remove set. Reads and updates reflect the contacted member's local copy. */
    interface StringSet extends LegioSet<String> {
        boolean add(String value) throws IOException, InterruptedException;

        boolean remove(String value) throws IOException, InterruptedException;

        List<String> values() throws IOException, InterruptedException;
    }

    interface Queue extends LegioQueue<String> {
        boolean offer(String value) throws IOException, InterruptedException;

        String peek() throws IOException, InterruptedException;
        /** Null on timeout. A remote interruption cannot undo a poll already received by the server. */
        String poll(Duration timeout) throws IOException, InterruptedException;

        default String poll() throws IOException, InterruptedException {
            return poll(Duration.ZERO);
        }

        int size() throws IOException, InterruptedException;
    }

    interface Topic extends LegioTopic<String> {
        long publish(String message) throws IOException, InterruptedException;
        /** Resume at the next expected sequence, or use -1 for the oldest retained message. */
        Feed subscribe(long next) throws IOException, InterruptedException;

        default Feed subscribe() throws IOException, InterruptedException {
            return subscribe(-1);
        }
    }

    enum Kind {
        ADDED,
        UPDATED,
        REMOVED,
        EXPIRED,
        EVICTED,
        MESSAGE,
        LOST
    }

    /** The cursor points to the next sequence. A negative lost count means an unknown gap. */
    record Event(long cursor, Kind kind, String key, String oldValue, String value, int partition, long count)
            implements LegioFeed.Message<String> {
        public static Event lost(long cursor, int partition, long count) {
            return new Event(cursor, Kind.LOST, null, null, null, partition, count);
        }
    }

    /** Single-reader stream. Always close it, including after a cancelled wait. */
    interface Feed extends LegioFeed<String> {
        /** Returns null periodically while idle. */
        Event poll() throws IOException, InterruptedException;

        @Override
        void close();
    }

    /**
     * The wait in milliseconds, at least 1 unless it is zero.
     *
     * @throws IllegalArgumentException outside 0 to 300 seconds, the bounds of every wait on a server
     */
    static int waitMillis(Duration timeout) {
        if (timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(5)) > 0)
            throw new IllegalArgumentException("Expected a wait of 0 to 300 seconds");
        return Math.toIntExact(TextEntries.ttlMillis(timeout));
    }
}
