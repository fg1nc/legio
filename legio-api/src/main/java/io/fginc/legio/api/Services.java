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

    Queue queue(String name, int capacity);

    default Queue queue(String name) {
        return queue(name, Integer.MAX_VALUE);
    }

    Topic topic(String name, int capacity);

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
    interface StringSet {
        boolean add(String value) throws IOException, InterruptedException;

        boolean remove(String value) throws IOException, InterruptedException;

        List<String> values() throws IOException, InterruptedException;
    }

    interface Queue {
        boolean offer(String value) throws IOException, InterruptedException;

        String peek() throws IOException, InterruptedException;
        /** Null on timeout. A remote interruption cannot undo a poll already received by the server. */
        String poll(Duration timeout) throws IOException, InterruptedException;

        default String poll() throws IOException, InterruptedException {
            return poll(Duration.ZERO);
        }

        int size() throws IOException, InterruptedException;
    }

    interface Topic {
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
    record Event(long cursor, Kind kind, String key, String oldValue, String value, int partition, long count) {
        public static Event lost(long cursor, int partition, long count) {
            return new Event(cursor, Kind.LOST, null, null, null, partition, count);
        }
    }

    /** Single-reader stream. Always close it, including after a cancelled wait. */
    interface Feed extends AutoCloseable {
        /** Returns null periodically while idle. */
        Event poll() throws IOException, InterruptedException;

        @Override
        void close();
    }

    static int waitMillis(Duration timeout) {
        if (timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(5)) > 0)
            throw new IllegalArgumentException("Expected a wait of 0 to 300 seconds");
        return Math.toIntExact(TextEntries.ttlMillis(timeout));
    }
}
