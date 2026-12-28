package io.fginc.legio.internal.data;

import java.nio.ByteBuffer;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Writes a backup missed, to send it again: a bounded queue in arrival order, without duplicates.
 * Past its bound a missed write is dropped: the primary still holds it, and the periodic
 * anti-entropy comparison copies it to the backup that missed it.
 */
final class Hints {
    /** Keep references to keys, not another copy of large values: a replay sends the current version. */
    record Hint(String member, int partition, String map, ByteBuffer key) {}

    private static final System.Logger LOG = System.getLogger(Hints.class.getName());

    private final int capacity;
    private final Set<Hint> queue = new LinkedHashSet<>();
    private long dropped; // since the queue was last empty

    Hints(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("capacity must be positive");
        this.capacity = capacity;
    }

    /** Keeps {@code hint} unless the queue is full; false when it was dropped. */
    synchronized boolean add(Hint hint) {
        if (queue.size() < capacity || queue.contains(hint)) {
            queue.add(hint);
            return true;
        }
        if (dropped++ == 0) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "{0} writes wait for a backup that missed them: further ones are left to anti-entropy",
                    capacity);
        }
        return false;
    }

    /** Removes and returns the oldest hints, at most {@code count}. */
    synchronized List<Hint> take(int count) {
        List<Hint> batch = queue.stream().limit(count).toList();
        batch.forEach(queue::remove);
        if (queue.isEmpty() && dropped > 0) {
            LOG.log(System.Logger.Level.INFO, "{0} missed writes were left to anti-entropy", dropped);
            dropped = 0;
        }
        return batch;
    }

    synchronized int size() {
        return queue.size();
    }
}
