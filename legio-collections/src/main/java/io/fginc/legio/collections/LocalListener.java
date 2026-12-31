package io.fginc.legio.collections;

import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.spi.ServiceScheduler;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Queue;

/**
 * One listener of a structure copied on this member. The changes are queued under the lock of the structure,
 * so in the order the copy applied them, and a task of its own hands them over: a slow listener delays
 * neither the structure nor the other listeners.
 *
 * <p>The queue holds up to {@value #MAX_CHANGES} changes and {@value #MAX_BYTES} bytes of keys and values, about.
 * Once it is full, what follows is dropped until the listener has received everything before it, then
 * {@link Sink#lost} says how many: no change comes between the ones dropped and that call.
 */
final class LocalListener {
    static final int MAX_CHANGES = 10_000;
    static final long MAX_BYTES = 64L << 20;

    private static final System.Logger LOG = System.getLogger(LocalListener.class.getName());

    /** Called one at a time. An exception is logged, and the next call comes. */
    interface Sink {
        void changed(Change change);

        void lost(long count);
    }

    /** One visible change. Never write into the arrays: they are those of the copy. */
    record Change(Type type, byte[] key, byte[] before, byte[] after) {
        private long bytes() {
            return 64L + key.length + (before == null ? 0 : before.length) + (after == null ? 0 : after.length);
        }
    }

    private final String structure;
    private final int capacity;
    private final ServiceScheduler scheduler;
    private final ByteBuffer only;
    private final boolean values;
    private final Sink sink;
    private final Queue<Change> pending = new ArrayDeque<>();
    private long bytes;
    private long lost;
    private boolean running;
    private volatile boolean closed;

    /**
     * @param structure named in the logs
     * @param only      the key to follow, {@code null} for all
     * @param values    whether the sink reads the values
     */
    LocalListener(String structure, ServiceScheduler scheduler, ByteBuffer only, boolean values, Sink sink) {
        this(structure, scheduler, only, values, sink, MAX_CHANGES);
    }

    LocalListener(
            String structure, ServiceScheduler scheduler, ByteBuffer only, boolean values, Sink sink, int capacity) {
        this.capacity = capacity;
        this.structure = structure;
        this.scheduler = scheduler;
        this.only = only;
        this.values = values;
        this.sink = sink;
    }

    /** Queues a change. Never waits. */
    void offer(ByteBuffer key, Type type, byte[] before, byte[] after) {
        if (only != null && !only.equals(key)) return;
        var change = new Change(type, key.array(), values ? before : null, values ? after : null);
        synchronized (this) {
            if (closed) return;
            if (lost > 0 || pending.size() >= capacity || bytes >= MAX_BYTES) {
                lost++;
            } else {
                pending.add(change);
                bytes += change.bytes();
            }
            if (running) return;
            running = true;
        }
        scheduler.execute("collection-listener", this::run);
    }

    private void run() {
        while (true) {
            Change next;
            long missed = 0;
            synchronized (this) {
                next = closed ? null : pending.poll();
                if (next != null) {
                    bytes -= next.bytes();
                } else if (closed || lost == 0) {
                    pending.clear();
                    running = false;
                    return;
                } else {
                    missed = lost;
                    lost = 0;
                }
            }
            try {
                if (next != null) {
                    sink.changed(next);
                } else {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "A listener of {0} is too slow: {1} events lost",
                            structure,
                            missed);
                    sink.lost(missed);
                }
            } catch (RuntimeException | Error failure) {
                LOG.log(System.Logger.Level.WARNING, "A listener of " + structure + " failed", failure);
            }
        }
    }

    /** No call starts after this one returns, except a callback already on its way. */
    synchronized void close() {
        closed = true;
        pending.clear();
    }
}
