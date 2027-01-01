package io.fginc.legio.jdbc.server;

import io.fginc.legio.dataset.api.Row;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.calcite.avatica.Meta.Frame;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;

/**
 * One Dataset action, traversed once in collection order. The Dataset engine computes
 * partitions first, then visits their chunks on the submitting node. Only the visitor
 * waits for the client. A slow client cannot cause a second scan or an unbounded queue.
 */
final class ReadCursor implements AutoCloseable {
    private static final int PAGE_ROWS = 128;
    // A conservative payload budget, not the exact encoded size of a protobuf message.
    private static final int PAGE_BYTES = 1 << 20;

    /**
     * Times of a cursor, in nanoseconds.
     *
     * @param idle how long a cursor lives without a request from its client, 60 seconds on a server
     * @param answer how long one request waits for rows before it answers without any, 15 seconds on a server.
     *     It stays well under {@code idle} and under the read timeout of the driver and of the usual proxies.
     */
    record Limits(long idle, long answer) {
        static final Limits SERVER = new Limits(TimeUnit.SECONDS.toNanos(60), TimeUnit.SECONDS.toNanos(15));
    }

    private record Entry(List<Object> values, int bytes) {}

    private final Semaphore slots;
    private final Limits limits;
    private final int serverLimit;
    private final long clientLimit;
    private final ArrayDeque<Entry> pending = new ArrayDeque<>();
    private int buffered;
    private long produced;
    private long delivered;
    private long lastActivity = System.nanoTime();
    // A request of the client is being answered: the idle time does not run. The one that opens the cursor
    // also takes its first page.
    private boolean requested = true;
    private CompletableFuture<Boolean> job;
    private boolean closed;
    private boolean finished;
    private AvaticaRuntimeException failure;

    ReadCursor(Semaphore slots, Limits limits, int serverLimit, long clientLimit) {
        this.limits = limits;
        this.slots = slots;
        this.serverLimit = serverLimit;
        this.clientLimit = clientLimit;
        if (!slots.tryAcquire()) throw ReadMeta.error("53000", "Too many active JDBC cursors");
    }

    /** Starts the traversal, {@code rows::visitWhileAsync} for a Dataset. Its visitor may run before it returns. */
    void start(Function<Predicate<Row>, CompletableFuture<Boolean>> traversal) {
        var future = traversal.apply(this::accept);
        synchronized (this) {
            if (!closed) {
                job = future;
                future.whenComplete((done, error) -> complete(error));
                return;
            }
        }
        future.cancel(true);
    }

    private synchronized void complete(Throwable error) {
        if (error != null && failure == null) failure = ReadMeta.error("HY000", "Legio query failed");
        finished = true;
        notifyAll();
    }

    private synchronized boolean accept(Row row) {
        if (closed || produced == clientLimit) return false;
        if (produced >= serverLimit) {
            failure = ReadMeta.error("54000", "Query exceeds the server row limit");
            return false;
        }
        var values = new ArrayList<Object>(row.values().size());
        long bytes = 0;
        for (Object value : row.values()) {
            bytes += value instanceof String s ? 32 + 3L * s.length() : 96;
            if (bytes > PAGE_BYTES) {
                failure = ReadMeta.error("54000", "Row exceeds the JDBC payload budget");
                return false;
            }
            values.add(value instanceof LocalDate date ? Math.toIntExact(date.toEpochDay()) : value);
        }
        while (!closed && (pending.size() >= PAGE_ROWS || buffered + bytes > PAGE_BYTES)) {
            long now = System.nanoTime();
            if (expired(now)) {
                failure = ReadMeta.error("HYT00", "JDBC cursor timed out");
                throw failure;
            }
            pause(requested ? limits.idle() : limits.idle() - (now - lastActivity));
        }
        if (closed) return false;
        buffered += (int) bytes;
        pending.addLast(new Entry(values, (int) bytes));
        produced++;
        notifyAll();
        return produced != clientLimit;
    }

    private void pause(long nanos) {
        try {
            TimeUnit.NANOSECONDS.timedWait(this, nanos);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw ReadMeta.error("57014", "JDBC request interrupted");
        }
    }

    /**
     * The next rows, at most one page. A page that is not {@code done} can be short or empty: the query has
     * given no more within {@link Limits#answer}, and the client asks again from the same offset. Avatica
     * clients do so on their own.
     */
    synchronized Frame fetch(long offset, int rows) {
        if (offset != delivered) throw ReadMeta.error("24000", "Unexpected JDBC cursor offset");
        if (expired(System.nanoTime())) throw ReadMeta.error("HYT00", "JDBC cursor timed out");
        requested = true;
        try {
            return page(offset, rows);
        } finally {
            requested = false;
            lastActivity = System.nanoTime();
        }
    }

    private Frame page(long offset, int rows) {
        long start = System.nanoTime();
        int n = rows < 0 ? PAGE_ROWS : Math.min(PAGE_ROWS, rows);
        var page = new ArrayList<Object>(n);
        int bytes = 0;
        while (page.size() < n) {
            if (closed) throw ReadMeta.error("24000", "Closed JDBC cursor");
            if (failure != null) throw failure;
            if (pending.isEmpty()) {
                long left = limits.answer() - (System.nanoTime() - start);
                if (finished || left <= 0) break;
                pause(left);
                continue;
            }
            if (bytes + pending.getFirst().bytes() > PAGE_BYTES) break;
            var next = pending.removeFirst();
            page.add(next.values());
            bytes += next.bytes();
            buffered -= next.bytes();
            notifyAll();
        }
        delivered += page.size();
        return new Frame(offset, finished && pending.isEmpty(), page);
    }

    synchronized boolean expired(long now) {
        return !requested && now - lastActivity >= limits.idle();
    }

    @Override
    public void close() {
        CompletableFuture<Boolean> cancel;
        synchronized (this) {
            if (closed) return;
            closed = true;
            pending.clear();
            cancel = job;
            notifyAll();
        }
        if (cancel != null) cancel.cancel(true);
        slots.release();
    }
}
