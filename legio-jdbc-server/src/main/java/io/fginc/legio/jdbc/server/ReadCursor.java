package io.fginc.legio.jdbc.server;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.calcite.avatica.Meta.Frame;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;

/**
 * One Dataset action, traversed once in collection order. The Dataset engine computes
 * partitions first, then visits their chunks on the submitting node. Only the visitor
 * waits for the client. A slow client cannot cause a second scan or an unbounded queue.
 */
final class ReadCursor implements AutoCloseable {
    private static final long TIMEOUT = TimeUnit.SECONDS.toNanos(60);
    private static final int PAGE_ROWS = 128;
    // A conservative payload budget, not the exact encoded size of a protobuf message.
    private static final int PAGE_BYTES = 1 << 20;

    private record Entry(List<Object> values, int bytes) {}

    private final Semaphore slots;
    private final int serverLimit;
    private final long clientLimit;
    private final ArrayDeque<Entry> pending = new ArrayDeque<>();
    private int buffered;
    private long produced;
    private long delivered;
    private long lastActivity = System.nanoTime();
    private CompletableFuture<Boolean> job;
    private boolean closed;
    private boolean finished;
    private AvaticaRuntimeException failure;

    ReadCursor(Semaphore slots, int serverLimit, long clientLimit) {
        this.slots = slots;
        this.serverLimit = serverLimit;
        this.clientLimit = clientLimit;
        if (!slots.tryAcquire()) throw ReadMeta.error("53000", "Too many active JDBC cursors");
    }

    void start(Dataset<Row> rows) {
        // The visitor may run before visitWhileAsync returns.
        var future = rows.visitWhileAsync(this::accept);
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
            awaitProgress();
        }
        if (closed) return false;
        buffered += (int) bytes;
        pending.addLast(new Entry(values, (int) bytes));
        produced++;
        notifyAll();
        return produced != clientLimit;
    }

    private void awaitProgress() {
        long left = TIMEOUT - (System.nanoTime() - lastActivity);
        if (left <= 0) {
            failure = ReadMeta.error("HYT00", "JDBC cursor timed out");
            throw failure;
        }
        try {
            TimeUnit.NANOSECONDS.timedWait(this, left);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw ReadMeta.error("57014", "JDBC request interrupted");
        }
    }

    synchronized Frame fetch(long offset, int requested) {
        if (offset != delivered) throw ReadMeta.error("24000", "Unexpected JDBC cursor offset");
        if (expired(System.nanoTime())) throw ReadMeta.error("HYT00", "JDBC cursor timed out");
        lastActivity = System.nanoTime();
        int n = requested < 0 ? PAGE_ROWS : Math.min(PAGE_ROWS, requested);
        var page = new ArrayList<Object>(n);
        int bytes = 0;
        while (page.size() < n) {
            if (closed) throw ReadMeta.error("24000", "Closed JDBC cursor");
            if (failure != null) throw failure;
            if (pending.isEmpty()) {
                if (finished) break;
                awaitProgress();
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
        lastActivity = System.nanoTime();
        return new Frame(offset, finished && pending.isEmpty(), page);
    }

    synchronized boolean expired(long now) {
        return now - lastActivity >= TIMEOUT;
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
