package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Row;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.calcite.avatica.Meta.Frame;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** One cursor on a traversal whose rows and end are given by the test. */
@Timeout(60)
class ReadCursorTest {
    private static final long IDLE = TimeUnit.SECONDS.toNanos(1);
    private static final ReadCursor.Limits LIMITS = new ReadCursor.Limits(IDLE, TimeUnit.MILLISECONDS.toNanos(100));

    private final Semaphore slots = new Semaphore(1);
    private final CompletableFuture<Boolean> job = new CompletableFuture<>();
    private Predicate<Row> visitor;

    private ReadCursor open() {
        var cursor = new ReadCursor(slots, LIMITS, 1000, -1);
        cursor.start(accept -> {
            visitor = accept;
            return job;
        });
        return cursor;
    }

    private void row(int id) {
        assertTrue(visitor.test(Row.of(List.of("id"), id)));
    }

    private static Thread later(long millis, Runnable action) {
        return Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            action.run();
        });
    }

    /** Asks for pages as a JDBC client does, until the last one. */
    private static List<Object> read(ReadCursor cursor) {
        var rows = new ArrayList<>();
        Frame page;
        do {
            page = cursor.fetch(rows.size(), -1);
            page.rows.forEach(rows::add);
            assertFalse(cursor.expired(System.nanoTime()));
        } while (!page.done);
        return rows;
    }

    @Test
    void aSlowFirstRowHasNoLimitWhileTheClientAsks() {
        try (var cursor = open()) {
            later(3 * TimeUnit.NANOSECONDS.toMillis(IDLE), () -> {
                row(1);
                job.complete(true);
            });
            assertEquals(List.of(List.of(1)), read(cursor));
        }
        assertEquals(1, slots.availablePermits());
    }

    @Test
    void aSlowRowInTheMiddleHasNoLimitAndKeepsTheRowsBefore() {
        try (var cursor = open()) {
            for (int i = 0; i < 130; i++) {
                int id = i;
                if (i < 128) row(i);
                else later((i - 127) * 3 * TimeUnit.NANOSECONDS.toMillis(IDLE) / 2, () -> row(id));
            }
            later(4 * TimeUnit.NANOSECONDS.toMillis(IDLE), () -> job.complete(true));
            var rows = read(cursor);
            assertEquals(130, rows.size());
            for (int i = 0; i < 130; i++) assertEquals(List.of(i), rows.get(i));
        }
    }

    @Test
    void oneRequestAnswersWithTheRowsItHasWithinTheWait() {
        try (var cursor = open()) {
            long start = System.nanoTime();
            var empty = cursor.fetch(0, -1);
            assertFalse(empty.done);
            assertFalse(empty.rows.iterator().hasNext());
            assertEquals(0, empty.offset);
            row(7);
            var partial = cursor.fetch(0, -1);
            assertFalse(partial.done);
            assertEquals(List.of(List.of(7)), partial.rows);
            assertTrue(System.nanoTime() - start < IDLE);
        }
    }

    @Test
    void anAbandonedCursorExpiresAndStopsItsTraversal() {
        var cursor = open();
        cursor.fetch(0, -1);
        assertFalse(cursor.expired(System.nanoTime()));
        assertTrue(cursor.expired(System.nanoTime() + IDLE));
        // The traversal fills the queue, then waits for the client in vain.
        for (int i = 0; i < 128; i++) row(i);
        var failure = assertThrows(AvaticaRuntimeException.class, () -> row(128));
        assertEquals("HYT00", failure.getSqlState());
        assertTrue(cursor.expired(System.nanoTime()));
        cursor.close();
        assertTrue(job.isCancelled());
        assertEquals(1, slots.availablePermits());
        assertFalse(visitor.test(Row.of(List.of("id"), 129)));
    }

    @Test
    void aFailedOrClosedTraversalEndsTheWaitAtOnce() throws Exception {
        var limits = new ReadCursor.Limits(TimeUnit.MINUTES.toNanos(5), TimeUnit.MINUTES.toNanos(4));
        for (boolean fails : List.of(true, false)) {
            var traversal = new CompletableFuture<Boolean>();
            var cursor = new ReadCursor(slots, limits, 1000, -1);
            cursor.start(accept -> traversal);
            later(200, () -> {
                if (fails) traversal.completeExceptionally(new IllegalStateException("task failed"));
                else cursor.close();
            });
            var failure = assertThrows(AvaticaRuntimeException.class, () -> cursor.fetch(0, -1));
            assertEquals(fails ? "HY000" : "24000", failure.getSqlState());
            cursor.close();
            assertTrue(slots.tryAcquire(10, TimeUnit.SECONDS));
            slots.release();
            assertTrue(fails || traversal.isCancelled());
        }
    }
}
