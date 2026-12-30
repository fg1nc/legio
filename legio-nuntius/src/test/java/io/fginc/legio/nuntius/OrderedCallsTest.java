package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.protocol.OrderedCalls;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;

/** The worker only runs when the test says so: everything submitted before waits. */
class OrderedCallsTest {
    private final Queue<Runnable> worker = new ArrayDeque<>();
    private final OrderedCalls calls = new OrderedCalls(worker::add, Runnable::run);
    private final List<Integer> ran = new ArrayList<>();

    private CompletableFuture<Long> submit(int weight, int id) {
        return calls.submit(weight, () -> {
            ran.add(id);
            return id;
        });
    }

    private void work() {
        while (!worker.isEmpty()) worker.remove().run();
    }

    @Test
    void waitingMessagesAreBoundedAndTheRefusedOnesAreNotSent() throws Exception {
        assertFalse(submit(1000, 0).isDone());
        assertFalse(submit(24, 1).isDone());
        var refused = submit(1, 2);
        assertInstanceOf(
                RejectedExecutionException.class,
                assertThrows(ExecutionException.class, refused::get).getCause());
        work();
        assertEquals(List.of(0, 1), ran);
        // Alone, a call may weigh more than the bound. Room comes back once it is done.
        var large = submit(5000, 3);
        assertTrue(submit(1, 4).isCompletedExceptionally());
        work();
        assertEquals(3L, large.get());
        assertFalse(submit(OrderedCalls.MAX_PENDING, 5).isDone());
        work();
        assertEquals(List.of(0, 1, 3, 5), ran);
    }

    @Test
    void oneWorkerAtATimeRunsTheCallsInOrder() {
        for (int i = 0; i < 5; i++) submit(1, i);
        assertEquals(1, worker.size());
        work();
        assertEquals(List.of(0, 1, 2, 3, 4), ran);
        submit(1, 5);
        assertEquals(1, worker.size(), "no worker stays between two bursts");
        work();
        assertEquals(6, ran.size());
    }

    @Test
    void aFailureReachesItsFutureAndTheNextCallsRun() throws Exception {
        var lost = new IOException("the answer was lost");
        var failed = calls.submit(1, () -> {
            throw lost;
        });
        var broken = calls.submit(1, () -> {
            throw new AssertionError("expected by the test");
        });
        var next = submit(1, 1);
        work();
        assertSame(lost, assertThrows(ExecutionException.class, failed::get).getCause());
        assertInstanceOf(
                AssertionError.class,
                assertThrows(ExecutionException.class, broken::get).getCause());
        assertEquals(1L, next.get());
    }

    @Test
    void cancellingPreventsOnlyACallThatHasNotStarted() throws Exception {
        var first = submit(1, 0);
        var cancelled = submit(1023, 1);
        var last = submit(0, 2);
        cancelled.cancel(true);
        work();
        assertEquals(List.of(0, 2), ran);
        assertEquals(0L, first.get());
        assertEquals(2L, last.get());
        assertFalse(submit(OrderedCalls.MAX_PENDING, 3).isDone(), "its place was given back");
    }
}
