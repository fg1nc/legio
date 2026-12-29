package io.fginc.legio.compute.protocol;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.Mandatum;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class SubmissionQueueTest {
    private static ClusterExecutor executor(Supplier<CompletableFuture<Long>> submit) {
        return (ClusterExecutor) Proxy.newProxyInstance(
                ClusterExecutor.class.getClassLoader(),
                new Class<?>[] {ClusterExecutor.class},
                (proxy, method, args) -> {
                    assertEquals("submit", method.getName());
                    return submit.get();
                });
    }

    private static final Mandatum<Long> TASK = ctx -> 1L;

    @Test
    void priorityAndFifoApplyOnlyToReadyTasks() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        var order = new java.util.concurrent.atomic.AtomicLong();
        var executor = executor(() -> {
            started.countDown();
            release.join();
            return CompletableFuture.completedFuture(order.incrementAndGet());
        });
        try (var queue = new SubmissionQueue(executor, 4, 10, Duration.ofSeconds(1))) {
            var first = queue.submit(TASK, 0, Duration.ZERO);
            started.await();
            var later = queue.submit(TASK, 20, Duration.ofDays(1));
            var low = queue.submit(TASK, -1, Duration.ZERO);
            var high = queue.submit(TASK, 5, Duration.ZERO);
            var tie = queue.submit(TASK, 5, Duration.ZERO);
            release.complete(null);
            assertEquals(1L, first.get());
            assertEquals(2L, high.get());
            assertEquals(3L, tie.get());
            assertEquals(4L, low.get());
            assertFalse(later.isDone());
        } finally {
            release.complete(null);
        }
    }

    @Test
    void olderTaskCatchesUpWithFreshUrgentSubmissions() throws Exception {
        var permits = new java.util.concurrent.Semaphore(0);
        var started = new java.util.concurrent.LinkedBlockingQueue<Long>();
        var order = new java.util.concurrent.atomic.AtomicLong();
        var executor = executor(() -> {
            long id = order.incrementAndGet();
            started.add(id);
            permits.acquireUninterruptibly();
            return CompletableFuture.completedFuture(id);
        });
        try (var queue = new SubmissionQueue(executor, 5, 10, Duration.ofSeconds(1))) {
            queue.submit(TASK, 0, Duration.ZERO);
            started.take();
            var background = queue.submit(TASK, 0, Duration.ZERO);
            for (int i = 0; i < 3; i++) {
                queue.submit(TASK, 2, Duration.ZERO);
                permits.release();
                started.take();
            }
            permits.release(2);
            assertEquals(4L, background.get());
        } finally {
            permits.release(5);
        }
    }

    @Test
    void noEarlyDispatchAndNoExtraAdmissionInAnyWindow() throws Exception {
        var window = Duration.ofMillis(40);
        var executor = executor(() -> CompletableFuture.completedFuture(System.nanoTime()));
        try (var queue = new SubmissionQueue(executor, 10, 2, window)) {
            long start = System.nanoTime();
            var times = new ArrayList<Long>();
            var calls = new ArrayList<CompletableFuture<Long>>();
            for (int i = 0; i < 7; i++) calls.add(queue.submit(TASK, 1, window));
            for (var call : calls) times.add(call.get());
            assertTrue(times.getFirst() - start >= window.toNanos());
            for (int i = 2; i < times.size(); i++) {
                assertTrue(times.get(i) - times.get(i - 2) >= window.toNanos());
            }
        }
    }

    @Test
    void cancellationFreesCapacityAndCloseRejectsNewWork() {
        var queue = new SubmissionQueue(executor(() -> fail("early dispatch")), 1, 1, Duration.ofSeconds(1));
        var delayed = Duration.ofHours(1);
        var a = queue.submit(TASK, 1, delayed);
        assertThrows(RejectedExecutionException.class, () -> queue.submit(TASK, 1, delayed));
        assertTrue(a.cancel(false));
        var b = queue.submit(TASK, 1, delayed);
        queue.close();
        assertTrue(b.isCancelled());
        assertThrows(RejectedExecutionException.class, () -> queue.submit(TASK, 1, Duration.ZERO));
    }

    @Test
    void aCancelledTaskDoesNotStayBehindAnEarlierDelay() {
        try (var queue = new SubmissionQueue(executor(() -> fail("early dispatch")), 2, 1, Duration.ofSeconds(1))) {
            var first = queue.submit(TASK, 0, Duration.ofDays(1));
            for (int i = 0; i < 64; i++) {
                assertTrue(queue.submit(TASK, 0, Duration.ofDays(2)).cancel(false));
                // Count the entries still held by the queue, independently of garbage collection.
                assertEquals(1, queue.waiting());
            }
            assertFalse(first.isDone());
        }
    }

    @Test
    void aCancellationCallbackCanImmediatelySubmitAReplacement() throws Exception {
        var executor = executor(() -> CompletableFuture.completedFuture(42L));
        try (var queue = new SubmissionQueue(executor, 1, 1, Duration.ofSeconds(1))) {
            var first = queue.submit(TASK, 0, Duration.ofDays(1));
            var replacement = first.handle((value, error) -> queue.submit(TASK, 0, Duration.ZERO));
            assertTrue(first.cancel(false));
            assertEquals(42L, replacement.get().get(5, SECONDS));
        }
    }

    @Test
    void theLongestDelayCannotHideAShorterOneAcrossSignedOverflow() throws Exception {
        var executor = executor(() -> CompletableFuture.completedFuture(42L));
        try (var queue = new SubmissionQueue(executor, 2, 1, Duration.ofSeconds(1))) {
            var distant = queue.submit(TASK, 0, Duration.ofNanos(Long.MAX_VALUE));
            var soon = queue.submit(TASK, 0, Duration.ofMillis(1));
            assertEquals(42L, soon.get(5, SECONDS));
            assertFalse(distant.isDone());
        }
    }

    @Test
    void aTaskWhoseSubmissionThrowsAnErrorFailsAndTheQueueGoesOn() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var executor = executor(() -> {
            // The first send fails as a task too deep to serialize does.
            if (calls.incrementAndGet() == 1) throw new StackOverflowError("too deep");
            return CompletableFuture.completedFuture((long) calls.get());
        });
        try (var queue = new SubmissionQueue(executor, 1, 10, Duration.ofSeconds(1))) {
            var bad = queue.submit(TASK, 0, Duration.ZERO);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> bad.get(5, SECONDS));
            assertInstanceOf(StackOverflowError.class, failure.getCause());
            // Capacity 1: this submission is accepted only once the failed entry left the queue.
            assertEquals(2L, queue.submit(TASK, 0, Duration.ZERO).get(5, SECONDS));
        }
    }

    @Test
    void propagatesCancellationAfterSubmission() throws Exception {
        var sent = new CompletableFuture<Long>();
        var dispatched = new CountDownLatch(1);
        try (var queue = new SubmissionQueue(
                executor(() -> {
                    dispatched.countDown();
                    return sent;
                }),
                2,
                1,
                Duration.ofSeconds(1))) {
            var call = queue.submit(TASK, 1, Duration.ZERO);
            dispatched.await();
            call.cancel(true);
            assertThrows(java.util.concurrent.CancellationException.class, sent::get);
        }
    }
}
