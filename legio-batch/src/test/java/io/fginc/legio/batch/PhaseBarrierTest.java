package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class PhaseBarrierTest {
    @Test
    void retriesCannotSubstituteForDelayedIndex() {
        var barrier = new PhaseBarrier(100, 103);
        var starts = new AtomicInteger();
        var next = barrier.completion().thenRun(starts::incrementAndGet).toCompletableFuture();
        assertTrue(barrier.arrive(102));
        assertTrue(barrier.arrive(100));
        assertFalse(barrier.arrive(102));
        assertFalse(next.isDone());
        IntStream.range(0, 100).parallel().forEach(i -> barrier.arrive(101));
        assertTrue(next.isDone());
        assertEquals(1, starts.get());
        assertFalse(barrier.cancel());
    }

    @Test
    void failureAndCancellationPreventContinuation() {
        for (boolean cancel : new boolean[] {true, false}) {
            var barrier = new PhaseBarrier(0, 1);
            var next =
                    barrier.completion().thenRun(() -> fail("unexpected start")).toCompletableFuture();
            var cause = new IllegalStateException();
            assertTrue(cancel ? barrier.cancel() : barrier.fail(cause));
            assertFalse(barrier.arrive(0));
            var failure = assertThrows(CompletionException.class, next::join);
            if (cancel) {
                assertInstanceOf(java.util.concurrent.CancellationException.class, failure.getCause());
            } else {
                assertSame(cause, failure.getCause());
            }
        }
    }

    @Test
    void validatesRangeAndUsesRelativeOffsets() {
        assertThrows(IllegalArgumentException.class, () -> new PhaseBarrier(1, 1));
        var barrier = new PhaseBarrier(Long.MAX_VALUE - 1, Long.MAX_VALUE);
        assertThrows(IndexOutOfBoundsException.class, () -> barrier.arrive(Long.MAX_VALUE));
        assertTrue(barrier.arrive(Long.MAX_VALUE - 1));
    }
}
