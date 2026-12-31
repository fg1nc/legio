package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BlobsTest {

    private static final LegioException PASSING =
            new UnknownOutcomeException("objects", "Set", new IOException("a member stopped"));

    @Test
    void cleanupRetriesPartialWritesAndRestoresCancellation() {
        var calls = new AtomicInteger();
        Thread.currentThread().interrupt();
        try {
            Blobs.finishCleanup(() -> {
                assertFalse(Thread.currentThread().isInterrupted());
                switch (calls.incrementAndGet()) {
                    case 1 -> throw PASSING;
                    case 2 -> {
                        Thread.currentThread().interrupt();
                        throw new LegioException("Interrupted");
                    }
                    default -> {}
                }
            });
            assertEquals(3, calls.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void cleanupDoesNotRetryARefusal() {
        var calls = new AtomicInteger();
        var refused = new LegioException("refused");
        assertSame(
                refused,
                assertThrows(
                        LegioException.class,
                        () -> Blobs.finishCleanup(() -> {
                            calls.incrementAndGet();
                            throw refused;
                        })));
        assertEquals(1, calls.get());
    }

    @Test
    void aCopyThatComesBackInTimeIsWaitedFor() throws Exception {
        var calls = new AtomicInteger();
        assertEquals("kept", Blobs.soonConfirmed(() -> {
            if (calls.incrementAndGet() < 4) throw PASSING;
            return "kept";
        }));
        assertEquals(4, calls.get());
    }

    @Test
    void aCopyThatStaysAwayGivesItsFailure() {
        long started = System.nanoTime();
        assertSame(
                PASSING,
                assertThrows(
                        LegioException.class,
                        () -> Blobs.soonConfirmed(() -> {
                            throw PASSING;
                        })));
        assertTrue(System.nanoTime() - started >= Duration.ofSeconds(9).toNanos());
    }

    @Test
    void aFailureThatDoesNotPassIsNotTriedAgain() {
        var calls = new AtomicInteger();
        assertThrows(
                LegioException.class,
                () -> Blobs.soonConfirmed(() -> {
                    calls.incrementAndGet();
                    throw new LegioException("refused");
                }));
        assertEquals(1, calls.get());
    }
}
