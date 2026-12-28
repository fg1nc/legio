package io.fginc.legio.examples;

import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Waits for a condition of the cluster (members joined, redundancy back to SAFE, an entry expired)
 * instead of sleeping a fixed time: a demo stays fast on an idle machine and correct on a loaded one.
 */
public final class Await {

    /** Long enough for a loaded machine; a demo that reaches it is broken, not slow. */
    public static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static final long POLL_MILLIS = 20;

    private Await() {}

    /**
     * Returns once {@code condition} is true, checking it every 20 ms.
     *
     * @param what the condition in words, for the error
     * @throws IllegalStateException when it is still false after {@link #TIMEOUT}
     */
    public static void until(String what, BooleanSupplier condition) {
        value(what, () -> condition.getAsBoolean() ? Boolean.TRUE : null);
    }

    /**
     * The first non-null value {@code probe} gives, asked every 20 ms.
     *
     * @param what the awaited value in words, for the error
     * @throws IllegalStateException when it still gives {@code null} after {@link #TIMEOUT}
     */
    public static <T> T value(String what, Supplier<T> probe) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (true) {
            T value = probe.get();
            if (value != null) {
                return value;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Timed out after " + TIMEOUT.toSeconds() + " s waiting for " + what);
            }
            try {
                Thread.sleep(POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for " + what, e);
            }
        }
    }
}
