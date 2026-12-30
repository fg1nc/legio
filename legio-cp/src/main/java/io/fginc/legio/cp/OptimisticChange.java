package io.fginc.legio.cp;

import io.fginc.legio.CpConflictException;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceScheduler;
import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.UnaryOperator;

/**
 * Changes one replicated value with a function that stays in the caller's JVM: read, run the
 * function, compare and set, and start again when another write came in between. The replicas only
 * ever see values, never the function, so it cannot make them diverge.
 *
 * <p>The function runs once per attempt on the calling thread, which blocks through the {@link
 * ServiceScheduler}. An attempt whose compare-and-set fails without a known outcome ends the change
 * with that failure: the function never runs again on top of a replacement that may be applied.
 */
final class OptimisticChange {

    /** A named value with a linearizable read and a compare-and-set applied at most once. */
    interface Cell<T> {
        T read();

        /**
         * Whether the value was {@code expected} and is now {@code update}.
         *
         * @throws io.fginc.legio.api.UnknownOutcomeException when it may have been replaced
         */
        boolean compareAndSet(T expected, T update);

        /** Whether replacing {@code a} by {@code b} changes nothing, by the rule of the compare-and-set. */
        default boolean same(T a, T b) {
            return Objects.equals(a, b);
        }
    }

    /** The value the function was given at the attempt that was kept, and its result. */
    record Change<T>(T before, T after) {}

    private static final long MAX_BACKOFF_MILLIS = 50;

    private final ServiceScheduler scheduler;
    private final Clock clock;
    private final LongSupplier random;
    private final Duration limit;

    /**
     * @param random where the pauses between two attempts are drawn
     * @param limit  how long conflicts are retried; an attempt in progress then is not cut short
     */
    OptimisticChange(ServiceScheduler scheduler, Clock clock, LongSupplier random, Duration limit) {
        this.scheduler = scheduler;
        this.clock = clock;
        this.random = random;
        this.limit = limit;
    }

    /**
     * Changes {@code cell} with {@code function}. A result {@linkplain Cell#same the same} as the
     * value read writes nothing.
     *
     * @param structure the kind of value, for the message of the conflict, such as {@code atomic long}
     * @throws CpConflictException after {@code limit} of conflicts, with nothing applied
     */
    <T> Change<T> run(String structure, String name, Cell<T> cell, UnaryOperator<T> function) {
        long start = clock.millis();
        for (int attempt = 1; ; attempt++) {
            T before = cell.read();
            T after = function.apply(before);
            if (cell.same(before, after) || cell.compareAndSet(before, after)) {
                return new Change<>(before, after);
            }
            if (clock.millis() - start >= limit.toMillis()) {
                throw new CpConflictException(structure, name, attempt);
            }
            pause(attempt, structure, name);
        }
    }

    /** A random pause, longer after each attempt, so that conflicting writers drift apart. */
    private void pause(int attempt, String structure, String name) {
        long bound = Math.min(1L << Math.min(attempt, 10), MAX_BACKOFF_MILLIS);
        try {
            scheduler.sleep(Duration.ofMillis(Math.floorMod(random.getAsLong(), bound) + 1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException(
                    "Interrupted between two attempts to change CP " + structure + " " + name + ": nothing was applied",
                    e);
        }
    }
}
