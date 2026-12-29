package io.fginc.legio.internal.data;

import io.fginc.legio.spi.Clock;
import java.time.Duration;

/**
 * Tells whether this member has just come back from a stop of {@code callTimeout} or more: a
 * {@code SIGSTOP}, a pause of the whole process, or timers that did not run for that long.
 *
 * <p>While stopped, the member could not tell that the others may have declared it dead and moved
 * its partitions. The requests it reads right after waking up were sent before: their callers gave
 * up, and some wrote newer values through another member since. Served now, they would be dated
 * from now and win over those values. So from the moment the stop shows, until {@code callTimeout}
 * after it, the member writes nothing (writes, clears, reads that load from a store), neither for
 * its own callers nor as a primary: those requests are refused, and the ones sent later are served
 * again once the window is over.
 *
 * <p>The stop shows in two ways: {@link #tick} finds that its previous run is {@code callTimeout}
 * old or more, or {@link #fenced} is asked before {@link #tick} could run after the stop and finds
 * the last tick that old. The interval includes the time between the last tick and the stop.
 * Call {@link #tick} at {@link #period} at most; before its first run, nothing is fenced.
 * Thread-safe; {@link #fenced(long)} costs three volatile reads and two comparisons.
 */
final class PauseFence {

    private final Clock clock;
    private final long limit;
    private volatile boolean ticking;
    private volatile long lastTick;
    private volatile boolean woke;
    private volatile long fencedUntil;

    /** @param callTimeout how long a stop must last to fence, and how long the fence holds after it */
    PauseFence(Clock clock, Duration callTimeout) {
        this.clock = clock;
        this.limit = callTimeout.toNanos();
    }

    /** How often to {@link #tick}: a quarter of {@code callTimeout}, at most 250 ms. */
    static Duration period(Duration callTimeout) {
        // Even for small budgets the regular tick must arrive well before the fence.
        return Duration.ofNanos(Math.min(callTimeout.toNanos() / 4, 250_000_000L));
    }

    /** Records that this member runs; a previous run {@code callTimeout} old starts the fence. */
    void tick() {
        long now = clock.nanos();
        if (ticking && now - lastTick >= limit) {
            fencedUntil = now + limit;
            woke = true;
        }
        lastTick = now;
        ticking = true;
    }

    /** Whether this member is back from a stop of {@code callTimeout} or more, less than {@code callTimeout} ago. */
    boolean fenced() {
        return fenced(clock.nanos());
    }

    /** {@link #fenced()} at {@code now}, a reading of this fence's clock the caller has just taken. */
    boolean fenced(long now) {
        return ticking && (now - lastTick >= limit || (woke && now - fencedUntil < 0));
    }
}
