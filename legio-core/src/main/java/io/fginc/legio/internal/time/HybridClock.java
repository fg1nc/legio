package io.fginc.legio.internal.time;

import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hybrid logical clock: dates writes so that a write caused by another one always gets a later
 * timestamp, even when the machines' clocks disagree, while staying close to physical time.
 *
 * <p><b>Layout.</b> A timestamp is a {@code long}: the upper 48 bits hold physical milliseconds
 * since the epoch, the lower 16 bits a logical counter. Timestamps compare as plain {@code long}s;
 * {@code timestamp + 1} is always the next possible timestamp. Use {@link #physicalMillis} to read
 * the physical part (for ages, TTLs) and {@link #logical} for the counter.
 *
 * <p><b>Use.</b> Call {@link #now()} for every local event that needs a date (a write, a message
 * sent) and {@link #update(long)} with the timestamp of every message received. Both return a
 * timestamp greater than every one this clock returned before. One instance per node, shared by
 * every service; thread-safe and lock-free.
 *
 * <p><b>Physical clock going backwards.</b> The clock never goes backwards: until the physical
 * time catches up again, timestamps keep the last physical part and only the counter moves.
 *
 * <p><b>Counter overflow.</b> After 65,536 timestamps within one millisecond the counter carries
 * into the physical part, which then runs ahead of the physical clock by one millisecond. It
 * comes back once the physical clock passes it.
 *
 * <p><b>Maximum drift.</b> A received timestamp whose physical part is more than {@code maxDrift}
 * ahead of this machine's physical time is not followed: the receipt counts as a local event and
 * a warning is logged (at most once a minute). Following it would date every later write of the
 * cluster with that machine's wrong time, beyond what an operator can repair. The message itself
 * is still processed and its versions keep their timestamps: in a conflict with a concurrent
 * write, a write dated in the future by a bad clock wins until real time passes it. Keep the
 * machines synchronized (NTP) well within {@code maxDrift}.
 */
public final class HybridClock {

    /** Bits of the logical counter. */
    public static final int LOGICAL_BITS = 16;

    private static final long LOGICAL_MASK = (1L << LOGICAL_BITS) - 1;
    private static final long WARNING_INTERVAL_MILLIS = Duration.ofMinutes(1).toMillis();
    private static final System.Logger LOG = System.getLogger(HybridClock.class.getName());

    private final Clock physical;
    private final long maxDriftMillis;
    private final AtomicLong last = new AtomicLong();
    private final AtomicLong lastWarning = new AtomicLong(-WARNING_INTERVAL_MILLIS);

    /**
     * @param physical source of physical time, read through {@link Clock#millis()} only
     * @param maxDrift how far ahead of the physical time a received timestamp may be and still be
     *                 followed; must be positive
     */
    public HybridClock(Clock physical, Duration maxDrift) {
        this.physical = Objects.requireNonNull(physical, "physical");
        if (!maxDrift.isPositive()) {
            throw new IllegalArgumentException("maxDrift must be positive: " + maxDrift);
        }
        this.maxDriftMillis = maxDrift.toMillis();
    }

    /** Timestamp of a local event: later than every timestamp returned before. */
    public long now() {
        long wall = of(physical.millis(), 0);
        return last.updateAndGet(previous -> Math.max(previous + 1, wall));
    }

    /**
     * Records a timestamp received from another node; returns the timestamp of the receipt, later
     * than both {@code remote} and every timestamp returned before. A {@code remote} beyond the
     * maximum drift is ignored (see the class comment), and the result is then only later than the
     * previous timestamps.
     */
    public long update(long remote) {
        long millis = physical.millis();
        long wall = of(millis, 0);
        if (physicalMillis(remote) - millis > maxDriftMillis) {
            warnDrift(remote, millis);
            return last.updateAndGet(previous -> Math.max(previous + 1, wall));
        }
        return last.updateAndGet(previous -> Math.max(Math.max(previous, remote) + 1, wall));
    }

    private void warnDrift(long remote, long millis) {
        long previous = lastWarning.get();
        if (millis - previous >= WARNING_INTERVAL_MILLIS && lastWarning.compareAndSet(previous, millis)) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "A node's clock is " + (physicalMillis(remote) - millis)
                            + " ms ahead of this one (more than the " + maxDriftMillis
                            + " ms allowed); its timestamps are not followed. Synchronize the clocks (NTP).");
        }
    }

    /** The timestamp made of {@code millis} (0 to 2<sup>47</sup>-1) and a {@code logical} counter (0 to 65,535). */
    public static long of(long millis, int logical) {
        if (millis < 0 || millis >>> (Long.SIZE - 1 - LOGICAL_BITS) != 0) {
            throw new IllegalArgumentException("physical time out of range: " + millis);
        }
        if (logical < 0 || logical > LOGICAL_MASK) {
            throw new IllegalArgumentException("logical counter out of range: " + logical);
        }
        return millis << LOGICAL_BITS | logical;
    }

    /** Physical part of a timestamp, in milliseconds since the epoch. */
    public static long physicalMillis(long timestamp) {
        return timestamp >>> LOGICAL_BITS;
    }

    /** Logical counter of a timestamp. */
    public static int logical(long timestamp) {
        return (int) (timestamp & LOGICAL_MASK);
    }
}
