package io.fginc.legio.compute;

import io.fginc.legio.api.Schedule;

/** Due times of a registration, in epoch milliseconds. Recurring ones keep the text of their {@link Schedule}. */
final class Timing {
    private Timing() {}

    /** The first due time of a registration made at {@code now}. */
    static long first(Schedule when, long now) {
        return when.mode() == Schedule.Mode.CRON
                ? new Cron(when.cron()).next(now)
                : now + when.initialDelay().toMillis();
    }

    /** The due time after {@code due}, whose run ended at {@code now}. It may be in the past: runs catch up in order. */
    static long next(String schedule, long due, long now) {
        Schedule when = Schedule.parse(schedule);
        return switch (when.mode()) {
            case CRON -> new Cron(when.cron()).next(due);
            case FIXED_RATE -> due + when.interval().toMillis();
            case FIXED_DELAY -> now + when.interval().toMillis();
            case ONCE -> throw new IllegalArgumentException("Not a recurring schedule: " + schedule);
        };
    }

    /** The first due time after both {@code due} and {@code now}, when those before may have run elsewhere. */
    static long resume(String schedule, long due, long now) {
        long after = Math.max(due, now);
        Schedule when = Schedule.parse(schedule);
        if (when.mode() != Schedule.Mode.FIXED_RATE) return next(schedule, after, after);
        long period = when.interval().toMillis();
        return due + ((after - due) / period + 1) * period;
    }
}
