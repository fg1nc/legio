package io.fginc.legio.api;

import java.time.DateTimeException;
import java.time.Duration;
import java.util.Objects;

/**
 * When the cluster runs a task registered under a name.
 *
 * <table>
 * <caption>Four modes</caption>
 * <tr><th>Mode</th><th>Due times</th><th>After a long run or an interruption</th></tr>
 * <tr><td>{@link #after}</td><td>One</td><td>Runs late</td></tr>
 * <tr><td>{@link #cron}</td><td>The calendar, in UTC</td><td>Every missed due time runs, in order</td></tr>
 * <tr><td>{@link #fixedRate}</td><td>The first one, then one per period</td><td>Every missed due time runs, in
 * order</td></tr>
 * <tr><td>{@link #fixedDelay}</td><td>The delay counts from the end of the previous run</td><td>Nothing to catch
 * up</td></tr>
 * </table>
 *
 * Delays count from the moment a member records the registration, or the end of a run, on the clock of that
 * member. A due run starts within about 0.2 s when its member has a free slot.
 *
 * @param mode how the due times follow each other
 * @param cron the expression of {@link Mode#CRON}, otherwise {@code null}
 * @param initialDelay wait before the first run, {@code null} for {@link Mode#CRON}
 * @param interval period or delay between two runs, {@code null} for {@link Mode#CRON} and {@link Mode#ONCE}
 */
public record Schedule(Mode mode, String cron, Duration initialDelay, Duration interval) {
    /** Shortest period, and shortest delay between two runs. */
    public static final Duration MIN_INTERVAL = Duration.ofSeconds(1);

    /** Longest delay or period. */
    public static final Duration MAX_DELAY = Duration.ofDays(3650);

    /** How the due times follow each other. */
    public enum Mode {
        /** One run. */
        ONCE,
        /** The calendar, in UTC. */
        CRON,
        /** One run per period, whatever the previous one lasts. */
        FIXED_RATE,
        /** A pause between the end of a run and the next one. */
        FIXED_DELAY
    }

    /** Checks that the values fit the mode. */
    public Schedule {
        Objects.requireNonNull(mode, "mode");
        boolean calendar = mode == Mode.CRON;
        boolean repeats = mode == Mode.FIXED_RATE || mode == Mode.FIXED_DELAY;
        if (calendar != (cron != null) || calendar == (initialDelay != null) || repeats != (interval != null))
            throw new IllegalArgumentException("Invalid schedule");
        if (calendar && (cron.isBlank() || cron.startsWith("@")))
            throw new IllegalArgumentException("Expected a cron expression");
        if (initialDelay != null) check(initialDelay, Duration.ZERO);
        if (interval != null) check(interval, MIN_INTERVAL);
    }

    private static void check(Duration delay, Duration least) {
        if (delay.compareTo(least) < 0 || delay.compareTo(MAX_DELAY) > 0 || delay.getNano() % 1_000_000 != 0)
            throw new IllegalArgumentException(
                    "Expected whole milliseconds from " + least + " to " + MAX_DELAY + ", got " + delay);
    }

    /**
     * One run, {@code delay} from now.
     *
     * @param delay whole milliseconds, from zero to {@link #MAX_DELAY}
     */
    public static Schedule after(Duration delay) {
        return new Schedule(Mode.ONCE, null, delay, null);
    }

    /**
     * A calendar in UTC: five or six numeric fields, with optional seconds first. The member that registers
     * the task checks the fields.
     */
    public static Schedule cron(String expression) {
        return new Schedule(Mode.CRON, Objects.requireNonNull(expression, "expression"), null, null);
    }

    /** {@link #fixedRate(Duration, Duration)} with a first run now. */
    public static Schedule fixedRate(Duration period) {
        return fixedRate(Duration.ZERO, period);
    }

    /**
     * A run every {@code period}, counted from the first due time. A run longer than the period delays the next
     * ones, which then follow each other without a pause until they are on time.
     *
     * @param initialDelay whole milliseconds, from zero to {@link #MAX_DELAY}
     * @param period whole milliseconds, from {@link #MIN_INTERVAL} to {@link #MAX_DELAY}
     */
    public static Schedule fixedRate(Duration initialDelay, Duration period) {
        return new Schedule(Mode.FIXED_RATE, null, initialDelay, period);
    }

    /** {@link #fixedDelay(Duration, Duration)} with a first run now. */
    public static Schedule fixedDelay(Duration delay) {
        return fixedDelay(Duration.ZERO, delay);
    }

    /**
     * A run {@code delay} after the end of the previous one, whatever that one lasted.
     *
     * @param initialDelay whole milliseconds, from zero to {@link #MAX_DELAY}
     * @param delay whole milliseconds, from {@link #MIN_INTERVAL} to {@link #MAX_DELAY}
     */
    public static Schedule fixedDelay(Duration initialDelay, Duration delay) {
        return new Schedule(Mode.FIXED_DELAY, null, initialDelay, delay);
    }

    /**
     * The text that {@link #parse} reads, also given by {@link Compute.Job#cron()}: the cron expression itself,
     * {@code @once PT10M}, {@code @rate PT5S PT0S} or {@code @delay PT5S PT0S}, the initial delay last.
     */
    @Override
    public String toString() {
        return switch (mode) {
            case ONCE -> "@once " + initialDelay;
            case CRON -> cron;
            case FIXED_RATE -> "@rate " + interval + " " + initialDelay;
            case FIXED_DELAY -> "@delay " + interval + " " + initialDelay;
        };
    }

    /**
     * Reads the text of {@link #toString()}.
     *
     * @throws IllegalArgumentException if it is not a schedule. The fields of a cron expression are not checked
     */
    public static Schedule parse(String text) {
        if (!text.startsWith("@")) return cron(text);
        String[] fields = text.split(" ", -1);
        try {
            if (fields.length == 2 && fields[0].equals("@once")) return after(Duration.parse(fields[1]));
            if (fields.length == 3 && fields[0].equals("@rate"))
                return fixedRate(Duration.parse(fields[2]), Duration.parse(fields[1]));
            if (fields.length == 3 && fields[0].equals("@delay"))
                return fixedDelay(Duration.parse(fields[2]), Duration.parse(fields[1]));
        } catch (DateTimeException invalid) {
            throw new IllegalArgumentException("Invalid schedule: " + text, invalid);
        }
        throw new IllegalArgumentException("Invalid schedule: " + text);
    }
}
