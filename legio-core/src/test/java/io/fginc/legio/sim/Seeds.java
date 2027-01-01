package io.fginc.legio.sim;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.logging.Formatter;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.stream.LongStream;

/**
 * Runs a simulated scenario over many seeds; a failure names its seed and how to replay it.
 *
 * <p>System properties (Gradle forwards them to the tests):
 * <ul>
 *   <li>{@code legio.sim.seeds}: how many seeds each scenario runs (default {@value #DEFAULT_SEEDS})</li>
 *   <li>{@code legio.sim.firstSeed}: the first of them (default 1): seeds run from F to F + N - 1. The
 *       CI draws it at random on every build, and from the date for the nightly run</li>
 *   <li>{@code legio.sim.seed}: runs this seed only, to replay a failure</li>
 * </ul>
 *
 * <p>A scenario can name seeds that once failed, {@link #plus}: every run replays them after its range,
 * unless {@code legio.sim.seed} asks for a single seed.
 *
 * <p>Every scenario that runs a configurable number of seeds takes them from {@link #seeds()}, so that
 * the three properties mean the same everywhere. Calls of {@link #runOne} with a fixed seed keep it.
 *
 * <p>Node logs are kept in memory during each run and printed only with a failure (its last
 * {@value #KEPT_LOG_LINES} lines), so that hundreds of green runs stay silent.
 */
public final class Seeds {

    /** A scenario: builds what it needs on the simulation it is given, and asserts. */
    @FunctionalInterface
    public interface Scenario {
        void run(Simulation sim) throws Exception;
    }

    static final int DEFAULT_SEEDS = 5;
    static final String COUNT = "legio.sim.seeds";
    static final String FIRST = "legio.sim.firstSeed";
    static final String SINGLE = "legio.sim.seed";
    private static final int KEPT_LOG_LINES = 60;

    private Seeds() {}

    /** Runs {@code scenario} on a default simulation for each seed. */
    public static void check(Scenario scenario) {
        check(UnaryOperator.identity(), scenario);
    }

    /** Runs {@code scenario} for each seed, on a simulation set up by {@code setup}. */
    public static void check(UnaryOperator<Simulation.Builder> setup, Scenario scenario) {
        plus().check(setup, scenario);
    }

    /** To run a scenario on the seeds of {@link #seeds()}, then on {@code regressions}: seeds that once failed. */
    public static Plus plus(long... regressions) {
        return new Plus(regressions);
    }

    /** See {@link #plus}. */
    public static final class Plus {
        private final long[] regressions;

        private Plus(long[] regressions) {
            this.regressions = regressions;
        }

        /** Runs {@code scenario} on a default simulation for each seed. */
        public void check(Scenario scenario) {
            check(UnaryOperator.identity(), scenario);
        }

        /** Runs {@code scenario} for each seed, on a simulation set up by {@code setup}. */
        public void check(UnaryOperator<Simulation.Builder> setup, Scenario scenario) {
            seeds(System::getProperty, DEFAULT_SEEDS, Integer.MAX_VALUE, regressions)
                    .forEach(seed -> runOne(seed, setup, scenario));
        }
    }

    /** The seeds a scenario runs: {@code legio.sim.seed} alone, or {@value #DEFAULT_SEEDS} from the first. */
    public static LongStream seeds() {
        return seeds(DEFAULT_SEEDS, Integer.MAX_VALUE);
    }

    /** The seeds of a scenario that runs {@code defaultCount} seeds unless told otherwise. */
    public static LongStream seeds(int defaultCount) {
        return seeds(defaultCount, Integer.MAX_VALUE);
    }

    /** The seeds of a scenario that runs {@code defaultCount} seeds, never more than {@code max}. */
    public static LongStream seeds(int defaultCount, int max) {
        return seeds(System::getProperty, defaultCount, max);
    }

    /** How many seeds {@link #seeds()} gives, for scenarios that count what their seeds met. */
    public static int count() {
        return (int) seeds().count();
    }

    static LongStream seeds(Function<String, String> properties, int defaultCount, int max, long... regressions) {
        String single = properties.apply(SINGLE);
        if (single != null && !single.isBlank()) {
            return LongStream.of(Long.parseLong(single.trim()));
        }
        String count = properties.apply(COUNT);
        String first = properties.apply(FIRST);
        int n = Math.min(max, count == null || count.isBlank() ? defaultCount : Integer.parseInt(count.trim()));
        long from = first == null || first.isBlank() ? 1 : Long.parseLong(first.trim());
        LongStream range = LongStream.range(0, Math.max(0, n)).map(i -> from + i);
        return LongStream.concat(range, LongStream.of(regressions)).distinct();
    }

    /** Runs one seed; the fingerprint of its steps, for determinism checks. */
    public static long runOne(long seed, UnaryOperator<Simulation.Builder> setup, Scenario scenario) {
        Logger legio = Logger.getLogger("io.fginc.legio");
        LogBuffer logs = new LogBuffer();
        boolean parentHandlers = legio.getUseParentHandlers();
        legio.addHandler(logs);
        legio.setUseParentHandlers(false);
        try (Simulation sim = setup.apply(Simulation.builder(seed)).build()) {
            try {
                scenario.run(sim);
                return sim.scheduler().fingerprint();
            } catch (Throwable failure) {
                throw new AssertionError(
                        "Simulation failed with seed " + seed + ": " + failure.getMessage()
                                + "\nReplay: " + replay(seed)
                                + "\n" + sim.describe() + "Last node logs:\n" + logs.text(),
                        failure);
            }
        } finally {
            legio.removeHandler(logs);
            legio.setUseParentHandlers(parentHandlers);
        }
    }

    /** The command that runs this seed alone, in the test that called. */
    static String replay(long seed) {
        String test = StackWalker.getInstance()
                .walk(frames -> frames.filter(f -> f.getClassName().startsWith("io.fginc.legio.")
                                && f.getClassName().endsWith("Test")
                                && !f.getMethodName().startsWith("lambda$"))
                        .reduce((inner, outer) -> outer)
                        .map(f -> f.getClassName() + "." + f.getMethodName())
                        .orElse("<this test>"));
        String task = test.startsWith("io.fginc.legio.offheap.") ? ":legio-offheap:simTest" : ":legio-core:simTest";
        return "./gradlew " + task + " --tests '" + test + "' -Dlegio.sim.seed=" + seed;
    }

    /** The last log lines of a run. */
    private static final class LogBuffer extends Handler {
        private final Deque<String> lines = new ArrayDeque<>();
        private final Formatter format = new SimpleFormatter();

        LogBuffer() {
            setLevel(Level.ALL);
        }

        @Override
        public synchronized void publish(LogRecord record) {
            if (lines.size() == KEPT_LOG_LINES) {
                lines.removeFirst();
            }
            lines.addLast(record.getLevel() + " " + record.getLoggerName() + ": " + format.formatMessage(record));
        }

        synchronized String text() {
            return String.join("\n", lines);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }
}
