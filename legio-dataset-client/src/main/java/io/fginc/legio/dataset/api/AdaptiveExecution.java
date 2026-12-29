package io.fginc.legio.dataset.api;

import io.fginc.legio.LegioConfig;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * How dataset jobs correct themselves while they run: speculative copies of late tasks, and reduce
 * stages reshaped by the real sizes of the shuffle they read. Set it with
 * {@link DatasetOptions#ADAPTIVE}; both policies are enabled by default. Speculation additionally
 * requires an explicit declaration via {@link Datasets#forPureFunctions()}. Only the
 * member that coordinates a job reads it.
 *
 * <p><b>Speculation.</b> Once {@code speculationQuantile} of a stage's partitions are done, a task
 * still running after {@code speculationMultiplier} times the median time of the finished ones, and
 * at least {@code speculationMinDelay}, is started again on another member. The first answer for a
 * partition counts; the other copy is cancelled and its output is not read. Accumulators count the
 * partition once. A task that reads a map in memory runs only on its primary and is never copied.
 *
 * <p><b>Adaptive stages.</b> When a stage that reads only shuffles is about to start, its coordinator
 * knows the size of every block of those shuffles:
 * <ul>
 *   <li>small partitions held by the same member are read by one task, up to
 *       {@code targetPartitionBytes} per task, keeping at least one task per member and slot;</li>
 *   <li>a partition larger than {@code skewFactor} times the median and than {@code skewMinBytes}
 *       is split by key into pieces run on several members. All the records of a key stay in one
 *       piece, so reductions, groups and joins stay exact; each piece fetches the whole partition
 *       and keeps its keys, which trades network for parallelism. A single hot key is not split.</li>
 * </ul>
 * A partition function ({@link Dataset#mapPartitions}) after a shuffle then sees merged or split
 * partitions. The decision is kept in the job's state: a member that takes the job over goes on
 * with it. A job taken over before the decision runs the stage as planned.
 *
 * @param speculation           whether late tasks are copied (default {@code true})
 * @param speculationMultiplier how many times the median task time makes a task late (default 1.5)
 * @param speculationQuantile   share of a stage's partitions done before any copy, from 0 to 1 (default 0.75)
 * @param speculationMinDelay   a task younger than this is never copied (default 1 s)
 * @param adaptive              whether stages are reshaped by the sizes of their shuffles (default {@code true})
 * @param targetPartitionBytes  most bytes of small partitions grouped in one task (default 64 MiB)
 * @param skewFactor            how many times the median size makes a partition skewed (default 5)
 * @param skewMinBytes          a partition smaller than this is never split (default 64 MiB)
 */
public record AdaptiveExecution(
        boolean speculation,
        double speculationMultiplier,
        double speculationQuantile,
        Duration speculationMinDelay,
        boolean adaptive,
        long targetPartitionBytes,
        double skewFactor,
        long skewMinBytes) {

    /** Both on, with the defaults above. */
    public static final AdaptiveExecution DEFAULT =
            new AdaptiveExecution(true, 1.5, 0.75, Duration.ofSeconds(1), true, 64L << 20, 5, 64L << 20);

    /** Neither speculation nor adaptive stages: every job runs as planned. */
    public static final AdaptiveExecution OFF = DEFAULT.withSpeculation(false).withAdaptive(false);

    /// Validates the thresholds for duplicating slow tasks and reshaping shuffle partitions.
    ///
    /// @param speculation whether late tasks are copied (default `true`)
    /// @param speculationMultiplier how many times the median task time makes a task late (default 1.5)
    /// @param speculationQuantile share of a stage's partitions done before any copy, from 0 to 1 (default
    ///     0.75)
    /// @param speculationMinDelay a task younger than this is never copied (default 1 s)
    /// @param adaptive whether stages are reshaped by the sizes of their shuffles (default `true`)
    /// @param targetPartitionBytes most bytes of small partitions grouped in one task (default 64 MiB)
    /// @param skewFactor how many times the median size makes a partition skewed (default 5)
    /// @param skewMinBytes a partition smaller than this is never split (default 64 MiB)
    public AdaptiveExecution {
        Objects.requireNonNull(speculationMinDelay, "speculationMinDelay");
        if (!(speculationMultiplier >= 1)) {
            throw new IllegalArgumentException("speculationMultiplier must be >= 1");
        }
        if (!(speculationQuantile >= 0 && speculationQuantile <= 1)) {
            throw new IllegalArgumentException("speculationQuantile must be between 0 and 1");
        }
        if (speculationMinDelay.isNegative()) {
            throw new IllegalArgumentException("speculationMinDelay must not be negative");
        }
        if (targetPartitionBytes < 1 || skewMinBytes < 1) {
            throw new IllegalArgumentException("targetPartitionBytes and skewMinBytes must be positive");
        }
        if (!(skewFactor > 1)) {
            throw new IllegalArgumentException("skewFactor must be > 1");
        }
    }

    /// Returns a copy with speculative execution of slow tasks enabled or disabled. A copied task may run
    /// more than once.
    ///
    /// @param on whether to enable the specified optimization
    /// @return a new policy preserving the adaptive partition settings
    public AdaptiveExecution withSpeculation(boolean on) {
        return new AdaptiveExecution(
                on,
                speculationMultiplier,
                speculationQuantile,
                speculationMinDelay,
                adaptive,
                targetPartitionBytes,
                skewFactor,
                skewMinBytes);
    }

    /// Copies a task once `quantile` of the stage is done and it ran `multiplier` × the median.
    ///
    /// @param multiplier task duration relative to the median before starting a copy
    /// @param quantile fraction of partitions that must finish before speculation
    /// @param minDelay minimum elapsed task time before a speculative attempt
    /// @return a new policy preserving the adaptive partition settings
    public AdaptiveExecution withSpeculation(double multiplier, double quantile, Duration minDelay) {
        return new AdaptiveExecution(
                speculation, multiplier, quantile, minDelay, adaptive, targetPartitionBytes, skewFactor, skewMinBytes);
    }

    /// Returns a copy that enables or disables regrouping small shuffle partitions and splitting skewed
    /// ones.
    ///
    /// @param on whether to enable the specified optimization
    /// @return a new policy preserving the speculation settings
    public AdaptiveExecution withAdaptive(boolean on) {
        return new AdaptiveExecution(
                speculation,
                speculationMultiplier,
                speculationQuantile,
                speculationMinDelay,
                on,
                targetPartitionBytes,
                skewFactor,
                skewMinBytes);
    }

    /// Returns a copy with a new byte target for combining small shuffle partitions into one task.
    ///
    /// @param bytes target bytes per task when combining small partitions
    /// @return a policy with the new shuffle grouping target
    public AdaptiveExecution withTargetPartitionBytes(long bytes) {
        return new AdaptiveExecution(
                speculation,
                speculationMultiplier,
                speculationQuantile,
                speculationMinDelay,
                adaptive,
                bytes,
                skewFactor,
                skewMinBytes);
    }

    /// Splits a partition larger than `factor` × the median and than `minBytes`.
    ///
    /// @param factor size relative to the median above which a partition may be split
    /// @param minBytes minimum byte count used alongside the relative threshold
    /// @return a policy using both thresholds to identify skew
    public AdaptiveExecution withSkew(double factor, long minBytes) {
        return new AdaptiveExecution(
                speculation,
                speculationMultiplier,
                speculationQuantile,
                speculationMinDelay,
                adaptive,
                targetPartitionBytes,
                factor,
                minBytes);
    }

    /**
     * These settings with the {@code LEGIO_DATASET_*} entries of {@code env} applied:
     * {@code LEGIO_DATASET_SPECULATION} ({@code true}/{@code false}),
     * {@code LEGIO_DATASET_SPECULATION_MULTIPLIER}, {@code LEGIO_DATASET_SPECULATION_QUANTILE},
     * {@code LEGIO_DATASET_SPECULATION_MIN_DELAY_MS}, {@code LEGIO_DATASET_ADAPTIVE}
     * ({@code true}/{@code false}), {@code LEGIO_DATASET_TARGET_PARTITION_BYTES} and
     * {@code LEGIO_DATASET_SKEW_MIN_BYTES} (with an optional {@code k}, {@code m} or {@code g}
     * suffix), {@code LEGIO_DATASET_SKEW_FACTOR}.
     */
    AdaptiveExecution withEnvironment(Map<String, String> env) {
        return new AdaptiveExecution(
                bool(env, "LEGIO_DATASET_SPECULATION", speculation),
                number(env, "LEGIO_DATASET_SPECULATION_MULTIPLIER", speculationMultiplier),
                number(env, "LEGIO_DATASET_SPECULATION_QUANTILE", speculationQuantile),
                millis(env, "LEGIO_DATASET_SPECULATION_MIN_DELAY_MS", speculationMinDelay),
                bool(env, "LEGIO_DATASET_ADAPTIVE", adaptive),
                bytes(env, "LEGIO_DATASET_TARGET_PARTITION_BYTES", targetPartitionBytes),
                number(env, "LEGIO_DATASET_SKEW_FACTOR", skewFactor),
                bytes(env, "LEGIO_DATASET_SKEW_MIN_BYTES", skewMinBytes));
    }

    private static String text(Map<String, String> env, String name) {
        String value = env.get(name);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static boolean bool(Map<String, String> env, String name, boolean absent) {
        String value = text(env, name);
        return value == null ? absent : LegioConfig.Builder.booleanOf(name, value);
    }

    private static double number(Map<String, String> env, String name, double absent) {
        String value = text(env, name);
        try {
            return value == null ? absent : Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + ": not a number: " + value, e);
        }
    }

    private static Duration millis(Map<String, String> env, String name, Duration absent) {
        String value = text(env, name);
        try {
            return value == null ? absent : Duration.ofMillis(Long.parseLong(value));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + ": not a number of milliseconds: " + value, e);
        }
    }

    private static long bytes(Map<String, String> env, String name, long absent) {
        String value = text(env, name);
        try {
            return value == null ? absent : LegioConfig.Builder.bytesOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(name + ": " + e.getMessage(), e);
        }
    }
}
