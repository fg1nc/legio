package io.fginc.legio;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Everything the cluster needs to run a job without its submitter: the code and its inputs, and the
 * members allowed to follow or cancel it. For {@link ClusterJobs#submitDetached}.
 *
 * <pre>{@code
 * var total = JobDefinition.of(ctx -> ctx.<String, Integer>map("orders").size(), (ctx, n) -> (int) n * 2)
 *         .readableBy("morning-client")
 *         .controlledBy("operations");
 * }</pre>
 *
 * <p>Two definitions are the same when they name the same members, have the same retention period
 * and their steps serialize to the same bytes in the same order. {@code Set.of}, {@code Map.of} and
 * their {@code copyOf} variants serialize in an order that changes from one JVM to the next.
 * Capture lists, records, {@code TreeMap}
 * or {@code TreeSet} instead, or the same request sent by a restarted client is reported as a conflict. A
 * recompiled class can also change its lambdas: use named classes when a request must survive a release.
 *
 * @param first       initial task, whose result feeds the first of {@code next}
 * @param next        ordered steps, each receiving the previous result; the last one gives the job's result
 * @param readers     uuids of the members allowed to follow the job and read its result
 * @param controllers uuids of the members allowed to cancel and remove it, and to read it
 * @param resultRetention time to keep a successful result after publication, in whole milliseconds, up to 30 days
 */
public record JobDefinition(
        Mandatum<?> first,
        List<ClusterJobs.Step> next,
        Set<String> readers,
        Set<String> controllers,
        Duration resultRetention) {

    /** Keeps successful results for 24 hours after publication. */
    public JobDefinition(Mandatum<?> first, List<ClusterJobs.Step> next, Set<String> readers, Set<String> controllers) {
        this(first, next, readers, controllers, Duration.ofDays(1));
    }

    /// Copies the collections and checks the member uuids.
    ///
    /// @param first initial task, whose result feeds the first of `next`
    /// @param next ordered steps, each receiving the previous result
    /// @param readers uuids of the members allowed to follow the job and read its result
    /// @param controllers uuids of the members allowed to cancel and remove it, and to read it
    /// @param resultRetention time to keep a successful result after publication
    public JobDefinition {
        if (resultRetention.compareTo(Duration.ofMillis(1)) < 0
                || resultRetention.compareTo(Duration.ofDays(30)) > 0
                || resultRetention.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException("Result retention must be 1 ms to 30 days in whole milliseconds");
        }
        Objects.requireNonNull(first, "first");
        next = List.copyOf(next);
        readers = Set.copyOf(readers);
        controllers = Set.copyOf(controllers);
        readers.forEach(Member::checkId);
        controllers.forEach(Member::checkId);
    }

    /// A definition only its submitter can follow or cancel.
    ///
    /// @param first initial task, whose result feeds the first of `next`
    /// @param next ordered steps, each receiving the previous result
    /// @return the definition of these steps
    public static JobDefinition of(Mandatum<?> first, ClusterJobs.Step... next) {
        return new JobDefinition(first, List.of(next), Set.of(), Set.of());
    }

    /// The same steps, readable by these members instead of the current readers.
    ///
    /// @param members stable member uuids ([LegioConfig.Builder#nodeId])
    /// @return a new definition
    public JobDefinition readableBy(String... members) {
        return new JobDefinition(first, next, Set.of(members), controllers, resultRetention);
    }

    /// The same steps, controlled by these members instead of the current controllers.
    ///
    /// @param members stable member uuids ([LegioConfig.Builder#nodeId])
    /// @return a new definition
    public JobDefinition controlledBy(String... members) {
        return new JobDefinition(first, next, readers, Set.of(members), resultRetention);
    }

    /// How long a successful result remains readable after publication. The default is 24 hours.
    /// After expiration the metadata and rights stay in place until [ClusterJobs#remove].
    ///
    /// @param duration one millisecond to 30 days, in whole milliseconds
    /// @return a new definition
    public JobDefinition retainResultFor(Duration duration) {
        return new JobDefinition(first, next, readers, controllers, duration);
    }
}
