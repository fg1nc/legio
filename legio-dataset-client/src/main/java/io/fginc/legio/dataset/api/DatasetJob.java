package io.fginc.legio.dataset.api;

import io.fginc.legio.Member;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * A dataset job as the cluster records it, for monitoring ({@link Datasets#jobs()}): who submitted
 * it, who coordinates it, how far each stage is. A snapshot, read-only.
 *
 * @param id          the job's id, unique in the cluster
 * @param submitter   uuid of the member that ran the action
 * @param coordinator uuid of the member that coordinates the job: the submitter, or the member that
 *                    took the job over when the submitter left
 * @param status      where the job is
 * @param submitted   when it was submitted; {@link Instant#EPOCH} when the member that recorded it did
 *                    not say
 * @param updated     when its state last changed: the last partitions done, or its end
 * @param stages      in the order they run, the last one computing the action's result
 * @param mandate     current mandate for a recoverable job, zero otherwise
 * @param error       why it failed; {@code null} unless {@link Status#FAILED}
 */
public record DatasetJob(
        String id,
        String submitter,
        String coordinator,
        Status status,
        Instant submitted,
        Instant updated,
        List<Stage> stages,
        String error,
        long mandate) {

    /// Snapshot of an ordinary job without a mandate.
    public DatasetJob(
            String id,
            String submitter,
            String coordinator,
            Status status,
            Instant submitted,
            Instant updated,
            List<Stage> stages,
            String error) {
        this(id, submitter, coordinator, status, submitted, updated, stages, error, 0);
    }

    /// Captures a job's progress with an immutable snapshot of its stages.
    ///
    /// @param id the job's id, unique in the cluster
    /// @param submitter uuid of the member that ran the action
    /// @param coordinator uuid of the member that coordinates the job: the submitter, or the member that
    ///     took the job over when the submitter left
    /// @param status where the job is
    /// @param submitted when it was submitted; [Instant#EPOCH] when the member that recorded it did not
    ///     say
    /// @param updated when its state last changed: the last partitions done, or its end
    /// @param stages in the order they run, the last one computing the action's result
    /// @param mandate current mandate for a recoverable job, zero otherwise
    /// @param error why it failed; `null` unless [Status#FAILED]
    public DatasetJob {
        stages = List.copyOf(stages);
    }

    /// The original tracked action shared by its attempts, including retries after cache loss.
    /// Older members assigned independent identifiers and cannot retrospectively link retries.
    ///
    /// @return the first attempt's identifier
    public String actionId() {
        return originalId(id);
    }

    // Generated IDs are a timestamp and UUID. Keep the fresh timestamp first to preserve
    // ordering and carry only the root across retries, even for nested caches.
    static String retryId(String previous, String fresh) {
        return fresh + "~" + originalId(previous);
    }

    private static String originalId(String attempt) {
        return attempt.substring(attempt.indexOf('~') + 1);
    }

    /**
     * The id to look up with {@link Datasets#job(String)} and the submitting member's future.
     * The id names the first attempt. If a missing cache triggers another attempt, the new job
     * has its own id but the same future carries the final result. A failure before submission
     * can leave no job to look up. The job state covers execution on the cluster, not a local
     * reduction or sink commit. For actions run via {@link Datasets#publishing}, use this id with
     * {@link Datasets#outcome(String)} for the whole action, even after a cache retry.
     *
     * @param <R> type of the result on the submitting member
     */
    public record Handle<R>(String id, CompletableFuture<R> result) {}

    /**
     * Who can read or cancel a published action, by stable member UUID. The submitter can do both,
     * and controllers can also read. These checks are for cooperating members of a trusted cluster.
     *
     * @param retention access time after completion, from one millisecond to one hour
     * @param readers other members allowed to read
     * @param controllers other members allowed to cancel and read
     */
    public record Access(Duration retention, Set<String> readers, Set<String> controllers) {
        /// Sets access to a published action and its retention period, from one millisecond to one hour.
        ///
        /// @param retention access time after completion, from one millisecond to one hour
        /// @param readers other members allowed to read
        /// @param controllers other members allowed to cancel and read
        public Access {
            if (retention.compareTo(Duration.ofMillis(1)) < 0 || retention.compareTo(Duration.ofHours(1)) > 0) {
                throw new IllegalArgumentException("Retention must be between 1 ms and 1 hour");
            }
            readers = Set.copyOf(readers);
            controllers = Set.copyOf(controllers);
            readers.forEach(Member::checkId);
            controllers.forEach(Member::checkId);
        }
    }

    /** The entire action, including the final reduction and any sink commit. */
    public enum OutcomeStatus {
        /** The action is still executing, including any final reduction. */
        RUNNING,
        /** The sink has won the race with cancellation. Its commit may still fail. */
        COMMITTING,
        /** The action completed and its published result is available, if it returns one. */
        SUCCEEDED,
        /** The action failed. Inspect {@link Outcome#error()} for the reported cause. */
        FAILED,
        /** The action was cancelled. External effects already produced may remain. */
        CANCELLED,
        /** The published outcome is past its retention period. */
        EXPIRED
    }

    /**
     * One published action observed by {@link Datasets#outcome(String)}.
     *
     * @param status the publication's state
     * @param result decoded result on success, null for a void action and all other states
     * @param expiresAt when the terminal outcome becomes inaccessible, null while in progress
     * @param error failure description, only on failure
     * @param outputMap name for saveToMap, possibly partially written unless successful
     * @param externalEffectsPossible write, saveToMap, foreach, visitWhile or anyMatch may have had effects,
     *                                even if cancelled or failed. User functions must also tolerate retries.
     */
    public record Outcome(
            OutcomeStatus status,
            Object result,
            Instant expiresAt,
            String error,
            String outputMap,
            boolean externalEffectsPossible) {}

    /** Where a job is. A finished job stays visible about 10 minutes after its end. */
    public enum Status {
        /** The job is still executing its stages. */
        RUNNING,
        /** All stages finished successfully. Check {@link OutcomeStatus} for the full action. */
        SUCCEEDED,
        /** The job stopped before its stages could complete successfully. */
        FAILED
    }

    /**
     * One stage of a job, run as tasks: one per partition, unless adaptive execution read small
     * partitions together or split a skewed one once the sizes of its shuffles were known
     * ({@link AdaptiveExecution}).
     *
     * @param id          its number in the job, from 0
     * @param description what it reads (maps, slices, shuffles of earlier stages) and where its output
     *                    goes (a shuffle, or the result)
     * @param partitions  its number of partitions
     * @param tasks       its number of tasks
     * @param done        tasks whose output counts now; may go down when outputs are lost with a member
     *                    and computed again; 0 for every stage of a failed job
     * @param doneBy      how many of the {@code done} tasks each member ran
     */
    public record Stage(int id, String description, int partitions, int tasks, int done, Map<Member, Integer> doneBy) {
        /// Snapshots stage progress, including the number of tasks completed by each member.
        ///
        /// @param id its number in the job, from 0
        /// @param description what it reads (maps, slices, shuffles of earlier stages) and where its
        ///     output goes (a shuffle, or the result)
        /// @param partitions its number of partitions
        /// @param tasks its number of tasks
        /// @param done tasks whose output counts now; may go down when outputs are lost with a member and
        ///     computed again; 0 for every stage of a failed job
        /// @param doneBy how many of the `done` tasks each member ran
        public Stage {
            doneBy = Map.copyOf(doneBy);
        }

        /// {@return whether every task is done}
        public boolean complete() {
            return done == tasks;
        }
    }

    /// {@return the tasks done over all stages, out of {@link #tasks()}}
    public int done() {
        return stages.stream().mapToInt(Stage::done).sum();
    }

    /// {@return the tasks of all stages}
    public int tasks() {
        return stages.stream().mapToInt(Stage::tasks).sum();
    }
}
