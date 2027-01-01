package io.fginc.legio;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;

/**
 * A replicated queue indexed by caller-supplied id. Any member can observe a job or remove it.
 * Recovery requires a surviving copy. Like maps, uniqueness assumes a connected cluster.
 * Jobs must tolerate replay after a crash. Services must cooperate with interruption.
 *
 * <p>A finished job stays until {@link #remove}. When the members set {@code LEGIO_JOB_RETENTION_MS}, they remove
 * it themselves that long after its end.
 *
 * <p><b>Detached jobs</b> ({@link #submitDetached}): the receipt confirms that the job no longer needs its
 * submitter. The same request always finds the same job, and only the members its {@link JobDefinition}
 * names can follow, read, cancel or remove it.
 *
 * <pre>{@code
 * // In the evening: the receipt is enough to stop this JVM
 * legio.jobs().submitDetached("closing-2026-12-24", JobDefinition.of(task).readableBy("morning"));
 *
 * // In the morning, on the member "morning"
 * if (legio.jobs().status("closing-2026-12-24").state() == ClusterJobs.State.SUCCEEDED) {
 *     Object report = legio.jobs().result("closing-2026-12-24");
 * }
 * }</pre>
 *
 * <p>During a network cut, only the side that sees more than half of the data members goes on with the
 * detached jobs. The other one stops its steps, publishes nothing and reports {@link State#SUSPENDED}. It
 * resumes by itself when the members meet again. With two data members, losing one without a clean departure
 * suspends the detached jobs until it is back or replaced.
 *
 * <p>These rights are for cooperating members of a trusted cluster: they isolate neither the users of a
 * member nor the code that runs on it.
 */
public interface ClusterJobs {
    /** Facts about a finite execution. UNKNOWN means the entry was removed before its outcome was known. */
    enum ExecutionEvent {
        SUBMITTED,
        SUCCEEDED,
        FAILED,
        CANCELLED,
        UNKNOWN
    }

    /**
     * Identifies a finite execution independently of its reusable name, subject to the same read rights as status.
     * Returns empty for missing or non-job registrations and implementations without execution tracking.
     */
    default Optional<UUID> executionId(String id) {
        return Optional.empty();
    }

    /**
     * Observe finite jobs whose transitions are confirmed by this member. Register on each member to observe
     * the cluster. Notifications are best effort without replay. Different members may deliver out of order.
     * Listeners must be thread-safe and return promptly. Close the handle to unsubscribe.
     * @return the local subscription, a no-op on implementations without tracking
     */
    default AutoCloseable onExecution(BiConsumer<UUID, ExecutionEvent> listener) {
        return () -> {};
    }

    /** Current execution state of a replicated registration, as observed by {@link ClusterJobs#status(String)}. */
    public enum State {
        /** A member can claim this work when it becomes due. */
        WAITING,
        /** A member holds a claim on the current attempt. */
        RUNNING,
        /** The last step of a finite job completed successfully. */
        SUCCEEDED,
        /** A finite job terminated with an error. */
        FAILED,
        /**
         * A finite job or a recurring schedule was stopped by {@link ClusterJobs#cancel}. External effects already
         * produced remain.
         */
        CANCELLED,
        /** The detached job succeeded, but its result's retention period has elapsed. */
        EXPIRED,
        /**
         * This member may not run the detached job, unfinished here: it sees half of the data members or less,
         * and the others may be going on with it. {@link Status#error()} tells who is missing.
         */
        SUSPENDED;

        public boolean terminal() {
            return this == SUCCEEDED || this == FAILED || this == CANCELLED || this == EXPIRED;
        }
    }

    /**
     * Progress of a job, scheduled task or service at the time of the lookup.
     *
     * @param state current execution state
     * @param owner member holding the claim, or {@code null} when unclaimed
     * @param attempts number of claims, including retries
     * @param completedSteps number of successfully committed steps
     * @param steps number of steps of a finite job, 1 for other registrations
     * @param dueMillis scheduled time in epoch milliseconds, or zero for immediately eligible work
     * @param error last recorded error, the reason when {@link State#SUSPENDED}, or {@code null} if none
     */
    public record Status(
            State state, String owner, long attempts, int completedSteps, int steps, long dueMillis, String error) {}

    /**
     * A detached job can return this small reference after writing all rows to a dedicated map.
     * Publication and each call to {@link #result} check the row count without fetching rows.
     * The application must keep the map immutable and available while the result is in use.
     * The job controls access to the reference, not to the underlying map. Neither expiration
     * nor removal deletes application data.
     *
     * @param name application map specific to this output
     * @param entries expected number of entries, positive to distinguish a missing map
     */
    public record MapOutput(String name, long entries) {
        /** Checks the map name and expected count. */
        public MapOutput {
            if (name.isBlank() || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
                throw new IllegalArgumentException("Expected an application map");
            if (entries <= 0) throw new IllegalArgumentException("Expected a positive entry count");
        }
    }

    /** Receives the last committed result on whichever member resumes the plan. */
    @FunctionalInterface
    public interface Step extends java.io.Serializable {
        /**
         * Executes the next step with the last committed result. Make external writes safe to repeat after a
         * member failure.
         *
         * @param context facilities of the member executing this step
         * @param previous decoded result of the preceding step
         * @return a serializable result for the next step or the caller
         * @throws Exception if this step fails
         */
        Object apply(TaskContext context, Object previous) throws Exception;
    }

    /** Scheduling policy of a replicated registration. */
    public enum Kind {
        /** A finite task or sequence of steps with a retained outcome. */
        JOB,
        /** A recurring task: a cron expression, a fixed rate or a fixed delay. See {@link Registration#cron()}. */
        CRON,
        /** A long-running task that can be claimed again after it stops. */
        SERVICE
    }

    /**
     * A name and what is registered under it.
     *
     * @param cron for {@link Kind#CRON}, when it runs: read it with {@link Schedule#parse}
     */
    public record Registration(String id, Kind kind, String cron, Status status) {}

    /**
     * One run of a recurring schedule, as {@link ClusterJobs#runs} gives it.
     *
     * @param attempt number of the run, from 1. A missing number is a run that never started
     * @param dueMillis due time, in epoch milliseconds
     * @param startedMillis start, in epoch milliseconds. Zero when it was not recorded
     * @param endedMillis end, or when the loss of its member was noticed. Zero while it runs
     * @param member uuid of the member that ran it
     * @param result what the task returned. {@code null} for a null value, a run without a value or an omitted one
     * @param resultOmitted whether the task returned a value that is not kept: more than 4 KiB once serialized, or
     *     of a class this member does not have
     * @param error why the run failed, up to 1,000 characters, otherwise {@code null}
     */
    record ScheduledRun(
            long attempt,
            long dueMillis,
            long startedMillis,
            long endedMillis,
            String member,
            Object result,
            boolean resultOmitted,
            String error) {}

    /// Enqueue once per id. The id remains reserved until removed, even after completion.
    ///
    /// @param id identifier used to submit or look up this job
    /// @param task serializable task with the code and inputs needed on a member
    /// @return `true` if this call reserved the identifier and queued the task
    boolean submit(String id, Mandatum<?> task);

    /// Commit each step together with the remaining plan. Recovery replays only uncommitted work.
    ///
    /// @param id identifier used to submit or look up this job
    /// @param first initial task whose result feeds the first continuation
    /// @param next ordered continuation steps, each receiving the previous result
    /// @return whether this identifier was newly registered
    boolean submitPlan(String id, Mandatum<?> first, Step... next);

    /// Hands a job over to the cluster. Once this returns, the job runs to its end without this JVM, which
    /// can stop at once: leaving the cluster is never a cancellation.
    ///
    /// Before the receipt, one write records the steps with their captured inputs, the submitter, the readers
    /// and the controllers. It is confirmed by at least two copies when this member stores data, so that one
    /// survives it, and by every copy the cluster can hold when this member is lite. The maps the steps read
    /// are not part of it: they must stay unchanged and available while the job runs.
    ///
    /// The serialized final result is limited to 256 KiB. For larger results write to a dedicated map
    /// and return a [MapOutput]. After [JobDefinition#resultRetention] elapses, the status becomes
    /// [State#EXPIRED]. Metadata and access controls stay in place until [#remove].
    ///
    /// While copies are being placed, after a member joined or left, this waits up to
    /// [LegioConfig.Builder#operationTimeout]. A data member alone in its cluster is refused at once.
    ///
    /// Sending the same request again is always safe, from this member or another one: it finds the same job,
    /// running or finished, and never starts a second one. A side of a network cut that may not run detached
    /// jobs refuses the request, whether it knows the job or not.
    /// One exception: when every copy of a job is on the suspended side, the other side does not know it and
    /// accepts its identifier again. When the members meet, the latest accepted submission stays and the
    /// other one is lost, with its result. An identifier of its own for each submission keeps two different
    /// computations apart.
    ///
    /// A new member (another uuid) gets a receipt this way,
    /// not a right to follow the job. The identifier stays taken until [#remove].
    ///
    /// @param id identifier chosen by the caller, before the call: it finds the job again if the receipt is
    /// lost
    /// @param definition steps to run and members allowed to follow them
    /// @return the receipt; [JobReceipt#created()] tells a new job from one already recorded
    /// @throws JobRefusedException if this request recorded nothing: the identifier has another definition,
    ///     or the cluster cannot keep the job without this member
    /// @throws UnknownOutcomeException if the answer was lost or too few copies confirmed: the job may run.
    ///     Send the same request again
    /// @throws LegioException if a step or an object it captures is not serializable
    JobReceipt submitDetached(String id, JobDefinition definition);

    /// Stops a finite job or a recurring schedule for good, keeping its state: [State#CANCELLED] stays visible,
    /// the identifier stays taken and a late result is discarded. Running code is interrupted, best effort. Safe
    /// to call again after a lost answer.
    ///
    /// @param id identifier used to submit the job
    /// @return `true` if the job is cancelled, by this call or an earlier one, `false` if it is unknown or
    ///     finished first
    /// @throws SecurityException if the job is detached and this member is neither its submitter nor a
    /// controller
    /// @throws IllegalArgumentException for a service: use [#remove]
    /// @throws JobRefusedException if the job is detached and the cluster cannot record the cancellation now:
    ///     this side of a network cut is suspended, or copies are missing
    /// @throws UnknownOutcomeException if the job is detached and its copies did not confirm the
    ///     cancellation. Call again
    boolean cancel(String id);

    /// Five or six numeric fields, UTC, optional seconds first. Missed ticks run in order.
    ///
    /// @param name name of the registration
    /// @param cron schedule specifying when execution is due
    /// @param task serializable task with the code and inputs needed on a member
    /// @return whether the schedule was newly registered
    boolean schedule(String name, String cron, Mandatum<?> task);

    /// Runs a task once after a delay, at a fixed rate, with a fixed delay after each run, or on a UTC calendar.
    /// Once registered, the task no longer needs this member: another one runs it while a copy remains.
    ///
    /// ```java
    /// jobs.schedule("reminder", Schedule.after(Duration.ofMinutes(10)), reminder);
    /// jobs.schedule("rates", Schedule.fixedRate(Duration.ofSeconds(30)), loadRates);
    /// jobs.schedule("sweep", Schedule.fixedDelay(Duration.ofMinutes(5)), sweep);
    /// ```
    ///
    /// [Schedule#after] registers a [Kind#JOB]: [#status], [#result] and [#cancel] work as after [#submit], with a
    /// result limited to 256 KiB. The other modes register a [Kind#CRON], whose last runs are in [#runs]. [#cancel]
    /// stops it and keeps them, [#remove] forgets everything.
    ///
    /// - **No overlap.** A registration never runs twice at once in a connected cluster. A run that lasts delays
    ///   the next ones.
    /// - **Missed due times.** On a calendar and at a fixed rate, each one runs, in order. With a fixed delay
    ///   there is none.
    /// - **Failure of the task.** The run is recorded with its error and the schedule goes on.
    /// - **Loss of the member during a run.** The delayed task runs again. The recurring one goes on with its next
    ///   due time, without repeating the lost run.
    /// - **Not exactly once.** A run can happen twice, after a network cut or when a member declared dead still
    ///   works. A due time can also be lost with its member. Make the task idempotent.
    ///
    /// @param id identifier shared with jobs and services
    /// @param when due times
    /// @param task serializable task with the code and inputs needed on a member
    /// @return whether the task was newly registered. `false` changes nothing: the identifier is taken
    /// @throws IllegalArgumentException for an invalid cron expression
    default boolean schedule(String id, Schedule when, Mandatum<?> task) {
        throw new UnsupportedCapabilityException(Capabilities.SCHEDULE, null);
    }

    /// The last 10 runs of a recurring schedule, oldest first, including the current one. They are part of the
    /// registration: a registration of an earlier version starts with an empty list.
    ///
    /// @param id identifier used to register the schedule
    /// @throws IllegalArgumentException if it is unknown, or belongs to a job or a service
    default List<ScheduledRun> runs(String id) {
        throw new UnsupportedCapabilityException(Capabilities.SCHEDULE_RUNS, null);
    }

    /// Run on the primary of the name, restarting when the task returns or ownership changes.
    ///
    /// @param name name of the registration
    /// @param task serializable task with the code and inputs needed on a member
    /// @return whether the service was newly registered
    boolean service(String name, Mandatum<?> task);

    /// Null if unknown.
    ///
    /// @param id identifier used to submit or look up this job
    /// @return the latest recorded state, or `null` if unknown
    /// @throws SecurityException if the job is detached and this member may not read it
    Status status(String id);

    /// Returns the recorded result of this job.
    ///
    /// @throws JobFailedException if the job finished in the FAILED state
    /// @throws JobResultExpiredException if the result expired
    Object result(String id);

    /// Forget a result or cancel a registration. Running work is interrupted best effort. The identifier is
    /// free again: the same detached request would start a new job. Use [#cancel] to keep the outcome.
    ///
    /// @param id identifier used to submit or look up this job
    /// @return whether a registration or result was removed
    /// @throws JobRefusedException if the job is detached and the cluster cannot record the removal now:
    ///     this side of a network cut is suspended, or copies are missing
    /// @throws UnknownOutcomeException if the job is detached and its copies did not confirm the removal.
    ///     Call again
    /// @throws SecurityException if the job is detached and this member is neither its submitter nor a
    /// controller
    boolean remove(String id);

    List<Registration> registrations();
}
