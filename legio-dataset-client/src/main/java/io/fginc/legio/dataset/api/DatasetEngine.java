package io.fginc.legio.dataset.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Predicate;

/**
 * What the public dataset API needs from the engine: running a job plan with no driver, and
 * running the tasks other members send here.
 *
 * <p>The member that runs a job coordinates it, and records its progress in the cluster: when
 * that member leaves, a compatible primary may take the job over and finish it, so a job's side effects
 * (writing a map) happen even when its submitter is gone. Tasks run at least once.
 */
public interface DatasetEngine extends MemberContext.Attachment {
    @Override
    default java.util.List<?> attach(LegioNode member) {
        var context = MemberContext.of(member);
        var view = new Datasets(member, context);
        runWith(new JavaDatasetRuntime(member, context.serializer(), view.broadcasts()));
        return java.util.List.of(view);
    }

    /// Client-side operations. Implemented by the optional submission module, without a local engine.
    interface Submission {
        void requireLocal(Set<Capability> required);

        void validate(JobPlan plan);

        CompletableFuture<Long> count(String map);

        CompletableFuture<JobResult> run(String id, JobPlan plan, Predicate<Record> visitor, Executor caller);

        CompletableFuture<Void> accept(String id, JobPlan plan);

        CompletableFuture<JobResult> observe(String id, JobPlan plan);

        CompletableFuture<List<JobInfo>> jobs();

        CompletableFuture<JobInfo> job(String id);
    }

    /// Checks the local process before listing splits, preparing a sink or opening a task.
    void requireLocal(Set<Capability> required);

    /// Checks that every stage has an eligible executor before starting a job or preparing a sink.
    void validate(JobPlan plan);

    /// An untracked, read-only action. No plan, result or job is written to the cluster.
    CompletableFuture<Long> count(String map);

    /// Returns only once the plan reference and initial checkpoint have been accepted by a majority.
    /// The future observes the outcome. Cancelling it only detaches this observer.
    CompletableFuture<JobResult> recoverable(String id, JobPlan plan);

    /** Uses {@code runtime} to run stage pipelines on this node. Called once, before the node starts. */
    void runWith(DatasetRuntime runtime);

    /**
     * Runs {@code plan} as job {@code id}, coordinated from this member while it stays in the cluster.
     * The future fails with a {@link io.fginc.legio.engine.TaskFailure} when the application's code
     * threw, with a {@link BroadcastTooLarge} when a stage would read too large a shuffle whole, and with another
     * {@link io.fginc.legio.api.LegioException} when the job cannot run. Cancelling it stops the job.
     *
     * @param id unique in the cluster, such as {@code LegioNode.nextId()}
     * @param visitor when non-null, consume records on the submitter after the result stage commits,
     *                stopping at the first false. Only side data is then returned in the future.
     */
    CompletableFuture<JobResult> run(String id, JobPlan plan, Predicate<Record> visitor);

    /** Runs the tasks described by {@code description} on this member; see {@link DatasetRuntime#task}. */
    byte[] execute(byte[] description) throws Exception;

    /** What the tasks run on this member did since it started. */
    Stats stats();

    /**
     * Counters of the tasks run on one member.
     *
     * @param partitions               partitions computed, recomputations included
     * @param shuffleBytesWritten      bytes of the map outputs written here
     * @param shuffleBytesReadLocally  bytes of shuffle blocks read from this member's own map outputs
     * @param shuffleBytesReadRemotely bytes of shuffle blocks fetched from other members
     */
    record Stats(
            long partitions, long shuffleBytesWritten, long shuffleBytesReadLocally, long shuffleBytesReadRemotely) {}

    // --- jobs ---

    /**
     * All retained jobs, newest first. Ordinary jobs expire after ten minutes.
     * Recoverable jobs retain their decision for repeated submissions.
     */
    List<JobInfo> jobs();

    /** One job by id without listing the others, or null if its state or plan is absent. */
    JobInfo job(String id);

    /**
     * One job as its state records it.
     *
     * @param submitter   uuid of the member that submitted it
     * @param coordinator uuid of the member that coordinates it, or coordinated it last
     * @param mandate     current mandate for a recoverable job, zero otherwise
     * @param status      {@code RUNNING}, {@code SUCCEEDED} or {@code FAILED}
     * @param submitted   physical millis; 0 when unknown
     * @param updated     physical millis of the last change of its state
     * @param error       why it failed, or {@code null}
     */
    record JobInfo(
            String id,
            String submitter,
            String coordinator,
            String status,
            long submitted,
            long updated,
            String error,
            List<StageInfo> stages,
            long mandate) {}

    /**
     * One stage of a job and how far it is.
     *
     * @param description what it reads and where its output goes
     * @param tasks       tasks the stage runs: the entries its state counts as done once complete
     * @param done        tasks whose output counts now
     * @param doneBy      how many of them each member ran
     */
    record StageInfo(
            int id,
            String description,
            int partitions,
            int tasks,
            int done,
            Map<Member, Integer> doneBy,
            List<Integer> parents,
            String explanation,
            long durationMicros,
            long shuffleBytes,
            long receivedBytes,
            long retries,
            List<SlowTask> slowest) {}

    /** Worker time for one accepted unit; groups identify their first partition and their size. */
    record SlowTask(int unit, int partition, int partitionCount, int piece, int pieces, long durationMicros) {}
    // --- adaptive execution ---

    /** What the jobs coordinated on this member corrected while they ran. */
    default Adaptive adaptiveStats() {
        return new Adaptive(0, 0, 0, 0, 0);
    }

    /**
     * Counters of the jobs one member coordinated.
     *
     * @param speculativeTasks    copies of late tasks started
     * @param speculativeWins     copies that answered first for at least one partition
     * @param adaptedStages       stages reshaped by the sizes of their shuffles
     * @param coalescedPartitions partitions read in one task with others
     * @param splitPartitions     skewed partitions split in pieces
     */
    record Adaptive(
            long speculativeTasks,
            long speculativeWins,
            long adaptedStages,
            long coalescedPartitions,
            long splitPartitions) {}
}
