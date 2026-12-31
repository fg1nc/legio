package io.fginc.legio.stream.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongConsumer;

/**
 * What the public stream API needs from the engine: starting a stream job with no driver, watching
 * and cancelling the jobs of the cluster, and running this member's subtasks.
 *
 * <p>The member that starts a job coordinates it and records it in the cluster: when that member
 * leaves, a stream worker takes the job over and restarts its subtasks. Subtasks run on stream
 * workers; when one fails or its member leaves, the job restarts from its last complete checkpoint.
 */
public interface StreamEngine extends MemberContext.Attachment {
    @Override
    default java.util.List<?> attach(LegioNode member) {
        var context = MemberContext.of(member);
        var view = new Streams(member, context);
        runWith(new JavaStreamRuntime(member, context.serializer(), context.clock()));
        return java.util.List.of(view);
    }

    /// Client-side operations implemented outside the member. Starting and observing are separate calls.
    interface Submission {
        CompletableFuture<Void> start(String id, String name, byte[] plan, int parallelism, Set<Capability> required);

        CompletableFuture<Boolean> cancel(String id);

        CompletableFuture<JobInfo> job(String id);

        CompletableFuture<List<JobInfo>> jobs();

        boolean awaitCheckpoint(String id, long checkpoint, Duration timeout, ServiceScheduler scheduler, Clock clock);
    }

    /// A consistent set of snapshot pieces copied before cleanup. Rows are operators, columns subtasks.
    record Saved(long checkpoint, byte[] plan, List<List<byte[]>> operators) {}

    /// Copies the latest complete checkpoint for a local caller.
    /// @param id job identifier
    /// @return plan and ordered state from one completed generation
    default Saved savepoint(String id) {
        throw new UnsupportedOperationException("Savepoints unavailable");
    }

    /** Uses {@code runtime} to run stream plans on this node. Called once, before the node starts. */
    void runWith(StreamRuntime runtime);

    /**
     * Records job {@code id} running {@code plan} in the cluster and starts deploying its subtasks.
     * The future completes once the job is recorded; it fails with an {@link IllegalArgumentException}
     * when the plan's source cannot list its splits, and with a {@link io.fginc.legio.api.LegioException} when the
     * job cannot be recorded.
     *
     * @param id          unique in the cluster, such as {@code LegioNode.nextId()}
     * @param parallelism subtasks per keyed operator; 0 for the number of stream workers
     */
    CompletableFuture<Void> start(String id, String name, byte[] plan, int parallelism);

    /** Stops job {@code id} on every member; false when the cluster has no such running job. */
    boolean cancel(String id);

    /** Job {@code id} as the cluster records it; {@code null} when it has none. */
    JobInfo job(String id);

    /** The jobs retained by the cluster, newest first. */
    List<JobInfo> jobs();

    /** What the subtasks run on this member did since it started. */
    Stats stats();

    /**
     * Whether job {@code id} takes checkpoints, as the member that submitted it was set; without them
     * a restarted job reads its sources anew. False when the cluster has no such job.
     */
    boolean checkpointing(String id);

    /** The last complete checkpoint of {@code job} this member knows; {@link StreamRuntime#NO_CHECKPOINT} for none. */
    long lastCheckpoint(String job);

    /** Calls {@code listener} with each checkpoint of {@code job} once it is complete. */
    AutoCloseable onCheckpoint(String job, LongConsumer listener);

    /** How long the engine waits for an operation of the cluster, as configured. */
    Duration operationTimeout();

    /**
     * A stream job as its state records it.
     *
     * @param submitter   uuid of the member that started it
     * @param coordinator uuid of the member that coordinates it, or did last
     * @param status      {@code STARTING}, {@code RUNNING}, {@code RESTARTING}, {@code FINISHED},
     *                    {@code CANCELLED} or {@code FAILED}
     * @param submitted   physical millis
     * @param updated     physical millis of the last change of its state
     * @param error       why it failed, or {@code null}
     * @param generation  how many times its subtasks were deployed
     * @param restarts    restarts after a failure of the application's code
     * @param subtasks    its subtasks, over all operators
     */
    record JobInfo(
            String id,
            String name,
            String submitter,
            String coordinator,
            String status,
            long submitted,
            long updated,
            String error,
            long generation,
            int restarts,
            int subtasks) {}

    /**
     * Counters of the subtasks of one member.
     *
     * @param subtasks         running now
     * @param elementsIn       elements read by sources and received from other subtasks
     * @param elementsOut      elements sent to other subtasks
     * @param lateElements     elements too late for their windows
     * @param backpressureMs   time spent waiting for credit from downstream
     */
    record Stats(int subtasks, long elementsIn, long elementsOut, long lateElements, long backpressureMs) {}
}
