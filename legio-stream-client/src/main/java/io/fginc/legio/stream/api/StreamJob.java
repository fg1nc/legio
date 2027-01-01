package io.fginc.legio.stream.api;

import java.time.Duration;
import java.util.Objects;

/**
 * A running stream ({@link DataStream#start}), as the cluster records it. A handle: each call reads
 * the job's state from the cluster, from any member, whichever member started it.
 *
 * <pre>{@code
 * StreamJob job = stream.start("orders-per-minute");
 * job.awaitCheckpoint(1, Duration.ofSeconds(30));   // when the cluster takes checkpoints
 * job.cancel();
 * }</pre>
 */
public final class StreamJob {

    /** What the cluster knows about a job. See {@link Streams#jobs()} for retention. */
    public enum Status {
        /** Its subtasks are being placed and started. */
        STARTING,
        /** All its subtasks run. */
        RUNNING,
        /** A subtask failed or its member left: the job starts again from its last complete checkpoint. */
        RESTARTING,
        /** Every source ended and everything was written. */
        FINISHED,
        /** Stopped by {@link StreamJob#cancel()}. */
        CANCELLED,
        /** Stopped for good: its subtasks failed too many times, or it could not start. */
        FAILED,
        /** The cluster has no record of this job. Its outcome cannot be inferred. */
        UNKNOWN
    }

    private final Streams streams;
    private final String id;
    private final String name;

    StreamJob(Streams streams, String id, String name) {
        this.streams = streams;
        this.id = id;
        this.name = name;
    }

    /// {@return the job's id, unique in the cluster}
    public String id() {
        return id;
    }

    /// {@return the name given to {@link DataStream#start}}
    public String name() {
        return name;
    }

    /// {@return where the job is now, or [Status#UNKNOWN] if the cluster no longer has its state}
    public Status status() {
        return streams.status(id);
    }

    /// Why the job failed; `null` unless it is [Status#FAILED].
    ///
    /// @return the failure description, or `null` if no failure is recorded
    public String error() {
        return streams.error(id);
    }

    /// Exports the latest complete checkpoint while this job is still running.
    /// @param schema application state schema identifier, including codec and function versions
    /// @return independent savepoint for storage and later replay
    public StreamSavepoint savepoint(String schema) {
        return streams.savepoint(id, Objects.requireNonNull(schema));
    }

    /** Stops the job: its subtasks stop on every member, its sinks are closed. Idempotent. */
    public void cancel() {
        streams.cancel(id);
    }

    /// Waits until checkpoint `checkpoint` of this job, or a later one, is complete.
    ///
    /// @param checkpoint checkpoint number whose completion to observe
    /// @param timeout maximum time the caller waits
    /// @return `false` when `timeout` passed first
    /// @throws IllegalStateException when the cluster takes no checkpoints
    public boolean awaitCheckpoint(long checkpoint, Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        return streams.awaitCheckpoint(id, checkpoint, timeout);
    }

    /// Waits until the job is no longer [Status#STARTING], [Status#RUNNING] or [Status#RESTARTING].
    ///
    /// @param timeout maximum time the caller waits
    /// @return the recorded outcome, [Status#UNKNOWN] if the record is gone,
    ///         or the current status when `timeout` passes first
    public Status awaitTermination(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        return streams.awaitTermination(id, timeout);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof StreamJob other && other.id.equals(id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public String toString() {
        return "StreamJob[" + name + ", " + id + "]";
    }
}
