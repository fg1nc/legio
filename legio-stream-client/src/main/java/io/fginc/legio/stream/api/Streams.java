package io.fginc.legio.stream.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Where streams start: a {@link StreamSource} read without end. See {@link DataStream}.
 *
 * <pre>{@code
 * Streams streams = Streams.on(legio);
 * StreamJob job = streams.from(source, WatermarkStrategy.none())
 *         .map(String::trim)
 *         .to(sink)
 *         .start("trim");
 * streams.jobs();   // the stream jobs of the cluster
 * }</pre>
 *
 * <p><b>Checkpoints.</b> Without checkpoints (the default), a job that restarts after a failure
 * reads its sources again from where they are set to start, and its sinks make what they write
 * visible about every second: each element is written at least once.
 */
public final class Streams {
    /// Returns the local service on an executing member.
    public static Streams on(LegioNode member) {
        return member.service(Streams.class)
                .orElseThrow(
                        () -> new io.fginc.legio.api.LegioException(
                                "Streaming is disabled on this member. Add legio-stream and configure service(Streams.SERVICE)"));
    }

    /// Activate on each participating member with
    /// [io.fginc.legio.LegioConfig.Builder#service(io.fginc.legio.spi.ServiceDirectory.Capability)].
    public static final io.fginc.legio.spi.ServiceDirectory.Capability SERVICE =
            new io.fginc.legio.spi.ServiceDirectory.Capability("stream", 1);

    /** How often a wait for a job's end looks at its state. */
    private static final Duration POLL = Duration.ofMillis(100);

    private final LegioNode legio;
    private final MemberContext node;

    private final StreamEngine.Submission remote;

    /// Creates a streaming facade that delegates submission and observation to a client.
    ///
    /// @param member the local caller
    /// @param submission remote execution and monitoring operations
    /// @return a remote view, without activating a stream engine
    public static Streams connect(LegioNode member, StreamEngine.Submission submission) {
        return new Streams(member, MemberContext.of(member), Objects.requireNonNull(submission));
    }

    Streams(LegioNode legio, MemberContext node) {
        this(legio, node, null);
    }

    private Streams(LegioNode legio, MemberContext node, StreamEngine.Submission remote) {
        this.remote = remote;
        this.legio = legio;
        this.node = node;
    }

    /// The elements of `source`, with times and watermarks given by `watermarks`
    /// ([WatermarkStrategy#none()] for processing time). Nothing is read before the stream is {@linkplain
    /// DataStream#start started}.
    ///
    /// @param <T> input event type
    /// @param source connector supplying the input events
    /// @param watermarks event time extraction and progress policy
    /// @return a stream ready for transformations and a sink
    public <T> DataStream<T> from(StreamSource<T, ?> source, WatermarkStrategy<T> watermarks) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(watermarks, "watermarks");
        return new DataStream<>(this, new StreamPlan(source, watermarks, List.of()));
    }

    /// {@return the stream jobs retained by the cluster, newest first} Fixed CP voters retain terminal
    /// decisions. Otherwise completed jobs remain listed for a few minutes.
    public List<StreamJob> jobs() {
        List<StreamJob> jobs = new ArrayList<>();
        for (StreamEngine.JobInfo info : remote == null ? engine().jobs() : await(remote.jobs(), "list stream jobs")) {
            jobs.add(new StreamJob(this, info.id(), info.name()));
        }
        return jobs;
    }

    /// The job with this id, as [#jobs()] lists it; `null` when the cluster has none.
    ///
    /// @param id identifier returned when the stream job started
    /// @return the matching stream job, or `null` if unknown
    public StreamJob job(String id) {
        Objects.requireNonNull(id, "id");
        StreamEngine.JobInfo info = info(id);
        return info == null ? null : new StreamJob(this, info.id(), info.name());
    }

    /// {@return what the stream subtasks run on this member did since it started} Each member counts only
    /// its own subtasks: add up every stream worker's for the cluster.
    public StreamStats localStats() {
        if (engine() == null) return new StreamStats(0, 0, 0, 0, 0);
        StreamEngine.Stats stats = engine().stats();
        return new StreamStats(
                stats.subtasks(),
                stats.elementsIn(),
                stats.elementsOut(),
                stats.lateElements(),
                stats.backpressureMs());
    }

    // --- running jobs -------------------------------------------------------------------------

    StreamJob start(String name, StreamPlan plan, int parallelism) {
        String id = legio.nextId();
        byte[] code = JavaStreamRuntime.encode(plan);
        var start = remote == null
                ? engine().start(id, name, code, parallelism)
                : remote.start(id, name, code, parallelism, plan.requirements());
        await(start, "start stream job " + name + " (" + id + ")");
        return new StreamJob(this, id, name);
    }

    StreamSavepoint savepoint(String id, String schema) {
        if (remote != null) throw new UnsupportedOperationException("Export a savepoint on a stream member");
        var saved = engine().savepoint(id);
        StreamPlan plan;
        try {
            plan = (StreamPlan) node.decodeTask(saved.plan());
        } catch (Exception failure) {
            throw new LegioException("Cannot inspect the checkpoint plan", failure);
        }
        return StreamSavepoint.from(id, schema, saved, plan);
    }

    void requireStopped(String id) {
        var old = info(id);
        if (old != null
                && switch (StreamJob.Status.valueOf(old.status())) {
                    case STARTING, RUNNING, RESTARTING -> true;
                    default -> false;
                }) throw new IllegalStateException("Stop the original job before replay");
    }

    private StreamEngine.JobInfo info(String id) {
        return remote == null ? engine().job(id) : await(remote.job(id), "inspect stream job " + id);
    }

    StreamJob.Status status(String id) {
        StreamEngine.JobInfo info = info(id);
        return info == null ? StreamJob.Status.CANCELLED : StreamJob.Status.valueOf(info.status());
    }

    String error(String id) {
        StreamEngine.JobInfo info = info(id);
        return info == null ? null : info.error();
    }

    void cancel(String id) {
        if (remote == null) engine().cancel(id);
        else await(remote.cancel(id), "cancel stream job " + id);
    }

    boolean awaitCheckpoint(String id, long checkpoint, Duration timeout) {
        if (remote != null) return remote.awaitCheckpoint(id, checkpoint, timeout, node.scheduler(), node.clock());
        StreamEngine engine = engine();
        if (!engine.checkpointing(id)) {
            throw new IllegalStateException(
                    "No checkpoints: stream job " + id
                            + " takes none (streamCheckpointInterval of the member that submitted it), so it never completes one");
        }
        CompletableFuture<Void> reached = new CompletableFuture<>();
        AutoCloseable listener = engine.onCheckpoint(id, cp -> {
            if (cp >= checkpoint) {
                reached.complete(null);
            }
        });
        try {
            if (engine.lastCheckpoint(id) >= checkpoint) {
                return true;
            }
            node.scheduler().await(reached, timeout);
            return true;
        } catch (TimeoutException e) {
            return engine.lastCheckpoint(id) >= checkpoint;
        } catch (ExecutionException e) {
            throw new LegioException("Waiting for a checkpoint of stream job " + id + " failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while waiting for a checkpoint of stream job " + id, e);
        } finally {
            try {
                listener.close();
            } catch (Exception e) {
                // the listener only completes a future
            }
        }
    }

    StreamJob.Status awaitTermination(String id, Duration timeout) {
        long deadline = node.clock().millis() + timeout.toMillis();
        while (true) {
            StreamJob.Status status = status(id);
            boolean active = status == StreamJob.Status.STARTING
                    || status == StreamJob.Status.RUNNING
                    || status == StreamJob.Status.RESTARTING;
            if (!active || node.clock().millis() >= deadline) {
                return status;
            }
            try {
                node.scheduler().sleep(POLL);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LegioException("Interrupted while waiting for stream job " + id, e);
            }
        }
    }

    private <T> T await(CompletableFuture<T> future, String what) {
        try {
            return node.scheduler().await(future);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new LegioException("Cannot " + what + ": " + cause, cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while trying to " + what, e);
        }
    }

    private StreamEngine engine() {
        return node.engine(StreamEngine.class);
    }

    static String explain(StreamPlan plan) {
        StringBuilder out = new StringBuilder("source ")
                .append(plan.source().describe())
                .append(", ")
                .append(plan.watermarks());
        for (StreamPlan.Step step : plan.steps()) {
            out.append('\n')
                    .append(
                            switch (step) {
                                case StreamPlan.MapStep m -> "  map";
                                case StreamPlan.FilterStep f -> "  filter";
                                case StreamPlan.FlatMapStep f -> "  flatMap";
                                case StreamPlan.KeyBy k -> "keyBy (exchange by key hash)";
                                case StreamPlan.SinkStep s -> "  to " + s.sink().describe();
                                case StreamPlan.WindowStep w ->
                                    "  window " + w.windows()
                                            + (w.allowedLateness() > 0
                                                    ? ", lateness " + w.allowedLateness() + " ms"
                                                    : "")
                                            + (w.late() != null
                                                    ? ", late to " + w.late().describe()
                                                    : "");
                                case StreamPlan.ProcessStep p -> "  process";
                            });
        }
        return out.toString();
    }
}
