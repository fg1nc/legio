package io.fginc.legio.stream.api;

import io.fginc.legio.api.LegioException;
import java.util.Objects;

/**
 * An unbounded stream of elements, computed continuously by the members of the cluster once
 * {@linkplain #start started}. Transformations only describe a new stream; {@link #start} runs it
 * as a {@link StreamJob} until it is cancelled or its sources end.
 *
 * <pre>{@code
 * StreamJob job = Streams.on(legio)
 *         .from(clicks, WatermarkStrategy.<Click>eventTime(Click::millis, Duration.ofSeconds(2)))
 *         .filter(click -> click.page() != null)
 *         .keyBy(Click::page)
 *         .window(Windows.tumbling(Duration.ofMinutes(1)))
 *         .aggregate(StreamAggregator.count())
 *         .to(countsPerMinute)
 *         .start("clicks-per-page");
 * }</pre>
 *
 * <p><b>Subtasks.</b> A stream runs as subtasks spread over the members: one or more per source,
 * reading its splits and doing the transformations up to the first {@link #keyBy}, chained in the
 * same subtask; then, after each {@code keyBy}, as many subtasks as the job's parallelism (by
 * default the number of stream workers), each receiving the elements whose key hashes to it. A slow
 * subtask slows its sources down (backpressure) instead of filling memory.
 *
 * <p><b>No driver.</b> The job is kept in the cluster: if the member that started it leaves,
 * another member coordinates it, and the subtasks of a member that leaves start again elsewhere,
 * from the stream's last complete checkpoint, or from where the sources start when the cluster
 * takes none.
 *
 * <p>Functions travel to the members with Java serialization as for tasks. Elements cross
 * the network with the node's {@link io.fginc.legio.spi.Serializer}, keys are compared by their
 * serialized form.
 *
 * @param <T> type of the elements
 */
public final class DataStream<T> {
    public interface Function<T, R> extends java.util.function.Function<T, R>, java.io.Serializable {}

    public interface Predicate<T> extends java.util.function.Predicate<T>, java.io.Serializable {}

    public interface BinaryOperator<T> extends java.util.function.BinaryOperator<T>, java.io.Serializable {}

    final Streams streams;
    final StreamPlan plan;

    DataStream(Streams streams, StreamPlan plan) {
        this.streams = streams;
        this.plan = plan;
    }

    /// Each element turned into `function(element)`.
    ///
    /// @param <R> type of the output emitted downstream
    /// @param function serializable transformation producing one result per input
    /// @return a stream of transformed events
    @SuppressWarnings("unchecked")
    public <R> DataStream<R> map(DataStream.Function<? super T, ? extends R> function) {
        Objects.requireNonNull(function, "function");
        return then(new StreamPlan.MapStep(
                (java.util.function.Function<Object, Object>) (java.util.function.Function<?, ?>) function));
    }

    /// The elements that pass `predicate`.
    ///
    /// @param predicate serializable test selecting events to keep
    /// @return a stream containing only matching events
    @SuppressWarnings("unchecked")
    public DataStream<T> filter(DataStream.Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return then(new StreamPlan.FilterStep(
                (java.util.function.Predicate<Object>) (java.util.function.Predicate<?>) predicate));
    }

    /// Each element turned into zero or more elements; a `null` iterable counts as none.
    ///
    /// @param <R> type of the output emitted downstream
    /// @param function transformation producing zero or more events per input
    /// @return a stream flattening the produced events
    @SuppressWarnings("unchecked")
    public <R> DataStream<R> flatMap(DataStream.Function<? super T, ? extends Iterable<? extends R>> function) {
        Objects.requireNonNull(function, "function");
        return then(new StreamPlan.FlatMapStep(
                (java.util.function.Function<Object, Iterable<?>>) (java.util.function.Function<?, ?>) function));
    }

    /// The elements grouped by `key(element)`: each key's elements go to one subtask, in the order each
    /// upstream subtask sends them, for [KeyedStream#window] or [KeyedStream#process]. The key must not be
    /// `null`.
    ///
    /// @param <K> key type used to route related events
    /// @param key function extracting the routing key of each element
    /// @return a keyed stream for per-key processing
    @SuppressWarnings("unchecked")
    public <K> KeyedStream<K, T> keyBy(DataStream.Function<? super T, ? extends K> key) {
        Objects.requireNonNull(key, "key");
        return new KeyedStream<>(streams, plan.then(new StreamPlan.KeyBy((java.util.function.Function<Object, Object>)
                (java.util.function.Function<?, ?>) key)));
    }

    /// Writes the elements to `sink`, one writer per subtask, and passes them on: the returned stream has
    /// the same elements, so that one stream can feed several sinks.
    ///
    /// @param sink destination that receives output on the executing members
    /// @return a stream configured with this destination
    @SuppressWarnings("unchecked")
    public DataStream<T> to(StreamSink<? super T> sink) {
        Objects.requireNonNull(sink, "sink");
        return then(new StreamPlan.SinkStep((StreamSink<Object>) sink));
    }

    /// Runs this stream as a job named `name`, with the job's parallelism the number of stream workers now.
    /// Returns once the job is recorded in the cluster; its subtasks start right after.
    ///
    /// @param name name displayed when monitoring the stream
    /// @return a handle for observing and cancelling the submitted job
    /// @throws LegioException when the sources cannot list their splits, or the job cannot be recorded
    public StreamJob start(String name) {
        return start(name, 0);
    }

    /// Runs this stream as a job named `name` with `parallelism` subtasks per keyed operator; the source
    /// operators have one subtask per split, at most `parallelism`.
    ///
    /// @param name name displayed when monitoring the stream
    /// @param parallelism at least 1; 0 for the number of stream workers
    /// @return a handle for observing and cancelling the submitted job
    public StreamJob start(String name, int parallelism) {
        Objects.requireNonNull(name, "name");
        if (parallelism < 0) {
            throw new IllegalArgumentException("A parallelism of at least 1, or 0 for the default: " + parallelism);
        }
        return streams.start(name, plan, parallelism);
    }

    /// Starts a new job from an exported checkpoint, redistributing keys, timers and windows.
    /// The original job must have stopped cleanly. Use replay-safe output, because effects
    /// after the exported checkpoint can be repeated. Sink transactions are job-local.
    /// @param name display name
    /// @param parallelism positive target parallelism
    /// @param schema expected application state schema identifier
    /// @param savepoint checkpoint from this same plan
    /// @return the new job
    public StreamJob startFrom(String name, int parallelism, String schema, StreamSavepoint savepoint) {
        Objects.requireNonNull(name);
        if (parallelism < 1) throw new IllegalArgumentException("Expected positive parallelism");
        StreamPlan restored = savepoint.apply(plan, schema);
        streams.requireStopped(savepoint.job());
        return streams.start(name, restored, parallelism);
    }

    /// {@return what the stream does, one step per line, for logs}
    public String explain() {
        return Streams.explain(plan);
    }

    @Override
    public String toString() {
        return "DataStream[" + plan.source().describe() + ", " + plan.steps().size() + " steps]";
    }

    private <R> DataStream<R> then(StreamPlan.Step step) {
        return new DataStream<>(streams, plan.then(step));
    }
}
