package io.fginc.legio.stream.api;

import java.time.Duration;
import java.util.Objects;

/**
 * A {@link KeyedStream} cut into windows ({@link KeyedStream#window}), waiting for what each window
 * computes: {@link #reduce} or {@link #aggregate}.
 *
 * <p><b>Late elements.</b> On event time, a window fires once the watermark passes its end. An
 * element that comes after that is late: by default it is dropped and counted ({@link
 * StreamStats#lateElements()}). With {@link #allowedLateness}, a window is kept that much longer
 * and fires again, with the late element counted in, for each late element; with {@link #lateTo},
 * elements too late for that go to a sink instead of being dropped.
 *
 * @param <K> type of the keys
 * @param <T> type of the elements
 */
public final class WindowedStream<K, T> {

    private final KeyedStream<K, T> keyed;
    private final Windows windows;
    private final long allowedLateness;
    private final StreamSink<Object> late;

    WindowedStream(KeyedStream<K, T> keyed, Windows windows, long allowedLateness, StreamSink<Object> late) {
        this.keyed = keyed;
        this.windows = windows;
        this.allowedLateness = allowedLateness;
        this.late = late;
    }

    /// These windows, kept `lateness` after the watermark passed their end: an element that comes
    /// meanwhile fires its window again with the element counted in. Zero by default; ignored on
    /// processing time.
    ///
    /// @param lateness time to retain a window after its watermark passes the end
    /// @return a view with the new lateness policy
    public WindowedStream<K, T> allowedLateness(Duration lateness) {
        Objects.requireNonNull(lateness, "lateness");
        if (lateness.isNegative()) {
            throw new IllegalArgumentException("A negative lateness: " + lateness);
        }
        return new WindowedStream<>(keyed, windows, lateness.toMillis(), late);
    }

    /// These windows, sending the elements too late for any window to `sink` instead of dropping them.
    ///
    /// @param sink destination that receives output on the executing members
    /// @return a view routing late events to this sink
    @SuppressWarnings("unchecked")
    public WindowedStream<K, T> lateTo(StreamSink<? super T> sink) {
        return new WindowedStream<>(
                keyed, windows, allowedLateness, (StreamSink<Object>) Objects.requireNonNull(sink, "sink"));
    }

    /// Each window's elements merged two by two with `function`.
    ///
    /// @param function associative operation combining events in each window
    /// @return a stream of reduced window results
    public DataStream<WindowResult<K, T>> reduce(DataStream.BinaryOperator<T> function) {
        Objects.requireNonNull(function, "function");
        return aggregate(StreamAggregator.<T, T, T>of(
                () -> null,
                (acc, element) -> acc == null ? element : function.apply(acc, element),
                (a, b) -> a == null ? b : b == null ? a : function.apply(a, b),
                acc -> acc));
    }

    /// Each window's elements folded by `aggregator`.
    ///
    /// @param <A> intermediate state kept for a window
    /// @param <R> type of the output emitted downstream
    /// @param aggregator initializer, update, merge and finish operations for window state
    /// @return a stream of aggregate results per key and window
    @SuppressWarnings("unchecked")
    public <A, R> DataStream<WindowResult<K, R>> aggregate(StreamAggregator<? super T, A, R> aggregator) {
        Objects.requireNonNull(aggregator, "aggregator");
        return new DataStream<>(
                keyed.streams,
                keyed.plan.then(new StreamPlan.WindowStep(
                        windows,
                        allowedLateness,
                        (StreamAggregator<Object, Object, Object>) (StreamAggregator<?, ?, ?>) aggregator,
                        late)));
    }
}
