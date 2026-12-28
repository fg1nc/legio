package io.fginc.legio.stream.api;

import java.util.Objects;

/**
 * A {@link DataStream} grouped by key ({@link DataStream#keyBy}): each key's elements reach one
 * subtask, which keeps the key's windows or state.
 *
 * <pre>{@code
 * DataStream<WindowResult<String, Long>> perMinute = clicks
 *         .keyBy(Click::page)
 *         .window(Windows.tumbling(Duration.ofMinutes(1)))
 *         .allowedLateness(Duration.ofSeconds(30))
 *         .aggregate(StreamAggregator.count());
 * }</pre>
 *
 * @param <K> type of the keys
 * @param <T> type of the elements
 */
public final class KeyedStream<K, T> {

    final Streams streams;
    final StreamPlan plan;

    KeyedStream(Streams streams, StreamPlan plan) {
        this.streams = streams;
        this.plan = plan;
    }

    /// Each key's elements cut into `windows`; then [WindowedStream#reduce] or [WindowedStream#aggregate].
    ///
    /// @param windows assignment of events to windows within each key
    /// @return a view for computing results per key and window
    public WindowedStream<K, T> window(Windows windows) {
        return new WindowedStream<>(this, Objects.requireNonNull(windows, "windows"), 0, null);
    }

    /// Each element handled by `function`, with state and timers per key.
    ///
    /// @param <R> type of the output emitted downstream
    /// @param function stateful event and timer callbacks
    /// @return a stream of elements emitted by the callbacks
    @SuppressWarnings("unchecked")
    public <R> DataStream<R> process(KeyedProcessFunction<? super K, ? super T, R> function) {
        Objects.requireNonNull(function, "function");
        return new DataStream<>(
                streams, plan.then(new StreamPlan.ProcessStep((KeyedProcessFunction<Object, Object, Object>)
                        (KeyedProcessFunction<?, ?, ?>) function)));
    }

    @Override
    public String toString() {
        return "KeyedStream[" + plan.source().describe() + ", " + plan.steps().size() + " steps]";
    }
}
