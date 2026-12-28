package io.fginc.legio.stream.api;

import java.io.Serializable;

/**
 * Folds the elements of a window into a result: {@link WindowedStream#aggregate}. The
 * accumulation is kept in the window until it fires, and in the stream's checkpoints: make it
 * small (a count, a sum) and serializable by the node's {@link io.fginc.legio.spi.Serializer}.
 *
 * <pre>{@code
 * StreamAggregator<Click, long[], Double> averageLatency = StreamAggregator.of(
 *         () -> new long[2],
 *         (acc, click) -> { acc[0] += click.latency(); acc[1]++; return acc; },
 *         (a, b) -> new long[] {a[0] + b[0], a[1] + b[1]},
 *         acc -> acc[1] == 0 ? 0.0 : (double) acc[0] / acc[1]);
 * }</pre>
 *
 * @param <T> type of the elements
 * @param <A> type of the accumulation
 * @param <R> type of the result
 */
public interface StreamAggregator<T, A, R> extends Serializable {

    /// {@return the accumulation of no element}
    A zero();

    /// `accumulation` with one more element; may return the same object, changed.
    ///
    /// @param accumulation current aggregate state
    /// @param element next input event
    /// @return the updated accumulator
    A add(A accumulation, T element);

    /// Both accumulations together, when session windows merge; may return one of them, changed.
    ///
    /// @param left state from the first group of events
    /// @param right state from the second group of events
    /// @return the state for the union of both inputs
    A merge(A left, A right);

    /// The result of a window.
    ///
    /// @param accumulation current aggregate state
    /// @return the output emitted for this window
    R result(A accumulation);

    /// An aggregator made of four functions.
    ///
    /// @param <T> input event type
    /// @param <A> intermediate state kept for a window
    /// @param <R> type of the output emitted downstream
    /// @param zero factory producing a fresh initial state
    /// @param add operation incorporating one element into the state
    /// @param merge operation combining partial states
    /// @param result function producing the output from the final state
    /// @return an aggregator built from the supplied functions
    static <T, A, R> StreamAggregator<T, A, R> of(
            Zero<A> zero, Add<A, T> add, DataStream.BinaryOperator<A> merge, DataStream.Function<A, R> result) {
        return new StreamAggregator<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public A zero() {
                return zero.zero();
            }

            @Override
            public A add(A accumulation, T element) {
                return add.add(accumulation, element);
            }

            @Override
            public A merge(A left, A right) {
                return merge.apply(left, right);
            }

            @Override
            public R result(A accumulation) {
                return result.apply(accumulation);
            }
        };
    }

    /// The number of elements.
    ///
    /// @param <T> input event type
    /// @return an aggregator counting events per window
    static <T> StreamAggregator<T, Long, Long> count() {
        return of(() -> 0L, (n, e) -> n + 1, Long::sum, n -> n);
    }

    /** A serializable supplier of the empty accumulation. */
    @FunctionalInterface
    interface Zero<A> extends Serializable {
        /// Creates the initial accumulator for a new aggregation. Return a fresh instance when the
        /// accumulator is mutable.
        ///
        /// @return a fresh initial state for one group
        A zero();
    }

    /** A serializable step adding one element to an accumulation. */
    @FunctionalInterface
    interface Add<A, T> extends Serializable {
        /// Folds one element into the current accumulator and returns the state to use for the next
        /// element.
        ///
        /// @param accumulation current aggregate state
        /// @param element next input event
        /// @return the updated accumulator
        A add(A accumulation, T element);
    }
}
