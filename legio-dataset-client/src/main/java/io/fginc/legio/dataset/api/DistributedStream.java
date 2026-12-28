package io.fginc.legio.dataset.api;

import java.util.Objects;
import java.util.OptionalDouble;
import java.util.OptionalLong;

/// A finite, immutable, Stream-style view of a [Dataset]. Each terminal operation runs a
/// synchronous Dataset job, including when a pipeline is reused. Start at [Dataset#stream()]
/// rather than collecting the data into a local Java stream.
///
/// ```java
/// long cents = node.engine(DatasetEngine.class).<String, Long>fromMap("payments").values().stream()
///         .filter(amount -> amount > 0)
///         .mapToLong(Long::longValue)
///         .sum();
/// ```
///
/// Functions and their captures must be serializable and available to the executing members.
/// They may be retried. There is no global encounter order. See [Dataset] for serialization,
/// placement and retry rules, and the Streaming API for continuous processing.
///
/// @param <T> element type
public final class DistributedStream<T> {
    private final Dataset<T> dataset;

    DistributedStream(Dataset<T> dataset) {
        this.dataset = dataset;
    }

    /// Keeps matching elements on the members processing the input partitions.
    ///
    /// @param predicate serializable test
    /// @return a lazy view of the matching elements
    public DistributedStream<T> filter(Dataset.Predicate<? super T> predicate) {
        return dataset.filter(predicate).stream();
    }

    /// Transforms each element in its partition.
    ///
    /// @param <R> output type
    /// @param mapper serializable transformation
    /// @return a lazy view of the transformed elements
    public <R> DistributedStream<R> map(Dataset.Function<? super T, ? extends R> mapper) {
        return dataset.<R>map(mapper).stream();
    }

    /// Projects elements to signed integers for distributed aggregation.
    ///
    /// @param mapper serializable measurement
    /// @return a lazy numeric view
    public OfLong<T> mapToLong(Dataset.ToLongFunction<? super T> mapper) {
        return new OfLong<>(dataset, Objects.requireNonNull(mapper, "mapper"));
    }

    /// Combines the counts computed in the partitions.
    ///
    /// @return the number of elements, zero for an empty input
    public long count() {
        return dataset.count();
    }

    /// Long-valued projection. The dataset applies the mapper as part of the terminal operation,
    /// keeping only a partial result per partition. A partial sum that overflows a signed long
    /// fails the sum or average. The extrema do not require a sum.
    ///
    /// @param <T> input type of the projection
    public static final class OfLong<T> {
        private final Dataset<T> dataset;
        private final Dataset.ToLongFunction<? super T> mapper;

        private OfLong(Dataset<T> dataset, Dataset.ToLongFunction<? super T> mapper) {
            this.dataset = dataset;
            this.mapper = mapper;
        }

        /// @return the total across all partitions, zero for an empty input
        public long sum() {
            return dataset.sum(mapper);
        }

        /// @return the global sum divided by the global count, empty for an empty input
        public OptionalDouble average() {
            return dataset.avg(mapper);
        }

        /// @return the smallest value, empty for an empty input
        public OptionalLong min() {
            return dataset.min(mapper);
        }

        /// @return the largest value, empty for an empty input
        public OptionalLong max() {
            return dataset.max(mapper);
        }

        /// @return the number of projected values, zero for an empty input
        public long count() {
            return dataset.map(mapper::applyAsLong).count();
        }
    }
}
