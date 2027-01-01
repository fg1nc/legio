package io.fginc.legio.dataset.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Mandatum;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;

/**
 * A distributed collection, computed lazily by the members of the cluster. Transformations
 * ({@link #map}, {@link #filter}, {@link #keyBy}...) only describe a new dataset; an action
 * ({@link #collect()}, {@link #count}, {@link #foreach}...) runs a job that computes it.
 *
 * <pre>{@code
 * Datasets datasets = Datasets.on(legio);
 * Map<String, Long> counts = datasets.<String, String>fromMap("lines")
 *         .values()
 *         .flatMap(line -> List.of(line.split(" ")))
 *         .countBy(word -> word)
 *         .collectAsMap();
 * }</pre>
 *
 * <p><b>Partitions and stages.</b> A dataset is split into partitions, each computed by one task. A
 * dataset read from a map has the cluster's partitions, each computed on its primary from its
 * memory. Transformations that keep each element in its partition (narrow ones) are fused into
 * one pass; those that regroup elements by key ({@link #countBy}, {@link KeyedDataset#reduceByKey},
 * {@link KeyedDataset#groupByKey}, {@link KeyedDataset#join}, {@link #distinct},
 * {@link #repartition}) shuffle them across the network and start a new stage. {@link #explain()}
 * shows the stages of a dataset.
 *
 * <p><b>No driver.</b> Any member, lite or not, runs an action and coordinates its job. The job's
 * progress is kept in the cluster: if that member leaves, another member finishes the job (its
 * side effects, such as {@link KeyedDataset#saveToMap}, happen once the job ends), and a lost
 * shuffle output is computed again from the dataset's lineage. Tasks run at least once: functions
 * should have no side effects other than idempotent ones.
 *
 * <p><b>Code and elements.</b> Functions are copied to the members with Java serialization, captured
 * variables included: a lambda is serializable as soon as its target type is one of the function
 * types below, and the classes must be on every member's classpath (see {@link Mandatum}). For application lambdas, allow their enclosing
 * class and generated lambda classes with {@link LegioConfig.Builder#javaSerializationAllow} on
 * each executing member. Elements
 * cross the network with the node's {@link io.fginc.legio.spi.Serializer}, like map values; keys of a
 * shuffle are compared by their serialized form, as map keys are.
 *
 * <p>An action waits for its job: {@code ...Async} variants return a future instead, whose
 * cancellation stops the job. Datasets are immutable and can be reused by several actions, each of
 * which computes it again, unless it is {@linkplain #cache() cached}.
 *
 * @param <T> type of the elements
 */
public final class Dataset<T> {

    final Datasets datasets;
    final DatasetPlan plan;

    Dataset(Datasets datasets, DatasetPlan plan) {
        this.datasets = datasets;
        this.plan = plan;
    }

    // --- function types -----------------------------------------------------------------------

    /** A serializable {@link java.util.function.Function}. */
    @FunctionalInterface
    public interface Function<T, R> extends java.util.function.Function<T, R>, Serializable {}

    /** A serializable long-valued projection for numeric actions. */
    @FunctionalInterface
    public interface ToLongFunction<T> extends java.util.function.ToLongFunction<T>, Serializable {}

    /** A serializable {@link java.util.function.Predicate}. */
    @FunctionalInterface
    public interface Predicate<T> extends java.util.function.Predicate<T>, Serializable {}

    /** A serializable {@link java.util.function.BinaryOperator}. */
    @FunctionalInterface
    public interface BinaryOperator<T> extends java.util.function.BinaryOperator<T>, Serializable {}

    /** A serializable {@link java.util.Comparator}. */
    @FunctionalInterface
    public interface Comparator<T> extends java.util.Comparator<T>, Serializable {}

    /** A serializable {@link java.util.function.Consumer}. */
    @FunctionalInterface
    public interface Consumer<T> extends java.util.function.Consumer<T>, Serializable {}

    /** A serializable {@link java.util.function.BiPredicate}. */
    @FunctionalInterface
    public interface BiPredicate<T, U> extends java.util.function.BiPredicate<T, U>, Serializable {}

    /** A serializable {@link java.util.function.BiConsumer}. */
    @FunctionalInterface
    public interface BiConsumer<T, U> extends java.util.function.BiConsumer<T, U>, Serializable {}

    /** Turns the elements of a whole partition into others, lazily if it likes. */
    @FunctionalInterface
    public interface PartitionFunction<T, R> extends Serializable {
        /// Transforms one partition on the executing member. The returned iterator may read the input
        /// lazily.
        ///
        /// @param elements single-pass input for this task, possibly empty
        /// @return the output iterator for the next operation
        /// @throws Exception if the task cannot process this partition
        Iterator<R> apply(Iterator<T> elements) throws Exception;
    }

    /// Starts a lazy, reusable Stream-style pipeline on this dataset. For map values, start with
    /// `node.engine(DatasetEngine.class).<String, Long>fromMap("payments").values().stream()`.
    ///
    /// @return a distributed view of this plan, without submitting a job or collecting elements
    public DistributedStream<T> stream() {
        return new DistributedStream<>(this);
    }

    // --- transformations ----------------------------------------------------------------------

    /// Lazily transforms each element while keeping it in its partition. For example,
    /// `names.map(String::length)` produces one length per name when an action runs.
    ///
    /// @param <R> type of the transformed elements
    /// @param function serializable transformation executed on members, possibly again on retry
    /// @return a new dataset with one result per input element
    /// @throws NullPointerException if a required function is null
    public <R> Dataset<R> map(Function<? super T, ? extends R> function) {
        return narrow(new DatasetOps.MapEach(erase(Objects.requireNonNull(function, "function"))));
    }

    /// Lazily keeps only elements that satisfy the predicate, without moving them between partitions. For
    /// example, `ids.filter(id -> id % 2 == 0).count()` counts the even IDs.
    ///
    /// @param predicate serializable test run on the members processing the partitions
    /// @return a new dataset containing the matching elements
    /// @throws NullPointerException if a required function is null
    public Dataset<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        @SuppressWarnings("unchecked")
        java.util.function.Predicate<Object> test = (java.util.function.Predicate<Object>) predicate;
        return narrow(new DatasetOps.Filter(test));
    }

    /// Each element turned into zero or more elements; a `null` iterable counts as none.
    ///
    /// @param <R> element type emitted by the transformation
    /// @param function function producing zero or more outputs per element
    /// @return the concatenated outputs in partition order
    /// @throws NullPointerException if a required function is null
    public <R> Dataset<R> flatMap(Function<? super T, ? extends Iterable<? extends R>> function) {
        Objects.requireNonNull(function, "function");
        @SuppressWarnings("unchecked")
        java.util.function.Function<Object, Iterable<?>> f =
                (java.util.function.Function<Object, Iterable<?>>) (java.util.function.Function<?, ?>) function;
        return narrow(new DatasetOps.FlatMap(f));
    }

    /// Each partition's elements turned into others by one call, for work best done once per partition
    /// (opening a connection, building a cache). The iterator may be consumed lazily.
    ///
    /// @param <R> element type emitted by the transformation
    /// @param function serializable transformation invoked once per partition attempt
    /// @return a lazy view of the elements emitted by the partition iterators
    /// @throws NullPointerException if a required function is null
    public <R> Dataset<R> mapPartitions(PartitionFunction<? super T, ? extends R> function) {
        Objects.requireNonNull(function, "function");
        @SuppressWarnings("unchecked")
        PartitionFunction<Object, Object> f = (PartitionFunction<Object, Object>) (PartitionFunction<?, ?>) function;
        return narrow(new DatasetOps.Partitions(f));
    }

    /// Pairs each element with a key without grouping or shuffling. For example,
    /// `orders.keyBy(Order::city).countByKey()` counts orders by city.
    ///
    /// @param <K> type of the key used to group elements
    /// @param key function extracting a key from each input element
    /// @return the original elements paired with their keys, before any grouping
    /// @throws NullPointerException if a required function is null
    public <K> KeyedDataset<K, T> keyBy(Function<? super T, ? extends K> key) {
        return toKeyed(key, t -> t);
    }

    /// Each element turned into the entry `key(element)` → `value(element)`.
    ///
    /// @param <K> type of the key used to group elements
    /// @param <V> type of the value paired with each key
    /// @param key function extracting a key from each input element
    /// @param value function extracting the value associated with each key
    /// @return one key-value pair per input element
    /// @throws NullPointerException if a required function is null
    public <K, V> KeyedDataset<K, V> toKeyed(
            Function<? super T, ? extends K> key, Function<? super T, ? extends V> value) {
        DatasetPlan.Op op = new DatasetOps.ToEntry(
                erase(Objects.requireNonNull(key, "key")), erase(Objects.requireNonNull(value, "value")), "toKeyed");
        return new KeyedDataset<>(datasets, new DatasetPlan.Narrow(plan, op));
    }

    /// One entry per key returned by `key`, with the number of elements that produced it.
    /// Keys are compared by their serialized form. Counts are combined before the shuffle using
    /// the default partitioning. An empty input produces no entries.
    ///
    /// This is a lazy transformation: the result stays distributed and can be joined or written
    /// to a map. For data already keyed, see [KeyedDataset#countByKey()].
    ///
    /// @param <K> type of the key used to group elements
    /// @param key function extracting a key from each input element
    /// @return a lazy dataset with a single count for each distinct serialized key
    /// @throws NullPointerException if a required function is null
    public <K> KeyedDataset<K, Long> countBy(Function<? super T, ? extends K> key) {
        return this.<K, Long>toKeyed(key, ignored -> 1L).reduceByKey(Math::addExact);
    }

    /// The distinct elements, compared by their serialized form. Shuffles.
    ///
    /// @return a shuffled dataset containing one occurrence of each distinct serialized value
    public Dataset<T> distinct() {
        return uniqueKeys(plan.defaultPartitioning()).keys();
    }

    /// All occurrences from both datasets, including duplicates. Lazy, with no ordering guarantee. Two
    /// collections can share a stage directly. Otherwise both sides are shuffled round-robin.
    ///
    /// @param other second dataset participating in the operation
    /// @return all occurrences from both inputs, including duplicates
    public Dataset<T> union(Dataset<? extends T> other) {
        requireSameNode(other);
        if (plan instanceof DatasetPlan.SliceSource left && other.plan instanceof DatasetPlan.SliceSource right) {
            var slices = new ArrayList<>(left.slices());
            slices.addAll(right.slices());
            return new Dataset<>(datasets, new DatasetPlan.SliceSource(slices));
        }
        return new Dataset<>(datasets, new DatasetPlan.Union(plan, other.plan));
    }

    /// Each common element once, compared by serialized form as in [#distinct()]. Both sides are reduced
    /// by key before joining in place, avoiding a product of duplicates.
    ///
    /// @param other second dataset participating in the operation
    /// @return one occurrence of each serialized value present in both inputs
    public Dataset<T> intersection(Dataset<T> other) {
        requireSameNode(other);
        var partitioning = Partitioning.hash(Math.max(partitions(), other.partitions()));
        return uniqueKeys(partitioning)
                .join(other.uniqueKeys(partitioning), partitioning)
                .keys();
    }

    private KeyedDataset<T, Boolean> uniqueKeys(Partitioning partitioning) {
        return toKeyed(t -> t, t -> Boolean.TRUE).reduceByKey((a, b) -> a, partitioning);
    }

    private void requireSameNode(Dataset<?> other) {
        if (Objects.requireNonNull(other, "other").datasets != datasets) {
            throw new IllegalArgumentException("Both datasets must come from the same Legio node");
        }
    }

    /// Distributes each input partition in round-robin order over `partitions` partitions, starting at its
    /// own index modulo the new count. Adaptive execution may combine small tasks. Shuffles.
    ///
    /// @param partitions requested number of output partitions
    /// @return a new plan distributing the elements over the requested partitions
    public Dataset<T> repartition(int partitions) {
        return new Dataset<>(datasets, new DatasetPlan.Redistribute(plan, partitions));
    }

    /// The number of partitions, hence of tasks in the stage that computes them.
    ///
    /// @return the logical partition count before adaptive execution
    public int partitions() {
        return plan.partitions();
    }

    /// The stages a job computing this dataset runs, one line each, in order: what each stage reads, the
    /// transformations it fuses, and where its output goes.
    ///
    /// @return the execution plan without running a job
    public String explain() {
        return datasets.explain(plan);
    }

    // --- actions ------------------------------------------------------------------------------

    /// The first `k` elements in the given order, or all elements in that order if fewer.
    /// Duplicates are retained. Break ties in the comparator for reproducible results, including
    /// which elements are kept at the cutoff.
    ///
    /// Each task scans its input and keeps at most `k` candidates. A single task merges
    /// the candidates in the cluster, returning at most `k` elements to the caller.
    /// Zero returns an empty list without submitting a job.
    ///
    /// ```java
    /// var ids = node.engine(DatasetEngine.class).range(1, 25, 6);
    /// var largest = ids.takeOrdered(3, (a, b) -> Long.compare(b, a)); // [24, 23, 22]
    /// ```
    ///
    /// @param k maximum number of ranked elements, zero or greater
    /// @param comparator serializable ordering used to select the smallest elements
    /// @return up to `k` elements in comparator order
    /// @throws IllegalArgumentException if `k` is negative
    public List<T> takeOrdered(int k, Comparator<? super T> comparator) {
        return datasets.await(takeOrderedAsync(k, comparator));
    }

    /// [#takeOrdered(int, Comparator)] without waiting.
    ///
    /// @param k maximum number of ranked elements, zero or greater
    /// @param comparator serializable ordering used to select the smallest elements
    /// @return a future reporting up to `k` elements in comparator order
    public CompletableFuture<List<T>> takeOrderedAsync(int k, Comparator<? super T> comparator) {
        return takeOrderedTracked(k, comparator).result();
    }

    /// Like [#takeOrderedAsync], with the job id for [Datasets#job(String)]. Zero returns an empty result
    /// without submitting a job. Its id only identifies a publication.
    ///
    /// @param k maximum number of ranked elements, zero or greater
    /// @param comparator serializable ordering used to select the smallest elements
    /// @return a handle with the job ID and a future reporting up to `k` elements in comparator order
    public DatasetJob.Handle<List<T>> takeOrderedTracked(int k, Comparator<? super T> comparator) {
        var action = ranking(k, comparator);
        if (k == 0) {
            return datasets.emptyList(action);
        }
        return datasets.track(plan, action, result -> cast(datasets.elements(result)));
    }

    /// The stages of [#takeOrdered(int, Comparator)], without submitting a job.
    ///
    /// @param k maximum number of ranked elements, zero or greater
    /// @param comparator serializable ordering used to select the smallest elements
    /// @return the proposed ranking stages without executing them
    public String explainTakeOrdered(int k, Comparator<? super T> comparator) {
        var action = ranking(k, comparator);
        return k == 0 ? "takeOrdered(0) → empty result (no job)\n" : datasets.explain(plan, action);
    }

    @SuppressWarnings("unchecked")
    private StagePipeline.TakeOrdered ranking(int k, Comparator<? super T> comparator) {
        if (k < 0) {
            throw new IllegalArgumentException("k must be non-negative");
        }
        Objects.requireNonNull(comparator, "comparator");
        return new StagePipeline.TakeOrdered(k, (Comparator<Object>) comparator);
    }

    /// The first `n` elements in [#collect()] order, or all if fewer. Duplicates
    /// and nulls are retained. Zero returns an empty list without submitting a job.
    ///
    /// As with [#visitWhile], tasks compute all partitions first. The submitting member
    /// reads one chunk at a time and stops after the prefix. Unread chunks are released even on
    /// a local failure. The periodic sweep removes partial results of failed distributed jobs.
    /// A source without a stable order may give a different prefix on each run.
    ///
    /// ```java
    /// var ids = node.engine(DatasetEngine.class).range(1, 25, 6);
    /// var prefix = ids.take(3); // [1, 2, 3]
    /// ```
    ///
    /// @param n maximum number of elements to read, zero or greater
    /// @return up to `n` elements in collection order, including duplicates
    /// @throws IllegalArgumentException if `n` is negative
    public List<T> take(int n) {
        return datasets.await(takeAsync(n));
    }

    /// [#take] without waiting.
    ///
    /// @param n maximum number of elements to read, zero or greater
    /// @return a future reporting up to `n` elements in collection order, including duplicates
    public CompletableFuture<List<T>> takeAsync(int n) {
        return takeTracked(n).result();
    }

    /// Like [#takeAsync], with the job id. At zero the id only identifies a publication.
    ///
    /// @param n maximum number of elements to read, zero or greater
    /// @return a handle with the job ID and a future reporting up to `n` elements in collection order,
    ///     including duplicates
    public DatasetJob.Handle<List<T>> takeTracked(int n) {
        if (n < 0) throw new IllegalArgumentException("n must be non-negative");
        if (n == 0) return datasets.emptyList(new StagePipeline.Collect());
        return prefix(n, rows -> rows);
    }

    /// The first element in [#collect()] order, empty for an empty dataset. Stops reading like {@link
    /// #take take(1)}.
    ///
    /// @return the first element, or an empty optional if there are no elements
    /// @throws NullPointerException if the first element is null. Use `take(1)` to retain it.
    public Optional<T> first() {
        return datasets.await(firstAsync());
    }

    /// [#first] without waiting.
    ///
    /// @return a future reporting the first element, or an empty optional if there are no elements
    public CompletableFuture<Optional<T>> firstAsync() {
        return firstTracked().result();
    }

    /// Like [#firstAsync], with the job id.
    ///
    /// @return a handle with the job ID and a future reporting the first element, or an empty optional if
    ///     there are no elements
    public DatasetJob.Handle<Optional<T>> firstTracked() {
        return prefix(1, rows -> rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst()));
    }

    private <R> DatasetJob.Handle<R> prefix(int n, java.util.function.Function<List<T>, R> finish) {
        List<T> rows = new ArrayList<>();
        return datasets.visit(
                plan,
                record -> {
                    rows.add(cast(datasets.element(record)));
                    return rows.size() < n;
                },
                () -> finish.apply(rows),
                false);
    }

    /// True for no elements. Stops reading at the first record without decoding its value.
    ///
    /// @return `true` if no element was produced
    public boolean isEmpty() {
        return datasets.await(isEmptyAsync());
    }

    /// [#isEmpty] without waiting.
    ///
    /// @return a future reporting `true` if no element was produced
    public CompletableFuture<Boolean> isEmptyAsync() {
        return isEmptyTracked().result();
    }

    /// Like [#isEmptyAsync], with the job id.
    ///
    /// @return a handle with the job ID and a future reporting `true` if no element was produced
    public DatasetJob.Handle<Boolean> isEmptyTracked() {
        return scan(record -> false, true, false);
    }

    /// True as soon as one element matches, false for no match or an empty dataset. As with [#visitWhile],
    /// the predicate runs locally in collect order after distributed computation. The first match or
    /// predicate exception stops reading. Exceptions propagate.
    ///
    /// ```java
    /// boolean found = node.engine(DatasetEngine.class).range(1, 25, 6).anyMatch(id -> id == 5);
    /// ```
    ///
    /// @param predicate test evaluated on the submitting member until the first match
    /// @return `true` if at least one element matches, `false` on empty input
    /// @throws NullPointerException if the predicate is null
    public boolean anyMatch(java.util.function.Predicate<? super T> predicate) {
        return datasets.await(anyMatchAsync(predicate));
    }

    /// [#anyMatch] without waiting.
    ///
    /// @param predicate test evaluated on the submitting member until the first match
    /// @return a future reporting `true` if at least one element matches, `false` on empty input
    public CompletableFuture<Boolean> anyMatchAsync(java.util.function.Predicate<? super T> predicate) {
        return anyMatchTracked(predicate).result();
    }

    /// Like [#anyMatchAsync], with the job id.
    ///
    /// @param predicate test evaluated on the submitting member until the first match
    /// @return a handle with the job ID and a future reporting `true` if at least one element matches,
    ///     `false` on empty input
    public DatasetJob.Handle<Boolean> anyMatchTracked(java.util.function.Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return scan(record -> !predicate.test(cast(datasets.element(record))), false, true);
    }

    /// A uniform sample without replacement of `n` occurrences, or all in collect order if
    /// fewer. Equal values are distinct occurrences. Zero returns an empty list without a job.
    ///
    /// The submitting member reads all result chunks once and keeps at most `n` elements.
    /// The list is in reservoir slot order, reproducible for the same seed and the same sequence
    /// in [#collect()] order. An unordered source can change that sequence between jobs.
    ///
    /// ```java
    /// var ids = node.engine(DatasetEngine.class).range(1, 25, 6);
    /// var sample = ids.sample(4, 42L);
    /// boolean repeatable = sample.equals(ids.sample(4, 42L)); // true
    /// ```
    ///
    /// @param n maximum sample size, zero or greater
    /// @param seed initial state for repeatable sampling of the same input sequence
    /// @return the sampled occurrences, or all elements if fewer than requested
    /// @throws IllegalArgumentException if `n` is negative
    public List<T> sample(int n, long seed) {
        return datasets.await(sampleAsync(n, seed));
    }

    /// [#sample] without waiting.
    ///
    /// @param n maximum sample size, zero or greater
    /// @param seed initial state for repeatable sampling of the same input sequence
    /// @return a future reporting the sampled occurrences, or all elements if fewer than requested
    public CompletableFuture<List<T>> sampleAsync(int n, long seed) {
        return sampleTracked(n, seed).result();
    }

    /// Like [#sampleAsync], with the job id. At zero the id only identifies a publication.
    ///
    /// @param n maximum sample size, zero or greater
    /// @param seed initial state for repeatable sampling of the same input sequence
    /// @return a handle with the job ID and a future reporting the sampled occurrences, or all elements if
    ///     fewer than requested
    public DatasetJob.Handle<List<T>> sampleTracked(int n, long seed) {
        if (n < 0) throw new IllegalArgumentException("n must be non-negative");
        if (n == 0) return datasets.emptyList(new StagePipeline.Collect());
        class Reservoir implements java.util.function.Predicate<Record> {
            final List<T> rows = new ArrayList<>();
            final SplittableRandom random = new SplittableRandom(seed);
            long seen;

            @Override
            public boolean test(Record record) {
                seen = Math.incrementExact(seen);
                if (seen <= n) {
                    rows.add(cast(datasets.element(record)));
                } else {
                    // Algorithm R: the new occurrence enters with probability n / seen.
                    long slot = random.nextLong(seen);
                    if (slot < n) rows.set((int) slot, cast(datasets.element(record)));
                }
                return true;
            }
        }
        Reservoir reservoir = new Reservoir();
        return datasets.visit(plan, reservoir, () -> reservoir.rows, false);
    }

    /// Runs the plan and returns all elements to this JVM in partition order. The result must fit in
    /// memory. Use [#take(int)] to preview rows or [#collect(long, long)] to impose explicit row and byte
    /// limits.
    ///
    /// @return the elements in partition order, held in this JVM
    public List<T> collect() {
        return datasets.await(collectAsync());
    }

    /// [#collect()] without waiting.
    ///
    /// @return a future reporting the elements in partition order, held in this JVM
    public CompletableFuture<List<T>> collectAsync() {
        return collectTracked().result();
    }

    /// Like [#collectAsync()], with the job id for [Datasets#job(String)].
    ///
    /// @return a handle with the job ID and a future reporting the elements in partition order, held in
    ///     this JVM
    public DatasetJob.Handle<List<T>> collectTracked() {
        return datasets.track(plan, new StagePipeline.Collect(), result -> {
            List<T> elements = new ArrayList<>();
            datasets.elements(result).forEach(e -> elements.add(cast(e)));
            return elements;
        });
    }

    /// All elements in the same order as [#collect()], or an exception. Limits are inclusive across all
    /// partitions. Counts serialized values and, for entries, keys, excluding framing. This is not a bound
    /// on decoded heap size. The submitter reads one result chunk at a time and checks each record before
    /// deserializing it.
    ///
    /// @param maxRows maximum number of elements the caller accepts, inclusive
    /// @param maxBytes upper bound on the serialized result bytes
    /// @return the elements in partition order, held in this JVM
    /// @throws IllegalArgumentException if either limit is negative
    /// @throws CollectLimitException if either limit would be exceeded
    public List<T> collect(long maxRows, long maxBytes) {
        return datasets.await(collectAsync(maxRows, maxBytes));
    }

    /// [#collect(long, long)] without waiting.
    ///
    /// @param maxRows maximum number of elements the caller accepts, inclusive
    /// @param maxBytes upper bound on the serialized result bytes
    /// @return a future reporting the elements in partition order, held in this JVM
    public CompletableFuture<List<T>> collectAsync(long maxRows, long maxBytes) {
        return collectTracked(maxRows, maxBytes).result();
    }

    /// Like [#collectAsync(long, long)], with the job id for [Datasets#job(String)].
    ///
    /// @param maxRows maximum number of elements the caller accepts, inclusive
    /// @param maxBytes upper bound on the serialized result bytes
    /// @return a handle with the job ID and a future reporting the elements in partition order, held in
    ///     this JVM
    public DatasetJob.Handle<List<T>> collectTracked(long maxRows, long maxBytes) {
        if (maxRows < 0 || maxBytes < 0) {
            throw new IllegalArgumentException("maxRows and maxBytes must be non-negative");
        }
        class Collector implements java.util.function.Predicate<Record> {
            final List<T> rows = new ArrayList<>();
            long bytes;

            @Override
            public boolean test(Record record) {
                if (rows.size() >= maxRows) {
                    throw new CollectLimitException(CollectLimitException.Limit.ROWS, maxRows);
                }
                long size = record.value().length + (record.key() == null ? 0L : record.key().length);
                if (size > maxBytes - bytes) {
                    throw new CollectLimitException(CollectLimitException.Limit.BYTES, maxBytes);
                }
                bytes += size;
                rows.add(cast(datasets.element(record)));
                return true;
            }
        }
        Collector collector = new Collector();
        return datasets.visit(plan, collector, () -> collector.rows, false);
    }

    /// Visits the computed result on the submitting member, in [#collect()] order, one chunk at a time.
    /// The visitor runs serially on a job thread and is never sent to workers. Returning false stops
    /// reading immediately. Even on failure the engine releases unread chunks. Already visited elements
    /// are not rolled back or replayed if a later chunk is lost.
    ///
    /// @param visitor local callback returning `true` to continue or `false` to stop reading
    /// @return true on exhaustion, false if the visitor requested a stop
    public boolean visitWhile(java.util.function.Predicate<? super T> visitor) {
        return datasets.await(visitWhileAsync(visitor));
    }

    /// [#visitWhile] without waiting.
    ///
    /// @param visitor local callback returning `true` to continue or `false` to stop reading
    /// @return a future reporting whether the caller exhausted the result
    public CompletableFuture<Boolean> visitWhileAsync(java.util.function.Predicate<? super T> visitor) {
        return visitWhileTracked(visitor).result();
    }

    /// Like [#visitWhileAsync], with the job id. A publishing view shares only the boolean.
    ///
    /// @param visitor local callback returning `true` to continue or `false` to stop reading
    /// @return a handle with the job ID and a future reporting whether the caller exhausted the result
    public DatasetJob.Handle<Boolean> visitWhileTracked(java.util.function.Predicate<? super T> visitor) {
        Objects.requireNonNull(visitor, "visitor");
        return scan(record -> visitor.test(cast(datasets.element(record))), true, true);
    }

    /** A match ends the scan early, so anyMatch inverts the completion flag before publication. */
    private DatasetJob.Handle<Boolean> scan(
            java.util.function.Predicate<Record> keepReading, boolean onExhaustion, boolean localEffects) {
        class Reader implements java.util.function.Predicate<Record> {
            boolean complete = true;

            @Override
            public boolean test(Record record) {
                complete = keepReading.test(record);
                return complete;
            }
        }
        Reader reader = new Reader();
        return datasets.visit(plan, reader, () -> reader.complete == onExhaustion, localEffects);
    }

    /// Runs the plan and returns the total number of elements across all partitions without collecting the
    /// elements in this JVM. An empty dataset returns zero.
    ///
    /// @return the total number of elements, including duplicates
    public long count() {
        return datasets.await(countAsync());
    }

    /// [#count()] without waiting.
    ///
    /// @return a future reporting the total number of elements, including duplicates
    public CompletableFuture<Long> countAsync() {
        if (plan instanceof DatasetPlan.MapSource source && source.keys() == null && datasets.canCountDirectly())
            return datasets.countMap(source.map());
        return countTracked().result();
    }
    /** The first submitted job id for monitoring, and the final count (including any cache retry). */
    public record CountJob(String id, CompletableFuture<Long> result) {}
    /// Like countAsync, with the id used by Datasets.jobs(). A cache retry has its own id.
    ///
    /// @return a handle with the job ID and a future reporting the total number of elements, including
    ///     duplicates
    public CountJob countTracked() {
        DatasetJob.Handle<Long> count = datasets.track(plan, new StagePipeline.Count(), this::total);
        return new CountJob(count.id(), count.result());
    }

    /// Submits a read-only count with automatic recovery. Requires fixed CP voters.
    /// Returns after majority acceptance. Reuse the same key and serialized plan to
    /// retrieve the outcome from any Dataset member. Cancellation detaches this caller.
    /// Tasks may run more than once. Use replayable sources and pure operations.
    ///
    /// @param key stable caller key of 1–128 ASCII letters, digits, dots, underscores or hyphens
    /// @return the accepted job ID and a future for the committed count
    public CountJob countRecoverable(String key) {
        var count = datasets.recoverable(key, plan, new StagePipeline.Count(), this::total);
        return new CountJob(count.id(), count.result());
    }

    /// Collects a read-only dataset with the same recovery contract as [#countRecoverable(String)].
    ///
    /// @param key stable caller key
    /// @return the accepted job ID and a future for the committed elements in partition order
    public DatasetJob.Handle<List<T>> collectRecoverable(String key) {
        return datasets.recoverable(key, plan, new StagePipeline.Collect(), result -> cast(datasets.elements(result)));
    }

    private long total(io.fginc.legio.dataset.api.JobResult result) {
        long total = 0;
        for (Object partial : datasets.elements(result)) total += (Long) partial;
        return total;
    }

    /** A non-empty summary of long values. Partial sums and counts must fit in a signed long. */
    public record Statistics(long count, long sum, long min, long max) implements Serializable {
        /// A summary of one value.
        ///
        /// @param value single observation used to initialize the summary
        /// @return a summary with a count of one
        public static Statistics of(long value) {
            return new Statistics(1, value, value, value);
        }

        /// Merges partial summaries, failing on overflow before rounding the average.
        ///
        /// @param other summary of the other observations
        /// @return the combined count, sum and extrema
        public Statistics merge(Statistics other) {
            return new Statistics(
                    Math.addExact(count, other.count),
                    Math.addExact(sum, other.sum),
                    Math.min(min, other.min),
                    Math.max(max, other.max));
        }

        /// The average across all values, weighted by the number in each partition.
        ///
        /// @return the sum divided by the observation count
        public double avg() {
            return (double) sum / count;
        }
    }

    /// One pass over the input. Empty for no elements. Fails if a partial sum or count overflows.
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return the combined count, sum, minimum and maximum, or empty for no observations
    public Optional<Statistics> statistics(ToLongFunction<? super T> value) {
        Objects.requireNonNull(value, "value");
        return map(t -> Statistics.of(value.applyAsLong(t))).reduce(Statistics::merge);
    }

    /// The sum, zero for no elements. Fails if any partial sum overflows a signed long.
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return the sum of the measurements, or zero for an empty dataset
    public long sum(ToLongFunction<? super T> value) {
        Objects.requireNonNull(value, "value");
        return map(value::applyAsLong).reduce(Math::addExact).orElse(0L);
    }

    /// The weighted average, with the same empty and overflow rules as [#statistics].
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return the mean across all observations, or empty for no observations
    public OptionalDouble avg(ToLongFunction<? super T> value) {
        return statistics(value).stream().mapToDouble(Statistics::avg).findFirst();
    }

    /// The minimum, empty for no elements. Does not compute the sum.
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return the smallest measurement, or empty for no observations
    public OptionalLong min(ToLongFunction<? super T> value) {
        Objects.requireNonNull(value, "value");
        return map(value::applyAsLong).reduce(Math::min).stream()
                .mapToLong(Long::longValue)
                .findFirst();
    }

    /// The maximum, empty for no elements. Does not compute the sum.
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return the largest measurement, or empty for no observations
    public OptionalLong max(ToLongFunction<? super T> value) {
        Objects.requireNonNull(value, "value");
        return map(value::applyAsLong).reduce(Math::max).stream()
                .mapToLong(Long::longValue)
                .findFirst();
    }

    /// The elements folded by `function`, empty for no element. Each partition is folded where it is
    /// computed, then the partial results here: `function` must be associative.
    ///
    /// @param function associative operation for combining elements and partial results
    /// @return the combined result, or empty for an empty dataset
    public Optional<T> reduce(BinaryOperator<T> function) {
        return datasets.await(reduceAsync(function));
    }

    /// [#reduce] without waiting.
    ///
    /// @param function associative operation for combining elements and partial results
    /// @return a future reporting the combined result, or empty for an empty dataset
    public CompletableFuture<Optional<T>> reduceAsync(BinaryOperator<T> function) {
        return reduceTracked(function).result();
    }

    /// Like [#reduceAsync], with the job id for [Datasets#job(String)].
    ///
    /// @param function associative operation for combining elements and partial results
    /// @return a handle with the job ID and a future reporting the combined result, or empty for an empty
    ///     dataset
    public DatasetJob.Handle<Optional<T>> reduceTracked(BinaryOperator<T> function) {
        Objects.requireNonNull(function, "function");
        @SuppressWarnings("unchecked")
        java.util.function.BinaryOperator<Object> fold = (java.util.function.BinaryOperator<Object>) function;
        return datasets.track(plan, new StagePipeline.Fold(fold), result -> {
            T total = null;
            for (Object partial : datasets.elements(result)) {
                total = total == null ? cast(partial) : function.apply(total, cast(partial));
            }
            return Optional.ofNullable(total);
        });
    }

    /// Gives each element to `action`, on the member that computes it.
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    public void foreach(Consumer<? super T> action) {
        datasets.await(foreachAsync(action));
    }

    /// [#foreach] without waiting.
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    /// @return a future reporting completion of all callbacks
    public CompletableFuture<Void> foreachAsync(Consumer<? super T> action) {
        return foreachTracked(action).result();
    }

    /// Like [#foreachAsync], with the job id for [Datasets#job(String)].
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    /// @return a handle with the job ID and a future reporting completion of all callbacks
    public DatasetJob.Handle<Void> foreachTracked(Consumer<? super T> action) {
        Objects.requireNonNull(action, "action");
        @SuppressWarnings("unchecked")
        java.util.function.Consumer<Object> each = (java.util.function.Consumer<Object>) action;
        return datasets.track(plan, new StagePipeline.ForEach(each), result -> null);
    }

    @Override
    public String toString() {
        return "Dataset of " + partitions() + " partitions";
    }

    // --- helpers ------------------------------------------------------------------------------

    private <R> Dataset<R> narrow(DatasetPlan.Op op) {
        return new Dataset<>(datasets, new DatasetPlan.Narrow(plan, op));
    }

    @SuppressWarnings("unchecked")
    static java.util.function.Function<Object, Object> erase(java.util.function.Function<?, ?> function) {
        return (java.util.function.Function<Object, Object>) function;
    }

    @SuppressWarnings("unchecked")
    private static <T> T cast(Object element) {
        return (T) element;
    }

    // --- caching ---

    /// This dataset, kept in the cluster once computed. The first action computes it as usual and,
    /// on the way, each task stores its partition in the cluster's memory; the actions after it read
    /// the stored partitions instead of computing them again from the sources, so a dataset used by
    /// several actions is computed once. Datasets made from the returned one share its stored
    /// partitions; this dataset itself stays uncached.
    ///
    /// ```java
    /// Dataset<Event> errors = datasets.<String, Event>fromMap("events").values()
    ///         .filter(Event::isError)
    ///         .cache();
    /// long total = errors.count();                                 // computes and stores
    /// Map<String, Long> byHost = errors.keyBy(Event::host)          // reads the stored partitions
    ///         .mapValues(e -> 1L).reduceByKey(Math::addExact).collectAsMap();
    /// errors.unpersist();
    /// ```
    ///
    /// **Where.** Partition `p` is stored as entries of a reserved map placed in the
    /// cluster's partition `p`, and read back by a task on that partition's primary, from its
    /// memory. A dataset read from a map is thus cached next to the map's own entries.
    ///
    /// **Cost.** Each element is kept serialized, as a map value would be, on the primary and on
    /// each of the [LegioConfig#backupCount()] backups: a cached dataset takes its serialized size
    /// times `1 + backupCount` of the cluster's heap until [#unpersist()]. Storing adds one
    /// write per 256 KB of elements to the first action.
    ///
    /// **Failures.** The partitions are written by the tasks, so storing goes on when the member
    /// that runs the action leaves. A partition lost with every member that held a copy, or never
    /// stored (a task that did not read its partition to the end), is computed again from the lineage
    /// by the next action, which stores it anew: a result is never computed from incomplete data.
    ///
    /// @return the cached dataset; itself when it is cached already
    /// @throws IllegalArgumentException when the dataset has more partitions than the cluster
    ///     ([#repartition] it first)
    public Dataset<T> cache() {
        return plan instanceof DatasetPlan.Cached ? this : new Dataset<>(datasets, datasets.cached(plan));
    }

    /// The same as [#cache()]: Legio keeps cached partitions one way, serialized in replicated memory.
    ///
    /// @return a view whose partitions are cached on first use
    public Dataset<T> persist() {
        return cache();
    }

    /// Removes the stored partitions of this cached dataset from the cluster; the actions after it compute
    /// it from its lineage again, without storing it. Nothing happens to a dataset that is not the result
    /// of [#cache()].
    ///
    /// @return this dataset
    public Dataset<T> unpersist() {
        if (plan instanceof DatasetPlan.Cached cached) {
            datasets.unpersist(cached.id());
        }
        return this;
    }

    // --- sources and sinks --------------------------------------------------------------------

    /// The rows that pass `filter`. On a dataset just read from a [DataSource] (or
    /// filtered by `where` since), each part of the filter's `and` that the source
    /// {@linkplain DataSource#accepts accepts} is applied by the source as it reads, the rest here as
    /// a plain filter: [#explain()] shows which is which. Elsewhere, a plain filter.
    ///
    /// ```java
    /// datasets.read(orders).where(Filter.and(Filter.ge("year", 2024), Filter.eq("city", "Lyon")))
    /// ```
    ///
    /// @param filter tests [Row]s, or [java.util.Map]s from column names to values
    /// @return the matching rows after source and in-memory filtering
    public Dataset<T> where(Filter filter) {
        Objects.requireNonNull(filter, "filter");
        return new Dataset<>(datasets, pushDown(plan, filter));
    }

    /// Writes every element to `sink`, each partition by the member that computes it, and returns the
    /// number of elements written. A partition computed twice is committed once (see [DataSink]). Each call
    /// is a new export: calling it again writes the elements again. To run one export again, give it an
    /// id: [#write(String, DataSink)].
    ///
    /// @param sink destination that stages and commits the partition outputs
    /// @return the number of elements written
    public long write(DataSink<? super T> sink) {
        return datasets.await(writeAsync(sink));
    }

    /// [#write] without waiting.
    ///
    /// @param sink destination that stages and commits the partition outputs
    /// @return a future reporting the number of elements written
    public CompletableFuture<Long> writeAsync(DataSink<? super T> sink) {
        return writeTracked(sink).result();
    }

    /// Like [#writeAsync], with the job id for [Datasets#job(String)].
    ///
    /// @param sink destination that stages and commits the partition outputs
    /// @return a handle with the job ID and a future reporting the number of elements written
    public DatasetJob.Handle<Long> writeTracked(DataSink<? super T> sink) {
        return datasets.writeTracked(plan, Objects.requireNonNull(sink, "sink"), null);
    }

    /// Writes every element to `sink` as the export `writeId`, and returns the number of elements. Run
    /// again with the same id, dataset and sink, for instance after the caller stopped or lost the answer,
    /// it goes on from what the earlier runs left: the destination holds each partition once, and a
    /// finished export changes nothing more. The elements are computed again each time.
    ///
    /// ```java
    /// totals.write("daily-totals-2026-03-31", CsvSink.to("legio:/exports/2026-03-31"));
    /// ```
    ///
    /// **The guarantee is the sink's.** It holds for a sink that keeps the contract of
    /// [DataSink#repeatable()], as those of `legio-dataset-csv`, `legio-dataset-parquet` and
    /// `legio-dataset-jdbc` do. A sink that does not declare it is refused.
    ///
    /// **The same export means the same elements in the same partitions.** Partitions written by an earlier run
    /// are kept as they are, so the inputs must not have changed, and the functions must give the same
    /// result for the same input. Read a fixed snapshot, not a map being written. With other elements, the
    /// destination would hold a mix of both runs: nothing detects it. Another number of partitions is
    /// refused by the sinks of Legio. So that two runs place the elements alike, the job reads no cache and
    /// neither groups nor cuts partitions by their size.
    ///
    /// @param writeId name of the export, new for each distinct export to a destination: 1 to 128 letters,
    ///                digits, `-` or `_`
    /// @param sink destination that stages and commits the partition outputs, repeatable
    /// @return the number of elements of the dataset, whether this run or an earlier one wrote them
    /// @throws IllegalArgumentException if `writeId` is not valid or the sink not repeatable
    public long write(String writeId, DataSink<? super T> sink) {
        return datasets.await(writeAsync(writeId, sink));
    }

    /// [#write(String, DataSink)] without waiting.
    ///
    /// @param writeId name of the export, the same for each run of it
    /// @param sink destination that stages and commits the partition outputs, repeatable
    /// @return a future reporting the number of elements of the dataset
    /// @throws IllegalArgumentException if `writeId` is not valid or the sink not repeatable
    public CompletableFuture<Long> writeAsync(String writeId, DataSink<? super T> sink) {
        return writeTracked(writeId, sink).result();
    }

    /// Like [#writeAsync(String, DataSink)], with the job id for [Datasets#job(String)]. Each run of
    /// the export is a job of its own, with a new job id.
    ///
    /// @param writeId name of the export, the same for each run of it
    /// @param sink destination that stages and commits the partition outputs, repeatable
    /// @return a handle with the job ID and a future reporting the number of elements of the dataset
    /// @throws IllegalArgumentException if `writeId` is not valid or the sink not repeatable
    public DatasetJob.Handle<Long> writeTracked(String writeId, DataSink<? super T> sink) {
        return datasets.writeTracked(
                plan, Objects.requireNonNull(sink, "sink"), Objects.requireNonNull(writeId, "writeId"));
    }

    /** {@code plan} filtered by {@code filter}, as much of it by the source as the source accepts. */
    private static DatasetPlan pushDown(DatasetPlan plan, Filter filter) {
        if (plan instanceof DatasetPlan.SourceRead read) {
            List<Filter> pushed = new ArrayList<>();
            List<Filter> kept = new ArrayList<>();
            for (Filter part : filter.conjuncts()) {
                (read.source().accepts(part) ? pushed : kept).add(part);
            }
            DatasetPlan source = pushed.isEmpty() ? read : read.where(Filter.and(pushed));
            return kept.isEmpty() ? source : new DatasetPlan.Narrow(source, new DatasetOps.Where(Filter.and(kept)));
        }
        if (plan instanceof DatasetPlan.Narrow(DatasetPlan parent, DatasetOps.Where earlier)) {
            // Filters commute: this one may still reach the source below an earlier one it refused.
            return new DatasetPlan.Narrow(pushDown(parent, filter), earlier);
        }
        return new DatasetPlan.Narrow(plan, new DatasetOps.Where(filter));
    }
}
