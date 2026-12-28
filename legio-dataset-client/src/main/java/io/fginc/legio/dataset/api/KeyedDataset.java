package io.fginc.legio.dataset.api;

import io.fginc.legio.api.LegioException;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * A {@link Dataset} of key-value entries, with the operations that regroup them by key. Elements
 * are {@link Map.Entry} instances; keys are compared by their serialized form, as map keys are.
 *
 * <pre>{@code
 * KeyedDataset<String, Order> orders = Datasets.on(legio).fromMap("orders");
 * orders.values()
 *         .toKeyed(Order::customer, Order::amount)
 *         .reduceByKey(Double::sum)
 *         .saveToMap("totals");      // written by the members, nothing goes through this node
 * }</pre>
 *
 * <p>{@link #reduceByKey}, {@link #groupByKey}, {@link #join} and {@link #partitionBy} shuffle: each
 * key's entries move to the task of its partition. By default the partitioning of the input is kept
 * (see {@link Partitioning}); give one to choose the number of tasks. {@link #reduceByKey} folds
 * values before sending them, so prefer it to {@link #groupByKey} when one value per key is the aim.
 *
 * @param <K> type of the keys
 * @param <V> type of the values
 */
public final class KeyedDataset<K, V> {

    private final Datasets datasets;
    final DatasetPlan plan;

    KeyedDataset(Datasets datasets, DatasetPlan plan) {
        this.datasets = datasets;
        this.plan = plan;
    }

    /** A value of {@link #join}: the left dataset's value and the right one's, for the same key. */
    public record Joined<V, W>(V left, W right) implements Serializable {}

    /**
     * A side of an outer join. A missing entry has {@code present == false} and a null value.
     * An entry that exists with a null value has {@code present == true}.
     */
    public record Side<T>(boolean present, T value) implements Serializable {
        /// Describes one side of an outer join. An absent side must carry `null`, while a present side may
        /// itself contain `null`.
        ///
        /// @param present whether the outer join found a matching entry
        /// @param value matched value, or `null` for an absent side
        public Side {
            if (!present && value != null) {
                throw new IllegalArgumentException("An absent side cannot have a value");
            }
        }

        /// An entry with this value, which may be null.
        ///
        /// @param <T> value type carried by this side of the join
        /// @param value value associated with a matching key, possibly null
        /// @return a present side, even when its value is null
        public static <T> Side<T> of(T value) {
            return new Side<>(true, value);
        }

        /// No entry for the key on this side.
        ///
        /// @param <T> value type carried by this side of the join
        /// @return a missing side of an outer join
        public static <T> Side<T> absent() {
            return new Side<>(false, null);
        }
    }

    // --- narrow transformations ---------------------------------------------------------------

    /// Lazily transforms only the values, preserving keys and partitioning. For example,
    /// `prices.mapValues(price -> price * 2)` doubles each price without a shuffle.
    ///
    /// @param <W> transformed value type
    /// @param function serializable transformation applied to each value
    /// @return a view with the same keys and partitioning and the transformed values
    /// @throws NullPointerException if a required function is null
    public <W> KeyedDataset<K, W> mapValues(Dataset.Function<? super V, ? extends W> function) {
        return new KeyedDataset<>(
                datasets,
                new DatasetPlan.Narrow(
                        plan, new DatasetOps.MapValues(Dataset.erase(Objects.requireNonNull(function, "function")))));
    }

    /// The entries whose key and value pass `predicate`.
    ///
    /// @param predicate test applied to each key and value on its member
    /// @return only the entries satisfying the predicate
    /// @throws NullPointerException if a required function is null
    public KeyedDataset<K, V> filter(Dataset.BiPredicate<? super K, ? super V> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        @SuppressWarnings("unchecked")
        java.util.function.BiPredicate<Object, Object> test =
                (java.util.function.BiPredicate<Object, Object>) predicate;
        return new KeyedDataset<>(datasets, new DatasetPlan.Narrow(plan, new DatasetOps.FilterEntries(test)));
    }

    /// The keys, duplicates included.
    ///
    /// @return one key per entry, including repeated keys
    public Dataset<K> keys() {
        return new Dataset<>(datasets, new DatasetPlan.Narrow(plan, new DatasetOps.Side(true)));
    }

    /// The values.
    ///
    /// @return the values in entry order, including duplicates
    public Dataset<V> values() {
        return new Dataset<>(datasets, new DatasetPlan.Narrow(plan, new DatasetOps.Side(false)));
    }

    /// The entries, as a plain dataset.
    ///
    /// @return a plain dataset of key-value entries
    public Dataset<Map.Entry<K, V>> entries() {
        return new Dataset<>(datasets, plan);
    }

    // --- shuffles -----------------------------------------------------------------------------

    /// One entry per key, its values folded by `function` (associative), in the default partitioning. The
    /// values of a key are folded in the order of the dataset, like [Dataset#reduce]: a function that is
    /// not commutative (a concatenation) gives the same result on any number of members.
    ///
    /// ```java
    /// var cities = node.engine(DatasetEngine.class).fromCollection(List.of("Paris", "Lyon", "Paris"), 2);
    /// var counts = cities.toKeyed(city -> city, city -> 1L).reduceByKey(Long::sum);
    /// counts.saveToMap("totals");
    /// ```
    ///
    /// @param function associative operation combining values for a single key
    /// @return one reduced value per distinct serialized key
    /// @throws NullPointerException if a required function is null
    public KeyedDataset<K, V> reduceByKey(Dataset.BinaryOperator<V> function) {
        return reduceByKey(function, plan.defaultPartitioning());
    }

    /// One entry per key, its values folded by `function` (associative), shuffled by `partitioning`.
    ///
    /// @param function associative operation combining values for a single key
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return one reduced value per distinct serialized key
    /// @throws NullPointerException if a required function is null
    public KeyedDataset<K, V> reduceByKey(Dataset.BinaryOperator<V> function, Partitioning partitioning) {
        Objects.requireNonNull(function, "function");
        @SuppressWarnings("unchecked")
        java.util.function.BinaryOperator<Object> fold = (java.util.function.BinaryOperator<Object>) function;
        return exchange(partitioning, new DatasetPlan.Reduce(fold));
    }

    /// One entry per key, with the number of entries having that key. Every occurrence counts,
    /// including repeated values. An empty input produces no entries.
    ///
    /// Like [Dataset#countBy], this is a lazy distributed reduction using the default
    /// partitioning. Each task sums local counts before the shuffle.
    ///
    /// @return the number of entries for each distinct key
    public KeyedDataset<K, Long> countByKey() {
        return mapValues(ignored -> 1L).reduceByKey(Math::addExact);
    }

    /// Lazily builds one state per key. Each value produces an independent state. An associative merge
    /// combines states locally before the shuffle and again on the receiving member. States must be
    /// serializable by Legio. No state is emitted for an absent key.
    ///
    /// @param <A> intermediate state combined across partitions
    /// @param lift function converting a single value into an initial state
    /// @param merge associative operation combining partial states for the same key
    /// @return one combined state per key
    public <A> KeyedDataset<K, A> aggregateByKey(
            Dataset.Function<? super V, ? extends A> lift, Dataset.BinaryOperator<A> merge) {
        return aggregateByKey(lift, merge, plan.defaultPartitioning());
    }

    /// Like [#aggregateByKey(Dataset.Function, Dataset.BinaryOperator)] with explicit partitioning.
    ///
    /// @param <A> intermediate state combined across partitions
    /// @param lift function converting a single value into an initial state
    /// @param merge associative operation combining partial states for the same key
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return one combined state per key
    public <A> KeyedDataset<K, A> aggregateByKey(
            Dataset.Function<? super V, ? extends A> lift, Dataset.BinaryOperator<A> merge, Partitioning partitioning) {
        return this.<A>mapValues(lift).reduceByKey(merge, partitioning);
    }

    /// Lazy per-key summaries with the same overflow rules as [Dataset#statistics].
    ///
    /// @param value serializable function extracting a signed integer measurement
    /// @return one summary per key, computed in a single pass over its values
    public KeyedDataset<K, Dataset.Statistics> statisticsByKey(Dataset.ToLongFunction<? super V> value) {
        Objects.requireNonNull(value, "value");
        return aggregateByKey(v -> Dataset.Statistics.of(value.applyAsLong(v)), Dataset.Statistics::merge);
    }

    /// One entry per key with the list of its values, in the default partitioning.
    ///
    /// @return one list of values for each key
    public KeyedDataset<K, List<V>> groupByKey() {
        return groupByKey(plan.defaultPartitioning());
    }

    /// One entry per key with the list of its values, shuffled by `partitioning`.
    ///
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return one list of values for each key
    public KeyedDataset<K, List<V>> groupByKey(Partitioning partitioning) {
        return exchange(partitioning, new DatasetPlan.Group());
    }

    /// The same entries, moved to the partition of their key in `partitioning`; nothing moves when they
    /// are already spread that way (see [#join(KeyedDataset)]).
    ///
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return the entries distributed by the requested key partitioning
    public KeyedDataset<K, V> partitionBy(Partitioning partitioning) {
        return exchange(partitioning, new DatasetPlan.Keep());
    }

    /// The inner join with `other`: for each key in both, one entry per pair of their values.
    /// Both sides go to the default partitioning of this dataset: for a map, [Partitioning#likeMaps()].
    ///
    /// **Co-partitioning.** A side whose entries are already spread that way is not shuffled:
    /// it is read where it is, in the join's stage. That is the case of a map ({@link
    /// Datasets#fromMap}), of the result of a shuffle by the same partitioning ([#reduceByKey],
    /// [#groupByKey], [#partitionBy], [#join]), and of either after {@link
    /// #mapValues} or [#filter], which keep the keys. Two maps keyed alike thus join without any
    /// shuffle, each partition on its primary. Any other transformation, such as
    /// [Dataset#toKeyed], may change the keys and leads to a shuffle; [#explain()] shows
    /// which sides move.
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @return all matching pairs for keys present on both sides
    public <W> KeyedDataset<K, Joined<V, W>> join(KeyedDataset<K, W> other) {
        return join(other, plan.defaultPartitioning());
    }

    /// The inner join with `other`, both sides spread by `partitioning`; a side already spread that way is
    /// read in place, as for [#join(KeyedDataset)].
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return all matching pairs for keys present on both sides
    public <W> KeyedDataset<K, Joined<V, W>> join(KeyedDataset<K, W> other, Partitioning partitioning) {
        return join(other, partitioning, DatasetPlan.JoinKind.INNER);
    }

    /// Every pair of entries of the same key, plus each unmatched left entry with an absent right side.
    /// Two left entries and three right entries for a key yield six pairs. Uses this dataset's default
    /// partitioning. Like [#join(KeyedDataset)], this is lazy and reads co-partitioned sides in place.
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @return matching pairs and every unmatched left entry with an absent right side
    public <W> KeyedDataset<K, Joined<V, Side<W>>> leftJoin(KeyedDataset<K, W> other) {
        return leftJoin(other, plan.defaultPartitioning());
    }

    /// Like [#leftJoin(KeyedDataset)], using the given partitioning.
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return matching pairs and every unmatched left entry with an absent right side
    public <W> KeyedDataset<K, Joined<V, Side<W>>> leftJoin(KeyedDataset<K, W> other, Partitioning partitioning) {
        return join(other, partitioning, DatasetPlan.JoinKind.LEFT);
    }

    /// Every pair of entries of the same key, plus each unmatched entry on either side with the other
    /// {@linkplain Side side} absent. Duplicates are retained on both sides. Uses this dataset's default
    /// partitioning and the same lazy plan as [#join(KeyedDataset)].
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @return all matching pairs and unmatched entries from either side
    public <W> KeyedDataset<K, Joined<Side<V>, Side<W>>> fullJoin(KeyedDataset<K, W> other) {
        return fullJoin(other, plan.defaultPartitioning());
    }

    /// Like [#fullJoin(KeyedDataset)], using the given partitioning.
    ///
    /// @param <W> value type on the right side of the join
    /// @param other second dataset participating in the operation
    /// @param partitioning rule assigning each serialized key to an output partition
    /// @return all matching pairs and unmatched entries from either side
    public <W> KeyedDataset<K, Joined<Side<V>, Side<W>>> fullJoin(KeyedDataset<K, W> other, Partitioning partitioning) {
        return join(other, partitioning, DatasetPlan.JoinKind.FULL);
    }

    private <W, R> KeyedDataset<K, R> join(
            KeyedDataset<K, W> other, Partitioning partitioning, DatasetPlan.JoinKind kind) {
        Objects.requireNonNull(other, "other");
        if (other.datasets != datasets) {
            throw new IllegalArgumentException("Both datasets must come from the same Legio node");
        }
        Objects.requireNonNull(partitioning, "partitioning");
        return new KeyedDataset<>(
                datasets,
                new DatasetPlan.Join(plan, other.plan, partitioning, datasets.partitionCount(partitioning), kind));
    }

    /// The inner join with `small`, copied whole to each member that computes entries of this dataset. This
    /// dataset is not shuffled: its entries are joined where they are, as they are read. Gives the same
    /// entries as [#join(KeyedDataset)]. The action fails when `small` takes more than
    /// [BroadcastLimit#DEFAULT].
    ///
    /// ```java
    /// // Every order stays on its member; the countries travel.
    /// orders.keyBy(Order::country).broadcastJoin(countries).entries()
    /// ```
    ///
    /// Use it when `small` holds in memory and this dataset is much larger. When both sides are already
    /// spread by the same partitioning, such as two maps, [#join(KeyedDataset)] moves nothing at all.
    ///
    /// @param <W> value type of the small side
    /// @param small the dataset to copy, with any number of entries for a key
    /// @return all matching pairs for keys present on both sides, partitioned as this dataset is
    public <W> KeyedDataset<K, Joined<V, W>> broadcastJoin(KeyedDataset<K, W> small) {
        return broadcastJoin(small, BroadcastLimit.DEFAULT);
    }

    /// Like [#broadcastJoin(KeyedDataset)], with another limit on the size of `small`.
    ///
    /// @param <W> value type of the small side
    /// @param small the dataset to copy, with any number of entries for a key
    /// @param limit the most `small` can take, and what happens beyond
    /// @return all matching pairs for keys present on both sides, partitioned as this dataset is
    public <W> KeyedDataset<K, Joined<V, W>> broadcastJoin(KeyedDataset<K, W> small, BroadcastLimit limit) {
        return broadcast(small, limit, DatasetPlan.JoinKind.INNER);
    }

    /// Like [#broadcastJoin(KeyedDataset)], plus each entry of this dataset without a match, with an absent
    /// right side: the entries of [#leftJoin(KeyedDataset)]. The unmatched entries of `small` are not known
    /// to any task: to keep them, use [#leftJoin(KeyedDataset)] from it, or [#fullJoin(KeyedDataset)].
    ///
    /// @param <W> value type of the small side
    /// @param small the dataset to copy, with any number of entries for a key
    /// @return matching pairs and every unmatched entry of this dataset, partitioned as this dataset is
    public <W> KeyedDataset<K, Joined<V, Side<W>>> broadcastLeftJoin(KeyedDataset<K, W> small) {
        return broadcastLeftJoin(small, BroadcastLimit.DEFAULT);
    }

    /// Like [#broadcastLeftJoin(KeyedDataset)], with another limit on the size of `small`.
    ///
    /// @param <W> value type of the small side
    /// @param small the dataset to copy, with any number of entries for a key
    /// @param limit the most `small` can take, and what happens beyond
    /// @return matching pairs and every unmatched entry of this dataset, partitioned as this dataset is
    public <W> KeyedDataset<K, Joined<V, Side<W>>> broadcastLeftJoin(KeyedDataset<K, W> small, BroadcastLimit limit) {
        return broadcast(small, limit, DatasetPlan.JoinKind.LEFT);
    }

    private <W, R> KeyedDataset<K, R> broadcast(
            KeyedDataset<K, W> small, BroadcastLimit limit, DatasetPlan.JoinKind kind) {
        Objects.requireNonNull(small, "small");
        Objects.requireNonNull(limit, "limit");
        if (small.datasets != datasets) {
            throw new IllegalArgumentException("Both datasets must come from the same Legio node");
        }
        return new KeyedDataset<>(datasets, new DatasetPlan.BroadcastJoin(plan, small.plan, kind, limit));
    }

    /// The number of partitions, hence of tasks in the stage that computes them.
    ///
    /// @return the logical partition count before adaptive execution
    public int partitions() {
        return plan.partitions();
    }

    /// The stages a job computing this dataset runs; see [Dataset#explain()].
    ///
    /// @return the execution plan without running a job
    public String explain() {
        return datasets.explain(plan);
    }

    // --- actions ------------------------------------------------------------------------------

    /// Every entry; for a key found more than once, the last one wins. The result must fit in memory.
    ///
    /// @return a local map retaining the last value encountered for each key
    public Map<K, V> collectAsMap() {
        return datasets.await(collectAsMapAsync());
    }

    /// [#collectAsMap()] without waiting.
    ///
    /// @return a future reporting a local map retaining the last value encountered for each key
    public CompletableFuture<Map<K, V>> collectAsMapAsync() {
        return collectAsMapTracked().result();
    }

    /// Like [#collectAsMapAsync], with the job id for [Datasets#job(String)].
    ///
    /// @return a handle with the job ID and a future reporting a local map retaining the last value
    ///     encountered for each key
    public DatasetJob.Handle<Map<K, V>> collectAsMapTracked() {
        return datasets.track(plan, new StagePipeline.Collect(), result -> {
            Map<K, V> map = new LinkedHashMap<>();
            for (Object element : datasets.elements(result)) {
                @SuppressWarnings("unchecked")
                Map.Entry<K, V> e = (Map.Entry<K, V>) element;
                map.put(e.getKey(), e.getValue());
            }
            return map;
        });
    }

    /// The number of entries.
    ///
    /// @return the total number of elements, including duplicates
    public long count() {
        return entries().count();
    }

    /// [#count()] without waiting.
    ///
    /// @return a future reporting the total number of elements, including duplicates
    public CompletableFuture<Long> countAsync() {
        return entries().countAsync();
    }

    /// Like [#countAsync], with the job id for [Datasets#job(String)].
    ///
    /// @return a handle with the job ID and a future reporting the total number of elements, including
    ///     duplicates
    public Dataset.CountJob countTracked() {
        return entries().countTracked();
    }

    /// Counts with automatic recovery. See [Dataset#countRecoverable(String)].
    ///
    /// @param key stable caller key
    /// @return the accepted job ID and a future for the committed count
    public Dataset.CountJob countRecoverable(String key) {
        return entries().countRecoverable(key);
    }

    /// Writes every entry into map `mapName`, from the members that compute them: nothing goes through
    /// this node. With [Partitioning#likeMaps()], a task writes the keys of its own partition. Entries are
    /// written at least once; existing keys are overwritten.
    ///
    /// @param mapName destination map receiving the computed entries
    /// @throws LegioException when `mapName` is encrypted: members do not hold its keys
    public void saveToMap(String mapName) {
        datasets.await(saveToMapAsync(mapName));
    }

    /// [#saveToMap] without waiting.
    ///
    /// @param mapName destination map receiving the computed entries
    /// @return a future reporting completion of the distributed writes
    public CompletableFuture<Void> saveToMapAsync(String mapName) {
        return saveToMapTracked(mapName).result();
    }

    /// Like [#saveToMapAsync], with the job id for [Datasets#job(String)].
    ///
    /// @param mapName destination map receiving the computed entries
    /// @return a handle with the job ID and a future reporting completion of the distributed writes
    public DatasetJob.Handle<Void> saveToMapTracked(String mapName) {
        datasets.requireWritable(mapName);
        return datasets.track(plan, new StagePipeline.SaveToMap(mapName), result -> null);
    }

    /// Gives each key and value to `action`, on the member that computes them.
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    public void foreach(Dataset.BiConsumer<? super K, ? super V> action) {
        datasets.await(foreachAsync(action));
    }

    /// [#foreach] without waiting.
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    /// @return a future reporting completion of all callbacks
    public CompletableFuture<Void> foreachAsync(Dataset.BiConsumer<? super K, ? super V> action) {
        return foreachTracked(action).result();
    }

    /// Like [#foreachAsync], with the job id for [Datasets#job(String)].
    ///
    /// @param action serializable consumer executed on members, which must tolerate retries
    /// @return a handle with the job ID and a future reporting completion of all callbacks
    public DatasetJob.Handle<Void> foreachTracked(Dataset.BiConsumer<? super K, ? super V> action) {
        Objects.requireNonNull(action, "action");
        return entries().foreachTracked(e -> action.accept(e.getKey(), e.getValue()));
    }

    @Override
    public String toString() {
        return "KeyedDataset of " + partitions() + " partitions";
    }

    private <W> KeyedDataset<K, W> exchange(Partitioning partitioning, DatasetPlan.Combine combine) {
        Objects.requireNonNull(partitioning, "partitioning");
        return new KeyedDataset<>(
                datasets, new DatasetPlan.Exchange(plan, partitioning, datasets.partitionCount(partitioning), combine));
    }

    // --- caching ---

    /// These entries, kept in the cluster once computed, as [Dataset#cache()] keeps elements: the first
    /// action stores each partition, the next ones read it back on the primary that holds it. The
    /// partitioning stays: a cached result of [#reduceByKey] still joins in place.
    ///
    /// @return the cached dataset; itself when it is cached already
    /// @throws IllegalArgumentException when the dataset has more partitions than the cluster
    public KeyedDataset<K, V> cache() {
        return plan instanceof DatasetPlan.Cached ? this : new KeyedDataset<>(datasets, datasets.cached(plan));
    }

    /// The same as [#cache()].
    ///
    /// @return a view whose partitions are cached on first use
    public KeyedDataset<K, V> persist() {
        return cache();
    }

    /// Removes the stored partitions of this cached dataset; see [Dataset#unpersist()].
    ///
    /// @return the same dataset after requesting removal of its cached partitions
    public KeyedDataset<K, V> unpersist() {
        if (plan instanceof DatasetPlan.Cached cached) {
            datasets.unpersist(cached.id());
        }
        return this;
    }
}
