package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.BinaryOperator;

/**
 * Runs tasks on the members of the cluster. There is no driver: any member, lite or not, submits
 * tasks and follows them to their end.
 *
 * <pre>{@code
 * ClusterExecutor executor = legio.executor();
 * CompletableFuture<String> where = executor.submit(ctx -> ctx.member().toString());
 * CompletableFuture<Order> order = executor.submitToKeyOwner("orders", "A-42",
 *         ctx -> ctx.<String, Order>map("orders").get("A-42"));    // read on the key's owner
 * long total = executor.aggregate("scores",
 *         (Stream<Map.Entry<String, Integer>> entries) -> entries.mapToLong(Map.Entry::getValue).sum(),
 *         Long::sum).join();
 * }</pre>
 *
 * <p><b>Where tasks run.</b> Only members advertising this service run tasks, including enabled lite members. Each member runs at most {@code taskConcurrency} tasks at once, each on its
 * own virtual thread by default; the others wait for a slot. Set <code>-Dlegio.compute.profile=true</code>
 * on executors to use dedicated platform threads for slot-bound tasks and read their CPU and
 * allocation counters in {@link #activity}. This adds thread creation and native stack costs.
 *
 * <p><b>Tasks that send tasks.</b> A task that waits for a returned future, or one derived from it
 * with {@code thenApply} and the like, gives its slot back until {@code get} or {@code join} returns.
 * {@link CompletableFuture#allOf} and {@link CompletableFuture#anyOf} keep the slot: wait for each
 * future instead, or the task can wait for ever for the slot it holds. Sub-tasks count towards the
 * quota of the member that sent the first task.
 *
 * <p><b>Failures.</b> An exception thrown by the task fails the returned future with that
 * exception (or a {@link LegioException} with its text when it cannot be serialized). When no
 * member accepts the task within {@code operationTimeout}, the future fails with a
 * {@link LegioException}. When the member running a task leaves the cluster (crash or shutdown),
 * {@link #submit} and {@link #submitToKeyOwner} run the task again on another member, or the key's
 * new primary: tasks run <em>at least once</em>, and a task can run twice when its member was only
 * cut off. {@link #submitToMember} and {@link #broadcast} fail that member's future instead.
 *
 * <p><b>Timeouts and cancellation.</b> Cancelling a returned future, or completing it in any other
 * way (for instance {@code future.orTimeout(30, SECONDS)}), interrupts the task on its member, best
 * effort. Futures derived with {@code thenApply} and the like do not propagate a cancellation back.
 *
 * <p>Task classes must be on every member's classpath: see {@link Mandatum}.
 *
 * <p><b>Encrypted maps</b> ({@link MapConfig.Builder#encrypted}) can only be read in the JVMs that
 * hold their keys, never by code running on the members: {@link #aggregate} and
 * {@link #submitToKeyOwner} on such a map, and {@link TaskContext#map} of one, throw a
 * {@link LegioException}.
 */
public interface ClusterExecutor {
    /// Enables the local compute engine through [LegioConfig.Builder#service].
    public static final io.fginc.legio.spi.ServiceDirectory.Capability SERVICE = io.fginc.legio.engine.Compute.WORKER;

    /// Samples a current member's running and recent executions, including service tasks.
    /// The bounded history lives on that executor and does not survive a restart.
    ///
    /// @param member member of this cluster to query
    /// @return local executions, or an exceptional future if the member cannot report
    CompletableFuture<List<TaskActivity>> activity(Member member);

    /// Spreads successive tasks over the available executors.
    ///
    /// @param <R> result type returned to the caller
    /// @param task serializable task with the code and inputs needed on a member
    /// @return a future holding the selected member's answer
    <R> CompletableFuture<R> submit(Mandatum<R> task);

    /// Runs the task on `member`. Fails if `member` has no executor, is not in the cluster, or leaves it
    /// before the task ends: the task is never moved to another member.
    ///
    /// @param <R> result type returned to the caller
    /// @param member member selected to run the task
    /// @param task serializable task with the code and inputs needed on a member
    /// @return a future holding the requested member's answer
    <R> CompletableFuture<R> submitToMember(Member member, Mandatum<R> task);

    /// Runs the task on the primary of `key` in map `mapName`, where reading and writing `key` needs no
    /// network call. Moves to the key's new primary if its member leaves. If the primary is not yet
    /// advertised as a worker, placement waits up to the operation timeout for an eligible primary.
    /// The task never falls back to an unrelated worker. `mapName` does not change the
    /// placement: every map puts a key in the same partition, and an [AffinityKey] where its affinity
    /// goes.
    ///
    /// ```java
    /// var task = node.executor().submitToKeyOwner("orders", "A-42",
    ///         context -> context.<String, String>map("orders").get("A-42"));
    /// String status = task.join();
    /// ```
    ///
    /// @param <R> result type returned to the caller
    /// @param mapName distributed map whose partitions determine placement
    /// @param key key used to locate the primary member
    /// @param task serializable task with the code and inputs needed on a member
    /// @return a future holding the answer computed on the key's primary
    /// @throws LegioException when `mapName` is encrypted
    <R> CompletableFuture<R> submitToKeyOwner(String mapName, Object key, Mandatum<R> task);

    /// Runs the task once on every executor advertised to this node.
    ///
    /// @param <R> result type returned to the caller
    /// @param task serializable task with the code and inputs needed on a member
    /// @return one independent result future per target member
    <R> Map<Member, CompletableFuture<R>> broadcast(Mandatum<R> task);

    /// Map/reduce over the partitions of a map: `mapper` runs on each partition's primary,
    /// over that member's entries, and `reducer` combines the per-partition results on this
    /// node, in partition order. Null results are skipped; the future completes with `null`
    /// when every result is null.
    ///
    /// Each partition is counted exactly once, even when members come and go during the run:
    /// results are kept by partition id, and a partition whose primary changed before it was
    /// computed is computed again on its new primary. The entries a partition contributes are those
    /// of the member that computed it, when it computed it: writes made during the run may or may
    /// not be included.
    ///
    /// @param <K> key type of the input map
    /// @param <V> value type of the input map
    /// @param <R> result type returned to the caller
    /// @param mapName distributed map whose partitions determine placement
    /// @param mapper function producing a partial result from each partition
    /// @param reducer associative operation combining partition results
    /// @return a future holding the combined result
    /// @throws LegioException when `mapName` is encrypted
    <K, V, R> CompletableFuture<R> aggregate(
            String mapName, PartitionMapper<K, V, R> mapper, BinaryOperator<R> reducer);

    /// Reduces on the current task thread, releasing its execution slot while waiting.
    <K, V, R> R aggregateFromTask(String mapName, PartitionMapper<K, V, R> mapper, BinaryOperator<R> reducer)
            throws InterruptedException, ExecutionException;

    /// Applies a validated index change on workers and on the calling member.
    void changeIndex(String map, String path, MapConfig.IndexType type);

    /// Creates a separately closeable Java adapter.
    java.util.concurrent.ExecutorService asExecutorService();
}
