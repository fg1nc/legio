package io.fginc.legio;

import java.io.Serializable;
import java.util.Objects;

/**
 * A task for the {@link ClusterExecutor}: runs on a member of the cluster and returns a result.
 *
 * <pre>{@code
 * CompletableFuture<Integer> size = legio.executor().submit(ctx -> ctx.map("orders").size());
 * }</pre>
 *
 * <p>The task is copied to the member that runs it with Java serialization, captured variables
 * included: a lambda is serializable as soon as its target type is {@code Mandatum}, and every
 * captured value must be {@link Serializable}. The task's classes must be on the classpath of the
 * member that runs it (always the case when the application embeds Legio on every member), or
 * shipped with {@link Applications#deploy} and the task wrapped by {@link Applications#task}. The
 * result goes back through the configured {@link io.fginc.legio.spi.Serializer}; {@code null} is allowed.
 *
 * <p>A task may run more than once: when its member leaves the cluster before answering, the task
 * starts again on another member. Make it idempotent, or use
 * {@link ClusterExecutor#submitToMember}, which fails instead. A cancelled task is interrupted:
 * long tasks should stop when {@link Thread#interrupted()} or on {@link InterruptedException}.
 *
 * @param <R> type of the result
 */
@FunctionalInterface
public interface Mandatum<R> extends Serializable {
    interface Reducer<T> extends java.util.function.BinaryOperator<T>, Serializable {}

    /// Map/reduce as one transportable task, for example as the first step of a
    /// [JobDefinition]. The data member running the task collects the partition results
    /// and applies the reducer in partition order, even after the submitting client exits.
    /// Null contributions are skipped. The result is null if all contributions are null.
    ///
    /// ```java
    /// PartitionMapper<String, Long, Long> sum = entries -> entries.mapToLong(e -> e.getValue()).sum();
    /// var total = Mandatum.aggregate("payments", sum, Math::addExact);
    /// legio.jobs().submitDetached("closing", JobDefinition.of(total).readableBy("morning"));
    /// ```
    ///
    /// The mapper and reducer, including captured objects, must be serializable. For a deployed
    /// application wrap the mapper with [Applications#mapper] and this task with [Applications#task].
    /// As for [ClusterExecutor#aggregate], keep inputs stable. A mapper can run repeatedly when
    /// ownership changes, though only one contribution per partition is used. Avoid side effects.
    ///
    /// @param <K> key type of the input map
    /// @param <V> value type of the input map
    /// @param <R> type of each contribution and the combined result
    /// @param mapName name of the distributed map
    /// @param mapper partial computation on each partition's primary, including empty partitions
    /// @param reducer serializable associative operation for combining non-null contributions
    /// @return a task whose result can feed the next step or be published by the job
    static <K, V, R> Mandatum<R> aggregate(String mapName, PartitionMapper<K, V, R> mapper, Reducer<R> reducer) {
        Objects.requireNonNull(mapName, "mapName");
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(reducer, "reducer");
        return context -> context.legio().executor().aggregateFromTask(mapName, mapper, reducer);
    }

    /// Adapt a language runtime to any execution target, including durable jobs.
    ///
    /// @param <R> result type returned to the caller
    /// @param runtime language implementation installed on the executing members
    /// @param source code to evaluate on the member
    /// @param input serialized payload passed to the runtime
    /// @return a task that evaluates the script when submitted
    static <R> Mandatum<R> script(io.fginc.legio.spi.TaskRuntime<R> runtime, String source, byte[] input) {
        byte[] snapshot = input.clone();
        return context -> runtime.execute(source, snapshot);
    }

    /// Runs on the chosen member. An exception thrown here fails the caller's future with it.
    ///
    /// @param context local facilities of the executing node
    /// @return the value to serialize back to the caller
    /// @throws Exception if task execution fails
    R call(TaskContext context) throws Exception;
}
