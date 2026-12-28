package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.spi.Serializer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.BinaryOperator;
import java.util.function.Supplier;

/// Java submission and fan-out on the member's compute engine.
final class TaskExecutor implements ClusterExecutor {
    private final ComputeService compute;
    private final MemberContext member;
    private final Serializer serializer;

    TaskExecutor(ComputeService compute, MemberContext member) {
        this.compute = compute;
        this.member = member;
        this.serializer = member.serializer();
    }

    @Override
    public java.util.concurrent.ExecutorService asExecutorService() {
        return new ClusterExecutorService(this);
    }

    @Override
    public CompletableFuture<List<TaskActivity>> activity(Member member) {
        return compute.activity(Objects.requireNonNull(member, "member"));
    }

    @Override
    public <R> CompletableFuture<R> submit(Mandatum<R> task) {
        return run(new ComputeService.AnyMember(), task);
    }

    @Override
    public <R> CompletableFuture<R> submitToMember(Member member, Mandatum<R> task) {
        return run(new ComputeService.OnMember(Objects.requireNonNull(member, "member")), task);
    }

    @Override
    public <R> CompletableFuture<R> submitToKeyOwner(String mapName, Object key, Mandatum<R> task) {
        Objects.requireNonNull(mapName, "mapName");
        member.requireReadable(mapName);
        return run(new ComputeService.KeyOwner(StoredKeys.encode(serializer, key)), task);
    }

    @Override
    public <R> Map<Member, CompletableFuture<R>> broadcast(Mandatum<R> task) {
        byte[] bytes = MemberContext.encodeTask(Objects.requireNonNull(task, "task"));
        Map<Member, CompletableFuture<R>> futures = new LinkedHashMap<>();
        compute.broadcast(bytes)
                .forEach((member, future) -> futures.put(member, this.member.link(future, this::<R>decode)));
        return futures;
    }

    @Override
    public <K, V, R> CompletableFuture<R> aggregate(
            String mapName, PartitionMapper<K, V, R> mapper, BinaryOperator<R> reducer) {
        Objects.requireNonNull(mapName, "mapName");
        Objects.requireNonNull(reducer, "reducer");
        member.requireReadable(mapName);
        byte[] bytes = MemberContext.encodeTask(Objects.requireNonNull(mapper, "mapper"));
        return this.member.link(compute.aggregate(mapName, bytes), parts -> reduce(parts, reducer));
    }

    /** Reduce on the task thread, with its application class loader and cancellation context. */
    @Override
    public <K, V, R> R aggregateFromTask(String mapName, PartitionMapper<K, V, R> mapper, BinaryOperator<R> reducer)
            throws InterruptedException, ExecutionException {
        member.requireReadable(mapName);
        return reduce(compute.aggregateFromTask(mapName, MemberContext.encodeTask(mapper)), reducer);
    }

    private <R> R reduce(Map<Integer, byte[]> parts, BinaryOperator<R> reducer) {
        R total = null;
        for (byte[] part : new TreeMap<>(parts).values()) {
            R value = decode(part);
            if (value != null) {
                total = total == null ? value : reducer.apply(total, value);
            }
        }
        return total;
    }

    /** Snapshot on the caller thread so the Java adapter can reject a whole batch before dispatch. */
    <R> Supplier<CompletableFuture<R>> prepare(Mandatum<R> task) {
        byte[] bytes = MemberContext.encodeTask(task);
        return () -> run(new ComputeService.AnyMember(), bytes);
    }

    private <R> CompletableFuture<R> run(ComputeService.Target target, Mandatum<R> task) {
        return run(target, MemberContext.encodeTask(Objects.requireNonNull(task, "task")));
    }

    private <R> CompletableFuture<R> run(ComputeService.Target target, byte[] bytes) {
        return this.member.link(compute.submit(target, bytes), this::<R>decode);
    }

    @SuppressWarnings("unchecked")
    private <R> R decode(byte[] bytes) {
        return bytes == null ? null : (R) serializer.fromBytes(bytes);
    }

    @Override
    public void changeIndex(String map, String path, MapConfig.IndexType type) {
        var changes = broadcast(new IndexChange(map, path, type));
        if (!changes.containsKey(member.self())) member.changeIndex(map, path, type);
        CompletableFuture.allOf(changes.values().toArray(CompletableFuture<?>[]::new))
                .join();
    }

    private record IndexChange(String map, String path, MapConfig.IndexType type) implements Mandatum<Boolean> {
        @Override
        public Boolean call(TaskContext context) {
            MemberContext.of(context.legio()).changeIndex(map, path, type);
            return true;
        }
    }
}
