package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.compute.protocol.DeferredSubmission;
import io.fginc.legio.spi.Serializer;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/// Java submission and fan-out on the member's compute engine.
final class TaskExecutor implements ClusterExecutor, DeferredSubmission {
    private final ComputeService compute;
    private final MemberContext member;
    private final Supplier<ClusterInfo> info;
    private final Serializer serializer;

    TaskExecutor(ComputeService compute, MemberContext member, Supplier<ClusterInfo> info) {
        this.compute = compute;
        this.member = member;
        this.info = info;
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
        return answers(compute.broadcast(MemberContext.encodeTask(Objects.requireNonNull(task, "task"))));
    }

    @Override
    public <R> Map<Member, CompletableFuture<R>> submitToMembers(Collection<Member> members, Mandatum<R> task) {
        List<Member> group = List.copyOf(members);
        return answers(compute.submitToMembers(group, MemberContext.encodeTask(Objects.requireNonNull(task, "task"))));
    }

    @Override
    public <R> Map<Member, CompletableFuture<R>> submitToMembers(Predicate<MemberInfo> selector, Mandatum<R> task) {
        Objects.requireNonNull(selector, "selector");
        List<Member> workers = compute.workers();
        return submitToMembers(
                info.get().members().stream()
                        .filter(candidate -> workers.contains(candidate.member()))
                        .filter(selector)
                        .map(MemberInfo::member)
                        .toList(),
                task);
    }

    private <R> Map<Member, CompletableFuture<R>> answers(Map<Member, CompletableFuture<byte[]>> tasks) {
        Map<Member, CompletableFuture<R>> futures = new LinkedHashMap<>();
        tasks.forEach((member, future) -> futures.put(member, link(future, this::<R>decode)));
        return futures;
    }

    @Override
    public <K, V, R> CompletableFuture<R> aggregate(
            String mapName, PartitionMapper<K, V, R> mapper, BinaryOperator<R> reducer) {
        Objects.requireNonNull(mapName, "mapName");
        Objects.requireNonNull(reducer, "reducer");
        member.requireReadable(mapName);
        byte[] bytes = MemberContext.encodeTask(Objects.requireNonNull(mapper, "mapper"));
        return link(compute.aggregate(mapName, bytes), parts -> reduce(parts, reducer));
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

    ComputeService compute() {
        return compute;
    }

    @Override
    public String payer() {
        return compute.payer();
    }

    @Override
    public <R> CompletableFuture<R> submit(Mandatum<R> task, String payer) {
        Objects.requireNonNull(payer, "payer");
        return run(
                new ComputeService.AnyMember(), MemberContext.encodeTask(Objects.requireNonNull(task, "task")), payer);
    }

    @Override
    public <R> CompletableFuture<R> follow(CompletableFuture<R> source) {
        return TaskFuture.of(compute, source);
    }

    /** Snapshot on the caller thread so the Java adapter can reject a whole batch before dispatch. */
    <R> Supplier<CompletableFuture<R>> prepare(Mandatum<R> task) {
        byte[] bytes = MemberContext.encodeTask(task);
        String payer = compute.payer();
        return () -> run(new ComputeService.AnyMember(), bytes, payer);
    }

    /** See {@link ComputeService#yieldSlot()}. */
    ComputeService.Pause yieldSlot() {
        return compute.yieldSlot();
    }

    private <T, R> CompletableFuture<R> link(CompletableFuture<T> task, Function<T, R> decode) {
        return TaskFuture.of(compute, member.link(task, decode));
    }

    private <R> CompletableFuture<R> run(ComputeService.Target target, Mandatum<R> task) {
        return run(target, MemberContext.encodeTask(Objects.requireNonNull(task, "task")), compute.payer());
    }

    private <R> CompletableFuture<R> run(ComputeService.Target target, byte[] bytes, String payer) {
        return link(compute.submit(target, bytes, payer), this::<R>decode);
    }

    @SuppressWarnings("unchecked")
    private <R> R decode(byte[] bytes) {
        return bytes == null ? null : (R) serializer.fromBytes(bytes);
    }

    @Override
    public void changeIndex(String map, String path, MapConfig.IndexType type) {
        var changes = broadcast(new IndexChange(map, path, type));
        if (!changes.containsKey(member.self())) member.changeIndex(map, path, type);
        TaskFuture.of(compute, CompletableFuture.allOf(changes.values().toArray(CompletableFuture<?>[]::new)))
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
