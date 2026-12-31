package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.compute.protocol.BatchStatus;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DurableTasks;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/** Thin adapters to native cluster execution. No reflection or client-provided bytecode. */
record MemberCompute(LegioNode node) implements Compute, DetachedBatches, DurableTasks {
    public Table query(Query plan, String cursor, int limit) {
        return MemberQueries.query(node, plan, cursor, limit);
    }

    public Descriptions describe(String map, String contains, String cursor, int limit) {
        TextEntries.pageSize(limit);
        Objects.requireNonNull(contains);
        var page = node.memberMap(TextEntries.mapName(map))
                .describePage(
                        cursor,
                        limit,
                        d -> d.key().contains(contains) || d.value().contains(contains));
        return new Descriptions(
                page.items().stream()
                        .map(d -> new Description(
                                d.key(), d.value(), d.keyBytes(), d.valueBytes(), d.encrypted(), d.error()))
                        .toList(),
                page.next());
    }

    private LegioMap<String, String> data(String map) {
        return node.memberMap(TextEntries.mapName(map));
    }

    private static Change change(String key, String result) {
        return new Change(key, result.isEmpty() ? null : result.substring(1));
    }

    private static List<Change> changes(Map<String, String> results) {
        return new TreeMap<>(results)
                .entrySet().stream().map(v -> change(v.getKey(), v.getValue())).toList();
    }

    public Change executeOnKey(String map, String key, Processor p) {
        return change(key, data(map).executeOnKey(TextEntries.key(key), MemberContext.textEdit(p)));
    }

    public List<Change> executeOnKeys(String map, List<String> keys, Processor p) {
        TextEntries.batchSize(keys.size());
        var names = new LinkedHashSet<>(keys);
        if (names.size() != keys.size()) throw new IllegalArgumentException("Duplicate key");
        names.forEach(TextEntries::key);
        return changes(data(map).executeOnKeys(names, MemberContext.textEdit(p)));
    }

    public List<Change> executeOnEntries(String map, Processor p) {
        return changes(data(map).executeOnEntries(MemberContext.textEdit(p)));
    }

    public List<Application> applications() {
        return node.applications().list().stream()
                .map(v -> new Application(
                        v.id(), v.classes(), v.bytes(), v.deployedAt().toString()))
                .toList();
    }

    public boolean undeploy(String id) {
        return node.applications().undeploy(id);
    }

    private Mandatum<Object> deployed(Task task) {
        return node.applications().task(task.application(), task.className());
    }

    private static <T> T await(CompletableFuture<T> result) throws InterruptedException {
        try {
            return result.get();
        } catch (InterruptedException stopped) {
            result.cancel(true);
            throw stopped;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException error) throw error;
            throw new LegioException("Computation failed", e.getCause());
        }
    }

    private static Answer answer(String member, CompletableFuture<?> value) throws InterruptedException {
        return new Answer(member, Objects.toString(await(value), null));
    }

    public List<Answer> execute(Task ref, Destination destination) throws InterruptedException {
        var task = deployed(ref);
        var executor = node.executor();
        return switch (destination.target()) {
            case ANY -> List.of(answer(null, executor.submit(task)));
            case ALL -> {
                var calls = executor.broadcast(task);
                var rows = new ArrayList<Answer>();
                try {
                    for (var call : calls.entrySet())
                        rows.add(answer(call.getKey().uuid(), call.getValue()));
                } finally {
                    for (var call : calls.values()) if (!call.isDone()) call.cancel(true);
                }
                rows.sort(Comparator.comparing(Answer::member));
                yield List.copyOf(rows);
            }
            case MEMBER -> {
                var target = node.members().stream()
                        .filter(m -> !m.lite() && m.uuid().equals(destination.member()))
                        .findFirst()
                        .orElseThrow(() -> new IllegalArgumentException("Unknown member"));
                yield List.of(answer(target.uuid(), executor.submitToMember(target, task)));
            }
            case KEY ->
                List.of(answer(
                        null,
                        executor.submitToKeyOwner(
                                TextEntries.mapName(destination.map()), TextEntries.key(destination.key()), task)));
        };
    }

    public boolean submit(String id, Task task) {
        return node.jobs().submit(id, deployed(task));
    }

    public Receipt submitDetached(
            String id, Task task, List<String> readers, List<String> controllers, Duration retention) {
        TextEntries.batchSize(readers.size());
        TextEntries.batchSize(controllers.size());
        var definition = JobDefinition.of(deployed(task))
                .readableBy(readers.toArray(String[]::new))
                .controlledBy(controllers.toArray(String[]::new))
                .retainResultFor(retention);
        var receipt = node.jobs().submitDetached(id, definition);
        return new Receipt(
                receipt.id(), receipt.definition(), receipt.acceptedAt().toString(), receipt.created());
    }

    public boolean schedule(String id, String cron, Task task) {
        return node.jobs().schedule(id, cron, deployed(task));
    }

    public boolean schedule(String id, Schedule when, Task task) {
        return node.jobs().schedule(id, when, deployed(task));
    }

    public List<ScheduledRun> runs(String id) {
        return node.jobs().runs(id).stream()
                .map(v -> new ScheduledRun(
                        v.attempt(),
                        v.dueMillis(),
                        v.startedMillis(),
                        v.endedMillis(),
                        v.member(),
                        Objects.toString(v.result(), null),
                        v.resultOmitted(),
                        v.error()))
                .toList();
    }

    public boolean service(String id, Task task) {
        return node.jobs().service(id, deployed(task));
    }

    private static Job job(String id, Kind kind, String cron, ClusterJobs.Status v) {
        return v == null
                ? null
                : new Job(
                        id,
                        kind,
                        cron,
                        v.state().name(),
                        v.owner(),
                        v.attempts(),
                        v.completedSteps(),
                        v.steps(),
                        v.dueMillis(),
                        v.error());
    }

    public List<Job> jobs() {
        return node.jobs().registrations().stream()
                .map(v -> job(v.id(), Kind.valueOf(v.kind().name()), v.cron(), v.status()))
                .toList();
    }

    public Job job(String id) {
        return job(id, null, null, node.jobs().status(id));
    }

    public JobResult result(String id) {
        return project(node.jobs().result(id));
    }

    private static JobResult project(Object value) {
        if (value instanceof ClusterJobs.MapOutput output) return new JobResult(null, output.name(), output.entries());
        return new JobResult(Objects.toString(value, null), null, 0);
    }

    @Override
    public Receipt submitTask(
            String id, Task task, List<String> readers, List<String> controllers, Duration retention) {
        return submitDetached(id, task, readers, controllers, retention);
    }

    @Override
    public Job taskStatus(String id) {
        return job(id, Kind.JOB, null, ((Jobs) node.jobs()).taskStatus(id));
    }

    @Override
    public JobResult readResult(String id) {
        return ((Jobs) node.jobs()).taskResult(id, false, MemberCompute::project);
    }

    @Override
    public JobResult takeResult(String id) {
        return ((Jobs) node.jobs()).taskResult(id, true, MemberCompute::project);
    }

    @Override
    public boolean cancelTask(String id) {
        return ((Jobs) node.jobs()).cancelTask(id);
    }

    @Override
    public boolean releaseResult(String id) {
        return ((Jobs) node.jobs()).releaseResult(id);
    }

    @Override
    public DurableProgress durableProgress(String id) throws InterruptedException {
        var status = node.jobs().status(id); // also checks the rights of this member
        if (status == null) return null;
        return await(BatchStatus.read(node.serviceDirectory(), id)).stream()
                .findFirst()
                .orElse(null);
    }

    @Override
    public BatchView batch(String id) {
        return ((Jobs) node.jobs()).batch(id);
    }

    @Override
    public List<BatchRow> batchPage(String id, String revision, long index, int limit) {
        return ((Jobs) node.jobs()).page(id, revision, index, limit);
    }

    @Override
    public BatchView controlBatch(String id, String revision, BatchAction action) {
        return ((Jobs) node.jobs()).control(id, revision, action);
    }

    public boolean cancel(String id) {
        return node.jobs().cancel(id);
    }

    public boolean removeJob(String id) {
        return node.jobs().remove(id);
    }
}
