package io.fginc.legio.compute;

import io.fginc.legio.Member;
import io.fginc.legio.TaskActivity;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.compute.ComputeMessages.JobClaim;
import io.fginc.legio.compute.ComputeMessages.Kind;
import io.fginc.legio.compute.ComputeMessages.PaidTask;
import io.fginc.legio.compute.ComputeMessages.TaskAnswer;
import io.fginc.legio.compute.ComputeMessages.TaskCancel;
import io.fginc.legio.compute.ComputeMessages.TaskRequest;
import io.fginc.legio.compute.ComputeMessages.TaskResult;
import io.fginc.legio.compute.ComputeMessages.TaskState;
import io.fginc.legio.compute.ComputeMessages.TaskStates;
import io.fginc.legio.compute.ComputeMessages.TaskStatus;
import io.fginc.legio.compute.protocol.Ack;
import io.fginc.legio.compute.protocol.BatchProgress;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageTooLarge;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.engine.EngineHost.ClusterView;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.engine.EngineHost.LocalPartitions;
import io.fginc.legio.engine.EngineHost.Membership;
import io.fginc.legio.engine.EngineHost.PartitionService;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceScheduler;
import java.io.IOException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.IntStream;

/**
 * Runs tasks on the members of the cluster, without a driver: the member that submits a task
 * follows it to its end and places it again when needed.
 *
 * <p><b>Caller side.</b> A task is placed on a member ({@link TaskRequest}), which accepts it at
 * once and later sends a {@link TaskResult} back. Placing retries, with the current view, until a
 * member accepts or {@code operationTimeout} passes. When the member running a task leaves the
 * view (crash or departure), a task for any member is placed again on another one and a key-owner
 * task on the key's new primary: tasks run <em>at least once</em>, and a task whose member was cut
 * off rather than dead can run twice. A task pinned to one member fails instead.
 *
 * <p><b>Following a placement.</b> Every attempt id is unique within the caller's process, and
 * requests, results and cancellations carry that process's generation: a restarted caller, which
 * counts its ids from 1 again, never takes a result of its earlier process, and the members drop
 * the earlier process's tasks without touching the new one's. While it waits, the caller asks the
 * member every {@code callTimeout} after the attempts it placed there ({@link TaskStatus}); the
 * answer carries the results that are done. A member that no longer knows an attempt (restarted,
 * or dropped it) makes the caller place the task again, or fail a task pinned to that member with
 * an {@link UnknownOutcomeException}. So does a member that has not answered for
 * {@code operationTimeout} while it stays in the view (a broken link): the task may have run. The
 * caller thus never waits without end. A pinned task of a group ends this way each time it may have run:
 * its member left after accepting it, or an acceptance was lost on the way.
 *
 * <p><b>Map/reduce.</b> {@link #aggregate} sends one sub-task per available worker, covering the
 * partitions assigned to it, preferring the primary when available. Partitions that change
 * owner while being processed are retried; results are kept by partition id, the first one per
 * partition wins, and the partitions still missing are planned again on their current primaries
 * until every partition has exactly one result. A partition is thus never counted twice nor
 * skipped, even while members come and go.
 *
 * <p><b>Executor side.</b> Each task runs on its own thread (virtual by default), never on a transport thread;
 * at most {@code taskConcurrency} tasks run at once on a node, the others wait for a slot. Lite members may also host this service. A cancelled task is interrupted and sends no result; so is a task
 * whose caller left the view or restarted. A finished task's result is sent again, with growing
 * pauses, until the caller acknowledges it, leaves the view or restarts; meanwhile it is kept for
 * the caller to fetch.
 */
public final class ComputeService
        implements PaidCompute, BatchProgress.Source, DurableJobs, io.fginc.legio.MemberContext.Attachment {
    /** Long-lived services have dedicated threads. Completion means the service has actually exited. */
    record Service(CompletableFuture<byte[]> completion, Runnable interrupt) {}

    /** Where a task runs. */
    sealed interface Target {}

    /** Any advertised worker. successive tasks go to successive members. Rerun elsewhere if its member leaves. */
    record AnyMember() implements Target {}

    /**
     * This member only; the task fails if it leaves before answering. In a {@code group}, every failure
     * of a task that may have run is an {@link UnknownOutcomeException}: see {@link Job#fail}.
     */
    record OnMember(Member member, boolean group) implements Target {
        OnMember(Member member) {
            this(member, false);
        }
    }

    /** The primary of {@code key}'s partition; rerun on the new primary if its member leaves. */
    record KeyOwner(byte[] key) implements Target {}

    @Override
    public CompletableFuture<byte[]> submit(Member member, byte[] task, Context context) {
        return submit(member, task, context, payer());
    }

    @Override
    public CompletableFuture<byte[]> submit(Member member, byte[] task, Context context, String payer) {
        return submit(new OnMember(member), task, context, payer);
    }

    long generation(String uuid) {
        return membership.generation(uuid);
    }

    Duration operationTimeout() {
        return config.operationTimeout();
    }

    /** How long finished jobs stay registered; zero until their removal. */
    Duration jobRetention() {
        return config.options().get(io.fginc.legio.compute.api.ComputeOptions.JOB_RETENTION);
    }

    /** Whether this member is the primary of {@code partition}, perhaps not serving it yet. */
    boolean isPrimary(int partition) {
        return partitions.isPrimary(partition);
    }

    /** The keys of a partition of {@code map}, or {@code null} when this member does not serve it now. */
    java.util.List<byte[]> primaryKeys(String map, int partition) {
        var keys = new java.util.ArrayList<byte[]>();
        boolean served = data.versions(map, partition, entry -> {
            if (!entry.removed()) keys.add(entry.key());
        });
        return served ? keys : null;
    }

    private Jobs jobs;
    private volatile Journal journal;

    @Override
    public java.util.List<?> attach(io.fginc.legio.LegioNode member) {
        var context = io.fginc.legio.MemberContext.of(member);
        runTasksWith(new JavaTaskRuntime(member, context.serializer()));
        jobs = new Jobs(member, context, this);
        return java.util.List.of(jobs, new TaskExecutor(this, context, member::info));
    }

    @Override
    public void joined() {
        jobs.start();
    }

    @Override
    public void recordWith(Journal journal) {
        this.journal = java.util.Objects.requireNonNull(journal);
    }

    /// What keeps the decisions about durable batches, or null when this member cannot.
    Journal journal() {
        return journal;
    }

    @Override
    public io.fginc.legio.JobReceipt submit(
            String id,
            io.fginc.legio.JobDefinition definition,
            String submitter,
            boolean paused,
            DurableJobs.Execution execution) {
        return jobs.submit(id, definition, submitter, paused, Objects.requireNonNull(execution, "execution"));
    }

    @Override
    public List<Durable> durables(String id) {
        return jobs.durables(id);
    }

    @Override
    public io.fginc.legio.ClusterJobs.State state(String id) {
        return jobs.state(id);
    }

    @Override
    public io.fginc.legio.ClusterJobs.Status status(String id, String who) {
        return jobs.status(id, who);
    }

    @Override
    public boolean cancel(String id, String who) {
        return jobs.cancel(id, who);
    }

    @Override
    public boolean remove(String id, String who) {
        return jobs.remove(id, who);
    }

    private static final System.Logger LOG = System.getLogger(ComputeService.class.getName());

    private static final String NO_WORKER = "No compute worker in the cluster";

    /** Bytes a result takes in a {@link TaskStates} beyond its values, at most: ids, error text, part keys. */
    private static final long ENTRY_OVERHEAD = 16 * 1024;

    private final io.fginc.legio.engine.EngineHost.Settings config;
    private final Clock clock;
    private final Membership membership;
    private final PartitionService partitions;
    private final LocalPartitions data;
    private final Messenger messenger;
    private final ServiceScheduler scheduler;
    private final Slots slots;
    private final TaskMonitor monitor;
    private final BatchProgress batches;

    @Override
    public BatchProgress batches() {
        return batches;
    }

    private final AtomicLong calculations = new AtomicLong();
    private final AtomicLong ids = new AtomicLong();
    private final AtomicInteger spread = new AtomicInteger();
    /** Caller side: tasks placed on a member and not answered yet, by attempt id. */
    private final ConcurrentMap<Long, Attempt> inFlight = new ConcurrentHashMap<>();
    /** Executor side: tasks accepted here and not finished yet. */
    private final ConcurrentMap<RunKey, Run> runs = new ConcurrentHashMap<>();

    private final java.util.Set<CompletableFuture<?>> localCalls = ConcurrentHashMap.newKeySet();
    private volatile TaskRuntime runtime;
    /** Until it is set, every claim is held: nobody takes one over by mistake. */
    private volatile Predicate<String> claims = claim -> true;

    private volatile boolean running = true;
    private volatile ServiceScheduler.Cancellable watch;

    /**
     * @param clock     placement and map/reduce deadlines
     * @param scheduler runs the tasks and serves every wait
     */
    public ComputeService(
            io.fginc.legio.engine.EngineHost.Settings config,
            Clock clock,
            ServiceScheduler scheduler,
            Membership membership,
            PartitionService partitions,
            LocalPartitions data,
            Messenger messenger) {
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.data = data;
        this.messenger = messenger;
        this.slots = new Slots(config.taskConcurrency());
        this.monitor = new TaskMonitor(clock);
        this.batches = new BatchProgress(clock);
    }

    public void registerHandlers() {
        monitor.register(membership, messenger);
        messenger.register(TaskAnswer.TYPE);
        messenger.register(
                TaskRequest.TYPE, task -> handleRequest(task, task.caller().uuid()));
        messenger.register(PaidTask.TYPE, paid -> handleRequest(paid.task(), paid.payer()));
        messenger.register(TaskResult.TYPE, this::handleResult);
        messenger.register(TaskCancel.TYPE, this::handleCancel);
        messenger.register(TaskStates.TYPE);
        messenger.register(TaskStatus.TYPE, this::handleStatus);
        messenger.register(JobClaim.TYPE, asked -> new JobClaim(asked.claim(), claims.test(asked.claim())));
        watch = scheduler.repeat(config.probeInterval(), this::watchInFlight);
    }

    void runTasksWith(TaskRuntime runtime) {
        if (this.runtime != null) {
            throw new IllegalStateException("The task runtime is already set");
        }
        this.runtime = runtime;
    }

    void answerClaimsWith(Predicate<String> holds) {
        claims = holds;
    }

    boolean disowned(Member member, String claim) {
        try {
            return messenger.call(member, new JobClaim(claim, false)) instanceof JobClaim answer && !answer.held();
        } catch (IOException e) {
            return false; // unreachable: the membership tells whether it is lost
        }
    }

    /** Interrupts the tasks running here and fails the tasks this node waits for. */
    public void stop() {
        running = false;
        localCalls.forEach(call -> call.cancel(true));
        ServiceScheduler.Cancellable w = watch;
        if (w != null) {
            w.cancel();
        }
        runs.values().forEach(Run::cancel);
        runs.clear();
        for (Attempt a : List.copyOf(inFlight.values())) {
            if (inFlight.remove(a.id(), a)) {
                a.job().fail(new LegioException("Legio node is stopped"));
            }
        }
    }

    boolean hasFreeSlot(String payer) {
        synchronized (slots) {
            return slots.pool.available(payer);
        }
    }

    /** Whether the calling thread runs a task that has its slot now. */
    boolean holdsSlot() {
        return slots.heldByCaller();
    }

    /** Tasks that wait for a slot, resumed ones included. */
    int waitingTasks() {
        synchronized (slots) {
            return slots.pool.waitingTasks();
        }
    }

    /** Includes waiting tasks, services and results still due to their caller. */
    public boolean busy() {
        return (jobs != null && jobs.busy()) || !runs.isEmpty() || !inFlight.isEmpty() || !localCalls.isEmpty();
    }

    @Override
    public <T> CompletableFuture<T> local(java.util.concurrent.Callable<T> action) {
        var result = new CompletableFuture<T>();
        var run = new Run();
        localCalls.add(result);
        result.whenComplete((v, e) -> {
            if (result.isCancelled()) run.cancel();
        });
        if (!running || membership.inMaintenance()) {
            localCalls.remove(result);
            return CompletableFuture.failedFuture(new LegioException("Member unavailable"));
        }
        String payer = payer();
        slots.submit("local-compute", payer, lane(payer, null), () -> {
            try {
                if (!run.bind()) return;
                try {
                    T value = action.call();
                    run.unbind();
                    result.complete(value);
                } catch (Throwable failure) {
                    run.unbind();
                    result.completeExceptionally(failure);
                }
            } finally {
                localCalls.remove(result);
            }
        });
        return result;
    }

    // --- caller side --------------------------------------------------------------------------

    CompletableFuture<List<TaskActivity>> activity(Member member) {
        return monitor.read(member, membership, messenger);
    }

    @Override
    public String payer() {
        return slots.owner.isBound()
                ? slots.owner.get().payer
                : membership.self().uuid();
    }

    /// The queue a task waits in. The calls of [ClusterExecutor] each have their own context, although
    /// an application can send thousands of them: those one member pays for share a lane, or every call
    /// would count as much as a whole job. Other engines name jobs of many tasks, one lane each.
    static String lane(String payer, Context context) {
        return context == null || CALLS.contains(context.kind()) ? "calls:" + payer : context.job();
    }

    /// The kinds that [#calculation] gives.
    private static final Set<String> CALLS = Set.of("CALL", "KEY_OWNER", "BROADCAST", "AGGREGATE");

    private Context calculation(String kind) {
        var job = membership.self().uuid() + "/" + selfGeneration() + "/" + calculations.incrementAndGet();
        return new Context(job, kind, -1, 0);
    }

    CompletableFuture<byte[]> submit(Target target, byte[] task, String payer) {
        return submit(target, task, calculation(target instanceof KeyOwner ? "KEY_OWNER" : "CALL"), payer);
    }

    private CompletableFuture<byte[]> submit(Target target, byte[] task, Context context, String payer) {
        if (membership.inMaintenance())
            return CompletableFuture.failedFuture(new LegioException("Member in maintenance"));
        if (task.length > messenger.maxItemBytes()) {
            return CompletableFuture.failedFuture(tooLarge("A task", task.length));
        }
        Kind kind = target instanceof KeyOwner ? Kind.KEY_OWNER : Kind.CALL;
        byte[] key = target instanceof KeyOwner(byte[] k) ? k : null;
        Job<byte[]> job = new Job<>(target, kind, null, key, new int[0], task, TaskResult::value, context, payer);
        place(job);
        return job.future;
    }

    /** The members that run tasks, as this node sees them now. */
    List<Member> workers() {
        return membership.view().workers();
    }

    Map<Member, CompletableFuture<byte[]>> broadcast(byte[] task) {
        return submitToEach(workers(), false, task);
    }

    /** Runs the task once on each distinct member of the group, whatever becomes of the others. */
    Map<Member, CompletableFuture<byte[]>> submitToMembers(Collection<Member> group, byte[] task) {
        return submitToEach(new LinkedHashSet<>(group), true, task);
    }

    private Map<Member, CompletableFuture<byte[]>> submitToEach(
            Collection<Member> members, boolean group, byte[] task) {
        Map<Member, CompletableFuture<byte[]>> futures = new LinkedHashMap<>();
        var context = calculation("BROADCAST");
        for (Member m : members) {
            futures.put(m, submit(new OnMember(m, group), task, context, payer()));
        }
        return futures;
    }

    CompletableFuture<Map<Integer, byte[]>> aggregate(String map, byte[] function) {
        if (function.length > messenger.maxItemBytes()) {
            return CompletableFuture.failedFuture(tooLarge("A task", function.length));
        }
        CompletableFuture<Map<Integer, byte[]>> future = new CompletableFuture<>();
        String payer = payer();
        scheduler.execute("aggregate-" + map, () -> {
            try {
                aggregate(map, function, payer, future);
            } catch (RuntimeException e) {
                future.completeExceptionally(e);
            }
        });
        return future;
    }

    Map<Integer, byte[]> aggregateFromTask(String map, byte[] function)
            throws InterruptedException, ExecutionException {
        return await(aggregate(map, function));
    }

    @Override
    public <T> T await(CompletableFuture<T> future) throws InterruptedException, ExecutionException {
        // Every slot could be occupied by a task waiting for its own local sub-tasks.
        // Return this task's slot until it has actual work to do again.
        boolean yieldSlot = slots.heldByCaller();
        if (yieldSlot) slots.yield();
        try {
            return scheduler.await(future);
        } catch (InterruptedException interrupted) {
            // Before taking the slot back: the sub-tasks to stop may be the ones holding it.
            future.cancel(true);
            throw interrupted;
        } finally {
            if (yieldSlot) slots.reacquire();
        }
    }

    /// Gives the slot of the calling task back until the result is closed. Nothing happens elsewhere
    /// than in a task, or when it already gave its slot back. An interruption while the task waits for
    /// a slot again is left in the thread's interrupt status.
    Pause yieldSlot() {
        if (!slots.heldByCaller()) return () -> {};
        slots.yield();
        return () -> {
            try {
                slots.reacquire();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException impossible) {
                throw new IllegalStateException(impossible);
            }
        };
    }

    /// A wait during which the task holds no slot.
    interface Pause extends AutoCloseable {
        @Override
        void close();
    }

    /** Plans rounds of sub-tasks until every partition has one result; see the class comment. */
    private void aggregate(String map, byte[] function, String payer, CompletableFuture<Map<Integer, byte[]>> future) {
        var context = calculation("AGGREGATE");
        long iteration = 0;
        int count = partitions.partitionCount();
        Map<Integer, byte[]> results = new HashMap<>();
        List<Job<TaskResult>> round = new ArrayList<>();
        future.whenComplete((r, e) -> {
            synchronized (round) {
                round.forEach(job -> job.future.cancel(true));
            }
        });
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        while (!future.isDone()) {
            if (!running) {
                future.completeExceptionally(new LegioException("Legio node is stopped"));
                return;
            }
            Map<Member, List<Integer>> plan = new LinkedHashMap<>();
            var workers = membership.view().workers();
            for (int p = 0; p < count; p++) {
                Member primary = results.containsKey(p) || !membership.joined() ? null : partitions.primary(p);
                if (primary != null && !workers.isEmpty()) {
                    Member worker = workers.contains(primary) ? primary : workers.get(p % workers.size());
                    plan.computeIfAbsent(worker, m -> new ArrayList<>()).add(p);
                }
            }
            CompletableFuture<Void> roundDone = new CompletableFuture<>();
            AtomicInteger remaining = new AtomicInteger(plan.size());
            synchronized (round) {
                round.clear();
                if (future.isDone()) {
                    return;
                }
                var phase = new Context(context.job(), context.kind(), -1, ++iteration);
                for (Map.Entry<Member, List<Integer>> e : plan.entrySet()) {
                    int[] owned =
                            e.getValue().stream().mapToInt(Integer::intValue).toArray();
                    Job<TaskResult> job = new Job<>(
                            new OnMember(e.getKey()),
                            Kind.AGGREGATE,
                            map,
                            null,
                            owned,
                            function,
                            Function.identity(),
                            phase,
                            payer);
                    round.add(job);
                    job.future.whenComplete((r, x) -> {
                        if (x != null && unwrap(x) instanceof TaskFailure failure) {
                            roundDone.completeExceptionally(failure);
                        } else if (remaining.decrementAndGet() == 0) {
                            roundDone.complete(null);
                        }
                    });
                }
            }
            round.forEach(this::place);
            if (plan.isEmpty()) {
                roundDone.complete(null);
            }
            try {
                scheduler.await(roundDone);
            } catch (ExecutionException e) {
                future.completeExceptionally(e.getCause());
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                future.completeExceptionally(new LegioException("Interrupted", e));
                return;
            }
            int before = results.size();
            for (Job<TaskResult> job : round) {
                TaskResult r = job.future.isCompletedExceptionally() ? null : job.future.getNow(null);
                if (r != null) {
                    r.parts().forEach((p, value) -> {
                        if (!results.containsKey(p)) {
                            results.put(p, value);
                        }
                    });
                }
            }
            if (results.size() == count) {
                future.complete(results);
                return;
            }
            if (results.size() > before) {
                deadline = clock.nanos() + config.operationTimeout().toNanos();
            } else if (clock.nanos() > deadline) {
                future.completeExceptionally(new LegioException(
                        noOwnerMessage("Partitions " + missing(results, count) + " of map " + map + " got no result")));
                return;
            } else {
                sleep(50);
            }
        }
    }

    private static String missing(Map<Integer, byte[]> results, int count) {
        TreeSet<Integer> missing = new TreeSet<>();
        IntStream.range(0, count).filter(p -> !results.containsKey(p)).forEach(missing::add);
        return missing.size() > 10 ? missing.size() + " partitions" : missing.toString();
    }

    private String noOwnerMessage(String what) {
        return membership.joined() && membership.view().workers().isEmpty()
                ? NO_WORKER
                : what + " within " + config.operationTimeout();
    }

    /** Places the job from a virtual thread: the caller never waits on the network. */
    private void place(Job<?> job) {
        scheduler.execute("task-placement", () -> {
            try {
                placeNow(job);
            } catch (RuntimeException e) {
                job.fail(e);
            }
        });
    }

    private void placeNow(Job<?> job) {
        long deadline = clock.nanos() + config.operationTimeout().toNanos();
        String reason = "no member to run it";
        while (!job.future.isDone()) {
            if (!running) {
                job.fail(new LegioException("Legio node is stopped"));
                return;
            }
            Member target = membership.joined() ? job.target() : null;
            if (target != null) {
                Attempt attempt = new Attempt(
                        ids.incrementAndGet(), selfGeneration(), job, target, membership.generation(target.uuid()));
                job.current = attempt;
                inFlight.put(attempt.id(), attempt);
                TaskAnswer answer =
                        request(attempt, job.request(attempt.id(), attempt.generation(), membership.self()), job.payer);
                if (answer.accepted()) {
                    attempt.heard(clock.nanos());
                    // The member may have left, or the caller cancelled, while the request was on its way.
                    if (!membership.view().contains(target.uuid()) && inFlight.remove(attempt.id(), attempt)) {
                        lost(attempt);
                    } else if (job.future.isDone() && inFlight.remove(attempt.id(), attempt)) {
                        cancelRemote(attempt);
                    }
                    return;
                }
                inFlight.remove(attempt.id(), attempt);
                reason = answer.reason();
            }
            if (clock.nanos() > deadline) {
                job.fail(new LegioException(noOwnerMessage("No member accepted the task (" + reason + ")")));
                return;
            }
            sleep(50);
        }
    }

    private TaskAnswer request(Attempt attempt, TaskRequest request, String payer) {
        Job<?> job = attempt.job();
        boolean earlier = job.mayHaveRun;
        // Until a definite refusal: the member can leave, or this node stop, before the answer comes.
        job.mayHaveRun = true;
        if (isSelf(attempt.executor())) {
            TaskAnswer answer = handleRequest(request, payer);
            if (!answer.accepted()) job.mayHaveRun = earlier;
            return answer;
        }
        try {
            // Negotiate and send to the same process, even if the worker restarts between calls.
            var target = new ServiceDirectory.Target(
                    attempt.executor().uuid(), attempt.executorGeneration(), Compute.WORKER);
            boolean delegated =
                    !payer.equals(request.caller().uuid()) && messenger.eligible(target, Set.of(PayerCapability.PAYER));
            Message answer = messenger.call(target, delegated ? new PaidTask(payer, request) : request);
            if (!(answer instanceof TaskAnswer a)) return TaskAnswer.refused("unexpected answer " + answer);
            if (!a.accepted()) job.mayHaveRun = earlier;
            return a;
        } catch (IOException e) {
            if (neverServed(e)) job.mayHaveRun = earlier;
            return TaskAnswer.refused(String.valueOf(e.getMessage()));
        }
    }

    /** Whether the member certainly did not serve the request: never sent, or refused before its service saw it. */
    private static boolean neverServed(IOException e) {
        return e instanceof ConnectException
                || e instanceof MessageTooLarge
                || e.getCause() instanceof ServiceDirectory.Refused;
    }

    /** The member running {@code attempt} left the view. */
    private void lost(Attempt attempt) {
        lost(attempt, new LegioException("Member " + attempt.executor() + " left before the task finished"));
    }

    /** The task of {@code attempt} runs again elsewhere, or fails with {@code error} if pinned to its member. */
    private void lost(Attempt attempt, LegioException error) {
        Job<?> job = attempt.job();
        if (job.where instanceof OnMember) {
            job.fail(error);
        } else {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Member " + attempt.executor() + " left, the task runs again elsewhere");
            place(job);
        }
    }

    /** A result of an attempt of this process, not of an earlier one; acknowledged either way. */
    private Message handleResult(TaskResult result) {
        Attempt attempt = inFlight.get(result.id());
        if (attempt != null && attempt.generation() == result.generation() && inFlight.remove(result.id(), attempt)) {
            attempt.job().complete(result);
        }
        return new Ack();
    }

    /** Every probe interval: asks after the attempts no member has spoken of for {@code callTimeout}. */
    private void watchInFlight() {
        if (inFlight.isEmpty() || !running) {
            return;
        }
        long now = clock.nanos();
        long quiet = config.callTimeout().toNanos();
        // By member and by generation of this process: one question each.
        Map<Map.Entry<Member, Long>, List<Attempt>> due = new LinkedHashMap<>();
        for (Attempt a : inFlight.values()) {
            if (!isSelf(a.executor()) && a.due(now, quiet)) {
                due.computeIfAbsent(Map.entry(a.executor(), a.generation()), k -> new ArrayList<>())
                        .add(a);
            }
        }
        due.forEach((to, attempts) -> {
            attempts.forEach(Attempt::asking);
            scheduler.execute("task-status", () -> askAfter(to.getKey(), attempts));
        });
    }

    /** Asks {@code member} after {@code attempts}, all of this process, and acts on the answer. */
    private void askAfter(Member member, List<Attempt> attempts) {
        long asked = clock.nanos();
        long generation = attempts.getFirst().generation();
        try {
            long[] ids = attempts.stream().mapToLong(Attempt::id).toArray();
            Message answer =
                    messenger.call(member, new TaskStatus(membership.self().uuid(), generation, ids));
            if (!(answer instanceof TaskStates states) || states.entries().size() != attempts.size()) {
                throw new IOException("unexpected answer " + answer);
            }
            for (int i = 0; i < attempts.size(); i++) {
                Attempt a = attempts.get(i);
                TaskStates.Entry e = states.entries().get(i);
                switch (e.state()) {
                    case HELD -> a.heard(asked);
                    case DONE -> handleResult(e.result());
                    case UNKNOWN -> {
                        if (inFlight.remove(a.id(), a)) {
                            LOG.log(System.Logger.Level.DEBUG, () -> member + " no longer knows task " + a.id());
                            lost(
                                    a,
                                    new UnknownOutcomeException(
                                            "Member " + member
                                                    + " no longer knows the task (it restarted or dropped it)"
                                                    + " and its result never came: the task may have run",
                                            null));
                        }
                    }
                }
            }
        } catch (IOException e) {
            for (Attempt a : attempts) {
                // Only an attempt to reach it begun operationTimeout after its last answer gives up.
                if (asked - a.heard() > config.operationTimeout().toNanos() && inFlight.remove(a.id(), a)) {
                    cancelRemote(a);
                    lost(
                            a,
                            new UnknownOutcomeException(
                                    "Member " + member
                                            + " stays in the cluster but has not answered about the task for "
                                            + config.operationTimeout() + ": the task may have run",
                                    e));
                }
            }
        } finally {
            attempts.forEach(Attempt::answered);
        }
    }

    private void cancelRemote(Attempt attempt) {
        TaskCancel cancel = new TaskCancel(membership.self().uuid(), attempt.generation(), attempt.id());
        if (isSelf(attempt.executor())) {
            handleCancel(cancel);
        } else {
            messenger.send(attempt.executor(), cancel);
        }
    }

    // --- executor side ------------------------------------------------------------------------

    Service startService(byte[] task, Context context) {
        RunKey key = new RunKey(membership.self().uuid(), selfGeneration(), ids.incrementAndGet());
        Run run = new Run();
        CompletableFuture<byte[]> done = new CompletableFuture<>();
        runs.put(key, run);
        if (membership.inMaintenance()) {
            runs.remove(key, run);
            throw new LegioException("Member in maintenance");
        }
        scheduler.execute("service-" + key.id(), () -> {
            var execution = monitor.begin(context, key.caller(), key.generation(), key.id());
            Throwable failure = null;
            try {
                if (running && run.bind()) runtime.call(task);
                done.complete(null);
            } catch (Throwable e) {
                failure = e;
                done.completeExceptionally(new TaskFailure(e.toString(), null));
                if (e instanceof VirtualMachineError fatal) throw fatal;
            } finally {
                execution.finish(run.unbind(), failure, -1);
                runs.remove(key, run);
            }
        });
        return new Service(done, run::cancel);
    }

    private TaskAnswer handleRequest(TaskRequest request, String payer) {
        TaskRuntime rt = runtime;
        if (!running || rt == null) {
            return TaskAnswer.refused("node stopped");
        }
        if (!membership.supports(java.util.Set.of(Compute.WORKER))) return TaskAnswer.refused("not a compute worker");
        if (!fromMember(request.caller())) {
            // A member that has just joined may not be in this view yet: it retries, so no warning.
            LOG.log(
                    System.Logger.Level.DEBUG,
                    "Refused a task from " + request.caller() + ": not a member of the cluster view");
            return TaskAnswer.refused("not a member");
        }
        if (request.generation() < membership.generation(request.caller().uuid())) {
            return TaskAnswer.refused("sent by an earlier process of the caller");
        }
        if (request.kind() == Kind.KEY_OWNER && !partitions.isPrimary(partitions.partitionOf(request.key()))) {
            return TaskAnswer.refused("not the key's owner");
        }
        RunKey key = new RunKey(request.caller().uuid(), request.generation(), request.id());
        Run run = new Run();
        if (runs.putIfAbsent(key, run) != null) {
            return TaskAnswer.ACCEPTED;
        }
        if (membership.inMaintenance()) {
            runs.remove(key, run);
            return TaskAnswer.refused("member in maintenance");
        }
        // Like the caller, the payer is what the request says: see fromMember.
        slots.submit(
                "task-" + request.id(), payer, lane(payer, request.context()), () -> execute(key, run, request, rt));
        return TaskAnswer.ACCEPTED;
    }

    /**
     * Whether {@code caller} is this node or a member of its view, with the address the view knows:
     * a host that is not a member cannot have tasks run here. The caller is what the request says;
     * only a cluster secret or TLS proves who opened the connection.
     */
    private boolean fromMember(Member caller) {
        return caller.uuid().equals(membership.self().uuid())
                || membership.view().members().contains(caller);
    }

    private void execute(RunKey key, Run run, TaskRequest request, TaskRuntime rt) {
        if (!run.bind()) {
            return;
        }
        var context = request.context() != null
                ? request.context()
                : new Context(
                        key.caller() + "/" + key.generation() + "/" + key.id(),
                        request.kind().name(),
                        -1,
                        1);
        var execution = monitor.begin(context, key.caller(), key.generation(), key.id());
        TaskResult result;
        Throwable failure = null;
        long id = request.id();
        long generation = request.generation();
        try {
            result = switch (request.kind()) {
                case CALL, KEY_OWNER -> TaskResult.success(id, generation, rt.call(request.payload()), Map.of());
                case AGGREGATE -> TaskResult.success(id, generation, null, runPartitions(request, rt));
            };
        } catch (Throwable e) {
            failure = e;
            result = TaskResult.failure(id, generation, rt.encodeError(e), e.toString());
            if (e instanceof VirtualMachineError fatal) {
                execution.finish(run.unbind(), failure, -1);
                finish(key, run, request.caller(), result);
                throw fatal;
            }
        }
        execution.finish(run.unbind(), failure, result.size());
        finish(key, run, request.caller(), result);
    }

    /** Keeps the result with its run and sends it from another thread: the slot is free meanwhile. */
    private void finish(RunKey key, Run run, Member caller, TaskResult result) {
        if (running && run.finish(result) && runs.get(key) == run) {
            scheduler.execute("task-result-" + key.id(), () -> deliver(key, run, caller));
        } else {
            runs.remove(key, run);
        }
    }

    /** Results of partitions with the same primary before and after computing them. */
    private Map<Integer, byte[]> runPartitions(TaskRequest request, TaskRuntime rt) throws Exception {
        TaskRuntime.PartitionFunction function = rt.partitionFunction(request.payload());
        Map<Integer, byte[]> parts = new LinkedHashMap<>();
        for (int p : request.partitions()) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            Member owner = partitions.primary(p);
            if (owner == null) continue;
            List<KeyValue> entries = data.entries(request.map(), p);
            if (entries == null) {
                continue;
            }
            byte[] value = function.apply(entries);
            if (owner.equals(partitions.primary(p))) {
                parts.put(p, value);
            }
        }
        return parts;
    }

    /**
     * Sends a result to its caller until it acknowledges it, with pauses growing from 100 ms to
     * {@code callTimeout}, while the run is kept: the caller is in the view, the same process, and
     * has not cancelled it. A result larger than a message carries is replaced by a failure that
     * says so. The run, and its result, go once delivered.
     */
    private void deliver(RunKey key, Run run, Member caller) {
        if (isSelf(caller)) {
            runs.remove(key, run);
            handleResult(run.result());
            return;
        }
        long pause = 100;
        try {
            while (running && runs.get(key) == run) {
                var view = membership.view();
                if (!view.contains(key.caller()) || membership.generation(key.caller()) > key.generation()) {
                    runs.remove(key, run);
                    return;
                }
                TaskResult result = run.result();
                try {
                    var endpoint =
                            view.workers().contains(caller) ? io.fginc.legio.ClusterExecutor.SERVICE : Compute.RESULTS;
                    messenger.call(caller, result, endpoint);
                    runs.remove(key, run);
                    return;
                } catch (MessageTooLarge e) {
                    run.replace(TaskResult.failure(
                            result.id(),
                            result.generation(),
                            null,
                            tooLarge("The result of a task", result.size()).getMessage()));
                } catch (IOException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Result of task " + key.id() + " not delivered to " + caller + " yet: "
                                    + e.getClass().getSimpleName());
                    sleep(pause);
                    pause = Math.min(
                            pause * 2, Math.max(100, config.callTimeout().toMillis()));
                }
            }
        } catch (LegioException interrupted) {
            runs.remove(key, run);
        }
    }

    /** What this node holds of the tasks a caller asks after; results that fit go with the answer. */
    private Message handleStatus(TaskStatus status) {
        long room = messenger.maxItemBytes();
        List<TaskStates.Entry> entries = new ArrayList<>(status.ids().length);
        for (long id : status.ids()) {
            Run run = runs.get(new RunKey(status.caller(), status.generation(), id));
            TaskResult result = run == null ? null : run.result();
            if (run == null) {
                entries.add(new TaskStates.Entry(id, TaskState.UNKNOWN, null));
            } else if (result != null && result.size() + ENTRY_OVERHEAD <= room) {
                room -= result.size() + ENTRY_OVERHEAD;
                entries.add(new TaskStates.Entry(id, TaskState.DONE, result));
            } else {
                entries.add(new TaskStates.Entry(id, TaskState.HELD, null));
            }
        }
        return new TaskStates(entries);
    }

    private LegioException tooLarge(String what, long bytes) {
        return new LegioException(what + " of " + bytes + " bytes is larger than one message between members"
                + " carries, " + messenger.maxItemBytes() + " bytes (maxMessageBytes, LEGIO_MAX_MESSAGE_BYTES)");
    }

    private Message handleCancel(TaskCancel cancel) {
        Run run = runs.remove(new RunKey(cancel.caller(), cancel.generation(), cancel.id()));
        if (run != null) {
            run.cancel();
        }
        return new Ack();
    }

    // --- membership events --------------------------------------------------------------------

    /** Places again the tasks whose member left, stops the tasks whose caller left. */
    public void viewChanged() {
        if (inFlight.isEmpty() && runs.isEmpty()) {
            return;
        }
        scheduler.execute("compute-view", () -> {
            ClusterView current = membership.view();
            for (Attempt a : List.copyOf(inFlight.values())) {
                if (!current.contains(a.executor().uuid()) && inFlight.remove(a.id(), a)) {
                    lost(a);
                }
            }
            runs.forEach((key, run) -> {
                if (!current.contains(key.caller()) && runs.remove(key, run)) {
                    run.cancel();
                }
            });
        });
    }

    /**
     * The restarted member's earlier process ran tasks that are gone: places them again, stops those
     * it called. Attempts placed on, and tasks called by, its new process stay.
     */
    public void memberRestarted(Member member) {
        if (inFlight.isEmpty() && runs.isEmpty()) {
            return;
        }
        String uuid = member.uuid();
        scheduler.execute("compute-restart", () -> {
            long generation = membership.generation(uuid);
            for (Attempt a : List.copyOf(inFlight.values())) {
                if (a.executor().uuid().equals(uuid)
                        && a.executorGeneration() < generation
                        && inFlight.remove(a.id(), a)) {
                    lost(a);
                }
            }
            runs.forEach((key, run) -> {
                if (key.caller().equals(uuid) && key.generation() < generation && runs.remove(key, run)) {
                    run.cancel();
                }
            });
        });
    }

    // --- helpers ------------------------------------------------------------------------------

    private boolean isSelf(Member m) {
        return m.uuid().equals(membership.self().uuid());
    }

    /** The generation of this node's process, as the other members know it. */
    private long selfGeneration() {
        return membership.generation(membership.self().uuid());
    }

    private static Throwable unwrap(Throwable e) {
        return e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
    }

    private void sleep(long millis) {
        try {
            scheduler.sleep(Duration.ofMillis(millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", e);
        }
    }

    /**
     * One placement of a job on a member: {@code generation} is this process's, {@code
     * executorGeneration} the member's when placed. {@code heard} is when the member last spoke of
     * it (accepted it, or answered that it holds it).
     */
    private static final class Attempt {
        private final long id;
        private final long generation;
        private final Job<?> job;
        private final Member executor;
        private final long executorGeneration;
        private volatile long heard;
        private volatile boolean accepted;
        private volatile boolean asking;

        Attempt(long id, long generation, Job<?> job, Member executor, long executorGeneration) {
            this.id = id;
            this.generation = generation;
            this.job = job;
            this.executor = executor;
            this.executorGeneration = executorGeneration;
        }

        long id() {
            return id;
        }

        long generation() {
            return generation;
        }

        Job<?> job() {
            return job;
        }

        Member executor() {
            return executor;
        }

        long executorGeneration() {
            return executorGeneration;
        }

        long heard() {
            return heard;
        }

        void heard(long nanos) {
            heard = nanos;
            accepted = true;
        }

        /** Accepted, not being asked after, and nothing heard of it for {@code quiet} nanoseconds. */
        boolean due(long now, long quiet) {
            return accepted && !asking && now - heard >= quiet;
        }

        void asking() {
            asking = true;
        }

        void answered() {
            asking = false;
        }
    }

    /** A task as its caller follows it, across placements. */
    private final class Job<T> {
        final Context context;
        final AtomicLong placements = new AtomicLong();
        final Target where;
        final Kind kind;
        final String map;
        final byte[] key;
        final int[] partitions;
        final byte[] payload;
        final Function<TaskResult, T> extract;
        final String payer;
        final CompletableFuture<T> future = new CompletableFuture<>();
        volatile Attempt current;
        /** Whether a member accepted an attempt, or may have: its answer is awaited or was lost. */
        volatile boolean mayHaveRun;

        Job(
                Target where,
                Kind kind,
                String map,
                byte[] key,
                int[] partitions,
                byte[] payload,
                Function<TaskResult, T> extract,
                Context context,
                String payer) {
            this.context = context;
            this.payer = payer;
            this.where = where;
            this.kind = kind;
            this.map = map;
            this.key = key;
            this.partitions = partitions;
            this.payload = payload;
            this.extract = extract;
            // Cancelled, timed out or completed by the user: stop the task where it runs.
            future.whenComplete((r, e) -> {
                Attempt a = current;
                if (a != null && inFlight.remove(a.id(), a)) {
                    cancelRemote(a);
                }
            });
        }

        /** The member to place the job on now; {@code null} when there is none yet. */
        Member target() {
            ClusterView view = membership.view();
            return switch (where) {
                case AnyMember any -> {
                    List<Member> members = view.workers();
                    yield members.isEmpty()
                            ? null
                            : members.get(Math.floorMod(spread.getAndIncrement(), members.size()));
                }
                case OnMember pinned -> {
                    Member m = pinned.member();
                    if (view.maintenance().contains(m.uuid())) throw new LegioException("Member in maintenance");
                    if (!view.contains(m.uuid())) {
                        throw new LegioException("Member " + m + " is not in the cluster");
                    }
                    if (!view.workers().contains(m)) {
                        throw new LegioException("Member " + m + " is not a compute worker");
                    }
                    yield m;
                }
                case KeyOwner(byte[] k) -> {
                    // A primary can lose its worker announcement before ownership moves.
                    // Let placeNow recheck the primary within the existing placement deadline.
                    var owners = ComputeService.this.partitions;
                    Member primary = owners.primary(owners.partitionOf(k));
                    yield primary != null && view.workers().contains(primary) ? primary : null;
                }
            };
        }

        TaskRequest request(long id, long generation, Member caller) {
            Context placement = context.attempt() != 0 || context.kind().equals("DATASET")
                    ? context
                    : new Context(context.job(), context.kind(), context.stage(), placements.incrementAndGet());
            return new TaskRequest(id, generation, caller, kind, map, key, partitions, payload, placement);
        }

        void complete(TaskResult result) {
            if (result.failed()) {
                future.completeExceptionally(new TaskFailure(result.error(), result.value()));
            } else {
                future.complete(extract.apply(result));
            }
        }

        /** Ends the job without a result. A task of a group says when it may have run all the same. */
        void fail(Throwable error) {
            boolean uncertain = mayHaveRun
                    && where instanceof OnMember pinned
                    && pinned.group()
                    && !(error instanceof UnknownOutcomeException);
            future.completeExceptionally(
                    uncertain
                            ? new UnknownOutcomeException(error.getMessage() + ": the task may have run", error)
                            : error);
        }
    }

    /** A task accepted on this node, identified by its caller, the caller's process and attempt id. */
    private record RunKey(String caller, long generation, long id) {}

    /** A task accepted on this node: waiting for a slot, running, cancelled, or done with its result. */
    private static final class Run {
        private Thread thread;
        private boolean cancelled;
        private TaskResult result;

        /** Keeps the task's result; false when it was cancelled meanwhile. */
        synchronized boolean finish(TaskResult outcome) {
            result = outcome;
            return !cancelled;
        }

        synchronized void replace(TaskResult outcome) {
            result = outcome;
        }

        /** The result once the task is done, else {@code null}. */
        synchronized TaskResult result() {
            return result;
        }

        /** Called by the task's thread when it starts; false: cancelled meanwhile, do not run. */
        synchronized boolean bind() {
            thread = Thread.currentThread();
            return !cancelled;
        }

        /** The task's code has returned: a later cancellation must not interrupt the thread. */
        synchronized boolean unbind() {
            thread = null;
            Thread.interrupted();
            return cancelled;
        }

        synchronized void cancel() {
            cancelled = true;
            if (thread != null) {
                thread.interrupt();
            }
        }
    }

    /**
     * At most {@code limit} tasks running at once; the others wait in the {@linkplain #lane lane} of
     * their job or payer, without holding a thread. Each task starts on its own scheduler thread.
     */
    private final class Slots {
        /** A task that has a slot: its thread, who pays for it, and the lane it was granted to. */
        private static final class Owner {
            final Thread thread = Thread.currentThread();
            final String payer;
            final String lane;
            /** False while the task waits without its slot. Only its thread reads and writes it. */
            boolean holds = true;

            Owner(String payer, String lane) {
                this.payer = payer;
                this.lane = lane;
            }
        }

        private final ApplicationSlots pool;
        private final ScopedValue<Owner> owner = ScopedValue.newInstance();

        Slots(int limit) {
            pool = new ApplicationSlots(limit, config.options().get(ComputeScheduling.POLICY));
        }

        boolean heldByCaller() {
            return owner.isBound() && owner.get().thread == Thread.currentThread() && owner.get().holds;
        }

        void submit(String name, String payer, String lane, Runnable task) {
            acquire(payer, lane, () -> scheduler.executeCompute(name, () -> run(payer, lane, task)));
        }

        private void run(String payer, String lane, Runnable task) {
            try {
                ScopedValue.where(owner, new Owner(payer, lane)).run(task);
            } finally {
                release(payer);
            }
        }

        private void acquire(String payer, String lane, Runnable granted) {
            Runnable next;
            synchronized (this) {
                next = pool.acquire(payer, lane, granted);
            }
            if (next != null) next.run();
        }

        /** Only when {@link #heldByCaller()}. Pair it with {@link #reacquire()}. */
        void yield() {
            owner.get().holds = false;
            release(owner.get().payer);
        }

        private void release(String payer) {
            Runnable next;
            synchronized (this) {
                next = pool.release(payer);
            }
            if (next != null) next.run();
        }

        /**
         * Waits in the task's own lane. Even a cancelled task must own its slot again before unwinding
         * through submit's finally.
         */
        void reacquire() throws InterruptedException, ExecutionException {
            var resumed = new CompletableFuture<Void>();
            acquire(owner.get().payer, owner.get().lane, () -> resumed.complete(null));
            boolean interrupted = false;
            while (!resumed.isDone()) {
                try {
                    scheduler.await(resumed);
                } catch (InterruptedException cancelled) {
                    interrupted = true;
                }
            }
            owner.get().holds = true;
            if (Thread.interrupted() || interrupted) throw new InterruptedException();
        }
    }
}
