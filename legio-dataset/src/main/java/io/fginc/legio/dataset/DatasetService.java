package io.fginc.legio.dataset;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.protocol.Ack;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.compute.protocol.PaidCompute;
import io.fginc.legio.dataset.DatasetMessages.Blocks;
import io.fginc.legio.dataset.DatasetMessages.FetchBlocks;
import io.fginc.legio.dataset.DatasetMessages.ReleaseJob;
import io.fginc.legio.dataset.DatasetMessages.ReleaseOutput;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.DatasetEngine;
import io.fginc.legio.dataset.api.DatasetOptions;
import io.fginc.legio.dataset.api.DatasetRuntime;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.BroadcastInput;
import io.fginc.legio.dataset.api.JobPlan.MapInput;
import io.fginc.legio.dataset.api.JobPlan.Partitioning;
import io.fginc.legio.dataset.api.JobPlan.ResultOutput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.SliceInput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.EngineHost.ClusterView;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.engine.EngineHost.LocalPartitions;
import io.fginc.legio.engine.EngineHost.Maps;
import io.fginc.legio.engine.EngineHost.Membership;
import io.fginc.legio.engine.EngineHost.PartitionService;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * The dataset engine of a node: runs jobs it coordinates, runs the tasks other coordinators send
 * here, keeps this member's shuffle outputs and serves them, and takes over the jobs whose
 * coordinator is gone.
 *
 * <p><b>Jobs.</b> {@link #run} coordinates a job from this member ({@link JobCoordinator}). Its state
 * lives in the map {@link #JOBS}, under the job's id, its plan in {@link #PLANS}, the parts of its
 * result in chunks ({@link ResultStore}). Every second, each data member looks at the
 * jobs it is primary for: a running job whose owner left the view, or whose lease ran out, is
 * claimed by compare-and-set and resumed from what it records; finished jobs nobody collected
 * are removed after {@link #RETAIN}.
 *
 * <p>Explicitly recoverable jobs use {@link RecoverableJobs} for ownership, progress and
 * discovery on all eligible members. Only their immutable plan and result chunks use the maps.
 *
 * <p><b>Tasks.</b> A coordinator sends a {@link TaskSpec} as a compute task to the member it chose;
 * the compute layer runs it there and hands the description back to {@link #execute}. Each
 * partition reads its inputs (map entries on their primary, slices, shuffle blocks fetched from
 * the members that keep them), runs the stage's pipeline through the {@link DatasetRuntime}, and
 * writes a map output into the {@link ShuffleStore} or its part of the result into the
 * {@link ResultStore}.
 *
 * <p><b>Shuffle outputs</b> stay in the {@link ShuffleStore} (on the heap, or on disk past its
 * budget) until their job ends ({@link ReleaseJob}), or until a periodic sweep finds that their job
 * is no longer running. An output the store cannot read any more counts as lost: the reducer
 * reports a failed fetch and the coordinator computes it again.
 *
 * <p><b>Broadcasts.</b> A shuffle that a stage reads whole ({@link JobPlan.BroadcastInput}) is fetched once by each
 * member that runs tasks of that stage, and kept on its heap for them ({@link BroadcastTables}), as long as its
 * outputs are.
 */
public final class DatasetService implements DatasetEngine {
    @Override
    public java.util.List<?> attach(io.fginc.legio.LegioNode member) {
        var views = new java.util.ArrayList<Object>(DatasetEngine.super.attach(member));
        views.add(new BatchAdapter(member));
        return views;
    }

    private static final System.Logger LOG = System.getLogger(DatasetService.class.getName());

    /** The map that holds the state of every job, by job id. */
    public static final String JOBS = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "jobs";

    /** The map that holds the plan of every job, by job id: written once, when the job starts. */
    public static final String PLANS = io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix() + "plans";

    /** Pause before writing a job's state again after an unknown outcome. */
    private static final Duration RETRY = Duration.ofMillis(100);
    /** A map partition's entries by key bytes: keys are unique, so every copy gives one order. */
    private static final Comparator<KeyValue> KEY_ORDER = (a, b) -> Arrays.compareUnsigned(a.key(), b.key());

    /** How long a coordinator's claim on a job lasts without renewal. */
    static final Duration LEASE = Duration.ofSeconds(10);

    /** How long a finished job's state waits for its submitter before it is removed. */
    static final Duration RETAIN = Duration.ofMinutes(10);

    private final io.fginc.legio.engine.EngineHost.Settings config;
    private final Clock clock;
    private final ServiceScheduler scheduler;
    private final Membership membership;
    private final PartitionService partitions;
    private final LocalPartitions local;
    private final Maps maps;
    private final RecoverableJobs recovery;
    private final PaidCompute compute;
    private final Messenger messenger;
    private final ShuffleStore store;
    private final TaskPlacement placement;
    private final LongSupplier random;
    private final Serializer jobsFormat;
    private final ResultStore results;
    private final BroadcastTables broadcasts;
    private final ConcurrentMap<String, JobCoordinator> coordinators = new ConcurrentHashMap<>();
    private final AtomicLong partitionsComputed = new AtomicLong();
    private final AtomicLong bytesWritten = new AtomicLong();
    private final AtomicLong bytesReadLocally = new AtomicLong();
    private final AtomicLong bytesReadRemotely = new AtomicLong();
    private final AtomicLong speculativeTasks = new AtomicLong();
    private final AtomicLong speculativeWins = new AtomicLong();
    private final AtomicLong adaptedStages = new AtomicLong();
    private final AtomicLong coalescedPartitions = new AtomicLong();
    private final AtomicLong splitPartitions = new AtomicLong();

    private volatile DatasetRuntime runtime;
    private volatile boolean running = true;

    /**
     * @param maps   holds the job states; the cluster's maps without client-side encryption
     * @param random identifiers of coordinator runs and task attempts
     */
    public DatasetService(
            io.fginc.legio.engine.EngineHost.Settings config,
            Clock clock,
            ServiceScheduler scheduler,
            Membership membership,
            PartitionService partitions,
            LocalPartitions local,
            Maps maps,
            java.util.Optional<EngineHost.Registry> registry,
            PaidCompute compute,
            Messenger messenger,
            ShuffleStore store,
            TaskPlacement placement,
            LongSupplier random,
            Serializer jobsFormat) {
        this.jobsFormat = jobsFormat;
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.partitions = partitions;
        this.local = local;
        this.maps = maps;
        this.compute = compute;
        this.messenger = messenger;
        this.store = store;
        this.placement = placement;
        this.random = random;
        this.results = new ResultStore(maps, jobsFormat);
        this.recovery = registry.map(r -> new RecoverableJobs(this, r, maps, jobsFormat, coordinators))
                .orElse(null);
        this.broadcasts = new BroadcastTables(scheduler);
    }

    public void registerHandlers() {
        messenger.register(Blocks.TYPE);
        messenger.register(FetchBlocks.TYPE, this::handleFetch);
        messenger.register(ReleaseJob.TYPE, this::handleRelease);
        messenger.register(ReleaseOutput.TYPE, this::handleReleaseOutput);
    }

    public boolean busy() {
        return !coordinators.isEmpty();
    }

    /** Starts looking for jobs to take over and shuffle outputs to drop. */
    public void start() {
        if (recovery != null) recovery.start();
        scheduler.repeat(Duration.ofSeconds(1), () -> scheduler.execute("dataset-jobs", this::scanJobs));
        scheduler.repeat(Duration.ofSeconds(10), () -> scheduler.execute("dataset-sweep", this::sweepOutputs));
        scheduler.repeat(Duration.ofSeconds(10), () -> scheduler.execute("dataset-results", this::sweepResults));
    }

    /** Stops coordinating: the jobs this node coordinated are taken over by the others. */
    public void stop() {
        running = false;
        if (recovery != null) recovery.stop();
        coordinators.values().forEach(JobCoordinator::stop);
        coordinators.clear();
        broadcasts.clear();
    }

    @Override
    public void runWith(DatasetRuntime runtime) {
        if (this.runtime != null) {
            throw new IllegalStateException("The dataset runtime is already set");
        }
        this.runtime = runtime;
    }

    /// Discard a partial partition when its owner changes. A direct count writes no job state.
    @Override
    public CompletableFuture<Long> count(String map) {
        if (map.isBlank()
                || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX)
                || config.encrypted().test(map))
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported source map"));
        long start = clock.nanos();
        long budget = config.operationTimeout().toNanos();
        return compute.local(() -> {
            long total = 0;
            for (int p = 0; p < partitions.partitionCount(); ) {
                checkCount(start, budget);
                long[] size = {0};
                if (local.scan(map, p, page -> {
                    checkCount(start, budget);
                    size[0] += page.size();
                })) {
                    total += size[0];
                    p++;
                } else scheduler.sleep(RETRY);
            }
            return total;
        });
    }

    private void checkCount(long start, long budget) {
        if (!running || Thread.currentThread().isInterrupted()) throw new LegioException("Count interrupted");
        if (clock.nanos() - start >= budget) throw new LegioException("Map count timed out");
    }

    // --- coordinating -------------------------------------------------------------------------

    List<Member> workers(Stage stage) {
        return membership.workers(stage.requirements());
    }

    private static List<String> contracts(Set<Capability> required) {
        return required.stream().map(c -> c.name() + "@" + c.version()).sorted().toList();
    }

    @Override
    public void requireLocal(Set<Capability> required) {
        if (!running || !membership.supports(required)) {
            throw new LegioException("Local Dataset executor unavailable, required " + contracts(required));
        }
    }

    @Override
    public void validate(JobPlan plan) {
        // Many stages may use exactly the same runtime without additional connectors.
        Set<Set<Capability>> checked = new HashSet<>();
        for (Stage stage : plan.stages()) {
            for (var input : stage.inputs()) {
                if (input instanceof MapInput(String name)
                        && (config.encrypted().test(name)
                                || name.startsWith(LegioConfig.RESERVED_MAP_PREFIX)
                                        && !name.startsWith(io.fginc.legio.dataset.api.Datasets.SERVICE.controlPrefix()
                                                + "cache."))) {
                    throw new LegioException("Unsupported Dataset source map");
                }
            }
            if (checked.add(stage.requirements()) && workers(stage).isEmpty()) {
                throw new LegioException("No Dataset executor for stage " + stage.id() + " requiring "
                        + contracts(stage.requirements()));
            }
        }
    }

    @Override
    public CompletableFuture<JobResult> recoverable(String id, JobPlan plan) {
        return recovery(id).submit(id, plan);
    }

    RecoverableJobs recovery(String id) {
        if (!running || membership.inMaintenance()) throw new LegioException("Dataset coordinator unavailable");
        if (recovery == null) throw new LegioException("Recoverable jobs require fixed CP voters (cpVoters)");
        if (!RecoverableJobs.managed(id)) throw new IllegalArgumentException("Expected a recovery ID");
        return recovery;
    }

    @Override
    public CompletableFuture<JobResult> run(String id, JobPlan plan, Predicate<Record> visitor) {
        if (!running) {
            return CompletableFuture.failedFuture(new LegioException("Legio node is stopped"));
        }
        if (RecoverableJobs.managed(id)) throw new IllegalArgumentException("Reserved recovery ID");
        validate(plan);
        JobCoordinator coordinator = new JobCoordinator(this, id, plan, visitor);
        if (coordinators.putIfAbsent(id, coordinator) != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Job " + id + " already runs here"));
        }
        if (membership.inMaintenance()) {
            coordinators.remove(id, coordinator);
            return CompletableFuture.failedFuture(new LegioException("Member in maintenance"));
        }
        coordinate(id, coordinator, coordinator::submit);
        return coordinator.future();
    }

    /**
     * Runs {@code work}, all that {@code coordinator} does for its job. Its place is kept until then, not only until
     * its future ends: a job cancelled still reads as running in the cluster until its coordinator removes it, and
     * {@link #scanJobs} would start it again.
     */
    private void coordinate(String id, JobCoordinator coordinator, Runnable work) {
        scheduler.execute("dataset-job-" + id, () -> {
            try {
                work.run();
            } finally {
                coordinators.remove(id, coordinator);
            }
        });
    }

    /** Claims the running jobs this member is primary for whose coordinator is gone; drops old finished ones. */
    void scanJobs() {
        if (!running || membership.inMaintenance()) {
            return;
        }
        try {
            for (byte[] key : maps.localKeys(JOBS)) {
                String id = (String) jobsFormat.fromBytes(key);
                if (!coordinators.containsKey(id)) {
                    inspect(id);
                }
            }
        } catch (RuntimeException e) {
            if (running) {
                LOG.log(System.Logger.Level.WARNING, "Dataset job scan failed", e);
            }
        }
    }

    private void inspect(String id) {
        byte[] bytes = readState(id);
        if (bytes == null) {
            return;
        }
        JobState state = JobState.decode(bytes);
        long now = clock.millis();
        if (state.status() != JobState.Status.RUNNING) {
            if (now - state.updated() > RETAIN.toMillis()) {
                removeState(id, bytes);
            }
            return;
        }
        boolean mine = state.owner().equals(membership.self().uuid());
        boolean gone = !membership.view().contains(state.owner());
        if (mine || gone || now > state.leaseUntil()) {
            JobPlan plan = readPlan(id);
            if (plan == null) {
                return; // written just before the state: not readable yet, or the job is going
            }
            JobCoordinator coordinator = new JobCoordinator(this, id, plan, state, bytes);
            if (coordinators.putIfAbsent(id, coordinator) == null) {
                if (membership.inMaintenance()) {
                    coordinators.remove(id, coordinator);
                    return;
                }
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Taking over dataset job " + id + " from " + state.owner()
                                + (gone ? " (left the cluster)" : " (lease expired)"));
                coordinate(id, coordinator, coordinator::takeOver);
            }
        }
    }

    // --- job states in the cluster ------------------------------------------------------------

    byte[] key(String id) {
        return jobsFormat.toBytes(id);
    }

    /** The plan of job {@code id}; {@code null} when there is none. */
    JobPlan readPlan(String id) {
        if (RecoverableJobs.managed(id)) return recovery == null ? null : recovery.plan(id);
        byte[] value = maps.get(PLANS, key(id));
        return value == null ? null : JobPlan.decode((byte[]) jobsFormat.fromBytes(value));
    }

    /**
     * Writes the plan of the new job {@code id}, before its state, once: the state never carries it.
     * False when another job has this id. A write whose outcome is unknown is read back, and tried
     * again while nothing is there.
     */
    boolean createPlan(String id, JobPlan plan) throws InterruptedException {
        byte[] bytes = plan.encode();
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (maps.putIfAbsent(PLANS, key(id), jobsFormat.toBytes(bytes))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            byte[] value = maps.get(PLANS, key(id));
            if (value != null) {
                return Arrays.equals((byte[]) jobsFormat.fromBytes(value), bytes);
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write dataset job " + id);
            }
            scheduler.sleep(RETRY);
        }
    }

    /** The result chunks of the jobs. */
    ResultStore results() {
        return results;
    }

    /** The current state of job {@code id}, serialized; {@code null} when there is none. */
    byte[] readState(String id) {
        if (RecoverableJobs.managed(id)) return recovery == null ? null : recovery.state(id);
        byte[] value = maps.get(JOBS, key(id));
        return value == null ? null : (byte[]) jobsFormat.fromBytes(value);
    }

    /**
     * Creates the state of a new job; false when a job with this id exists. A write whose outcome
     * is unknown (its primary crashed) is read back, and tried again while nothing is there.
     */
    boolean createState(String id, byte[] state) throws InterruptedException {
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (maps.putIfAbsent(JOBS, key(id), jobsFormat.toBytes(state))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            // A put retried after a lost answer finds its own state: it was written.
            byte[] current = readState(id);
            if (current != null) {
                return Arrays.equals(current, state);
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write dataset job " + id);
            }
            scheduler.sleep(RETRY);
        }
    }

    /**
     * Replaces {@code expected} by {@code next}; false when the state is no longer {@code expected}
     * (another member took the job over, or the submitter dropped it). A write whose outcome is
     * unknown is read back: done when {@code next} is there, tried again while {@code expected} is.
     */
    boolean replaceState(String id, byte[] expected, byte[] next) throws InterruptedException {
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (maps.replace(JOBS, key(id), jobsFormat.toBytes(expected), jobsFormat.toBytes(next))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            // A lost answer to a replace that was applied reads as a conflict: look at what is there.
            byte[] current = readState(id);
            if (Arrays.equals(current, next)) {
                return true;
            }
            if (!Arrays.equals(current, expected)) {
                return false;
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write dataset job " + id);
            }
            scheduler.sleep(RETRY);
        }
    }

    /**
     * Removes the state if it is still {@code expected}, then the plan; a failure leaves them to a
     * later scan. The result chunks go with the next {@link #sweepResults}.
     */
    void removeState(String id, byte[] expected) {
        try {
            if (maps.remove(JOBS, key(id), jobsFormat.toBytes(expected))) {
                maps.delete(PLANS, key(id));
            }
        } catch (LegioException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Dataset job " + id + " not removed yet: "
                            + e.getClass().getSimpleName());
        }
    }

    void deleteState(String id) {
        maps.delete(JOBS, key(id));
        maps.delete(PLANS, key(id));
    }
    // --- what coordinators use ----------------------------------------------------------------

    boolean available() {
        return running && !membership.inMaintenance();
    }

    Member self() {
        return membership.self();
    }

    ClusterView view() {
        return membership.view();
    }

    boolean running() {
        return running;
    }

    Clock clock() {
        return clock;
    }

    ServiceScheduler scheduler() {
        return scheduler;
    }

    Duration operationTimeout() {
        return config.operationTimeout();
    }

    long newId() {
        return random.getAsLong();
    }

    String newToken() {
        return Long.toHexString(random.getAsLong());
    }

    TaskPlacement placement() {
        return placement;
    }

    TaskPlacement.View placementView(JobPlan plan, Stage stage, Map<Integer, Map<Integer, TaskDone>> done) {
        // A stage can have more partitions than the cluster: a source cut into many splits, for example.
        int known = membership.joined() ? partitions.partitionCount() : 0;
        return new TaskPlacement.View(
                workers(stage), p -> p < known ? partitions.primary(p) : null, done, plan, config.taskConcurrency());
    }

    /** See {@link PaidCompute#payer()}. */
    String payer() {
        return compute.payer();
    }

    /** Sends a task for {@code spec} to {@code member}; completes with its outcomes, serialized. */
    CompletableFuture<byte[]> send(Member member, TaskSpec spec, String payer) {
        DatasetRuntime rt = runtime;
        if (rt == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("No dataset runtime"));
        }
        return compute.submit(
                member,
                rt.task(spec.encode()),
                new Compute.Context(spec.job(), "DATASET", spec.stage().id(), spec.attempt()),
                payer);
    }

    /** Tells every data member, and this one, that what they keep for the tasks of {@code job} can go. */
    void release(String job) {
        releaseHere(job);
        for (Member m : membership.view().workers()) {
            if (!m.uuid().equals(membership.self().uuid())) {
                messenger.send(m, new ReleaseJob(job));
            }
        }
    }

    private void releaseHere(String job) {
        store.release(job);
        broadcasts.release(job);
    }

    /** Bytes this member holds of the shuffles that running jobs read whole ({@link JobPlan.BroadcastInput}). */
    public long broadcastBytes() {
        return broadcasts.bytes();
    }

    /**
     * Tells {@code member}, maybe this one, that its output {@code id} will never be read: a copy of
     * its task answered first. A lost message leaves the output until its job ends.
     */
    void release(Member member, ShuffleStore.OutputId id) {
        if (member.uuid().equals(membership.self().uuid())) {
            store.release(id);
        } else {
            messenger.send(member, new ReleaseOutput(id.job(), id.shuffle(), id.mapPartition(), id.attempt()));
        }
    }

    // --- running tasks ------------------------------------------------------------------------

    @Override
    public byte[] execute(byte[] description) throws Exception {
        DatasetRuntime rt = runtime;
        TaskSpec spec = TaskSpec.decode(description);
        List<TaskOutcome> outcomes = new ArrayList<>(spec.partitions().length);
        boolean worker =
                running && rt != null && membership.supports(Set.of(io.fginc.legio.dataset.api.Datasets.SERVICE));
        if (!worker || !membership.supports(spec.stage().requirements())) {
            if (worker) {
                throw new LegioException(
                        "Missing Dataset contracts " + contracts(spec.stage().requirements()));
            }
            // An admitted compute call can reach Dataset after service draining starts.
            // No pipeline was opened. Never commit a task failure for a departing worker.
            for (int p : spec.partitions()) outcomes.add(new TaskOutcome.NotServed(p));
            return TaskOutcome.encode(outcomes);
        }
        for (int p : spec.partitions()) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            long start = clock.nanos();
            TaskOutcome outcome = runPartition(spec, spec.unit(p), rt);
            if (outcome instanceof TaskOutcome.Done done) {
                outcome = done.measured((clock.nanos() - start) / 1000, done.receivedBytes());
                partitionsComputed.incrementAndGet();
                bytesWritten.addAndGet(Arrays.stream(done.sizes()).sum());
            }
            outcomes.add(outcome);
        }
        return TaskOutcome.encode(outcomes);
    }

    @Override
    public Stats stats() {
        return new Stats(partitionsComputed.get(), bytesWritten.get(), bytesReadLocally.get(), bytesReadRemotely.get());
    }

    /**
     * Computes one partition, or one unit of an adapted stage: the partitions it groups read as one,
     * or the keys of its piece. Its outcome and its map output are named by the unit.
     */
    private TaskOutcome runPartition(TaskSpec spec, Adaptation.Unit unit, DatasetRuntime rt) throws Exception {
        Stage stage = spec.stage();
        int p = unit.id();
        if (!unit.single() && !stage.inputs().stream().allMatch(ShuffleInput.class::isInstance)) {
            throw new IllegalStateException("Only a stage reading shuffles runs in units: " + unit);
        }
        List<Iterator<Record>> inputs = new ArrayList<>(stage.inputs().size());
        ShuffleReads reads = new ShuffleReads();
        for (int i = 0; i < stage.inputs().size(); i++) {
            switch (stage.inputs().get(i)) {
                case MapInput(String map) -> {
                    List<KeyValue> entries = local.entries(map, p);
                    if (entries == null) {
                        return new TaskOutcome.NotServed(p);
                    }
                    // In key order, the same on every copy of the partition: a task computed again on
                    // a backup must give the same output, element for element, and a round-robin
                    // shuffle sends each element to the bucket of its rank.
                    inputs.add(entries.stream()
                            .sorted(KEY_ORDER)
                            .map(e -> new Record(e.key(), e.value()))
                            .iterator());
                }
                case SliceInput(List<List<byte[]>> slices) ->
                    inputs.add(slices.get(p).stream()
                            .map(value -> new Record(null, value))
                            .iterator());
                case ShuffleInput(int shuffle) -> {
                    try {
                        inputs.add(
                                fetch(spec.job(), shuffle, unit, spec.outputs().get(i), reads));
                    } catch (FetchFailure failure) {
                        return new TaskOutcome.FetchFailed(p, shuffle, failure.member);
                    }
                }
                case BroadcastInput(int shuffle, long maxBytes) -> {
                    List<TaskSpec.Location> outputs = spec.outputs().get(i);
                    try {
                        inputs.add(broadcasts.open(
                                spec.job(), shuffle, () -> table(spec.job(), shuffle, maxBytes, outputs, reads)));
                    } catch (FetchFailure failure) {
                        return new TaskOutcome.FetchFailed(p, shuffle, failure.member);
                    }
                }
            }
        }
        // A block can also be lost while it is read: the outcome is then the failed fetch, whatever
        // the pipeline made of the error.
        return switch (stage.output()) {
            case ShuffleOutput(int shuffle, Partitioning partitioning) -> {
                ShuffleStore.Writer writer = store.writer(
                        new ShuffleStore.OutputId(spec.job(), shuffle, p, spec.attempt()), partitioning.partitions());
                try {
                    // The same input always starts at the same bucket, even on a retry elsewhere.
                    int[] next = {p % partitioning.partitions()};
                    byte[] side = rt.run(stage.pipeline(), inputs, (key, value) -> {
                        if (key == null) {
                            throw new IllegalArgumentException("A shuffled record needs a key");
                        }
                        if (partitioning.roundRobin()) {
                            writer.add(next[0], key, value);
                            next[0] = (next[0] + 1) % partitioning.partitions();
                        } else {
                            writer.add(partitionOf(partitioning, key), key, value);
                        }
                    });
                    if (reads.failure() != null) {
                        writer.abort();
                        yield reads.failure().outcome(p);
                    }
                    yield new TaskOutcome.Done(p, writer.commit(), null, side, -1, reads.received());
                } catch (Exception | Error e) {
                    writer.abort();
                    if (reads.failure() != null && e instanceof Exception) {
                        yield reads.failure().outcome(p);
                    }
                    throw e;
                }
            }
            case ResultOutput result -> {
                // A run of its own, so that two runs of one attempt (a retried task) never mix chunks.
                ResultStore.Writer writer = results.writer(spec.job(), p, random.getAsLong());
                try {
                    byte[] side = rt.run(stage.pipeline(), inputs, writer);
                    if (reads.failure() != null) {
                        writer.abort();
                        yield reads.failure().outcome(p);
                    }
                    yield new TaskOutcome.Done(p, new long[0], writer.finish(), side, -1, reads.received());
                } catch (ResultStore.Unconfirmed unavailable) {
                    writer.abort();
                    yield new TaskOutcome.NotServed(p);
                } catch (Exception | Error e) {
                    writer.abort();
                    if (reads.failure() != null && e instanceof Exception) {
                        yield reads.failure().outcome(p);
                    }
                    throw e;
                }
            }
        };
    }

    private int partitionOf(Partitioning partitioning, byte[] key) {
        return partitioning.likeMaps() ? partitions.partitionOf(key) : partitioning.hashPartition(key);
    }

    /** The fewest bytes of a block read at a time, whatever the number of blocks. */
    static final int MIN_RANGE = 4 * 1024;

    /** The most bytes of a block read at a time, but for a record that does not fit. */
    static final int MAX_RANGE = 1024 * 1024;

    /**
     * The most bytes of blocks one {@link Blocks} answer carries, well under the smallest
     * {@code maxMessageBytes}: a member holding many outputs answers the first ranges in several
     * requests, and a record larger than this comes in several ranges.
     */
    static final int FETCH_BYTES = 8 << 20;

    /**
     * How many bytes of each of {@code blocks} blocks a reduce task reads at a time: its share of
     * the shuffle memory ({@code shuffleMemory / taskConcurrency}), split between the blocks, from
     * {@link #MIN_RANGE} to {@link #MAX_RANGE}.
     */
    int range(long blocks) {
        long share = Math.max(
                1, config.options().get(DatasetOptions.SHUFFLE_MEMORY) / Math.max(1, config.taskConcurrency()));
        return Math.clamp(share / Math.max(1, blocks), MIN_RANGE, MAX_RANGE);
    }

    /**
     * The records of the reduce partitions of {@code unit} in {@code shuffle}, from every map output;
     * for a piece, only the records of its keys. Each block is read a range at a time as the records
     * are consumed; a block lost meanwhile is noted in {@code reads}.
     */
    private Iterator<Record> fetch(
            String job, int shuffle, Adaptation.Unit unit, List<TaskSpec.Location> outputs, ShuffleReads reads)
            throws FetchFailure, InterruptedException {
        int range = range((long) unit.partitions().length * outputs.size());
        List<ShuffleStore.BlockSource> blocks = new ArrayList<>();
        for (int partition : unit.partitions()) {
            blocks.addAll(fetch(job, shuffle, partition, outputs, range, reads));
        }
        Iterator<Record> records = store.records(blocks, range);
        return unit.pieces() > 1 ? Pieces.of(records, unit.piece(), unit.pieces()) : records;
    }

    /** Every record of {@code shuffle}, of one partition; what it fetches counts in the {@code reads} of {@code task}. */
    private BroadcastTable table(
            String job, int shuffle, long maxBytes, List<TaskSpec.Location> outputs, ShuffleReads task)
            throws FetchFailure, InterruptedException {
        ShuffleReads reads = new ShuffleReads();
        int range = range(outputs.size());
        List<ShuffleStore.BlockSource> blocks = fetch(job, shuffle, 0, outputs, range, reads);
        long bytes = blocks.stream().mapToLong(b -> ((FetchedBlock) b).size).sum();
        if (bytes > maxBytes) {
            // The coordinator checked these very outputs.
            throw new IllegalStateException("Shuffle " + shuffle + " holds " + bytes + " bytes, not " + maxBytes);
        }
        try {
            BroadcastTable table = BroadcastTable.of(store.records(blocks, range), (int) bytes);
            task.received(reads.received());
            return table;
        } catch (UncheckedIOException e) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (reads.failure() == null) {
                throw e;
            }
            throw new FetchFailure(reads.failure().member());
        }
    }

    /**
     * The blocks of reduce partition {@code partition} of {@code shuffle}, from every map output, in
     * the order of the map partitions whatever member holds them: the merge keeps equal keys in the
     * order of the blocks, so a fold sees the values in the order of the dataset. Their first
     * {@code range} bytes are fetched now, one request per member and per {@link #FETCH_BYTES} of
     * ranges; the rest as they are read.
     */
    private List<ShuffleStore.BlockSource> fetch(
            String job, int shuffle, int partition, List<TaskSpec.Location> outputs, int range, ShuffleReads reads)
            throws FetchFailure, InterruptedException {
        Map<Member, List<TaskSpec.Location>> byMember = new LinkedHashMap<>();
        outputs.stream()
                .sorted(Comparator.comparingInt(TaskSpec.Location::mapPartition))
                .forEach(l -> byMember.computeIfAbsent(l.member(), m -> new ArrayList<>())
                        .add(l));
        Map<Integer, ShuffleStore.BlockSource> byMapPartition = new TreeMap<>();
        for (Map.Entry<Member, List<TaskSpec.Location>> e : byMember.entrySet()) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            Member member = e.getKey();
            List<TaskSpec.Location> all = e.getValue();
            int perRequest = Math.max(1, FETCH_BYTES / range);
            for (int from = 0; from < all.size(); from += perRequest) {
                List<TaskSpec.Location> locations = all.subList(from, Math.min(all.size(), from + perRequest));
                FetchBlocks request = new FetchBlocks(
                        job,
                        shuffle,
                        partition,
                        locations.stream()
                                .mapToInt(TaskSpec.Location::mapPartition)
                                .toArray(),
                        locations.stream().mapToLong(TaskSpec.Location::attempt).toArray(),
                        new long[locations.size()],
                        range);
                Blocks answer = ask(member, request, reads);
                for (int i = 0; i < locations.size(); i++) {
                    TaskSpec.Location location = locations.get(i);
                    byMapPartition.put(
                            location.mapPartition(),
                            new FetchedBlock(
                                    member,
                                    job,
                                    shuffle,
                                    partition,
                                    location,
                                    answer.sizes()[i],
                                    checked(member, answer.blocks().get(i), range, answer.sizes()[i], 0),
                                    reads));
                }
            }
        }
        return new ArrayList<>(byMapPartition.values());
    }

    /** The answer of {@code member} to {@code request}: every range it asks, or a {@link FetchFailure}. */
    private Blocks ask(Member member, FetchBlocks request, ShuffleReads reads)
            throws FetchFailure, InterruptedException {
        boolean local = member.uuid().equals(membership.self().uuid());
        Blocks answer;
        if (local) {
            answer = handleFetch(request);
        } else if (!membership.view().contains(member.uuid())) {
            throw new FetchFailure(member.uuid());
        } else {
            try {
                answer = messenger.call(member, request) instanceof Blocks b ? b : Blocks.MISSING;
            } catch (IOException ex) {
                throw new FetchFailure(member.uuid());
            }
        }
        if (!answer.complete() || answer.blocks().size() != request.mapPartitions().length) {
            throw new FetchFailure(member.uuid());
        }
        long bytes = 0;
        for (byte[] block : answer.blocks()) {
            bytes += block == null ? 0 : block.length;
        }
        (local ? bytesReadLocally : bytesReadRemotely).addAndGet(bytes);
        if (!local) {
            reads.received(bytes);
        }
        return answer;
    }

    /**
     * {@code bytes}, read at {@code offset} of a block of {@code size} bytes asking at most
     * {@code max}: as many as were left, up to {@code max}; else a {@link FetchFailure}.
     */
    private static byte[] checked(Member member, byte[] bytes, int max, long size, long offset) throws FetchFailure {
        if (bytes == null || size < offset || bytes.length != Math.min(max, size - offset)) {
            throw new FetchFailure(member.uuid());
        }
        return bytes;
    }

    /** What a reduce task's reading of shuffle blocks met: the first block lost while being read, the bytes received. */
    private static final class ShuffleReads {
        private final AtomicLong received = new AtomicLong();
        private volatile LostBlock failure;

        /** Counts {@code bytes} fetched from another member. */
        void received(long bytes) {
            received.addAndGet(bytes);
        }

        long received() {
            return received.get();
        }

        LostBlock failure() {
            return failure;
        }

        void lost(LostBlock lost) {
            if (failure == null) {
                failure = lost;
            }
        }
    }

    /** A block of {@code shuffle} lost on {@code member} while it was read. */
    private record LostBlock(int shuffle, String member) {
        TaskOutcome outcome(int partition) {
            return new TaskOutcome.FetchFailed(partition, shuffle, member);
        }
    }

    /**
     * A block of a map output on a member (this one or another), read a range at a time: the first
     * range came with the fetch of all the blocks of its member, the next ones are asked one by one.
     */
    private final class FetchedBlock implements ShuffleStore.BlockSource {
        private final Member member;
        private final String job;
        private final int shuffle;
        private final int partition;
        private final TaskSpec.Location location;
        private final long size;
        private final ShuffleReads reads;
        private byte[] first;
        private long offset;

        FetchedBlock(
                Member member,
                String job,
                int shuffle,
                int partition,
                TaskSpec.Location location,
                long size,
                byte[] first,
                ShuffleReads reads) {
            this.member = member;
            this.job = job;
            this.shuffle = shuffle;
            this.partition = partition;
            this.location = location;
            this.size = size;
            this.first = first;
            this.offset = first.length;
            this.reads = reads;
        }

        @Override
        public byte[] next(int max) throws IOException {
            if (first != null) {
                byte[] bytes = first;
                first = null;
                if (bytes.length > 0) {
                    return bytes;
                }
            }
            if (offset >= size) {
                return new byte[0];
            }
            int asked = Math.min(max, FETCH_BYTES); // a larger record comes in several ranges
            FetchBlocks request = new FetchBlocks(
                    job,
                    shuffle,
                    partition,
                    new int[] {location.mapPartition()},
                    new long[] {location.attempt()},
                    new long[] {offset},
                    asked);
            try {
                Blocks answer = ask(member, request, reads);
                if (answer.sizes()[0] != size) {
                    throw new FetchFailure(member.uuid());
                }
                byte[] bytes = checked(member, answer.blocks().getFirst(), asked, size, offset);
                offset += bytes.length;
                return bytes;
            } catch (FetchFailure failure) {
                reads.lost(new LostBlock(shuffle, failure.member));
                throw new IOException("The shuffle block of map partition " + location.mapPartition() + " on " + member
                        + " was lost while it was read");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while reading a shuffle block");
            }
        }
    }

    private Blocks handleFetch(FetchBlocks request) {
        int n = request.mapPartitions().length;
        List<byte[]> blocks = new ArrayList<>(n);
        long[] sizes = new long[n];
        for (int i = 0; i < n; i++) {
            ShuffleStore.Slice slice = store.read(
                    new ShuffleStore.OutputId(
                            request.job(), request.shuffle(), request.mapPartitions()[i], request.attempts()[i]),
                    request.partition(),
                    request.offsets()[i],
                    request.max());
            if (slice == null) {
                return Blocks.MISSING;
            }
            blocks.add(slice.bytes());
            sizes[i] = slice.blockSize();
        }
        return new Blocks(true, blocks, sizes);
    }

    private Message handleRelease(ReleaseJob release) {
        releaseHere(release.job());
        return new Ack();
    }

    private Message handleReleaseOutput(ReleaseOutput release) {
        store.release(
                new ShuffleStore.OutputId(release.job(), release.shuffle(), release.mapPartition(), release.attempt()));
        return new Ack();
    }

    /**
     * Drops the result chunks this member is primary for that no job will read: those of jobs gone,
     * of jobs that failed or whose submitter has their result, and of runs that did not count.
     */
    private void sweepResults() {
        if (!running) {
            return;
        }
        Map<String, JobState> states = new HashMap<>();
        Map<String, Integer> resultStages = new HashMap<>();
        try {
            results.sweep(false, (job, partition, run) -> {
                JobState state = states.computeIfAbsent(job, j -> {
                    byte[] bytes = readState(j);
                    return bytes == null ? null : JobState.decode(bytes);
                });
                if (state == null) {
                    return false;
                }
                if (state.status() == JobState.Status.RUNNING) {
                    return true;
                }
                Integer stage = resultStages.computeIfAbsent(job, j -> {
                    JobPlan plan = readPlan(j);
                    return plan == null ? null : plan.resultStage().id();
                });
                TaskDone done = stage == null ? null : state.done(stage).get(partition);
                return done != null && done.result() != null && done.result().run() == run;
            });
        } catch (RuntimeException e) {
            if (running) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Dataset result sweep failed: " + e.getClass().getSimpleName());
            }
        }
    }

    /**
     * Drops what is kept for jobs that no longer run: their release message was lost, or a late task came after it.
     */
    private void sweepOutputs() {
        Set<String> jobs = new HashSet<>(store.jobs());
        jobs.addAll(broadcasts.jobs());
        for (String job : jobs) {
            if (!running || coordinators.containsKey(job)) {
                continue;
            }
            try {
                byte[] state = readState(job);
                if (state == null || JobState.decode(state).status() != JobState.Status.RUNNING) {
                    releaseHere(job);
                }
            } catch (RuntimeException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Cannot check dataset job " + job + ": "
                                + e.getClass().getSimpleName());
            }
        }
    }

    // --- jobs for the console ------------------------------------------------------------------

    @Override
    public JobInfo job(String id) {
        byte[] state = readState(id);
        if (state == null) {
            return null;
        }
        // The reaper may remove the plan between the two reads.
        JobPlan plan = readPlan(id);
        return plan == null ? null : info(id, JobState.decode(state), plan);
    }

    @Override
    public List<JobInfo> jobs() {
        List<JobInfo> jobs = new ArrayList<>();
        for (KeyValue entry : maps.entries(JOBS)) {
            String id = null;
            try {
                id = (String) jobsFormat.fromBytes(entry.key());
                JobPlan plan = readPlan(id);
                if (plan != null) {
                    jobs.add(info(id, JobState.decode((byte[]) jobsFormat.fromBytes(entry.value())), plan));
                }
            } catch (RuntimeException e) {
                String job = id;
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Dataset job " + job + " not readable: "
                                + e.getClass().getSimpleName());
            }
        }
        if (recovery != null) recovery.addJobs(jobs);
        jobs.sort(Comparator.comparingLong(JobInfo::submitted).reversed().thenComparing(JobInfo::id));
        return jobs;
    }

    /** What the console shows of job {@code id} of {@code plan} in {@code state}. */
    static JobInfo info(String id, JobState state, JobPlan plan) {
        List<StageInfo> stages = new ArrayList<>(plan.stages().size());
        for (Stage stage : plan.stages()) {
            Map<Member, Integer> by = new LinkedHashMap<>();
            Map<Integer, TaskDone> done = state.done(stage.id());
            done.values().forEach(t -> by.merge(t.member(), 1, Integer::sum));
            StageMetrics metrics = state.metrics().getOrDefault(stage.id(), StageMetrics.UNKNOWN);
            List<Integer> parents = Stream.concat(
                            stage.shufflesRead().stream(),
                            stage.broadcastsRead().stream().map(BroadcastInput::shuffle))
                    .map(plan::writerOf)
                    .map(Stage::id)
                    .distinct()
                    .toList();
            String explanation =
                    plan.explanations().isEmpty() ? null : plan.explanations().get(stage.id());
            stages.add(new StageInfo(
                    stage.id(),
                    describe(stage),
                    stage.partitions(),
                    tasks(state, stage),
                    done.size(),
                    by,
                    parents,
                    explanation,
                    metrics.durationMicros(),
                    metrics.shuffleBytes(),
                    metrics.receivedBytes(),
                    metrics.retries(),
                    metrics.slowest()));
        }
        return new JobInfo(
                id,
                state.submitter(),
                state.owner(),
                state.status().name(),
                state.submitted(),
                state.updated(),
                state.error(),
                stages,
                RecoverableJobs.managed(id) ? Long.parseLong(state.token()) : 0);
    }

    /**
     * The tasks {@code stage} runs: one per partition, or one per unit once adapted; as many as the
     * entries {@link JobState#done(int)} holds for it once complete.
     */
    private static int tasks(JobState state, Stage stage) {
        Adaptation adaptation = state.adaptations().get(stage.id());
        return adaptation == null ? stage.partitions() : adaptation.unitCount();
    }

    /** What {@code stage} reads and where its output goes, in a few words. */
    static String describe(Stage stage) {
        List<String> inputs = new ArrayList<>();
        for (JobPlan.Input input : stage.inputs()) {
            inputs.add(
                    switch (input) {
                        case MapInput(String map) -> "map '" + map + "'";
                        case SliceInput(List<List<byte[]>> slices) -> slices.size() + " slices";
                        case ShuffleInput(int shuffle) -> "shuffle " + shuffle;
                        case BroadcastInput(int shuffle, long maxBytes) -> "all of shuffle " + shuffle;
                    });
        }
        String output = switch (stage.output()) {
            case ShuffleOutput(int shuffle, Partitioning p) ->
                "shuffle " + shuffle + " (" + p.description() + ", " + p.partitions() + " partitions)";
            case ResultOutput result -> "result";
        };
        return String.join(" + ", inputs) + " → " + output;
    }

    /**
     * The submitter has the job's outcome: replaces its state, if still {@code expected}, by the same
     * without results, kept for the console until the state is removed.
     */
    void retireState(String id, byte[] expected, JobState state) {
        try {
            replaceState(id, expected, state.withoutResults().encode());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Dataset job " + id + " not lightened: "
                            + e.getClass().getSimpleName());
        }
    }

    // --- adaptive execution ----------------------------------------------------------------------

    /** How the jobs coordinated here speculate and adapt. */
    AdaptiveExecution adaptiveExecution() {
        return config.options().get(DatasetOptions.ADAPTIVE);
    }

    int maxSpeculativeCopies() {
        Integer limit = config.options().get(DatasetOptions.MAX_SPECULATIVE_COPIES);
        return limit == null ? parallelism() : limit;
    }

    /** How many tasks a member runs at once, as placements assume. */
    int parallelism() {
        return config.taskConcurrency();
    }

    /** A copy of a late task was started. */
    void speculated() {
        speculativeTasks.incrementAndGet();
    }

    /** A copy of a late task answered first for at least one partition. */
    void speculationWon() {
        speculativeWins.incrementAndGet();
    }

    /** A stage was reshaped by the sizes of its shuffles. */
    void adapted(Adaptation adaptation) {
        adaptedStages.incrementAndGet();
        coalescedPartitions.addAndGet(adaptation.coalesced());
        splitPartitions.addAndGet(adaptation.split());
    }

    @Override
    public Adaptive adaptiveStats() {
        return new Adaptive(
                speculativeTasks.get(),
                speculativeWins.get(),
                adaptedStages.get(),
                coalescedPartitions.get(),
                splitPartitions.get());
    }

    /** A map output could not be read from {@code member}. */
    private static final class FetchFailure extends Exception {
        private static final long serialVersionUID = 1L;

        final String member;

        FetchFailure(String member) {
            super(null, null, false, false);
            this.member = member;
        }
    }
}
