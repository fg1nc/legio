package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.protocol.Ack;
import io.fginc.legio.compute.protocol.Failure;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageTooLarge;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.engine.EngineHost.Maps;
import io.fginc.legio.engine.EngineHost.Membership;
import io.fginc.legio.engine.EngineHost.Settings;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.stream.StreamMessages.Batch;
import io.fginc.legio.stream.StreamMessages.Credit;
import io.fginc.legio.stream.StreamMessages.Deploy;
import io.fginc.legio.stream.StreamMessages.Inspect;
import io.fginc.legio.stream.StreamMessages.Report;
import io.fginc.legio.stream.StreamMessages.Stop;
import io.fginc.legio.stream.api.StreamEngine;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamRuntime;
import io.fginc.legio.stream.api.SubtaskId;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * The stream engine of a node: coordinates the jobs started here or taken over, runs the subtasks
 * coordinators deploy here, carries their batches and credits, and takes over the jobs whose
 * coordinator is gone.
 *
 * <p><b>Jobs.</b> Workers look for active jobs whose coordinator left or whose lease expired.
 * With fixed voters, {@link StreamRegistry} fences coordinators and checkpoint decisions in one
 * mandate. Otherwise jobs use map compare-and-set and expire after {@link #RETAIN} once ended.
 * A lease runs out when its date is past <em>and</em> this member watched the state stay the same
 * for a whole {@link #LEASE}, on its own clock and without a gap of more than {@link #WATCH_GAP}
 * between two looks: a member back from a pause, which may still read its own outdated copy of
 * the state, does not take over a job whose owner kept renewing meanwhile.
 *
 * <p><b>Subtasks.</b> A {@link Deploy} starts subtasks here, each on a task of the scheduler, after
 * stopping those of earlier generations of the job. Every few seconds the member checks that the
 * jobs of its subtasks still run at their generation, and stops the others: a lost {@link Stop} only
 * delays the stop.
 */
public final class StreamService implements StreamEngine {
    @Override
    public java.util.List<?> attach(io.fginc.legio.LegioNode member) {
        var views = new java.util.ArrayList<Object>(StreamEngine.super.attach(member));
        views.add(new StreamingAdapter(member));
        return views;
    }

    private static final System.Logger LOG = System.getLogger(StreamService.class.getName());

    /** The map that holds the state of every stream job, by job id, and its plan under {@code plan/<id>}. */
    public static final String JOBS = io.fginc.legio.stream.api.Streams.SERVICE.controlPrefix() + "jobs";

    static final String PLAN_PREFIX = "plan/";

    /** The key prefix of the splits of each job as first listed ({@link KeptSplits}). */
    static final String SPLITS_PREFIX = "splits/";

    /** How long a coordinator's claim on a job lasts without renewal. */
    static final Duration LEASE = Duration.ofSeconds(10);

    /** A longer gap between two looks at a job (a pause) starts the watch of its lease again. */
    static final Duration WATCH_GAP = Duration.ofSeconds(5);

    /** How long an ended job stays visible. */
    static final Duration RETAIN = Duration.ofMinutes(5);

    /** Pause before writing a job's state again after an unknown outcome. */
    private static final Duration RETRY = Duration.ofMillis(100);

    /** Pause before sending again a batch, a credit or a report that got no answer. */
    static final Duration RESEND = Duration.ofMillis(200);

    /** How long batches for a subtask that never started are kept. */
    private static final Duration ORPHAN = Duration.ofSeconds(30);

    private final Settings config;
    private final Clock clock;
    private final ServiceScheduler scheduler;
    private final Membership membership;
    private final Maps maps;
    private final Messenger messenger;
    private final CheckpointService checkpoints;
    private final StreamRegistry registry;
    private final LongSupplier random;
    private final Serializer format;
    /** The state of each job of the last scans, as read, and since when it is unchanged. */
    private final ConcurrentMap<String, Watched> watched = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, StreamCoordinator> coordinators = new ConcurrentHashMap<>();
    private final ConcurrentMap<Key, Subtask> subtasks = new ConcurrentHashMap<>();
    private final ConcurrentMap<Key, Subtask.Inbox> inboxes = new ConcurrentHashMap<>();
    /** Job → the highest generation stopped here: its batches are dropped. */
    private final ConcurrentMap<String, Long> stopped = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, byte[]> plans = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, AutoCloseable> completions = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Long> completed = new ConcurrentHashMap<>();

    private final AtomicLong elementsIn = new AtomicLong();
    private final AtomicLong elementsOut = new AtomicLong();
    private final AtomicLong lateElements = new AtomicLong();
    private final AtomicLong backpressure = new AtomicLong();

    private volatile StreamRuntime runtime;
    private volatile boolean running = true;

    /**
     * @param maps        holds the job states; the cluster's maps without client-side encryption
     * @param checkpoints how subtasks take part in the checkpoints of the jobs that take them
     * @param random      identifiers of coordinator claims
     */
    public StreamService(
            Settings config,
            Clock clock,
            ServiceScheduler scheduler,
            Membership membership,
            Maps maps,
            Messenger messenger,
            CheckpointService checkpoints,
            LongSupplier random,
            Serializer format,
            StreamRegistry registry) {
        this.registry = registry;
        this.format = format;
        this.config = config;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.maps = maps;
        this.messenger = messenger;
        this.checkpoints = checkpoints;
        this.random = random;
    }

    public void registerHandlers() {
        messenger.register(Deploy.TYPE, this::handleDeploy);
        messenger.register(Inspect.TYPE, this::handleInspect);
        messenger.register(Stop.TYPE, this::handleStop);
        messenger.register(Batch.TYPE, this::handleBatch);
        messenger.register(Credit.TYPE, this::handleCredit);
        messenger.register(Report.TYPE, this::handleReport);
    }

    public boolean busy() {
        return !coordinators.isEmpty() || !subtasks.isEmpty();
    }

    /** Starts looking for jobs to take over and subtasks to stop. */
    public void start() {
        scheduler.repeat(Duration.ofSeconds(1), () -> scheduler.execute("stream-jobs", this::scanJobs));
        scheduler.repeat(Duration.ofSeconds(3), () -> scheduler.execute("stream-sweep", this::sweep));
    }

    /** Stops coordinating and running subtasks: the others take the jobs over. */
    public void stop() {
        running = false;
        coordinators.values().forEach(StreamCoordinator::stop);
        coordinators.clear();
        subtasks.values().forEach(s -> s.stop(null));
        completions.values().forEach(StreamService::close);
        completions.clear();
    }

    @Override
    public void runWith(StreamRuntime runtime) {
        if (this.runtime != null) {
            throw new IllegalStateException("The stream runtime is already set");
        }
        this.runtime = runtime;
    }

    // --- the engine's API ---------------------------------------------------------------------

    @Override
    public CompletableFuture<Void> start(String id, String name, byte[] plan, int parallelism) {
        if (!running) {
            return CompletableFuture.failedFuture(new LegioException("Legio node is stopped"));
        }
        if (runtime == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("No stream runtime"));
        }
        StreamCoordinator coordinator = new StreamCoordinator(this, id);
        if (coordinators.putIfAbsent(id, coordinator) != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Job " + id + " already runs here"));
        }
        if (membership.inMaintenance()) {
            coordinators.remove(id, coordinator);
            return CompletableFuture.failedFuture(new LegioException("Member in maintenance"));
        }
        coordinator.ended().whenComplete((r, e) -> coordinators.remove(id, coordinator));
        CompletableFuture<Void> recorded = new CompletableFuture<>();
        scheduler.execute("stream-job-" + id, () -> coordinator.submit(name, plan, parallelism, recorded));
        return recorded;
    }

    @Override
    public boolean cancel(String id) {
        while (true) {
            byte[] bytes = readState(id);
            if (bytes == null) {
                return false;
            }
            StreamJobState state = StreamJobState.decode(bytes);
            if (!state.status().active()) {
                return false;
            }
            try {
                if (replaceState(
                        id,
                        bytes,
                        state.withStatus(StreamJobState.Status.CANCELLED, null, clock.millis())
                                .encode())) {
                    end(id);
                    StreamCoordinator coordinator = coordinators.get(id);
                    if (coordinator != null) {
                        coordinator.wake();
                    }
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LegioException("Interrupted while cancelling stream job " + id, e);
            }
        }
    }

    @Override
    public JobInfo job(String id) {
        byte[] bytes = readState(id);
        return bytes == null ? null : info(id, StreamJobState.decode(bytes));
    }

    @Override
    public List<JobInfo> jobs() {
        List<JobInfo> jobs = new ArrayList<>();
        if (registry != null) {
            for (String id : registry.ids(false)) jobs.add(job(id));
        } else
            for (KeyValue entry : maps.entries(JOBS)) {
                String id = null;
                try {
                    id = (String) format.fromBytes(entry.key());
                    if (isState(id)) {
                        jobs.add(info(id, StreamJobState.decode((byte[]) format.fromBytes(entry.value()))));
                    }
                } catch (RuntimeException e) {
                    String job = id;
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Stream job " + job + " not readable: "
                                    + e.getClass().getSimpleName());
                }
            }
        jobs.sort(Comparator.comparingLong(JobInfo::submitted).reversed().thenComparing(JobInfo::id));
        return jobs;
    }

    private static JobInfo info(String id, StreamJobState state) {
        return new JobInfo(
                id,
                state.name(),
                state.submitter(),
                state.owner(),
                state.status().name(),
                state.submitted(),
                state.updated(),
                state.error(),
                state.generation(),
                state.restarts(),
                state.subtasks());
    }

    @Override
    public Stats stats() {
        long late = lateElements.get();
        for (Subtask subtask : subtasks.values()) {
            late += subtask.late();
        }
        return new Stats(subtasks.size(), elementsIn.get(), elementsOut.get(), late, backpressure.get());
    }

    @Override
    public boolean checkpointing(String id) {
        byte[] bytes = readState(id);
        return bytes != null && StreamJobState.decode(bytes).checkpointing();
    }

    /** Millis between two checkpoints of the jobs submitted here; 0 for none. */
    long checkpointInterval() {
        return config.options().get(StreamOptions.CHECKPOINT_INTERVAL).toMillis();
    }

    /** Millis a checkpoint of the jobs submitted here may take. */
    long checkpointTimeout() {
        return config.options().get(StreamOptions.CHECKPOINT_TIMEOUT).toMillis();
    }

    @Override
    public Saved savepoint(String id) {
        byte[] raw = readState(id);
        if (raw == null) throw new IllegalStateException("Unknown job");
        var state = StreamJobState.decode(raw);
        if (!state.status().active() || !state.checkpointing())
            throw new IllegalStateException("A running job with checkpoints is required");
        var plan = readPlan(id);
        if (plan == null) throw new IllegalStateException("Missing stream plan");
        return checkpoints.export(id, plan, state.parallelism());
    }

    @Override
    public long lastCheckpoint(String job) {
        if (registry != null) return registry.lastComplete(job);
        Long known = completed.get(job);
        Checkpoints.Restored restored = checkpoints.restore(new SubtaskId(job, 0, 0));
        long fromStore = restored == null ? Checkpoints.NONE : restored.checkpoint();
        return Math.max(known == null ? Checkpoints.NONE : known, fromStore);
    }

    @Override
    public AutoCloseable onCheckpoint(String job, LongConsumer listener) {
        return checkpoints.onComplete(job, listener);
    }

    @Override
    public Duration operationTimeout() {
        return config.operationTimeout();
    }

    // --- job states in the cluster ------------------------------------------------------------

    private byte[] key(String id) {
        return format.toBytes(id);
    }

    /** The current state of job {@code id}, serialized; {@code null} when there is none. */
    byte[] readState(String id) {
        if (registry != null) return registry.state(id);
        byte[] value = maps.get(JOBS, key(id));
        return value == null ? null : (byte[]) format.fromBytes(value);
    }

    /** Writes the plan of job {@code id}, once. */
    private void writePlan(String id, byte[] plan) throws InterruptedException {
        createEntry(PLAN_PREFIX + id, plan);
    }

    /** The plan of job {@code id}; {@code null} when it is gone. */
    byte[] readPlan(String id) {
        byte[] cached = plans.get(id);
        if (cached != null) {
            return cached;
        }
        byte[] plan;
        if (registry != null) {
            plan = registry.plan(id);
            if (plan == null) return null;
        } else {
            byte[] value = maps.get(JOBS, key(PLAN_PREFIX + id));
            if (value == null) return null;
            plan = (byte[]) format.fromBytes(value);
        }
        plans.put(id, plan);
        return plan;
    }

    /** The splits of job {@code id} as first listed; none before its first listing. */
    KeptSplits readSplits(String id) {
        if (registry != null) return registry.splits(id);
        byte[] value = maps.get(JOBS, key(SPLITS_PREFIX + id));
        return value == null ? KeptSplits.none() : KeptSplits.decode((byte[]) format.fromBytes(value));
    }

    /** Keeps the splits of job {@code id}, before any subtask reads them. */
    void writeSplits(String id, byte[] expected, KeptSplits splits) throws InterruptedException {
        if (registry != null) {
            if (!registry.replaceSplits(id, expected, splits))
                throw new LegioException("Stream deployment changed for " + id);
            return;
        }
        byte[] value = format.toBytes(splits.encode());
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            try {
                maps.set(JOBS, key(SPLITS_PREFIX + id), value, false);
                return;
            } catch (LegioException e) {
                if (!running || clock.millis() > deadline) {
                    throw e;
                }
            }
            scheduler.sleep(RETRY);
        }
    }

    /** Whether {@code key} of {@link #JOBS} holds a job's state, not its plan or splits. */
    static boolean isState(String key) {
        return !key.startsWith(PLAN_PREFIX) && !key.startsWith(SPLITS_PREFIX);
    }

    /** Creates the state of a new job; false when a job with this id exists. */
    boolean createState(String id, byte[] state, byte[] plan, KeptSplits splits) throws InterruptedException {
        if (registry != null) return registry.create(id, plan, state, splits);
        writePlan(id, plan);
        writeSplits(id, state, splits);
        return createEntry(id, state);
    }

    private boolean createEntry(String id, byte[] value) throws InterruptedException {
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (maps.putIfAbsent(JOBS, key(id), format.toBytes(value))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            byte[] current = maps.get(JOBS, key(id));
            if (current != null) {
                return Arrays.equals((byte[]) format.fromBytes(current), value);
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write stream job " + id);
            }
            scheduler.sleep(RETRY);
        }
    }

    /**
     * Replaces {@code expected} by {@code next}; false when the state is no longer {@code expected}.
     * A write whose outcome is unknown is read back.
     */
    boolean replaceState(String id, byte[] expected, byte[] next) throws InterruptedException {
        long deadline = clock.millis() + config.operationTimeout().toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (registry != null
                        ? registry.replaceState(id, expected, next)
                        : maps.replace(JOBS, key(id), format.toBytes(expected), format.toBytes(next))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            byte[] current = readState(id);
            if (Arrays.equals(current, next)) {
                return true;
            }
            if (!Arrays.equals(current, expected)) {
                return false;
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write stream job " + id);
            }
            scheduler.sleep(RETRY);
        }
    }

    private void remove(String id, byte[] expected) {
        try {
            if (maps.remove(JOBS, key(id), format.toBytes(expected))) {
                maps.delete(JOBS, key(PLAN_PREFIX + id));
                maps.delete(JOBS, key(SPLITS_PREFIX + id));
            }
        } catch (LegioException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Stream job " + id + " not removed yet: "
                            + e.getClass().getSimpleName());
        }
    }

    static boolean scanHere(Membership membership) {
        var workers = membership.view().workers();
        return !workers.isEmpty() && workers.getFirst().equals(membership.self());
    }

    /** Claims abandoned jobs, including those stored on members with no streaming engine. */
    private void scanJobs() {
        if (!running || membership.inMaintenance()) {
            return;
        }
        try {
            // One worker can enumerate the reserved keys even when no primary runs this service.
            if (registry == null && !scanHere(membership)) {
                // A redirected lease observation stops when hints stop arriving.
                long now = clock.millis();
                watched.values().removeIf(w -> now - w.last() > WATCH_GAP.toMillis());
                return;
            }
            List<String> scanned = new ArrayList<>();
            List<String> ids = registry != null
                    ? registry.ids(true)
                    : maps.keys(JOBS).stream()
                            .map(key -> (String) format.fromBytes(key))
                            .toList();
            for (String id : ids) {
                if (isState(id) && !coordinators.containsKey(id)) {
                    scanned.add(id);
                    inspect(id, true);
                }
            }
            watched.keySet().retainAll(scanned);
        } catch (RuntimeException e) {
            if (running) {
                LOG.log(System.Logger.Level.WARNING, "Stream job scan failed", e);
            }
        }
    }

    private Message handleInspect(Inspect hint) {
        if (registry == null && isState(hint.job())) {
            scheduler.execute("stream-inspect-" + hint.job(), () -> {
                if (running && !membership.inMaintenance() && !coordinators.containsKey(hint.job())) {
                    inspect(hint.job(), false);
                }
            });
        }
        return new Ack();
    }

    private void inspect(String id, boolean scanner) {
        byte[] bytes = readState(id);
        if (bytes == null) {
            return;
        }
        StreamJobState state = StreamJobState.decode(bytes);
        long now = clock.millis();
        if (!state.status().active()) {
            if (now - state.updated() > RETAIN.toMillis()) {
                remove(id, bytes);
                plans.remove(id);
            }
            return;
        }
        Watched watch = watched.compute(
                id,
                (k, before) -> before == null || !before.same(bytes, now)
                        ? new Watched(bytes, now, now)
                        : new Watched(bytes, before.since(), now));
        boolean mine = state.owner().equals(membership.self().uuid());
        boolean gone =
                membership.view().workers().stream().noneMatch(m -> m.uuid().equals(state.owner()));
        boolean expired = now > state.leaseUntil() && now - watch.since() >= LEASE.toMillis();
        if (mine || gone || expired) {
            if (!membership.supports(state.requirements())) {
                // CP workers scan independently. The single map scanner may lack the connector
                // necessary to read the plan, so ask an eligible worker to inspect the job instead.
                if (scanner && registry == null) {
                    var candidates = membership.workers(state.requirements());
                    if (!candidates.isEmpty() && !candidates.getFirst().equals(self())) {
                        messenger.send(candidates.getFirst(), new Inspect(id));
                    }
                }
                return;
            }
            StreamCoordinator coordinator = new StreamCoordinator(this, id);
            if (coordinators.putIfAbsent(id, coordinator) == null) {
                if (membership.inMaintenance()) {
                    coordinators.remove(id, coordinator);
                    return;
                }
                coordinator.ended().whenComplete((r, e) -> coordinators.remove(id, coordinator));
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Taking over stream job " + id + " (" + state.name() + ") from " + state.owner()
                                + (gone ? " (left the cluster)" : mine ? " (restarted)" : " (lease expired)"));
                scheduler.execute("stream-job-" + id, () -> coordinator.takeOver(state, bytes));
            }
        }
    }

    /**
     * A job's state as last read by the scan: {@code since} when it reads the same, {@code last}
     * the latest look.
     */
    private record Watched(byte[] bytes, long since, long last) {

        /** Read again at {@code now}: the same bytes, with no pause since the latest look. */
        boolean same(byte[] again, long now) {
            return Arrays.equals(bytes, again) && now - last <= WATCH_GAP.toMillis();
        }
    }

    // --- deploying and stopping subtasks ------------------------------------------------------

    /**
     * What a member knows of one deployment of a job; {@code checkpointing} is the job's setting,
     * {@code start} where its subtasks start.
     */
    record Deployment(
            String job,
            long generation,
            Member coordinator,
            boolean checkpointing,
            Checkpoints.Start start,
            int[] parallelism,
            List<Member> placement,
            byte[] plan) {

        /** The member of subtask {@code index} of operator {@code operator}. */
        Member member(int operator, int index) {
            int offset = 0;
            for (int i = 0; i < operator; i++) {
                offset += parallelism[i];
            }
            return placement.get(offset + index);
        }
    }

    private Message handleDeploy(Deploy deploy) {
        if (membership.generation(self().uuid()) != deploy.process()) return new Failure("worker restarted");
        if (membership.inMaintenance()) return new Failure("member in maintenance");
        if (!membership.supports(deploy.requirements()))
            return new Failure("missing stream capabilities " + deploy.requirements());
        scheduler.execute("stream-deploy-" + deploy.job(), () -> deploy(deploy));
        return new Ack();
    }

    private void deploy(Deploy deploy) {
        if (!running || runtime == null) {
            return;
        }
        Long stoppedUpTo = stopped.get(deploy.job());
        if (stoppedUpTo != null && stoppedUpTo >= deploy.generation()) {
            return;
        }
        byte[] plan;
        try {
            if (registry != null && !registry.accepts(deploy)) return;
            if (!membership.supports(deploy.requirements()))
                throw new LegioException("stream worker no longer eligible");
            plan = readPlan(deploy.job());
            // Without a CP registry, verify the deployment's contracts against the immutable plan.
            if (registry == null
                    && plan != null
                    && !runtime.describe(plan).requirements().equals(deploy.requirements())) {
                throw new LegioException("Stream deployment requirements differ from the plan");
            }
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Cannot read the plan of stream job " + deploy.job(), e);
            for (StreamMessages.Assigned a : deploy.subtasks()) {
                send(
                        deploy.coordinator(),
                        new Report(
                                deploy.job(),
                                deploy.generation(),
                                a.operator(),
                                a.index(),
                                "cannot read the plan: " + e));
            }
            return;
        }
        if (plan == null) {
            return;
        }
        stopLocal(deploy.job(), deploy.generation() - 1);
        Deployment deployment = new Deployment(
                deploy.job(),
                deploy.generation(),
                deploy.coordinator(),
                deploy.checkpointing(),
                new Checkpoints.Start(deploy.restore(), deploy.restoreGeneration()),
                deploy.parallelism(),
                deploy.placement(),
                plan);
        if (deploy.checkpointing()) {
            watchCheckpoints(deploy.job());
        }
        for (StreamMessages.Assigned a : deploy.subtasks()) {
            SubtaskId id = new SubtaskId(deploy.job(), a.operator(), a.index(), deploy.generation());
            Key key = new Key(deploy.job(), deploy.generation(), a.operator(), a.index());
            Subtask.Inbox inbox = inboxes.computeIfAbsent(key, k -> new Subtask.Inbox(clock.millis()));
            Subtask subtask = new Subtask(id, deployment, a.splits(), this, inbox);
            if (subtasks.putIfAbsent(key, subtask) == null) {
                if (membership.inMaintenance()) {
                    subtasks.remove(key, subtask);
                    report(deployment, id, "member in maintenance");
                    continue;
                }
                scheduler.execute("stream-" + deploy.job() + "-" + a.operator() + "-" + a.index(), subtask::run);
            }
        }
    }

    /** Calls the subtasks of {@code job} here when one of its checkpoints completes. */
    private void watchCheckpoints(String job) {
        if (completions.containsKey(job)) {
            return;
        }
        AutoCloseable handle = checkpoints.onComplete(job, checkpoint -> {
            completed.merge(job, checkpoint, Math::max);
            subtasks.forEach((key, subtask) -> {
                if (key.job().equals(job)) {
                    Subtask.Inbox inbox = inboxes.get(key);
                    if (inbox != null) {
                        inbox.completed(checkpoint);
                    }
                }
            });
        });
        if (completions.putIfAbsent(job, handle) != null) {
            close(handle);
        }
    }

    private Message handleStop(Stop stop) {
        stopLocal(stop.job(), stop.generation(), stop.committed());
        return new Ack();
    }

    /** Stops the subtasks of {@code job} here up to {@code generation}, and drops their batches. */
    void stopLocal(String job, long generation) {
        Subtask.End end = null;
        if (generation == Long.MAX_VALUE) {
            // The sweep can overtake Stop. Only the CP registry retains the final decision.
            // A removed map record or a late notification gives at most a lower bound.
            try {
                long last = registry != null
                        ? registry.lastComplete(job)
                        : Math.max(checkpoints.lastComplete(job), completed.getOrDefault(job, Checkpoints.NONE));
                end = new Subtask.End(last, registry != null);
            } catch (RuntimeException e) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Cannot verify the last checkpoint of " + job + "; keeping prepared output",
                        e);
            }
        }
        stopLocal(job, generation, end);
    }

    private void stopLocal(String job, long generation, long committed) {
        stopLocal(job, generation, generation == Long.MAX_VALUE ? new Subtask.End(committed, true) : null);
    }

    private void stopLocal(String job, long generation, Subtask.End end) {
        stopped.merge(job, generation, Math::max);
        subtasks.forEach((key, subtask) -> {
            if (key.job().equals(job) && key.generation() <= generation) {
                subtask.stop(end);
            }
        });
        inboxes.keySet().removeIf(k -> k.job().equals(job) && k.generation() <= generation && !subtasks.containsKey(k));
        if (generation == Long.MAX_VALUE) {
            plans.remove(job);
            AutoCloseable handle = completions.remove(job);
            if (handle != null) {
                close(handle);
            }
        }
    }

    /** Stops the subtasks of {@code job} up to {@code generation} on every member, this one included. */
    void stopEverywhere(String job, long generation) {
        stopEverywhere(job, generation, Checkpoints.NONE);
    }

    private void stopEverywhere(String job, long generation, long committed) {
        stopLocal(job, generation, committed);
        Stop stop = new Stop(job, generation, committed);
        for (Member m : membership.view().workers()) {
            if (!m.uuid().equals(membership.self().uuid())) {
                sendUntilHeard(m, stop, () -> true);
            }
        }
    }

    /**
     * Job {@code job} ended for good, its end recorded: its checkpoints stop, then its subtasks
     * everywhere, their sinks committing what the last complete checkpoint prepared.
     */
    void end(String job) {
        long committed;
        try {
            committed = checkpoints.end(job);
        } catch (RuntimeException e) {
            // Sending NONE would tell every writer to abort. Let the other members sweep instead.
            LOG.log(System.Logger.Level.WARNING, "Cannot confirm the final checkpoint of " + job, e);
            stopLocal(job, Long.MAX_VALUE);
            return;
        }
        stopEverywhere(job, Long.MAX_VALUE, committed);
    }

    /** A subtask's loop ended. */
    void ended(Subtask subtask) {
        Key key = new Key(subtask.id.job(), subtask.generation, subtask.id.operator(), subtask.id.index());
        subtasks.remove(key, subtask);
        inboxes.remove(key);
    }

    /** Stops the subtasks whose job no longer runs at their generation; drops batches nobody took. */
    private void sweep() {
        if (!running) {
            return;
        }
        Map<String, Long> generations = new java.util.HashMap<>();
        for (Key key : subtasks.keySet()) {
            generations.computeIfAbsent(key.job(), job -> {
                try {
                    byte[] bytes = readState(job);
                    if (bytes == null) {
                        return Long.MAX_VALUE;
                    }
                    StreamJobState state = StreamJobState.decode(bytes);
                    return state.status().active() ? state.generation() - 1 : Long.MAX_VALUE;
                } catch (RuntimeException e) {
                    return -1L;
                }
            });
        }
        generations.forEach((job, upTo) -> {
            if (upTo >= 0) {
                stopLocal(job, upTo);
            }
        });
        // Jobs gone from the cluster: what this member kept of them goes too.
        for (String job : List.copyOf(stopped.keySet())) {
            if (!generations.containsKey(job) && !coordinators.containsKey(job)) {
                try {
                    byte[] state = readState(job);
                    if (state == null
                            || (registry != null
                                    && !StreamJobState.decode(state).status().active())) {
                        stopped.remove(job);
                        completed.remove(job);
                    }
                } catch (RuntimeException e) {
                    // looked at again at the next sweep
                }
            }
        }
        completed
                .keySet()
                .removeIf(job -> !stopped.containsKey(job)
                        && !completions.containsKey(job)
                        && subtasks.keySet().stream().noneMatch(k -> k.job().equals(job)));
        long now = clock.millis();
        inboxes.entrySet()
                .removeIf(e -> !subtasks.containsKey(e.getKey()) && now - e.getValue().created > ORPHAN.toMillis());
        completions.keySet().removeIf(job -> {
            boolean any = subtasks.keySet().stream().anyMatch(k -> k.job().equals(job));
            if (!any && !coordinators.containsKey(job)) {
                close(completions.get(job));
                return true;
            }
            return false;
        });
    }

    // --- the data plane -----------------------------------------------------------------------

    private Message handleBatch(Batch batch) {
        deliver(batch);
        return new Ack();
    }

    private void deliver(Batch batch) {
        Long stoppedUpTo = stopped.get(batch.job());
        if (stoppedUpTo != null && stoppedUpTo >= batch.generation()) {
            return;
        }
        Key key = new Key(batch.job(), batch.generation(), batch.operator(), batch.index());
        inboxes.computeIfAbsent(key, k -> new Subtask.Inbox(clock.millis()))
                .batch(batch.from(), batch.sequence(), batch.events());
    }

    private Message handleCredit(Credit credit) {
        applyCredit(credit);
        return new Ack();
    }

    private void applyCredit(Credit credit) {
        Subtask sender = subtasks.get(new Key(credit.job(), credit.generation(), credit.operator(), credit.index()));
        if (sender != null) {
            sender.credit(credit.to(), credit.handled());
        }
    }

    /**
     * Subtask {@code id} has handled the first {@code handled} batches from subtask {@code from} of
     * the operator before it; completes once that member heard it, or it no longer matters.
     */
    CompletableFuture<Void> credit(
            Deployment deployment, SubtaskId id, int from, long handled, BooleanSupplier wanted) {
        Member upstream = deployment.member(id.operator() - 1, from);
        return sendUntilHeard(
                upstream,
                new Credit(id.job(), deployment.generation(), id.operator() - 1, from, id.index(), handled),
                wanted);
    }

    /** Sends {@code message} to {@code member}, this one included, without waiting. */
    void send(Member member, Message message) {
        if (member.uuid().equals(membership.self().uuid())) {
            switch (message) {
                case Batch b -> deliver(b);
                case Credit c -> applyCredit(c);
                case Report r -> handleReport(r);
                default -> throw new IllegalArgumentException("Not a local stream message: " + message);
            }
            return;
        }
        messenger.send(member, message);
    }

    /**
     * Sends {@code message} to {@code member} until its member answers. A message that got no answer
     * (lost on the way, a connection closed with it in flight, a member stopping) is sent again after
     * {@link #RESEND}, as long as {@code wanted} holds and {@code member} is in the view: once it left,
     * the job's coordinator deploys the job again. Completes normally once delivered or no longer
     * wanted; with the error when it can never be delivered: larger than {@code maxMessageBytes}, or
     * refused by the receiver. The receivers take a copy of a message they have as a no-op.
     */
    CompletableFuture<Void> sendUntilHeard(Member member, Message message, BooleanSupplier wanted) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        attempt(member, message, wanted, done);
        return done;
    }

    private void attempt(Member member, Message message, BooleanSupplier wanted, CompletableFuture<Void> done) {
        if (member.uuid().equals(membership.self().uuid())) {
            send(member, message);
            done.complete(null);
            return;
        }
        messenger.request(member, message).whenComplete((answer, error) -> {
            Throwable cause = error instanceof CompletionException || error instanceof ExecutionException
                    ? error.getCause()
                    : error;
            if (cause == null && !(answer instanceof Failure)) {
                done.complete(null);
                return;
            }
            if (cause instanceof MessageTooLarge tooLarge) {
                done.completeExceptionally(
                        new LegioException("Stream batch exceeds maxMessageBytes: " + tooLarge.getMessage(), tooLarge));
                return;
            }
            if (answer instanceof Failure f && !Failure.NODE_STOPPED.equals(f.message())) {
                done.completeExceptionally(new LegioException(
                        member.address() + " refused " + message.getClass().getSimpleName() + ": " + f.message()));
                return;
            }
            if (!running || !wanted.getAsBoolean() || !membership.view().contains(member.uuid())) {
                done.complete(null);
                return;
            }
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Sending " + message.getClass().getSimpleName() + " to " + member.address() + " again");
            scheduler.schedule(RESEND, () -> attempt(member, message, wanted, done));
        });
    }

    /** Whether the subtasks of {@code generation} of {@code job} were stopped here. */
    boolean stoppedHere(String job, long generation) {
        Long upTo = stopped.get(job);
        return upTo != null && upTo >= generation;
    }

    // --- reports to coordinators --------------------------------------------------------------

    private Message handleReport(Report report) {
        StreamCoordinator coordinator = coordinators.get(report.job());
        if (coordinator != null) {
            coordinator.report(report);
        }
        return new Ack();
    }

    /**
     * Tells the coordinator of {@code deployment} that subtask {@code id} ended, or failed with
     * {@code error}; sent again until it is heard, or the generation is stopped here.
     */
    void report(Deployment deployment, SubtaskId id, String error) {
        Report report = new Report(id.job(), deployment.generation(), id.operator(), id.index(), error);
        sendUntilHeard(deployment.coordinator(), report, () -> !stoppedHere(id.job(), deployment.generation()))
                .whenComplete((r, e) -> {
                    if (e != null) {
                        LOG.log(
                                System.Logger.Level.WARNING,
                                "Cannot tell the coordinator of stream job " + id.job() + " that subtask " + id
                                        + (error == null ? " ended" : " failed") + ": " + e);
                    }
                });
    }

    /** Asks {@code member} to run its share of a deployment; completes with its answer. */
    CompletableFuture<Message> deployTo(Member member, Deploy deploy) {
        if (member.uuid().equals(membership.self().uuid())) {
            return CompletableFuture.completedFuture(handleDeploy(deploy));
        }
        return messenger.request(member, deploy);
    }

    // --- what subtasks and coordinators use ---------------------------------------------------

    Member self() {
        return membership.self();
    }

    Membership membership() {
        return membership;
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

    public CheckpointService checkpoints() {
        return checkpoints;
    }

    /**
     * The job's coordinator deploys {@code generation} of {@code job}: its checkpoints, taken every
     * {@code interval} millis (none for 0), await these subtasks.
     */
    Checkpoints.Start beginCheckpoints(String job, StreamJobState state) {
        int[] parallelism = state.parallelism();
        long interval = state.checkpointInterval();
        long timeout = state.checkpointTimeout();
        long generation = state.generation();
        if (interval <= 0) {
            return Checkpoints.Start.NOTHING;
        }
        List<SubtaskId> all = new ArrayList<>();
        for (int op = 0; op < parallelism.length; op++) {
            for (int i = 0; i < parallelism[op]; i++) {
                all.add(new SubtaskId(job, op, i, generation));
            }
        }
        return checkpoints.begin(job, all, Duration.ofMillis(interval), Duration.ofMillis(timeout), state);
    }

    StreamRuntime runtime() {
        return runtime;
    }

    boolean committed(SubtaskId id, long checkpoint) {
        return registry == null || registry.committed(id, checkpoint, membership.generation(self().uuid()));
    }

    String newToken(StreamJobState previous) {
        if (registry != null)
            return previous == null ? "1" : Long.toString(Math.incrementExact(Long.parseLong(previous.token())));
        return Long.toHexString(random.getAsLong());
    }

    void in(long n) {
        elementsIn.addAndGet(n);
    }

    void out(long n) {
        elementsOut.addAndGet(n);
    }

    void late(long n) {
        lateElements.addAndGet(n);
    }

    void backpressure(long millis) {
        backpressure.addAndGet(millis);
    }

    private static void close(AutoCloseable handle) {
        try {
            handle.close();
        } catch (Exception e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Closing a checkpoint listener: " + e.getClass().getSimpleName());
        }
    }

    /** A subtask of one generation of a job. */
    record Key(String job, long generation, int operator, int index) {}
}
