package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.compute.protocol.BatchRange;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.compute.protocol.DurableJobs.Decision;
import io.fginc.legio.compute.protocol.DurableJobs.Durable;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.operations.DetachedBatches.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/// Replicated scheduler, majority-side claims and publication of detached results.
final class Jobs implements ClusterJobs {
    private record Continuation(byte[] step, byte[] input) implements Mandatum<Object> {
        public Object call(TaskContext context) throws Exception {
            Step next = (Step) MemberContext.of(context.legio()).decodeTask(step);
            Object previous = input == null
                    ? null
                    : MemberContext.of(context.legio()).serializer().fromBytes(input);
            return next.apply(context, previous);
        }
    }

    private record Work(byte[] current, List<byte[]> remaining) {
        Work advance(byte[] value) {
            var next = new Continuation(remaining.getFirst(), value);
            return new Work(MemberContext.encodeTask(next), remaining.subList(1, remaining.size()));
        }
    }

    private record Controls(long start, long end, String store, String output, long changes, List<String> history) {
        static Controls of(JobDefinition definition) {
            Object task = definition.first();
            if (!definition.next().isEmpty()) task = definition.next().getLast();
            if (!(task instanceof BatchRange range)) return null;
            return new Controls(range.start(), range.end(), range.store(), range.output(), 0, List.of());
        }

        Controls add(String event) {
            var events = new ArrayList<>(history);
            if (events.size() == 32) events.removeFirst();
            events.add(event);
            return new Controls(start, end, store, output, Math.incrementExact(changes), List.copyOf(events));
        }
    }

    /** Who may do what with a detached job. Lists, not sets: every JVM writes the same bytes. */
    private record Detachment(
            String submitter,
            String definition,
            long accepted,
            List<String> readers,
            List<String> controllers,
            long retentionMillis,
            long expiresAt,
            Controls controls) {
        Detachment published(long now) {
            return new Detachment(
                    submitter,
                    definition,
                    accepted,
                    readers,
                    controllers,
                    retentionMillis,
                    now + retentionMillis,
                    controls);
        }

        Detachment changed(String event) {
            return new Detachment(
                    submitter,
                    definition,
                    accepted,
                    readers,
                    controllers,
                    retentionMillis,
                    expiresAt,
                    controls.add(event));
        }

        boolean allows(String member, boolean control) {
            return submitter.equals(member) || controllers.contains(member) || !control && readers.contains(member);
        }
    }

    // One conditional write covers the task, claim and progress. A new generation prevents
    // a late result from overwriting a different submission reusing the same name. "process" is the
    // generation of the owner's process: a member restarted with the same uuid no longer runs the claim.
    //
    // A claim compares the stored bytes with the entry it read, written again. Recurring entries keep the text
    // of their Schedule in "cron", and their Runs in "result". "ended" is when the entry reached its terminal
    // state, by the clock of the member that recorded it, and zero before.
    private record Entry(
            String generation,
            Kind kind,
            Work task,
            String cron,
            Status status,
            long process,
            byte[] result,
            Detachment detachment,
            long ended) {
        Entry(
                String generation,
                Kind kind,
                Work task,
                String cron,
                Status status,
                long process,
                byte[] result,
                Detachment detachment) {
            this(generation, kind, task, cron, status, process, result, detachment, 0);
        }

        // A registration already carries a random v4 UUID, including in the 1.6 record format.
        // Claims, retries and replica transfers preserve it. Do not generate another one on reads.
        UUID executionId() {
            return UUID.fromString(generation);
        }

        /** Whether the attempt in progress gives the final result of a detached job. */
        boolean publishes() {
            return detachment != null && task.remaining().isEmpty();
        }

        /** Whether the result must fit in {@link JobResults#LIMIT}: a job submitted with a delay. */
        boolean delayed() {
            return kind == Kind.JOB && detachment == null && status.dueMillis() > 0;
        }

        /** The runs to keep once the attempt in progress has ended this way; nothing but for a recurring entry. */
        private byte[] ended(byte[] value, String error, long now) {
            return kind == Kind.CRON
                    ? Runs.read(result).ended(status, value, error, now).bytes()
                    : null;
        }

        Entry cancel(long now) {
            return new Entry(
                    generation,
                    kind,
                    null,
                    cron,
                    new Status(
                            State.CANCELLED, null, status.attempts(), status.completedSteps(), status.steps(), 0, null),
                    0,
                    kind == Kind.CRON && status.state() != State.RUNNING ? result : ended(null, "Cancelled", now),
                    detachment,
                    now);
        }

        Entry claim(String owner, long process, long now) {
            var claimed = new Status(
                    State.RUNNING,
                    owner,
                    status.attempts() + 1,
                    status.completedSteps(),
                    status.steps(),
                    status.dueMillis(),
                    null);
            return new Entry(
                    generation,
                    kind,
                    task,
                    cron,
                    claimed,
                    process,
                    kind == Kind.CRON ? Runs.read(result).started(claimed, now).bytes() : null,
                    detachment);
        }

        /** The entry as this member shows it while {@code suspended} explains why it may not run it, else {@code null}. */
        Entry suspended(String suspended) {
            if (suspended == null || detachment == null || status.state().terminal()) return this;
            var shown = new Status(
                    State.SUSPENDED,
                    status.owner(),
                    status.attempts(),
                    status.completedSteps(),
                    status.steps(),
                    status.dueMillis(),
                    suspended);
            return new Entry(generation, kind, task, cron, shown, process, null, detachment);
        }

        /**
         * Which of two copies of a detached job to keep after a network cut: positive for this one, zero for
         * the latest write. A success is never lost, then a cancellation, then the most recent attempt wins.
         * A recurring schedule cancelled on one side stays cancelled.
         */
        int compareCopies(Entry other) {
            if (kind == Kind.CRON && generation.equals(other.generation)) {
                return Boolean.compare(
                        status.state().terminal(), other.status.state().terminal());
            }
            if (detachment == null || other.detachment == null) return 0;
            if (!generation.equals(other.generation)) {
                return Long.compare(detachment.accepted(), other.detachment.accepted());
            }
            if (detachment.controls() != null && other.detachment.controls() != null) {
                int version = Long.compare(
                        detachment.controls().changes(),
                        other.detachment.controls().changes());
                if (version != 0) return version;
            }
            int order = Integer.compare(rank(), other.rank());
            if (order == 0) order = Long.compare(status.attempts(), other.status.attempts());
            return order != 0 ? order : Integer.compare(status.completedSteps(), other.status.completedSteps());
        }

        private int rank() {
            return switch (status.state()) {
                case SUCCEEDED, EXPIRED -> 2;
                case CANCELLED -> 1;
                default -> 0;
            };
        }

        /** Gives the claim up: the same step waits for another attempt. */
        Entry release(String error) {
            return new Entry(
                    generation,
                    kind,
                    task,
                    cron,
                    new Status(
                            State.WAITING,
                            null,
                            status.attempts(),
                            status.completedSteps(),
                            status.steps(),
                            status.dueMillis(),
                            error),
                    0,
                    kind == Kind.CRON ? Runs.read(result).withdrawn(status).bytes() : null,
                    detachment);
        }

        /**
         * Gives up the claim of a live member that does not work on it: a step runs again, a schedule goes on
         * with its first due time after {@code now}, since those before may have run.
         */
        Entry disown(long now) {
            if (kind != Kind.CRON) return release(null);
            long next = Timing.resume(cron, status.dueMillis(), now);
            return new Entry(
                    generation,
                    kind,
                    task,
                    cron,
                    new Status(State.WAITING, null, status.attempts(), 0, status.steps(), next, LOST),
                    0,
                    ended(null, LOST, now),
                    detachment);
        }

        // Enforce the deadline on reads as well, even if the primary has not scanned this entry yet.
        Entry at(long now) {
            if (detachment == null || status.state() != State.SUCCEEDED || now < detachment.expiresAt()) return this;
            var expired = new Status(
                    State.EXPIRED, null, status.attempts(), status.completedSteps(), status.steps(), 0, null);
            return new Entry(generation, kind, null, null, expired, 0, null, detachment, ended);
        }

        /**
         * When a job that is over may be removed, {@code retention} after its end but never before the expiry of
         * its detached result; {@code Long.MAX_VALUE} for never. The decisions about a durable batch stay on disk
         * until it is forgotten, and a batch without its job starts again or shows as cancelled: it keeps its job.
         */
        long removableAt(long retention) {
            if (retention == 0 || kind != Kind.JOB || !status.state().terminal()) return Long.MAX_VALUE;
            if (detachment == null) return ended + retention;
            if (detachment.controls() != null && detachment.controls().store() != null) return Long.MAX_VALUE;
            return Math.max(ended + retention, detachment.expiresAt());
        }

        Entry finish(byte[] value, String error, long now) {
            if (kind == Kind.JOB) {
                int completed = status.completedSteps() + (error == null ? 1 : 0);
                if (error == null && !task.remaining().isEmpty()) {
                    return new Entry(
                            generation,
                            kind,
                            task.advance(value),
                            null,
                            new Status(State.WAITING, null, status.attempts(), completed, status.steps(), 0, null),
                            0,
                            null,
                            detachment);
                }
                State state = error == null ? State.SUCCEEDED : State.FAILED;
                return new Entry(
                        generation,
                        kind,
                        null,
                        null,
                        new Status(state, null, status.attempts(), completed, status.steps(), 0, error),
                        0,
                        value,
                        error == null && detachment != null ? detachment.published(now) : detachment,
                        now);
            }
            long next = kind == Kind.CRON ? Timing.next(cron, status.dueMillis(), now) : 0;
            return new Entry(
                    generation,
                    kind,
                    task,
                    cron,
                    new Status(State.WAITING, null, status.attempts(), 0, status.steps(), next, error),
                    0,
                    ended(value, error, now),
                    detachment);
        }
    }

    /** Error of a run whose member stopped, or no longer knows it. */
    private static final String LOST = "Runner lost after claim";

    private static final int MAX_CONFIRMATIONS = 100;
    private static final String MAP = ClusterExecutor.SERVICE.controlPrefix() + "jobs";

    /**
     * Work claimed by this member. {@code dropped}: its outcome is not wanted, the claim is to be released as
     * soon as this member may write it, wherever the registration is then.
     */
    private record Run(Entry claim, CompletableFuture<byte[]> future, Runnable interrupt, boolean dropped) {
        Run(Entry claim, CompletableFuture<byte[]> future, Runnable interrupt) {
            this(claim, future, interrupt, false);
        }

        Run drop() {
            return new Run(claim, future, interrupt, true);
        }
    }

    private final LegioNode member;
    private final MemberContext node;
    private final ServiceMaps maps;
    private final ComputeService compute;
    private final io.fginc.legio.spi.Serializer format = MemberContext.systemFormat();
    private final LegioMap<String, Entry> queue;
    private volatile JobResults results = JobResults.INLINE;
    private final Map<String, Run> active = new ConcurrentHashMap<>();
    private final AtomicBoolean scanning = new AtomicBoolean();
    /** How often a submission looks again whether its copies are placed. */
    private static final Duration COPIES_POLL = Duration.ofMillis(50);
    /** How often a member looks for work to place. */
    private static final Duration SCAN = Duration.ofMillis(200);
    /** How many finished jobs one scan removes at most, so that the work to place does not wait behind them. */
    private static final int REMOVALS_PER_SCAN = 50;
    /** How often a scan lists and reads every local entry, in case a change went unnoticed. */
    private static final Duration REFRESH = Duration.ofSeconds(30);
    /** Entries the scans listed or read, for tests. */
    private final AtomicLong entriesRead = new AtomicLong();
    /** Local entries every scan reads. An entry whose partition left stays until a scan meets it. */
    private final Set<String> open = new LinkedHashSet<>();
    /**
     * The other local entries: the scans need not read them before this deadline, result expiry or removal.
     * A change to one of them, seen by the local listener, opens it again.
     */
    private final Map<String, Parked> parked = new HashMap<>();

    private record Parked(long at, boolean finished) {}

    /** How many parked entries are finished. */
    private int finished;
    /** Finished jobs this scan removed, or left to the next ones. */
    private int removals;

    /** What this member is the primary of: every registration, and those that are over. */
    record Size(int registered, int finished) {}

    private volatile Size size;

    private record Wake(long at, String id) {}

    /** When to open the parked entries again, the earliest first. An entry no longer parked until then is ignored. */
    private final PriorityQueue<Wake> wakes = new PriorityQueue<>(Comparator.comparingLong(Wake::at));
    /** Local entries changed since the last scan. */
    private final Set<String> changed = ConcurrentHashMap.newKeySet();
    /** Partitions whose entries may have changed without an event since the last scan. */
    private final Set<Integer> unsure = ConcurrentHashMap.newKeySet();
    /** When the scan lists every local entry again. */
    private volatile long refreshAt;

    private volatile ListenerRegistration listening;
    /** How long a claim held by another member goes unchecked: longer than recording it takes. */
    private static final Duration DOUBT = Duration.ofSeconds(5);
    /** When to ask the owner of a claim whether it still works on it, by claim. Only the scan uses it. */
    private final Map<String, Long> doubts = new HashMap<>();
    /** Claims whose owner, still a member, does not work on them: an old copy came back after a cut. */
    private final Set<String> orphans = ConcurrentHashMap.newKeySet();
    /** The claim being recorded by the scan, not yet in {@link #active}. */
    private volatile String claiming;
    /** Whether the last scan held detached jobs back on this side of a cut: logs once. */
    private boolean suspended;
    /** Whether a detached job could not be written during this scan: the others wait for the next one. */
    private boolean starved;

    private final List<BiConsumer<UUID, ExecutionEvent>> listeners = new CopyOnWriteArrayList<>();
    private final Map<UUID, CompletableFuture<Void>> submitting = new ConcurrentHashMap<>();

    @Override
    public AutoCloseable onExecution(BiConsumer<UUID, ExecutionEvent> listener) {
        Objects.requireNonNull(listener);
        BiConsumer<UUID, ExecutionEvent> subscription = listener::accept;
        listeners.add(subscription);
        return () -> listeners.remove(subscription);
    }

    private <T> T insert(Entry entry, Supplier<T> write, Predicate<T> applied) {
        return insert(entry, write, applied, true);
    }

    // A concurrent cancellation or a fast completion can win before the insert returns.
    // Defer its local notification without blocking the scan or a reentrant listener.
    // announce: false for an execution put back whose SUBMITTED was already emitted.
    private <T> T insert(Entry entry, Supplier<T> write, Predicate<T> applied, boolean announce) {
        if (entry.kind() != Kind.JOB || listeners.isEmpty()) return write.get();
        UUID uuid = entry.executionId();
        var pending = new CompletableFuture<Void>();
        submitting.put(uuid, pending);
        try {
            var change = write.get();
            if (announce && applied.test(change)) emit(uuid, ExecutionEvent.SUBMITTED);
            return change;
        } finally {
            submitting.remove(uuid);
            pending.complete(null);
        }
    }

    private void outcome(Entry entry, ExecutionEvent event) {
        if (entry.kind() != Kind.JOB || listeners.isEmpty()) return;
        UUID uuid = entry.executionId();
        var pending = submitting.get(uuid);
        if (pending == null) emit(uuid, event);
        else pending.thenRun(() -> emit(uuid, event));
    }

    private void emit(UUID uuid, ExecutionEvent event) {
        for (var listener : listeners) {
            try {
                listener.accept(uuid, event);
            } catch (RuntimeException | LinkageError | AssertionError failure) {
                System.getLogger(ClusterJobs.class.getName())
                        .log(System.Logger.Level.WARNING, "Execution listener failed");
            }
        }
    }

    Jobs(LegioNode member, MemberContext node, ComputeService compute) {
        this.member = member;
        this.maps = node.maps(ClusterExecutor.SERVICE);
        this.compute = compute;
        this.node = node;
        queue = maps.systemMap(MAP);
        maps.settleWith(MAP, (a, b) -> ((Entry) format.fromBytes(a)).compareCopies((Entry) format.fromBytes(b)));
    }

    /** Where this member stores and reads the final results of detached jobs: the same on every member. */
    void storeResultsWith(JobResults results) {
        this.results = Objects.requireNonNull(results);
    }

    @Override
    public boolean submit(String id, Mandatum<?> task) {
        return add(id, Kind.JOB, null, task);
    }

    @Override
    public boolean submitPlan(String id, Mandatum<?> first, Step... next) {
        return add(id, Kind.JOB, null, first, next);
    }

    /** Puts a decision about a durable batch on disk. Other jobs have nothing to keep. */
    private void record(String id, Entry entry, Decision decision) {
        var controls = entry.detachment().controls();
        if (controls == null || controls.store() == null) return;
        var journal = compute.journal();
        if (journal == null) {
            throw new LegioException("Enable the batch service on this member to control durable batch " + id);
        }
        journal.record(controls.store(), id, decision);
    }

    /**
     * Makes the decision on disk say what the job does. Call it after every change recorded or refused:
     * another member may have changed the job, or recorded its own decision, meanwhile. A job no longer
     * there proves nothing, since its copies may be lost: the last decision stays.
     */
    private void settle(String id, Entry entry) {
        var controls = entry.detachment().controls();
        if (controls == null || controls.store() == null) return;
        Decision written = null;
        while (true) {
            State state = state(id);
            if (state == null) return;
            Decision actual = switch (state) {
                case SUSPENDED -> Decision.PAUSE;
                case CANCELLED -> Decision.CANCEL;
                default -> Decision.RUN;
            };
            if (actual == written) return;
            record(id, entry, actual);
            written = actual;
        }
    }

    State state(String id) {
        Entry entry = current(id);
        return entry == null ? null : entry.status().state();
    }

    @Override
    public JobReceipt submitDetached(String id, JobDefinition definition) {
        return submit(id, definition, node.self().uuid(), false, null);
    }

    /** @param execution execution the new entry carries, or null for a new one */
    JobReceipt submit(
            String id, JobDefinition definition, String submitter, boolean paused, DurableJobs.Execution execution) {
        if (id.isBlank()) throw new IllegalArgumentException("Empty job name");
        JobEncoding.Encoded encoded = JobEncoding.encode(definition);
        if (member.inMaintenance()) throw unavailable(id, "member in maintenance", null);
        long deadline = node.clock().nanos() + compute.operationTimeout().toNanos();
        awaitMajority(id, deadline);
        // The members that just joined must count before this one can leave.
        while (!node.side().settled() && node.clock().nanos() - deadline < 0) {
            pause(id);
            awaitMajority(id, deadline);
        }
        boolean lite = node.self().lite();
        if (!lite && node.backupCount() == 0) {
            throw unavailable(id, "without backups (backupCount 0), a data member cannot leave its job behind", null);
        }
        if (!lite && member.members().stream().filter(m -> !m.lite()).count() < 2) {
            throw unavailable(id, "no other data member to keep it when this one leaves", null);
        }
        Consistency level = lite ? Consistency.AVAILABLE : Consistency.QUORUM;
        long now = node.clock().millis();
        byte[] key = format.toBytes(id);
        Entry candidate = new Entry(
                execution == null ? node.newId() : execution.id().toString(),
                Kind.JOB,
                new Work(encoded.first(), encoded.next()),
                null,
                new Status(
                        paused ? State.SUSPENDED : State.WAITING,
                        null,
                        0,
                        0,
                        1 + encoded.next().size(),
                        0,
                        null),
                0,
                null,
                new Detachment(
                        submitter,
                        encoded.digest(),
                        now,
                        encoded.readers(),
                        encoded.controllers(),
                        definition.resultRetention().toMillis(),
                        0,
                        Controls.of(definition)));
        byte[] entry = format.toBytes(candidate);
        for (int attempt = 0; attempt < MAX_CONFIRMATIONS; attempt++) {
            var put = insert(
                    candidate,
                    () -> confirmed(id, level, key, null, entry, deadline),
                    ServiceMaps.Change::applied,
                    execution == null || !execution.announced());
            if (put.applied()) return new JobReceipt(id, encoded.digest(), Instant.ofEpochMilli(now), true);
            Detachment known = ((Entry) format.fromBytes(put.previous())).detachment();
            if (known == null || !known.definition().equals(encoded.digest())) {
                throw new JobRefusedException(
                        id, JobRefusedException.Reason.CONFLICT, "this identifier has another definition", null);
            }
            // The first request may have ended before enough copies confirmed it: write the entry again.
            if (confirm(id, level, key, put.previous())) {
                return new JobReceipt(id, known.definition(), Instant.ofEpochMilli(known.accepted()), false);
            }
        }
        throw new UnknownOutcomeException(
                "Detached job " + id + " is recorded but changes too often to confirm its copies; send it again", null);
    }

    /** Refuses a request about a detached job on the side of a cut that may not run it. */
    private void awaitMajority(String id, long deadline) {
        while (true) {
            MemberContext.Side side = node.side();
            if (side.allowed()) return;
            if (side.suspended() != null) throw unavailable(id, side.suspended(), null);
            if (node.clock().nanos() - deadline > 0) throw unavailable(id, "the members are still agreeing", null);
            pause(id);
        }
    }

    private void pause(String id) {
        try {
            node.scheduler().sleep(COPIES_POLL);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable(id, "interrupted while waiting", e);
        }
    }

    /** Applies {@code change}, waiting for copies being placed (a member just joined or left) as long as a map would. */
    private ServiceMaps.Change confirmed(
            String id, Consistency level, byte[] key, byte[] expected, byte[] update, long deadline) {
        while (true) {
            try {
                return maps.exchange(level, MAP, key, expected, update);
            } catch (UnknownOutcomeException e) {
                throw unknown(id, e);
            } catch (LegioException e) {
                switch (ServiceMaps.classify(e)) {
                    case SUPERSEDED, PARTIAL -> throw unknown(id, e);
                    case REFUSED, OTHER -> throw unavailable(id, e.getMessage(), e);
                    case RETRYABLE -> {
                        if (node.clock().nanos() - deadline > 0) throw unavailable(id, e.getMessage(), e);
                    }
                }
            }
            pause(id);
        }
    }

    /**
     * The copies that must confirm a change to a detached job: two at least when the cluster keeps any backup,
     * so that a member cut off alone changes nothing before it knows it is.
     */
    private Consistency copies() {
        int copies = node.backupCount() + 1;
        int members = (int) member.members().stream().filter(m -> !m.lite()).count();
        return members < Consistency.QUORUM.required(copies) ? Consistency.AVAILABLE : Consistency.QUORUM;
    }

    /** Whether {@code entry} is still the recorded one, now held by the copies {@code level} asks for. */
    private boolean confirm(String id, Consistency level, byte[] key, byte[] entry) {
        try {
            return maps.exchange(level, MAP, key, entry, entry).applied();
        } catch (LegioException e) {
            throw unknown(id, e);
        }
    }

    private static JobRefusedException unavailable(String id, String message, Throwable cause) {
        return new JobRefusedException(id, JobRefusedException.Reason.UNAVAILABLE, message, cause);
    }

    private static UnknownOutcomeException unknown(String id, LegioException cause) {
        return new UnknownOutcomeException(
                "The request about detached job " + id + " may have been recorded; send it again (" + cause.getMessage()
                        + ")",
                cause);
    }

    @Override
    public boolean cancel(String id) {
        return cancel(id, node.self().uuid());
    }

    /** @param who holder of the rights to use, a member or another submitter */
    boolean cancel(String id, String who) {
        return cancel(id, who, false);
    }

    boolean cancelTask(String id) {
        return cancel(id, node.self().uuid(), true);
    }

    private boolean cancel(String id, String who, boolean taskOnly) {
        String generation = null;
        long deadline = node.clock().nanos() + compute.operationTimeout().toNanos();
        boolean recorded = false;
        while (true) {
            Entry entry = current(id);
            if (entry == null) return false;
            check(id, entry, true, who);
            if (taskOnly) {
                requireTask(entry);
                if (generation != null && !generation.equals(entry.generation())) return false;
                generation = entry.generation();
            }
            if (entry.kind() == Kind.SERVICE) throw new IllegalArgumentException("Remove a service instead: " + id);
            if (entry.status().state().terminal()) {
                if (recorded) settle(id, entry);
                return entry.status().state() == State.CANCELLED;
            }
            if (entry.detachment() == null) {
                if (queue.replace(id, entry, entry.cancel(node.clock().millis()))) {
                    outcome(entry, ExecutionEvent.CANCELLED);
                    return true;
                }
                continue;
            }
            awaitMajority(id, deadline);
            record(id, entry, Decision.CANCEL);
            recorded = true;
            if (confirmed(
                            id,
                            copies(),
                            format.toBytes(id),
                            format.toBytes(entry),
                            format.toBytes(entry.cancel(node.clock().millis())),
                            deadline)
                    .applied()) {
                outcome(entry, ExecutionEvent.CANCELLED);
                settle(id, entry);
                return true;
            }
        }
    }

    private boolean allowed(Entry entry, boolean control) {
        return allowed(entry, control, node.self().uuid());
    }

    private static boolean allowed(Entry entry, boolean control, String who) {
        return entry.detachment() == null || entry.detachment().allows(who, control);
    }

    private void check(String id, Entry entry, boolean control) {
        check(id, entry, control, node.self().uuid());
    }

    private static void check(String id, Entry entry, boolean control, String who) {
        if (!allowed(entry, control, who)) {
            throw new SecurityException("Member cannot " + (control ? "control" : "read") + " detached job " + id);
        }
    }

    @Override
    public boolean schedule(String name, String cron, Mandatum<?> task) {
        return schedule(name, Schedule.cron(cron), task);
    }

    @Override
    public boolean schedule(String id, Schedule when, Mandatum<?> task) {
        return add(id, when.mode() == Schedule.Mode.ONCE ? Kind.JOB : Kind.CRON, when, task);
    }

    @Override
    public List<ScheduledRun> runs(String id) {
        Entry entry = current(id);
        if (entry == null) throw new IllegalArgumentException("Unknown schedule: " + id);
        if (entry.kind() != Kind.CRON) throw new IllegalArgumentException("Not a recurring schedule: " + id);
        return Runs.read(entry.result()).slots().stream().map(this::shown).toList();
    }

    private ScheduledRun shown(Runs.Slot run) {
        Object value = null;
        boolean omitted = run.omitted();
        try {
            if (run.value() != null) value = node.serializer().fromBytes(run.value());
        } catch (RuntimeException | LinkageError unreadable) {
            // Its class comes from an application that this member does not have, or no longer.
            omitted = true;
        }
        return new ScheduledRun(
                run.attempt(), run.due(), run.started(), run.ended(), run.member(), value, omitted, run.error());
    }

    @Override
    public boolean service(String name, Mandatum<?> task) {
        return add(name, Kind.SERVICE, null, task);
    }

    private boolean add(String id, Kind kind, Schedule when, Mandatum<?> task, Step... next) {
        if (member.inMaintenance()) throw new LegioException("Member in maintenance");
        if (id.isBlank()) throw new IllegalArgumentException("Empty job name");
        long due = when == null ? 0 : Timing.first(when, node.clock().millis());
        Entry entry = new Entry(
                node.newId(),
                kind,
                new Work(
                        MemberContext.encodeTask(Objects.requireNonNull(task)),
                        List.of(next).stream().map(MemberContext::encodeTask).toList()),
                kind == Kind.CRON ? when.toString() : null,
                new Status(State.WAITING, null, 0, 0, 1 + next.length, due, null),
                0,
                null,
                null);
        return insert(entry, () -> queue.putIfAbsent(id, entry), Objects::isNull) == null;
    }

    private Entry batchEntry(String id, boolean control) {
        var entry = current(id);
        if (entry == null) throw new IllegalArgumentException("Unknown job");
        check(id, entry, control);
        if (entry.detachment() == null || entry.detachment().controls() == null) {
            throw new IllegalArgumentException("Expected a detached batch");
        }
        return entry;
    }

    /** The batches kept on disk: {@code id}, or all when null. */
    List<Durable> durables(String id) {
        if (id != null) {
            Entry entry = current(id);
            return entry == null ? List.of() : durable(id, entry).toList();
        }
        return queue.entrySet().stream()
                .flatMap(e -> durable(e.getKey(), e.getValue()))
                .sorted(Comparator.comparing(Durable::id))
                .toList();
    }

    private Stream<Durable> durable(String id, Entry entry) {
        var controls = entry.detachment() == null ? null : entry.detachment().controls();
        if (controls == null || controls.store() == null) return Stream.empty();
        var status = entry.status();
        String state = view(entry).state();
        return Stream.of(new Durable(
                id, state, status.owner(), controls.start(), controls.end(), controls.store(), controls.output()));
    }

    BatchView batch(String id) {
        return view(batchEntry(id, false));
    }

    private BatchView view(Entry entry) {
        var controls = entry.detachment().controls();
        var status = visible(entry).status();
        boolean paused = entry.status().state() == State.SUSPENDED;
        String state = paused ? "PAUSED" : status.state().name();
        String revision = String.join(
                ":",
                entry.generation(),
                Long.toString(controls.changes()),
                Long.toString(status.attempts()),
                Integer.toString(status.completedSteps()),
                state);
        return new BatchView(state, revision, controls.start(), controls.end(), controls.history());
    }

    private static void match(BatchView view, String revision) {
        if (!view.revision().equals(revision)) throw new IllegalStateException("Stale batch revision");
    }

    List<BatchRow> page(String id, String revision, long index, int limit) {
        var entry = batchEntry(id, false);
        var snapshot = view(entry);
        match(snapshot, revision);
        if (limit < 1 || limit > 256 || index < snapshot.start() || index > snapshot.end()) {
            throw new IllegalArgumentException("Invalid batch page");
        }
        if (!snapshot.state().equals("SUCCEEDED")) throw new IllegalStateException("Batch not complete");
        var value = decodeResult(results.read(id, entry.generation(), entry.result()));
        if (!(value instanceof MapOutput output)) throw new IllegalStateException("Missing batch output");
        var rows = member.<Long, Object>memberMap(output.name());
        var page = new ArrayList<BatchRow>();
        long end = index + Math.min(limit, snapshot.end() - index);
        for (long i = index; i < end; i++) {
            if (!(rows.get(i) instanceof IndexedResult item)) throw new IllegalStateException("Missing row");
            var row = item.asRow();
            if (row.index() != i) throw new IllegalStateException("Unexpected row");
            page.add(row);
        }
        match(batch(id), revision);
        return List.copyOf(page);
    }

    BatchView control(String id, String revision, BatchAction action) {
        long deadline = node.clock().nanos() + compute.operationTimeout().toNanos();
        awaitMajority(id, deadline);
        var entry = batchEntry(id, true);
        match(view(entry), revision);
        var s = entry.status();
        if (s.state().terminal()) throw new IllegalStateException("Batch already finished");
        boolean paused = s.state() == State.SUSPENDED;
        if (action != BatchAction.CANCEL && paused != (action == BatchAction.RESUME)) {
            throw new IllegalStateException("Invalid batch transition");
        }
        var state = switch (action) {
            case PAUSE -> State.SUSPENDED;
            case RESUME -> State.WAITING;
            case CANCEL -> State.CANCELLED;
        };
        var status = new Status(state, null, s.attempts(), s.completedSteps(), s.steps(), 0, null);
        String event = node.clock().millis() + " " + node.self().uuid() + " " + action;
        var next = new Entry(
                entry.generation(),
                entry.kind(),
                state == State.CANCELLED ? null : entry.task(),
                null,
                status,
                0,
                null,
                entry.detachment().changed(event),
                state == State.CANCELLED ? node.clock().millis() : 0);
        if (action != BatchAction.RESUME) {
            record(id, entry, action == BatchAction.PAUSE ? Decision.PAUSE : Decision.CANCEL);
        }
        var change = confirmed(id, copies(), format.toBytes(id), format.toBytes(entry), format.toBytes(next), deadline);
        if (change.applied() && state == State.CANCELLED) outcome(entry, ExecutionEvent.CANCELLED);
        settle(id, entry);
        if (!change.applied()) throw new IllegalStateException("Concurrent batch change");
        return view(next);
    }

    @Override
    public java.util.Optional<UUID> executionId(String id) {
        Entry entry = current(id);
        if (entry == null || entry.kind() != Kind.JOB) return java.util.Optional.empty();
        check(id, entry, false);
        return java.util.Optional.of(entry.executionId());
    }

    @Override
    public Status status(String id) {
        return status(id, node.self().uuid());
    }

    /** @param who holder of the rights to use, a member or another submitter */
    Status status(String id, String who) {
        Entry entry = current(id);
        if (entry == null) return null;
        check(id, entry, false, who);
        return visible(entry).status();
    }

    /** The entry as this member shows it: a result past its retention, a job this side may not run. */
    private Entry visible(Entry entry) {
        if (entry.detachment() == null) return entry;
        return entry.at(node.clock().millis()).suspended(node.side().suspended());
    }

    /**
     * Reads a finite job's final result without waiting for completion.
     *
     * @param id identifier supplied when submitting the job
     * @return the decoded result, possibly {@code null}
     * @throws IllegalArgumentException if the job is unknown or has been removed
     * @throws IllegalStateException if the job has no terminal state yet
     * @throws JobResultExpiredException if the detached job succeeded and its result expired
     * @throws LegioException if the job failed or its output map no longer has the expected size
     * @throws CancellationException if the job was cancelled
     * @throws SecurityException if the job is detached and this member may not read it
     */
    @Override
    public Object result(String id) {
        Entry entry = current(id);
        if (entry == null) throw new IllegalArgumentException("Unknown job: " + id);
        check(id, entry, false);
        return result(id, entry);
    }

    private Object result(String id, Entry entry) {
        return switch (entry.at(node.clock().millis()).status().state()) {
            case SUCCEEDED -> {
                if (entry.detachment() != null)
                    yield decodeResult(results.read(id, entry.generation(), entry.result()));
                yield entry.result() == null ? null : node.serializer().fromBytes(entry.result());
            }
            case EXPIRED -> throw new JobResultExpiredException(id);
            case CANCELLED -> throw new CancellationException("Job was cancelled: " + id);
            case FAILED -> throw new JobFailedException(entry.status().error());
            default -> {
                String suspended = visible(entry).status().state() == State.SUSPENDED
                        ? " (" + node.side().suspended() + ")"
                        : "";
                throw new IllegalStateException("Job has not finished: " + id + suspended);
            }
        };
    }

    private static void requireTask(Entry entry) {
        if (entry.detachment() == null || entry.detachment().controls() != null)
            throw new IllegalArgumentException("Expected a detached task");
    }

    private Entry task(String id, boolean control) {
        var entry = current(id);
        if (entry != null) {
            check(id, entry, control);
            requireTask(entry);
        }
        return entry;
    }

    Status taskStatus(String id) {
        var entry = task(id, false);
        return entry == null ? null : visible(entry).status();
    }

    <T> T taskResult(String id, boolean take, Function<Object, T> project) {
        var entry = task(id, take);
        if (entry == null) throw new IllegalArgumentException("Unknown task");
        // Even a user-defined toString may fail. Project before removing the exact record we read.
        var value = project.apply(result(id, entry));
        if (take && !release(id, entry)) throw new IllegalStateException("Task result changed or taken");
        return value;
    }

    boolean releaseResult(String id) {
        var entry = task(id, true);
        if (entry == null) return false;
        if (!entry.status().state().terminal()) throw new IllegalStateException("Task has not finished");
        return release(id, entry);
    }

    // Never call remove(id) here. It follows replacements, including a new execution under the same ID.
    private boolean release(String id, Entry entry) {
        long deadline = node.clock().nanos() + compute.operationTimeout().toNanos();
        awaitMajority(id, deadline);
        try {
            return confirmed(id, copies(), format.toBytes(id), format.toBytes(entry), null, deadline)
                    .applied();
        } catch (UnknownOutcomeException lost) {
            throw new UnknownOutcomeException("Task result may already have been removed. Check its status.", lost);
        }
    }

    @Override
    public boolean remove(String id) {
        return remove(id, node.self().uuid());
    }

    /** @param who holder of the rights to use, a member or another submitter */
    boolean remove(String id, String who) {
        long deadline = node.clock().nanos() + compute.operationTimeout().toNanos();
        while (true) {
            Entry entry = current(id);
            if (entry == null) return false;
            check(id, entry, true, who);
            if (entry.detachment() == null) {
                if (queue.remove(id, entry)) {
                    if (!entry.status().state().terminal()) outcome(entry, ExecutionEvent.UNKNOWN);
                    return true;
                }
                continue;
            }
            awaitMajority(id, deadline);
            record(id, entry, Decision.REMOVE);
            if (confirmed(id, copies(), format.toBytes(id), format.toBytes(entry), null, deadline)
                    .applied()) {
                if (!entry.status().state().terminal()) outcome(entry, ExecutionEvent.UNKNOWN);
                // Whoever lost against this removal may have recorded its own decision meanwhile.
                record(id, entry, Decision.REMOVE);
                return true;
            }
        }
    }

    void start() {
        if (node.self().lite()) return;
        compute.answerClaimsWith(this::holds);
        listening = maps.listenPrimary(MAP, new ServiceMaps.PrimaryListener() {
            @Override
            public void changed(byte[] key) {
                changed.add((String) format.fromBytes(key));
            }

            @Override
            public void unsure(int partition) {
                unsure.add(partition);
            }
        });
        node.scheduler().repeat(SCAN, () -> {
            node.watchSide();
            if (member.inMaintenance() && active.isEmpty()) return;
            if (scanning.compareAndSet(false, true))
                node.scheduler().execute("jobs", () -> {
                    try {
                        scan();
                    } catch (RuntimeException e) {
                        log(e);
                    } finally {
                        scanning.set(false);
                    }
                });
        });
    }

    boolean busy() {
        return active.values().stream()
                        .anyMatch(r -> !r.dropped() || !r.future().isDone())
                || scanning.get();
    }

    private void scan() {
        if (member.inMaintenance() && active.isEmpty()) return;
        MemberContext.Side side = node.side();
        starved = false;
        removals = 0;
        boolean heldBack = false;
        for (String id : List.copyOf(active.keySet())) {
            try {
                Run run = active.get(id);
                Entry entry = read(id);
                if (entry == null
                        || !entry.generation().equals(run.claim().generation())
                        || !entry.status().equals(run.claim().status())) {
                    run.interrupt().run();
                    if (!run.future().isDone()) {
                        // If a cut ends with this claim recorded again, it is released: its outcome is lost.
                        if (run.claim().detachment() != null) active.put(id, run.drop());
                        continue;
                    }
                } else if (entry.kind() == Kind.SERVICE && !local(id)) {
                    run.interrupt().run();
                    if (!run.future().isDone()) continue;
                    queue.replace(
                            id, entry, entry.finish(null, null, node.clock().millis()));
                } else if (entry.detachment() != null && !side.allowed()) {
                    // Suspended: the step stops, and runs again on resume.
                    if (side.suspended() == null) continue; // not known yet
                    heldBack = true;
                    active.put(id, run.drop());
                    run.interrupt().run();
                    continue;
                } else if (run.future().isDone()) {
                    if (!finish(id, run)) continue;
                } else continue;
                active.remove(id);
            } catch (RuntimeException e) {
                log(e);
            }
        }
        gather();
        Set<String> checked = new HashSet<>();
        for (String id : List.copyOf(open)) {
            if (member.inMaintenance()) return;
            if (active.containsKey(id)) continue;
            try {
                if (local(id)) heldBack |= place(id, side, checked);
                else open.remove(id); // the listener tells when the partition comes back
            } catch (RuntimeException e) {
                log(e);
            } finally {
                claiming = null;
            }
        }
        size = new Size(open.size() + parked.size(), finished);
        doubts.keySet().retainAll(checked);
        orphans.retainAll(checked);
        if (suspended ? side.allowed() : heldBack) {
            suspended = heldBack;
            System.getLogger(ClusterJobs.class.getName())
                    .log(
                            heldBack ? System.Logger.Level.WARNING : System.Logger.Level.INFO,
                            heldBack ? "Detached jobs " + side.suspended() : "Detached jobs resumed");
        }
    }

    /** Opens the entries that changed or whose time has come, and from time to time every local one. */
    private void gather() {
        for (Iterator<String> it = changed.iterator(); it.hasNext(); ) {
            reopen(it.next());
            it.remove();
        }
        long now = node.clock().millis();
        if (now >= refreshAt) {
            unsure.clear();
            Set<String> local = queue.localKeySet();
            entriesRead.addAndGet(local.size());
            open.clear();
            parked.clear();
            finished = 0;
            wakes.clear();
            open.addAll(local);
            refreshAt = now + REFRESH.toMillis();
            return;
        }
        for (int partition : List.copyOf(unsure)) {
            unsure.remove(partition);
            List<byte[]> keys = compute.isPrimary(partition) ? compute.primaryKeys(MAP, partition) : null;
            if (keys == null) {
                unsure.add(partition); // not served, or not any more: read it once it is
                continue;
            }
            entriesRead.addAndGet(keys.size());
            for (byte[] key : keys) reopen((String) format.fromBytes(key));
        }
        while (!wakes.isEmpty() && wakes.peek().at() <= now) {
            Wake due = wakes.poll();
            Parked entry = parked.get(due.id());
            if (entry != null && entry.at() == due.at()) reopen(due.id());
        }
    }

    private void reopen(String id) {
        Parked entry = parked.remove(id);
        if (entry != null && entry.finished()) finished--;
        open.add(id);
    }

    /** Leaves an open entry alone until it changes, or until {@code at}. */
    private void park(String id, long at, boolean over) {
        open.remove(id);
        parked.put(id, new Parked(at, over));
        if (over) finished++;
        if (at != Long.MAX_VALUE) wakes.add(new Wake(at, id));
    }

    /** Whether this member is the primary of {@code id}. */
    private boolean local(String id) {
        return compute.isPrimary(maps.partitionOf(MAP, format.toBytes(id)));
    }

    /** Whether the outcome is recorded, or no longer wanted; else the next scan tries again. */
    private boolean finish(String id, Run run) {
        Entry entry = run.claim();
        if (run.dropped()) return change(id, entry, entry.release(null)) != null;
        Entry next;
        try {
            next = entry.finish(run.future().getNow(null), null, node.clock().millis());
        } catch (CompletionException e) {
            // Placement failed before execution, or the step could not go on during the maintenance of its
            // member. Release the claim for another try.
            if (!(e.getCause() instanceof TaskFailure) || entry.detachment() != null && member.inMaintenance()) {
                next = entry.release(e.getMessage());
            } else {
                next = entry.finish(
                        null, e.getCause().getMessage(), node.clock().millis());
            }
        }
        Boolean applied =
                entry.detachment() == null ? Boolean.valueOf(queue.replace(id, entry, next)) : change(id, entry, next);
        if (Boolean.TRUE.equals(applied)) {
            switch (next.status().state()) {
                case SUCCEEDED -> outcome(entry, ExecutionEvent.SUCCEEDED);
                case FAILED -> outcome(entry, ExecutionEvent.FAILED);
                default -> {} // intermediate step or retry
            }
        }
        return applied != null;
    }

    /**
     * Records the next state of a detached job, {@code null} to remove it. Returns {@code null} when it must try
     * again: too few copies, or suspended since.
     */
    private Boolean change(String id, Entry entry, Entry next) {
        if (starved || !node.side().allowed()) return null;
        try {
            byte[] update = next == null ? null : format.toBytes(next);
            return maps.exchange(copies(), MAP, format.toBytes(id), format.toBytes(entry), update)
                    .applied();
        } catch (LegioException e) {
            var reason = ServiceMaps.classify(e);
            if (reason == ServiceMaps.Failure.OTHER || reason == ServiceMaps.Failure.SUPERSEDED) throw e;
            starved = true;
            if (reason == ServiceMaps.Failure.PARTIAL) throw unknown(id, e);
            return null;
        }
    }

    /**
     * Claims {@code id} if its turn has come; whether the cut keeps this member from running it. Adds to
     * {@code checked} the claim of another member it looked at.
     */
    private boolean place(String id, MemberContext.Side side, Set<String> checked) {
        Entry entry = read(id);
        if (entry == null) {
            open.remove(id);
            return false;
        }
        if (entry.detachment() != null && !entry.status().state().terminal() && !side.allowed())
            return side.suspended() != null;
        // A stored suspension is an explicit pause. A partition only changes visible().
        if (entry.status().state() == State.SUSPENDED) return false;
        if (entry.task() == null) {
            long now = node.clock().millis();
            long removable = entry.removableAt(compute.jobRetention().toMillis());
            if (now >= removable) {
                retire(id, entry, now);
            } else if (entry.detachment() != null && entry.status().state() == State.SUCCEEDED) {
                // Drop only the payload, never the rights or the identifier. A concurrent removal or
                // resubmission (new generation) wins over this scan.
                Entry visible = entry.at(now);
                if (visible == entry) park(id, entry.detachment().expiresAt(), true);
                else queue.replace(id, entry, visible);
            } else park(id, removable, true);
            return false;
        }
        if (entry.status().state() == State.WAITING
                && entry.status().dueMillis() > node.clock().millis()) {
            park(id, entry.status().dueMillis(), false);
            return false;
        }
        if (entry.status().dueMillis() > node.clock().millis()) return false;
        if (entry.status().state() == State.RUNNING) {
            if (!node.self().uuid().equals(entry.status().owner()) && held(entry)) {
                verify(id, entry, checked);
                return false;
            }
            // A recurring claim consumes its due time. A dead runner may already have produced side effects.
            if (entry.kind() == Kind.CRON) {
                queue.replace(id, entry, entry.finish(null, LOST, node.clock().millis()));
                return false;
            }
        }
        Entry claim = entry.claim(
                node.self().uuid(),
                compute.generation(node.self().uuid()),
                node.clock().millis());
        boolean claimed;
        claiming = name(claim);
        try {
            claimed = entry.detachment() == null
                    ? queue.replace(id, entry, claim)
                    : Boolean.TRUE.equals(change(id, entry, claim));
        } catch (UnknownOutcomeException e) {
            // Perhaps recorded, without a run behind it: released by the next scan if it is.
            if (entry.detachment() != null)
                active.put(id, new Run(claim, CompletableFuture.completedFuture(null), () -> {}, true));
            throw e;
        }
        if (claimed) {
            var context = new ComputeService.Context(
                    claim.generation() + "/" + id,
                    claim.kind().name(),
                    claim.status().completedSteps(),
                    claim.status().attempts());
            if (entry.kind() == Kind.SERVICE) {
                ComputeService.Service service =
                        compute.startService(entry.task().current(), context);
                active.put(id, new Run(claim, service.completion(), service.interrupt()));
            } else {
                String payer = claim.detachment() == null
                        ? node.self().uuid()
                        : claim.detachment().submitter();
                var task = compute.submit(node.self(), entry.task().current(), context, payer);
                var outcome = claim.publishes()
                        ? task.thenApplyAsync(
                                value -> publish(id, claim, value),
                                action -> node.scheduler().execute("job-result", action))
                        : claim.delayed() ? task.thenApply(Jobs::bounded) : task;
                active.put(id, new Run(claim, outcome, () -> task.cancel(true)));
            }
        }
        return false;
    }

    /**
     * Removes a job whose retention is over, as {@link #remove} does, unless it changed since. What one scan
     * leaves is shared out between the next ones; a job that could not be removed waits for the next full pass.
     */
    private void retire(String id, Entry entry, long now) {
        int rank = removals++;
        if (rank >= REMOVALS_PER_SCAN) {
            park(id, now + rank / REMOVALS_PER_SCAN * SCAN.toMillis(), true);
            return;
        }
        park(id, now + REFRESH.toMillis(), true);
        try {
            if (entry.detachment() == null) queue.remove(id, entry);
            else change(id, entry, null);
        } catch (RuntimeException e) {
            removals = Math.max(removals, REMOVALS_PER_SCAN); // the next one would probably fail too
            throw e;
        }
    }

    /** Releases the claim of a member that no longer works on it, asking that member from time to time. */
    private void verify(String id, Entry entry, Set<String> checked) {
        String claim = name(entry);
        checked.add(claim);
        if (orphans.contains(claim)) {
            if (entry.detachment() == null)
                queue.replace(id, entry, entry.disown(node.clock().millis()));
            else if (change(id, entry, entry.release(null)) == null) return;
            orphans.remove(claim);
            return;
        }
        long now = node.clock().millis();
        Long due = doubts.putIfAbsent(claim, now + DOUBT.toMillis());
        if (due == null || now < due) return;
        doubts.put(claim, now + DOUBT.toMillis());
        for (Member member : member.members()) {
            if (member.uuid().equals(entry.status().owner())) {
                node.scheduler().execute("job-claim", () -> {
                    if (compute.disowned(member, claim)) orphans.add(claim);
                });
            }
        }
    }

    /** Whether this member works on {@code claim}, or is recording it or its outcome. */
    private boolean holds(String claim) {
        return claim.equals(claiming) || active.values().stream().anyMatch(run -> claim.equals(name(run.claim())));
    }

    /** Names one attempt at one step of one submission. Two sides of a cut can make the same attempt. */
    private static String name(Entry claim) {
        return claim.generation() + "#" + claim.status().attempts() + "@"
                + claim.status().owner();
    }

    /** Whether the process that claimed {@code entry} is still a member. */
    private boolean held(Entry entry) {
        String owner = entry.status().owner();
        return member.members().stream().anyMatch(m -> m.uuid().equals(owner))
                && compute.generation(owner) <= entry.process();
    }

    /** A result stays in every copy of the record until its removal: large ones belong in a map. */
    private static byte[] bounded(byte[] value) {
        if (value != null && value.length > JobResults.LIMIT) {
            throw new TaskFailure("The result exceeds 256 KiB. Return a ClusterJobs.MapOutput instead.", null);
        }
        return value;
    }

    private byte[] publish(String id, Entry claim, byte[] value) {
        try {
            if (value != null && value.length > JobResults.LIMIT) {
                throw new LegioException("Detached result exceeds 256 KiB. Return a ClusterJobs.MapOutput instead.");
            }
            JobResults store = results;
            byte[] kept = store.publish(id, claim.generation(), value);
            byte[] stored = store.read(id, claim.generation(), kept);
            if (!Arrays.equals(value, stored)) throw new LegioException("Incomplete stored result");
            decodeResult(stored);
            return kept;
        } catch (Exception e) {
            throw new TaskFailure("Cannot store the result: " + e, null);
        }
    }

    private Object decodeResult(byte[] value) {
        Object result = value == null ? null : node.serializer().fromBytes(value);
        if (result instanceof MapOutput map && member.memberMap(map.name()).size() != map.entries()) {
            throw new LegioException(
                    "Incomplete output map " + map.name() + ", expected " + map.entries() + " entries");
        }
        return result;
    }

    private Entry read(String id) {
        entriesRead.incrementAndGet();
        return current(id);
    }

    /** Do not authorize a read or a cancellation against a cached entry for an older generation. */
    private Entry current(String id) {
        byte[] raw = maps.primary(MAP, format.toBytes(Objects.requireNonNull(id)));
        return raw == null ? null : (Entry) format.fromBytes(raw);
    }

    /** {@return what the last scan found, or null on a member that does none} A member in maintenance leaves its jobs. */
    Size size() {
        return size != null && member.inMaintenance() ? new Size(0, 0) : size;
    }

    /** {@return how many entries the scans listed or read so far} For tests. */
    long entriesRead() {
        return entriesRead.get();
    }

    /** From now on, only the full passes find what changed. For tests. */
    void stopListening() {
        listening.close();
    }

    /** From now on, no full pass: only the listener tells what changed. For tests. */
    void stopRefreshing() {
        refreshAt = Long.MAX_VALUE;
    }

    /** Records a claim of this member on {@code id} without working on it. For tests. */
    boolean claimIdly(String id) {
        String self = node.self().uuid();
        Entry entry = current(id);
        return queue.replace(
                id,
                entry,
                entry.claim(self, compute.generation(self), node.clock().millis()));
    }

    /** The attempt in progress here on {@code id}, as {@code attempt@member}; null when there is none. For tests. */
    String attemptInProgress(String id) {
        Run run = active.get(id);
        if (run == null || run.future().isDone()) return null;
        return run.claim().status().attempts() + "@" + run.claim().status().owner();
    }

    /** Stops working on {@code id} without writing anything. For tests. */
    void forget(String id) {
        Run run = active.remove(id);
        if (run != null) run.interrupt().run();
    }

    private void log(RuntimeException error) {
        if (node.isRunning())
            System.getLogger(ClusterJobs.class.getName()).log(System.Logger.Level.WARNING, "Job scan failed", error);
    }

    @Override
    public List<Registration> registrations() {
        return queue.entrySet().stream()
                .filter(e -> allowed(e.getValue(), false))
                .map(e -> new Registration(
                        e.getKey(),
                        e.getValue().kind(),
                        e.getValue().cron(),
                        visible(e.getValue()).status()))
                .sorted(java.util.Comparator.comparing(Registration::id))
                .toList();
    }
}
