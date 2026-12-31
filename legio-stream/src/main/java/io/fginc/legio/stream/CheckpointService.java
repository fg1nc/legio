package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.protocol.Messenger;
import io.fginc.legio.engine.EngineHost.Maps;
import io.fginc.legio.engine.EngineHost.Membership;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.stream.CheckpointMessages.Acknowledged;
import io.fginc.legio.stream.CheckpointMessages.Ended;
import io.fginc.legio.stream.CheckpointMessages.Status;
import io.fginc.legio.stream.api.SubtaskId;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

/**
 * Checkpoints of the stream jobs, kept in the cluster: aligned snapshots taken every
 * {@code interval}, from which a job that restarts goes on as if it had never stopped.
 *
 * <p><b>Who triggers.</b> The job's coordinator calls {@link #begin} when the job starts, restarts or
 * moves to another coordinator. It writes the {@link CheckpointRecord} under the job mandate or,
 * without fixed voters, in {@link #JOBS} by compare-and-set and triggers from then on. Each trigger, completion and abort is a
 * compare-and-set on the record written before: a member whose write fails was replaced by another
 * {@code begin} and stops. Numbers come from the record, so a new coordinator goes on from the
 * highest number used and never reuses one; every source of a job injects the same number.
 *
 * <p><b>A checkpoint.</b> The coordinator tells participating workers, in a {@link Status} sent at each
 * change and again every second, which checkpoint the sources inject; {@link #barrier} answers from
 * that, without network. A subtask's {@link #acknowledge} writes its snapshot in the map
 * {@link #STATES}, cut in pieces of {@value #CHUNK} bytes, then tells the triggering member
 * ({@link Acknowledged}). Once every subtask given to {@code begin} acknowledged it, the checkpoint is
 * complete: the record says so, then the members learn it from the next status and call their
 * {@link #onComplete} listeners. A checkpoint still incomplete after {@code timeout}, or in progress
 * when the job begins again, is aborted, and the next one starts after {@code interval}. One
 * checkpoint runs at a time.
 *
 * <p><b>Generations.</b> Each deployment of a job has a new generation, and {@code begin} names the
 * subtasks of the new one. The triggering member counts only the acknowledgements of that
 * generation; the statuses carry it, so that the sources of an earlier one, still running on a
 * member that missed their stop, get no barrier and their acknowledgements are dropped where they are
 * made. Snapshots are kept under the generation that wrote them, and the record names the generation
 * that completed the last checkpoint: what a subtask left behind cannot overwrite what the current
 * one acknowledged, and {@link #restore} reads the snapshot of the completing generation.
 *
 * <p><b>Storage.</b> Each checkpoint writes every subtask's snapshot once in a map with the cluster's
 * backups: about {@code (1 + backups) × total state} bytes held per kept checkpoint, two at most at
 * any time (the last complete one and the one in progress). The snapshots of older and aborted
 * checkpoints are removed by the member that completes the next one. One worker also checks
 * every {@value #SWEEP_SECONDS} seconds for snapshots of no use.
 *
 * <p><b>Restore.</b> {@link #restore} reads the record, then the subtask's snapshot in the last
 * complete checkpoint: one map read per piece in the absence of concurrent cleanup.
 */
public final class CheckpointService implements Checkpoints {

    private static final System.Logger LOG = System.getLogger(CheckpointService.class.getName());

    /** The map that holds the checkpoint record of each job, by job id. */
    public static final String JOBS = io.fginc.legio.stream.api.Streams.SERVICE.controlPrefix() + "checkpoints";

    /** The map that holds the snapshots of the subtasks, in pieces. */
    public static final String STATES = io.fginc.legio.stream.api.Streams.SERVICE.controlPrefix() + "snapshots";

    /** Bytes of a snapshot per map entry. */
    static final int CHUNK = 256 * 1024;

    static final int SWEEP_SECONDS = 10;

    /** Pieces of one snapshot written at the same time. */
    static final int WRITERS = 8;

    /** How often a triggering member tells where the checkpoints stand, even when nothing changed. */
    private static final Duration RESEND = Duration.ofSeconds(1);

    /** Pause before writing a record again after an unknown outcome. */
    private static final Duration RETRY = Duration.ofMillis(100);

    private final Duration interval;
    private final Duration timeout;
    private final Duration operationTimeout;
    private final Clock clock;
    private final ServiceScheduler scheduler;
    private final Membership membership;
    private final Maps maps;
    private final Messenger messenger;
    private final Serializer format;
    private final StreamRegistry registry;

    /** What this member knows of each job, from the statuses. */
    private final ConcurrentMap<String, JobView> views = new ConcurrentHashMap<>();
    /** The jobs this member triggers the checkpoints of. */
    private final ConcurrentMap<String, Trigger> triggers = new ConcurrentHashMap<>();
    /** The last checkpoint each source subtask of this member injected. */
    private final ConcurrentMap<SubtaskId, Long> injected = new ConcurrentHashMap<>();

    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong aborted = new AtomicLong();
    private final AtomicLong fenced = new AtomicLong();

    private volatile boolean running = true;

    /**
     * @param interval         time between the end of a checkpoint and the start of the next, for
     *                         {@link #begin(String, Collection)}; zero when this member takes none itself
     * @param timeout          how long a checkpoint may take before it is aborted, likewise; positive
     * @param operationTimeout how long a write of a record may be retried
     * @param maps             the cluster's maps without client-side encryption
     */
    public CheckpointService(
            Duration interval,
            Duration timeout,
            Duration operationTimeout,
            Clock clock,
            ServiceScheduler scheduler,
            Membership membership,
            Maps maps,
            Messenger messenger,
            Serializer format,
            StreamRegistry registry) {
        this.registry = registry;
        this.format = format;
        if (interval.isNegative() || !timeout.isPositive()) {
            throw new IllegalArgumentException(
                    "Checkpoint interval must not be negative, and timeout must be positive");
        }
        this.interval = interval;
        this.timeout = timeout;
        this.operationTimeout = operationTimeout;
        this.clock = clock;
        this.scheduler = scheduler;
        this.membership = membership;
        this.maps = maps;
        this.messenger = messenger;
    }

    public void registerHandlers() {
        messenger.register(Status.TYPE, s -> {
            onStatus(s);
            return new io.fginc.legio.compute.protocol.Ack();
        });
        messenger.register(Acknowledged.TYPE, a -> {
            onAcknowledged(a);
            return new io.fginc.legio.compute.protocol.Ack();
        });
        messenger.register(Ended.TYPE, e -> {
            Trigger trigger = triggers.remove(e.job());
            if (trigger != null) {
                trigger.stop();
            }
            forget(e.job());
            return new io.fginc.legio.compute.protocol.Ack();
        });
    }

    /** Starts removing the snapshots of no use. */
    public void start() {
        scheduler.repeat(
                Duration.ofSeconds(SWEEP_SECONDS), () -> scheduler.execute("stream-checkpoint-sweep", this::sweep));
    }

    /** Stops triggering: the coordinator that takes the jobs over begins them again elsewhere. */
    public void stop() {
        running = false;
        triggers.values().forEach(Trigger::stop);
        triggers.clear();
    }

    /** Checkpoints completed by this member since it started. */
    public long completedCount() {
        return completed.get();
    }

    /** Checkpoints this member aborted since it started. */
    public long abortedCount() {
        return aborted.get();
    }

    /** Acknowledgements this member turned away since it started: of subtasks of a replaced generation. */
    public long fencedCount() {
        return fenced.get();
    }

    // --- Checkpoints --------------------------------------------------------------------------

    @Override
    public long barrier(SubtaskId source) {
        JobView view = views.get(source.job());
        if (view == null) {
            return NONE;
        }
        long pending = view.pending(source.generation());
        if (pending == NONE) {
            return NONE;
        }
        Long last = injected.get(source);
        if (last != null && last >= pending) {
            return NONE;
        }
        if (injected.put(source, pending) == null) {
            // A new source subtask: those of the job's earlier generations on this member are gone.
            injected.keySet().removeIf(s -> s.job().equals(source.job()) && s.generation() < source.generation());
        }
        return pending;
    }

    @Override
    public void acknowledge(SubtaskId subtask, long checkpoint, byte[] state) {
        if (!running) {
            return;
        }
        JobView view = views.get(subtask.job());
        if (view != null && view.stale(subtask.generation())) {
            fenced.incrementAndGet();
            return;
        }
        scheduler.execute("stream-checkpoint-ack", () -> store(subtask, checkpoint, state));
    }

    @Override
    public Restored restore(SubtaskId subtask) {
        byte[] bytes = readRecord(subtask.job());
        if (bytes == null) {
            return null;
        }
        CheckpointRecord record = CheckpointRecord.decode(bytes);
        long start = clock.nanos();
        while (record.lastComplete() != NONE) {
            Restored restored = readSnapshot(subtask, record);
            if (restored != null) {
                return restored;
            }
            // Completion publishes the new record before reclaiming the previous snapshot.
            // If cleanup overtook any read, discard every piece and read the newer checkpoint from scratch.
            byte[] current = readRecord(subtask.job());
            CheckpointRecord next = current == null ? null : CheckpointRecord.decode(current);
            if (next == null || next.lastComplete() <= record.lastComplete()) {
                throw new LegioException(
                        "Missing snapshot data for " + subtask + " in checkpoint " + record.lastComplete());
            }
            if (clock.nanos() - start >= operationTimeout.toNanos()) {
                throw new LegioException(
                        "Checkpoints advanced during restore of " + subtask + " for " + operationTimeout);
            }
            record = next;
        }
        return null;
    }

    @Override
    public Restored restore(SubtaskId subtask, Start from) {
        if (from.checkpoint() == NONE) {
            return null;
        }
        Restored restored = readSnapshot(subtask, from.checkpoint(), from.generation());
        if (restored == null) {
            throw new LegioException("Missing snapshot data for " + subtask + " in checkpoint " + from.checkpoint());
        }
        return restored;
    }

    // Each attempt reads one complete checkpoint. If cleanup wins, discard all the
    // operators already copied before following a strictly newer published record.
    io.fginc.legio.stream.api.StreamEngine.Saved export(String job, byte[] plan, int[] parallelism) {
        var raw = readRecord(job);
        if (raw == null) throw new IllegalStateException("No checkpoint available");
        var record = CheckpointRecord.decode(raw);
        if (record.lastComplete() == NONE) throw new IllegalStateException("No complete checkpoint yet");
        long start = clock.nanos();
        while (true) {
            var operators = copyOperators(job, parallelism, record);
            if (operators != null) {
                return new io.fginc.legio.stream.api.StreamEngine.Saved(record.lastComplete(), plan.clone(), operators);
            }
            byte[] current = readRecord(job);
            var next = current == null ? null : CheckpointRecord.decode(current);
            if (next == null || next.lastComplete() <= record.lastComplete()) {
                throw new LegioException(
                        "Missing snapshot data for " + job + " in checkpoint " + record.lastComplete());
            }
            if (clock.nanos() - start >= operationTimeout.toNanos()) {
                throw new LegioException("Checkpoints advanced during export of " + job + " for " + operationTimeout);
            }
            record = next;
        }
    }

    private List<List<byte[]>> copyOperators(String job, int[] parallelism, CheckpointRecord record) {
        var operators = new ArrayList<List<byte[]>>();
        for (int op = 0; op < parallelism.length; op++) {
            var group = new ArrayList<byte[]>();
            for (int i = 0; i < parallelism[op]; i++) {
                var restored = readSnapshot(new SubtaskId(job, op, i), record);
                if (restored == null) return null;
                group.add(restored.state());
            }
            operators.add(List.copyOf(group));
        }
        return List.copyOf(operators);
    }

    /** Reads one checkpoint only. A missing piece may mean that a newer checkpoint superseded it. */
    private Restored readSnapshot(SubtaskId subtask, CheckpointRecord record) {
        return readSnapshot(subtask, record.lastComplete(), record.completeGeneration());
    }

    private Restored readSnapshot(SubtaskId subtask, long checkpoint, long generation) {
        SubtaskId writer = subtask.inGeneration(generation);
        byte[] first = readState(stateKey(writer, checkpoint, 0));
        if (first == null) {
            return null;
        }
        ByteBuffer head = ByteBuffer.wrap(first);
        int chunks = head.getInt();
        byte[] state;
        if (chunks == 1) {
            state = Arrays.copyOfRange(first, Integer.BYTES, first.length);
        } else {
            List<byte[]> pieces = new ArrayList<>(chunks);
            pieces.add(Arrays.copyOfRange(first, Integer.BYTES, first.length));
            for (int c = 1; c < chunks; c++) {
                byte[] piece = readState(stateKey(writer, checkpoint, c));
                if (piece == null) {
                    return null;
                }
                pieces.add(piece);
            }
            state = join(pieces);
        }
        return new Restored(checkpoint, state);
    }

    @Override
    public AutoCloseable onComplete(String job, LongConsumer listener) {
        JobView view = view(job);
        Listener l = new Listener(listener);
        view.listeners.add(l);
        long last = view.lastComplete();
        if (last != NONE) {
            l.offer(last);
        }
        return () -> {
            l.closed = true;
            view.listeners.remove(l);
        };
    }

    /** {@link #begin(String, Collection, Duration, Duration)} with this member's own settings. */
    public Start begin(String job, Collection<SubtaskId> subtasks) {
        return begin(job, subtasks, interval, timeout);
    }

    @Override
    public Start begin(String job, Collection<SubtaskId> subtasks, Duration interval, Duration timeout) {
        return begin(job, subtasks, interval, timeout, null);
    }

    Start begin(
            String job,
            Collection<SubtaskId> subtasks,
            Duration interval,
            Duration timeout,
            StreamJobState deployment) {
        if (!interval.isPositive() || !timeout.isPositive()) {
            throw new IllegalArgumentException("Checkpoint interval and timeout must be positive");
        }
        List<SubtaskId> sorted = subtasks.stream()
                .distinct()
                .sorted(Comparator.comparingInt(SubtaskId::operator).thenComparingInt(SubtaskId::index))
                .toList();
        for (SubtaskId s : sorted) {
            if (!s.job().equals(job)) {
                throw new IllegalArgumentException(s + " is not a subtask of " + job);
            }
        }
        String self = membership.self().uuid();
        long deadline = clock.millis() + operationTimeout.toMillis();
        try {
            while (true) {
                long now = clock.millis();
                byte[] current = readRecord(job);
                CheckpointRecord next = current == null
                        ? CheckpointRecord.begin(self, sorted, now)
                        : CheckpointRecord.decode(current).begunAgain(self, sorted, now);
                byte[] bytes = next.encode(job);
                boolean written = current == null ? createRecord(job, bytes) : replaceRecord(job, current, bytes);
                if (written) {
                    Trigger trigger = new Trigger(job, next, bytes, interval, timeout, deployment);
                    Trigger previous = triggers.put(job, trigger);
                    if (previous != null) {
                        previous.stop();
                    }
                    if (current != null) {
                        CheckpointRecord before = CheckpointRecord.decode(current);
                        if (before.pending() != NONE) {
                            aborted.incrementAndGet();
                            LOG.log(
                                    System.Logger.Level.DEBUG,
                                    () -> "Stream job " + job + ": checkpoint " + before.pending()
                                            + " aborted, the job begins again");
                        }
                    }
                    trigger.start();
                    return new Start(next.lastComplete(), next.completeGeneration());
                }
                if (!running || clock.millis() > deadline) {
                    throw new LegioException("Cannot record the checkpoints of stream job " + job);
                }
                scheduler.sleep(RETRY);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", e);
        }
    }

    public boolean busy() {
        return !triggers.isEmpty();
    }

    @Override
    public boolean triggering(String job) {
        return triggers.containsKey(job);
    }

    /**
     * Stops triggering, then removes the job's record by compare-and-set: no checkpoint completes
     * after the record read last, whose last complete checkpoint is returned.
     */
    @Override
    public long end(String job) {
        Trigger trigger = triggers.remove(job);
        if (trigger != null) {
            trigger.stop();
        }
        long last = NONE;
        try {
            if (registry != null) last = registry.lastComplete(job);
            else {
                long deadline = clock.millis() + operationTimeout.toMillis();
                while (true) {
                    byte[] current = readRecord(job);
                    if (current == null) {
                        break; // removed, by this call or before
                    }
                    last = CheckpointRecord.decode(current).lastComplete();
                    try {
                        if (maps.remove(JOBS, key(job), format.toBytes(current))) {
                            break;
                        }
                    } catch (LegioException e) {
                        // unknown outcome: read again
                    }
                    if (!running || clock.millis() > deadline) {
                        throw new LegioException("Cannot remove the checkpoints of stream job " + job);
                    }
                    scheduler.sleep(RETRY);
                }
            }
        } catch (LegioException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Checkpoints of stream job " + job + " not removed: "
                            + e.getClass().getSimpleName());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        forget(job);
        Ended ended = new Ended(job);
        String self = membership.self().uuid();
        for (Member m : membership.view().workers()) {
            if (!m.uuid().equals(self)) {
                messenger.send(m, ended);
            }
        }
        return last;
    }

    // --- members ------------------------------------------------------------------------------

    private JobView view(String job) {
        return views.computeIfAbsent(job, j -> new JobView());
    }

    private void onStatus(Status status) {
        JobView view = view(status.job());
        long complete = view.apply(status);
        if (complete != NONE) {
            view.listeners.forEach(l -> l.offer(complete));
        }
    }

    private void forget(String job) {
        views.remove(job);
        injected.keySet().removeIf(s -> s.job().equals(job));
    }

    /** Writes the snapshot of {@code subtask}, then tells the triggering member. */
    private void store(SubtaskId subtask, long checkpoint, byte[] state) {
        write(subtask, checkpoint, state).whenComplete((chunks, failure) -> {
            if (failure != null) {
                if (running) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Snapshot of " + subtask + " in checkpoint " + checkpoint + " not written: "
                                    + (failure == null
                                            ? "unknown"
                                            : failure.getClass().getSimpleName()));
                }
                return;
            }
            acknowledged(subtask, checkpoint, chunks);
        });
    }

    /**
     * Writes the snapshot of {@code subtask} in pieces of {@value #CHUNK} bytes, {@value #WRITERS} at a
     * time on tasks of the scheduler: a large state goes in about {@code pieces / WRITERS} round trips
     * instead of one per piece. Completes with the number of pieces once all are written, or with the
     * first failure.
     */
    public CompletableFuture<Integer> write(SubtaskId subtask, long checkpoint, byte[] state) {
        int chunks = Math.max(1, (state.length + CHUNK - 1) / CHUNK);
        CompletableFuture<Integer> done = new CompletableFuture<>();
        AtomicInteger nextChunk = new AtomicInteger();
        AtomicInteger left = new AtomicInteger(chunks);
        Runnable writer = () -> {
            int c;
            while (!done.isDone() && (c = nextChunk.getAndIncrement()) < chunks) {
                int from = c * CHUNK;
                int to = Math.min(state.length, from + CHUNK);
                byte[] piece;
                if (c == 0) {
                    piece = ByteBuffer.allocate(Integer.BYTES + to - from)
                            .putInt(chunks)
                            .put(state, from, to - from)
                            .array();
                } else {
                    piece = Arrays.copyOfRange(state, from, to);
                }
                try {
                    maps.set(STATES, stateKey(subtask, checkpoint, c), format.toBytes(piece), registry != null);
                } catch (RuntimeException e) {
                    done.completeExceptionally(e);
                    return;
                }
                if (left.decrementAndGet() == 0) {
                    done.complete(chunks);
                }
            }
        };
        for (int w = 0; w < Math.min(WRITERS, chunks); w++) {
            scheduler.execute("stream-checkpoint-write", writer);
        }
        return done;
    }

    /** The snapshot of {@code subtask} is written: the triggering member hears of it. */
    private void acknowledged(SubtaskId subtask, long checkpoint, int chunks) {
        Acknowledged ack = new Acknowledged(
                subtask.job(),
                checkpoint,
                subtask.operator(),
                subtask.index(),
                chunks,
                subtask.generation(),
                membership.self().uuid(),
                membership.generation(membership.self().uuid()));
        String owner = ownerOf(subtask.job());
        if (owner == null) {
            return;
        }
        if (owner.equals(membership.self().uuid())) {
            onAcknowledged(ack);
            return;
        }
        for (Member m : membership.view().workers()) {
            if (m.uuid().equals(owner)) {
                messenger.send(m, ack);
                return;
            }
        }
    }

    /** The member that triggers the checkpoints of {@code job}, as last heard or recorded. */
    private String ownerOf(String job) {
        JobView view = views.get(job);
        String owner = view == null ? null : view.owner();
        if (owner != null) {
            return owner;
        }
        try {
            byte[] bytes = readRecord(job);
            return bytes == null ? null : CheckpointRecord.decode(bytes).owner();
        } catch (LegioException e) {
            return null;
        }
    }

    private void onAcknowledged(Acknowledged ack) {
        Trigger trigger = triggers.get(ack.job());
        if (trigger != null) {
            trigger.acknowledged(ack);
        }
    }

    /**
     * Removes the snapshots no record needs any more and
     * forgets the jobs that ended while their {@link Ended} did not come here.
     */
    private void sweep() {
        if (!running) {
            return;
        }
        views.forEach((job, view) -> {
            try {
                if (view.listeners.isEmpty() && !triggers.containsKey(job) && readRecord(job) == null) {
                    forget(job);
                }
            } catch (RuntimeException e) {
                // looked at again at the next sweep
            }
        });
        if (!StreamService.scanHere(membership)) return;
        Map<String, Optional<CheckpointRecord>> records = new HashMap<>();
        try {
            if (registry != null) registry.sweep();
            for (byte[] key : maps.keys(STATES)) {
                StateKey k = StateKey.parse((String) format.fromBytes(key));
                Optional<CheckpointRecord> record = records.computeIfAbsent(k.job(), job -> {
                    byte[] bytes = readRecord(job);
                    return bytes == null ? Optional.empty() : Optional.of(CheckpointRecord.decode(bytes));
                });
                if (record.isEmpty() || record.get().obsolete(k.checkpoint(), k.generation())) {
                    maps.delete(STATES, key);
                }
            }
        } catch (RuntimeException e) {
            if (running) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Checkpoint sweep stopped: " + e.getClass().getSimpleName());
            }
        }
    }

    /** Removes the snapshots of {@code checkpoint}, whose pieces per subtask are {@code chunks}. */
    private void removeStates(String job, long checkpoint, Map<SubtaskId, Integer> chunks) {
        if (checkpoint == NONE || chunks.isEmpty()) {
            return;
        }
        List<byte[]> keys = new ArrayList<>();
        chunks.forEach((subtask, n) -> {
            for (int c = 0; c < n; c++) {
                keys.add(stateKey(subtask, checkpoint, c));
            }
        });
        scheduler.execute("stream-checkpoint-drop", () -> {
            try {
                maps.deleteAll(STATES, keys);
            } catch (LegioException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Checkpoint " + checkpoint + " of " + job + " left to the sweep: "
                                + e.getClass().getSimpleName());
            }
        });
    }

    // --- the map entries ----------------------------------------------------------------------

    private byte[] key(String job) {
        return format.toBytes(job);
    }

    private byte[] stateKey(SubtaskId subtask, long checkpoint, int chunk) {
        return format.toBytes(new StateKey(
                        subtask.job(), checkpoint, subtask.operator(), subtask.index(), chunk, subtask.generation())
                .toString());
    }

    private byte[] readState(byte[] key) {
        byte[] value = maps.get(STATES, key);
        return value == null ? null : (byte[]) format.fromBytes(value);
    }

    /** The record of {@code job}; {@code null} when there is none. */
    private byte[] readRecord(String job) {
        if (registry != null) return registry.checkpoint(job);
        byte[] value = maps.get(JOBS, key(job));
        return value == null ? null : (byte[]) format.fromBytes(value);
    }

    /** Creates the record of a job; false when there is one. An unknown outcome is read back. */
    private boolean createRecord(String job, byte[] record) throws InterruptedException {
        long deadline = clock.millis() + operationTimeout.toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (registry != null
                        ? registry.replaceCheckpoint(job, null, record)
                        : maps.putIfAbsent(JOBS, key(job), format.toBytes(record))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            byte[] current = readRecord(job);
            if (current != null) {
                return Arrays.equals(current, record);
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write checkpoints of " + job);
            }
            scheduler.sleep(RETRY);
        }
    }

    /**
     * Replaces {@code expected} by {@code next}; false when the record is no longer {@code expected}.
     * A write whose outcome is unknown is read back.
     */
    private boolean replaceRecord(String job, byte[] expected, byte[] next) throws InterruptedException {
        long deadline = clock.millis() + operationTimeout.toMillis();
        while (true) {
            LegioException unknown = null;
            try {
                if (registry != null
                        ? registry.replaceCheckpoint(job, expected, next)
                        : maps.replace(JOBS, key(job), format.toBytes(expected), format.toBytes(next))) {
                    return true;
                }
            } catch (LegioException e) {
                unknown = e;
            }
            byte[] current = readRecord(job);
            if (Arrays.equals(current, next)) {
                return true;
            }
            if (!Arrays.equals(current, expected)) {
                return false;
            }
            if (!running || clock.millis() > deadline) {
                throw unknown != null ? unknown : new LegioException("Cannot write checkpoints of " + job);
            }
            scheduler.sleep(RETRY);
        }
    }

    private static byte[] join(List<byte[]> pieces) {
        int size = pieces.stream().mapToInt(p -> p.length).sum();
        ByteBuffer all = ByteBuffer.allocate(size);
        pieces.forEach(all::put);
        return all.array();
    }

    /** The key of one piece of a snapshot, as a string: the job last, since its id may hold anything. */
    record StateKey(String job, long checkpoint, int operator, int index, int chunk, long generation) {

        static StateKey parse(String key) {
            String[] parts = key.split(":", 6);
            return new StateKey(
                    parts[5],
                    Long.parseLong(parts[0]),
                    Integer.parseInt(parts[1]),
                    Integer.parseInt(parts[2]),
                    Integer.parseInt(parts[3]),
                    Long.parseLong(parts[4]));
        }

        @Override
        public String toString() {
            return checkpoint + ":" + operator + ":" + index + ":" + chunk + ":" + generation + ":" + job;
        }
    }

    // --- what a member knows of a job ---------------------------------------------------------

    /** The latest status of a job heard on this member, and its listeners. */
    private static final class JobView {
        final List<Listener> listeners = new CopyOnWriteArrayList<>();
        private String owner;
        private long version;
        private long pending = NONE;
        private long lastComplete = NONE;
        private long generation;

        synchronized String owner() {
            return owner;
        }

        /** The checkpoint the sources of {@code generation} inject; NONE for those of another one. */
        synchronized long pending(long generation) {
            if (owner == null || generation != this.generation) {
                return NONE;
            }
            return pending != NONE && pending > lastComplete ? pending : NONE;
        }

        /** Whether subtasks of {@code generation} are known to be replaced by those of a later one. */
        synchronized boolean stale(long generation) {
            return owner != null && generation < this.generation;
        }

        synchronized long lastComplete() {
            return lastComplete;
        }

        /** Takes a status in; returns the last complete checkpoint when it moved on, else NONE. */
        synchronized long apply(Status status) {
            if (status.version() <= version) {
                return NONE;
            }
            version = status.version();
            owner = status.owner();
            pending = status.pending();
            generation = status.generation();
            if (status.lastComplete() > lastComplete) {
                lastComplete = status.lastComplete();
                return lastComplete;
            }
            return NONE;
        }
    }

    /** One {@link #onComplete} listener: called in order, one call at a time, off the message threads. */
    private final class Listener {
        private final LongConsumer consumer;
        private final AtomicLong target = new AtomicLong(NONE);
        private final AtomicBoolean draining = new AtomicBoolean();
        private long delivered = NONE;
        volatile boolean closed;

        Listener(LongConsumer consumer) {
            this.consumer = consumer;
        }

        void offer(long checkpoint) {
            target.accumulateAndGet(checkpoint, Math::max);
            if (draining.compareAndSet(false, true)) {
                scheduler.execute("stream-checkpoint-complete", this::drain);
            }
        }

        private void drain() {
            while (true) {
                long t = target.get();
                if (t > delivered && !closed) {
                    try {
                        consumer.accept(t);
                    } catch (RuntimeException e) {
                        LOG.log(System.Logger.Level.WARNING, "Checkpoint listener failed", e);
                    }
                    delivered = t;
                    continue;
                }
                draining.set(false);
                if (closed || target.get() <= delivered || !draining.compareAndSet(false, true)) {
                    return;
                }
            }
        }
    }

    // --- triggering ---------------------------------------------------------------------------

    /** Triggers the checkpoints of one job from this member, and counts their acknowledgements. */
    private final class Trigger {
        private final String job;
        /** The generation of the subtasks awaited: those of any other one are not heard. */
        private final long generation;

        private final Duration interval;
        private final Duration timeout;
        private final Duration tick;
        private final AtomicBoolean stepping = new AtomicBoolean();
        private final AtomicBoolean again = new AtomicBoolean();
        /** Checkpoint → subtask → pieces of its snapshot. */
        private final Map<Long, Map<SubtaskId, Integer>> acks = new TreeMap<>();

        private volatile boolean stopped;
        private volatile ServiceScheduler.Cancellable timer;
        private CheckpointRecord record;
        private byte[] written;
        /** Pieces of the snapshots of the last complete checkpoint, when this member completed it. */
        private Map<SubtaskId, Integer> completeChunks = Map.of();

        private long resendAt;

        private final StreamJobState deployment;

        Trigger(
                String job,
                CheckpointRecord record,
                byte[] written,
                Duration interval,
                Duration timeout,
                StreamJobState deployment) {
            this.deployment = deployment;
            this.job = job;
            this.interval = interval;
            this.timeout = timeout;
            this.generation = record.generation();
            this.record = record;
            this.written = written;
            long quarter = interval.toMillis() / 4;
            this.tick = Duration.ofMillis(Math.max(20, Math.min(250, quarter)));
        }

        void start() {
            timer = scheduler.repeat(tick, this::kick);
            kick();
        }

        void stop() {
            stopped = true;
            ServiceScheduler.Cancellable t = timer;
            if (t != null) {
                t.cancel();
            }
        }

        void acknowledged(Acknowledged ack) {
            if (ack.generation() != generation
                    || (deployment != null
                            && !deployment.assigned(ack.operator(), ack.index(), ack.worker(), ack.process()))) {
                // A subtask of another generation, still running where its stop was lost: not heard.
                fenced.incrementAndGet();
                return;
            }
            synchronized (acks) {
                acks.computeIfAbsent(ack.checkpoint(), c -> new HashMap<>())
                        .put(new SubtaskId(job, ack.operator(), ack.index(), ack.generation()), ack.chunks());
            }
            kick();
        }

        /** Runs a step now, or right after the one running. */
        private void kick() {
            if (stopped) {
                return;
            }
            again.set(true);
            if (stepping.compareAndSet(false, true)) {
                scheduler.execute("stream-checkpoint-" + job, this::steps);
            }
        }

        private void steps() {
            while (true) {
                while (again.getAndSet(false) && !stopped) {
                    step();
                }
                stepping.set(false);
                if (stopped || !again.get() || !stepping.compareAndSet(false, true)) {
                    return;
                }
            }
        }

        private void step() {
            if (!running) {
                return;
            }
            try {
                long now = clock.millis();
                CheckpointRecord r = record;
                // The next deployment will restore the previous completion and discard this barrier.
                if (deployment != null && !deployment.participantsPresent(membership)) throw new Lost();
                if (r.pending() != NONE) {
                    long pending = r.pending();
                    Map<SubtaskId, Integer> got = acksOf(pending);
                    if (got.keySet().containsAll(r.subtasks())) {
                        persist(r.completed(now));
                        long previous = r.lastComplete();
                        Map<SubtaskId, Integer> previousChunks = completeChunks;
                        completeChunks = got;
                        dropAcks(pending);
                        completed.incrementAndGet();
                        LOG.log(
                                System.Logger.Level.DEBUG,
                                () -> "Stream job " + job + ": checkpoint " + pending + " complete");
                        broadcast(now);
                        removeStates(job, previous, previousChunks);
                    } else if (now - r.triggeredAt() >= timeout.toMillis()) {
                        persist(r.aborted(now));
                        dropAcks(pending);
                        aborted.incrementAndGet();
                        LOG.log(
                                System.Logger.Level.INFO,
                                () -> "Stream job " + job + ": checkpoint " + pending + " aborted after " + timeout
                                        + ", " + got.size() + " of "
                                        + r.subtasks().size() + " subtasks acknowledged");
                        broadcast(now);
                        removeStates(job, pending, got);
                    }
                }
                CheckpointRecord after = record;
                if (after.pending() == NONE && now - after.triggeredAt() >= interval.toMillis()) {
                    persist(after.triggered(now));
                    broadcast(now);
                }
                if (now >= resendAt) {
                    broadcast(now);
                }
            } catch (Lost lost) {
                stop();
                triggers.remove(job, this);
                LOG.log(System.Logger.Level.DEBUG, () -> "Stream job " + job + ": checkpoints triggered elsewhere now");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                if (running) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Stream job " + job + ": checkpoint step failed: "
                                    + e.getClass().getSimpleName());
                }
            }
        }

        private Map<SubtaskId, Integer> acksOf(long checkpoint) {
            synchronized (acks) {
                return new HashMap<>(acks.getOrDefault(checkpoint, Map.of()));
            }
        }

        /** Forgets the acknowledgements of {@code checkpoint} and before. */
        private void dropAcks(long checkpoint) {
            synchronized (acks) {
                acks.keySet().removeIf(c -> c <= checkpoint);
            }
        }

        private void broadcast(long now) {
            resendAt = now + RESEND.toMillis();
            CheckpointRecord r = record;
            Status status = new Status(job, r.owner(), r.version(), r.pending(), r.lastComplete(), r.generation());
            String self = membership.self().uuid();
            // Observers follow completions. Only participants receive a pending barrier.
            Status observer = new Status(job, r.owner(), r.version(), NONE, r.lastComplete(), r.generation());
            onStatus(deployment == null || deployment.attempts().containsKey(self) ? status : observer);
            for (Member m : membership.view().workers()) {
                if (!m.uuid().equals(self)) {
                    messenger.send(
                            m, deployment == null || deployment.attempts().containsKey(m.uuid()) ? status : observer);
                }
            }
        }

        /**
         * Whether {@code current}, read back from the map, is this member's own record or an earlier
         * version of it: a copy not yet up to date (a primary back from a pause or a cut serves its
         * copy until the copies are compared, and two reads may hit different copies), not a change
         * by another member.
         */
        private boolean behind(CheckpointRecord current) {
            CheckpointRecord mine = record;
            return current.owner().equals(mine.owner()) && current.version() <= mine.version();
        }

        private void persist(CheckpointRecord next) throws Lost, InterruptedException {
            byte[] bytes = next.encode(job);
            // A write that keeps failing throws: the step is tried again at the next tick.
            if (stopped || !replaceRecord(job, written, bytes)) {
                byte[] current = stopped ? null : readRecord(job);
                if (registry == null && current != null && behind(CheckpointRecord.decode(current))) {
                    throw new LegioException("Checkpoint record of " + job + " read behind its last write");
                }
                throw new Lost();
            }
            record = next;
            written = bytes;
        }
    }

    /** The record was changed by another member: this one no longer triggers the job's checkpoints. */
    private static final class Lost extends Exception {
        private static final long serialVersionUID = 1L;

        Lost() {
            super("Checkpoints are triggered by another member", null, false, false);
        }
    }
}
