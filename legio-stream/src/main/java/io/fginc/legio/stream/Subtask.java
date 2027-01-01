package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.stream.Events.Event;
import io.fginc.legio.stream.api.StreamRuntime;
import io.fginc.legio.stream.api.SubtaskId;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One running subtask on this member: its loop, its input channels and its output channels.
 *
 * <p><b>Inputs.</b> Batches from each upstream subtask arrive in an inbox and are taken in the
 * order of their sequence numbers, whatever order the network delivered them in. A batch handled
 * returns one credit to its sender. The subtask's watermark is the smallest of its inputs'
 * watermarks, idle inputs left out; when it goes up the logic hears of it, then it goes downstream.
 *
 * <p><b>Barriers.</b> Once the barrier of a checkpoint came on an input, that input waits (its
 * batches stay in the inbox, its sender runs out of credit) until the barrier came on every input.
 * The subtask then takes its snapshot, hands it to {@link Checkpoints#snapshot}, sends the barrier
 * downstream and takes its inputs again. A source subtask asks {@link Checkpoints#barrier} between
 * two polls instead.
 *
 * <p><b>Outputs.</b> Elements are batched per downstream subtask (at most {@link #BATCH_EVENTS}
 * events or {@link #BATCH_BYTES} bytes) and a batch leaves only with a credit of its receiver: a slow
 * subtask downstream makes this one wait, and its own senders in turn (backpressure).
 *
 * <p><b>Delivery.</b> Batches, credits and reports go again until their member answers: a message
 * lost between two live members delays the job, never stops it. A credit is the number of batches
 * handled so far, so a copy or a loss of one does no harm. A batch that cannot be sent at all (an
 * element larger than {@code maxMessageBytes}) fails the subtask, and the job restarts or fails with
 * that error.
 */
final class Subtask {

    private static final System.Logger LOG = System.getLogger(Subtask.class.getName());

    /** Batches a receiver accepts from one sender before it handled any. */
    static final int INITIAL_CREDITS = 8;

    static final int BATCH_EVENTS = 256;
    static final int BATCH_BYTES = 32 * 1024;

    /** How long a source waits for its splits in one poll. */
    static final Duration POLL = Duration.ofMillis(20);

    /** How often sinks make what they wrote visible when the cluster takes no checkpoints. */
    static final Duration COMMIT_INTERVAL = Duration.ofSeconds(1);

    /** The longest wait of an idle subtask, between two looks at its stop flag. */
    private static final Duration IDLE_WAIT = Duration.ofMillis(500);

    final SubtaskId id;
    final long generation;
    private final StreamService service;
    private final StreamService.Deployment deployment;
    private final List<byte[]> splits;
    private final Inbox inbox;

    private final Input[] inputs;
    private final OutChannel[] outputs;

    private volatile boolean stopped;
    /** Why a message of this subtask can never be delivered; the subtask fails with it. */
    private final AtomicReference<String> undeliverable = new AtomicReference<>();
    /** Stopped because the job ended for good: what sinks prepared is aborted. */
    private volatile boolean jobEnded;
    /** When the job ended, its last complete checkpoint: what sinks prepared up to it is committed. */
    private volatile long committedAtEnd = Checkpoints.NONE;

    private volatile StreamRuntime.Logic logic;

    // Watermarks and alignment, on the subtask's thread.
    private long watermark = Long.MIN_VALUE;
    private boolean idleDownstream;
    private long aligning = Checkpoints.NONE;
    /** Checkpoints this subtask acknowledged and not yet seen complete. */
    private final TreeSet<Long> acknowledged = new TreeSet<>();
    /** The highest checkpoint this subtask acknowledged. */
    private long lastAcknowledged = Checkpoints.NONE;
    /** The first checkpoint acknowledged once the subtask ended: its snapshot holds the end. */
    private long finalCheckpoint = Checkpoints.NONE;
    /** Whether the final checkpoint, or a later one, completed: what the sinks wrote is all visible. */
    private boolean endCommitted;

    private long commitNumber = 1;
    private long nextCommit;
    private int roundRobin;

    Subtask(
            SubtaskId id,
            StreamService.Deployment deployment,
            List<byte[]> splits,
            StreamService service,
            Inbox inbox) {
        this.id = id;
        this.generation = id.generation();
        this.service = service;
        this.deployment = deployment;
        this.splits = splits;
        this.inbox = inbox;
        int op = id.operator();
        int[] parallelism = deployment.parallelism();
        this.inputs = new Input[op == 0 ? 0 : parallelism[op - 1]];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = new Input(i);
        }
        this.outputs = new OutChannel[op + 1 < parallelism.length ? parallelism[op + 1] : 0];
        for (int i = 0; i < outputs.length; i++) {
            outputs[i] = new OutChannel(i, deployment.member(op + 1, i));
        }
    }

    boolean source() {
        return id.operator() == 0;
    }

    /**
     * Stops the loop at its next step. When the job ended for good ({@code jobEnded}), the sinks
     * commit what they prepared up to checkpoint {@code committed}, the job's last complete one even
     * if this subtask did not hear of its completion yet, and abort the rest; otherwise all is left to
     * a later generation.
     */
    void stop(boolean jobEnded, long committed) {
        if (jobEnded) {
            committedAtEnd = Math.max(committedAtEnd, committed);
            this.jobEnded = true;
        }
        stopped = true;
        inbox.wake();
        for (OutChannel out : outputs) {
            out.wake();
        }
    }

    boolean stopped() {
        return stopped;
    }

    /** The checkpoints of the job: none when it takes none, whatever this member's own setting. */
    private Checkpoints checkpoints() {
        return deployment.checkpointing() ? service.checkpoints() : NoCheckpoints.INSTANCE;
    }

    /** Whether the subtask still runs: its messages are still worth sending. */
    private boolean open() {
        return !stopped && service.running();
    }

    /** A message of this subtask can never be delivered: the subtask fails with {@code why}. */
    private void undeliverable(String why) {
        if (undeliverable.compareAndSet(null, why)) {
            inbox.wake();
            for (OutChannel out : outputs) {
                out.wake();
            }
        }
    }

    /** Elements its logic found too late so far. */
    long late() {
        StreamRuntime.Logic l = logic;
        return l == null ? 0 : l.lateElements();
    }

    /** Subtask {@code to} downstream has handled the first {@code handled} batches of this one. */
    void credit(int to, long handled) {
        if (to >= 0 && to < outputs.length) {
            outputs[to].credit(handled);
        }
    }

    /** The subtask's loop, until it ends, fails or is stopped. */
    void run() {
        String error = null;
        boolean finished = false;
        boolean reported = false;
        try {
            Checkpoints.Restored restored = checkpoints().restore(id, deployment.start());
            logic = service.runtime()
                    .open(
                            id,
                            deployment.plan(),
                            deployment.parallelism(),
                            splits,
                            restored == null ? Checkpoints.NONE : restored.checkpoint(),
                            restored == null ? null : restored.state());
            nextCommit = service.clock().millis() + COMMIT_INTERVAL.toMillis();
            finished = source() ? runSource() : runOperator();
            if (finished && deployment.checkpointing()) {
                reported = true; // by linger, once the end is committed; a stop ends it without a report
                linger();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Stopped e) {
            // stopped while waiting
        } catch (Exception | Error e) {
            if (!stopped && service.running()) {
                LOG.log(System.Logger.Level.WARNING, "Stream subtask " + id + " failed", e);
                error = e.toString();
            }
        } finally {
            StreamRuntime.Logic opened = logic;
            if (opened != null) {
                logic = null;
                service.late(opened.lateElements());
                if (jobEnded) {
                    Long complete = acknowledged.floor(committedAtEnd);
                    if (complete != null) {
                        try {
                            if (service.committed(id, complete)) opened.complete(complete);
                        } catch (Exception e) {
                            LOG.log(
                                    System.Logger.Level.WARNING,
                                    "Stream subtask " + id + " could not commit checkpoint " + complete + " at its end",
                                    e);
                        }
                    }
                    try {
                        opened.abort();
                    } catch (Exception e) {
                        LOG.log(
                                System.Logger.Level.DEBUG,
                                () -> "Aborting what " + id + " prepared: "
                                        + e.getClass().getSimpleName());
                    }
                }
                try {
                    opened.close();
                } catch (RuntimeException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Closing stream subtask " + id + ": "
                                    + e.getClass().getSimpleName());
                }
            }
            service.ended(this);
        }
        if (!stopped && service.running() && !reported && (finished || error != null)) {
            service.report(deployment, id, error);
        }
    }

    /**
     * A subtask that ended keeps taking part in the checkpoints, with its final state, until the job
     * stops it: otherwise no checkpoint could complete any more. The first checkpoint it acknowledges
     * from here on is its final one: its sinks prepare there what they wrote last, and commit it when
     * that checkpoint completes, like any other. Only then does the subtask tell the coordinator it
     * ended, so that the job is finished once everything it wrote is committed through a checkpoint,
     * and a restart before that reads the end again from the last complete checkpoint, without any
     * of it already committed.
     */
    private void linger() throws Exception {
        boolean reported = false;
        while (true) {
            checkStopped();
            control();
            if (endCommitted && !reported) {
                service.report(deployment, id, null);
                reported = true;
            }
            long checkpoint = checkpoints().barrier(id);
            // A checkpoint whose barrier came in band before the end was acknowledged then already.
            if (checkpoint != Checkpoints.NONE && checkpoint > lastAcknowledged) {
                if (finalCheckpoint == Checkpoints.NONE) {
                    finalCheckpoint = checkpoint;
                }
                acknowledge(checkpoint, snapshot(checkpoint));
            }
            service.scheduler().sleep(POLL);
        }
    }

    // --- source subtasks ----------------------------------------------------------------------

    private boolean runSource() throws Exception {
        Output out = new Output();
        while (true) {
            checkStopped();
            control();
            long checkpoint = checkpoints().barrier(id);
            if (checkpoint != Checkpoints.NONE) {
                SnapshotWriter state = snapshot(checkpoint);
                broadcast(Event.barrier(checkpoint));
                flushAll();
                acknowledge(checkpoint, state);
            }
            long start = service.clock().millis();
            int before = out.emitted;
            boolean more = logic.poll(POLL, out);
            service.in(out.emitted - before);
            timers(out);
            flushAll();
            if (!more) {
                finish(out);
                return true;
            }
            long spent = service.clock().millis() - start;
            if (out.emitted == before && spent < POLL.toMillis()) {
                service.scheduler().sleep(Duration.ofMillis(POLL.toMillis() - spent));
            }
        }
    }

    // --- operator subtasks --------------------------------------------------------------------

    private boolean runOperator() throws Exception {
        Output out = new Output();
        while (true) {
            checkStopped();
            control();
            boolean progress = handleSomeBatches(out);
            timers(out);
            if (Arrays.stream(inputs).allMatch(i -> i.ended)) {
                finish(out);
                return true;
            }
            if (!progress) {
                flushAll();
                long now = service.clock().millis();
                long wait = Math.min(IDLE_WAIT.toMillis(), logic.nextTimer() - now);
                if (!deployment.checkpointing()) {
                    wait = Math.min(wait, nextCommit - now);
                }
                inbox.await(service, Math.max(1, wait));
            }
        }
    }

    /** Takes what came into the inbox in, then handles one batch of each input that may go on. */
    private boolean handleSomeBatches(Output out) throws Exception {
        Inbox.Item item;
        while ((item = inbox.batches.poll()) != null) {
            if (item.from() >= 0 && item.from() < inputs.length) {
                inputs[item.from()].arrived(item.sequence(), item.events());
            }
        }
        boolean progress = false;
        for (int k = 0; k < inputs.length; k++) {
            Input input = inputs[(roundRobin + k) % inputs.length];
            if (input.blocked || input.ready.isEmpty()) {
                continue;
            }
            progress = true;
            handle(input, out);
        }
        roundRobin++;
        return progress;
    }

    /** Handles the events of {@code input}'s next batch, until its end or a barrier. */
    private void handle(Input input, Output out) throws Exception {
        Batch batch = input.ready.peek();
        while (batch.position < batch.events.size() && !input.blocked) {
            Event e = batch.events.get(batch.position++);
            switch (e.kind()) {
                case Events.ELEMENT -> {
                    service.in(1);
                    if (input.idle) {
                        input.idle = false;
                        advance(out);
                    }
                    logic.process(e.key(), e.value(), e.time(), out);
                }
                case Events.WATERMARK -> {
                    input.idle = false;
                    input.watermark = Math.max(input.watermark, e.time());
                    advance(out);
                }
                case Events.IDLE -> {
                    input.idle = true;
                    advance(out);
                }
                case Events.BARRIER -> barrier(input, e.time(), out);
                case Events.END -> {
                    input.ended = true;
                    input.blocked = false;
                    advance(out);
                    aligned(out);
                }
                default -> throw new IllegalStateException("Unknown event " + e.kind());
            }
        }
        if (batch.position >= batch.events.size()) {
            input.ready.poll();
            input.handled.incrementAndGet();
            credit(input);
        }
    }

    /**
     * Tells the sender of {@code input} how many of its batches were handled. One credit is in flight
     * per input at a time: those handled meanwhile go in the next one.
     */
    private void credit(Input input) {
        if (!input.crediting.compareAndSet(false, true)) {
            return;
        }
        long handled = input.handled.get();
        service.credit(deployment, id, input.index, handled, this::open).whenComplete((r, e) -> {
            input.crediting.set(false);
            if (e != null) {
                undeliverable("cannot return credits upstream: " + e.getMessage());
            } else if (input.handled.get() > handled && open()) {
                credit(input);
            }
        });
    }

    private void barrier(Input input, long checkpoint, Output out) throws Exception {
        if (checkpoint < aligning) {
            return; // the barrier of a checkpoint given up for a later one
        }
        if (checkpoint > aligning) {
            for (Input i : inputs) {
                i.blocked = false;
            }
            aligning = checkpoint;
        }
        input.blocked = true;
        aligned(out);
    }

    /** When the barrier being aligned came on every input still open: snapshot, acknowledge, forward. */
    private void aligned(Output out) throws Exception {
        if (aligning == Checkpoints.NONE) {
            return;
        }
        for (Input i : inputs) {
            if (!i.ended && !i.blocked) {
                return;
            }
        }
        long checkpoint = aligning;
        aligning = Checkpoints.NONE;
        // A stopped subtask does not acknowledge; one whose stop was lost is told apart by its generation.
        checkStopped();
        SnapshotWriter state = snapshot(checkpoint);
        acknowledge(checkpoint, state);
        broadcast(Event.barrier(checkpoint));
        flushAll();
        for (Input i : inputs) {
            i.blocked = false;
        }
    }

    /**
     * The smallest watermark of the inputs that are neither idle nor ended. When every open input is
     * idle, the watermark first goes to the highest of theirs, as if they had gone idle one after the
     * other, then this subtask is idle downstream.
     */
    private void advance(Output out) throws Exception {
        long min = Long.MAX_VALUE;
        long highestIdle = Long.MIN_VALUE;
        boolean active = false;
        boolean open = false;
        for (Input i : inputs) {
            if (!i.ended) {
                open = true;
                if (!i.idle) {
                    active = true;
                    min = Math.min(min, i.watermark);
                } else {
                    highestIdle = Math.max(highestIdle, i.watermark);
                }
            }
        }
        if (!open) {
            min = Long.MAX_VALUE;
            active = true;
        }
        if (!active) {
            if (highestIdle > watermark) {
                watermark = highestIdle;
                logic.watermark(watermark, out);
                broadcast(Event.watermark(watermark));
                idleDownstream = false; // a watermark makes this input active downstream: idle again below
            }
            if (!idleDownstream) {
                idleDownstream = true;
                broadcast(Event.idle());
            }
            return;
        }
        if (min > watermark) {
            watermark = min;
            idleDownstream = false;
            logic.watermark(watermark, out);
            broadcast(Event.watermark(watermark));
        } else if (idleDownstream) {
            idleDownstream = false;
            broadcast(Event.watermark(watermark));
        }
    }

    // --- both ---------------------------------------------------------------------------------

    /**
     * Checkpoints completed meanwhile: sinks commit. Only those this subtask acknowledged count: a
     * checkpoint completed by another generation of the job, while this one still runs where its stop
     * was lost, must not commit what this one prepared.
     */
    private void control() throws Exception {
        Long checkpoint;
        while ((checkpoint = inbox.completed.poll()) != null) {
            if (acknowledged.contains(checkpoint) && service.committed(id, checkpoint)) {
                acknowledged.headSet(checkpoint, true).clear();
                logic.complete(checkpoint);
                if (finalCheckpoint != Checkpoints.NONE && checkpoint >= finalCheckpoint) {
                    endCommitted = true;
                }
            }
        }
    }

    /** Writes the state at checkpoint {@code checkpoint}, which counts once {@linkplain #acknowledge acknowledged}. */
    private SnapshotWriter snapshot(long checkpoint) throws Exception {
        SnapshotWriter state = checkpoints().snapshot(id, checkpoint, this::open);
        logic.snapshot(checkpoint, state);
        return state;
    }

    private void acknowledge(long checkpoint, SnapshotWriter state) throws IOException {
        acknowledged.add(checkpoint);
        lastAcknowledged = Math.max(lastAcknowledged, checkpoint);
        state.acknowledge();
    }

    private void timers(Output out) throws Exception {
        long now = service.clock().millis();
        if (logic.nextTimer() <= now) {
            logic.time(now, out);
        }
        if (!deployment.checkpointing() && now >= nextCommit) {
            flushAll();
            logic.commitSinks(commitNumber++);
            nextCommit = now + COMMIT_INTERVAL.toMillis();
        }
    }

    /**
     * Every input ended, or every split: the last windows fire and the end goes downstream. Without
     * checkpoints, sinks commit now. With checkpoints, nothing is committed here: what the sinks wrote
     * waits for the next checkpoint ({@link #linger}), since a restart from the last complete one
     * would read it again.
     */
    private void finish(Output out) throws Exception {
        if (watermark < Long.MAX_VALUE) {
            watermark = Long.MAX_VALUE;
            logic.watermark(watermark, out);
        }
        logic.end(out);
        broadcast(Event.watermark(Long.MAX_VALUE));
        broadcast(Event.end());
        flushAll();
        if (!deployment.checkpointing()) {
            logic.commitSinks(commitNumber++);
        }
    }

    private void broadcast(Event mark) throws Exception {
        for (OutChannel channel : outputs) {
            channel.writer.mark(mark.kind(), mark.time());
            if (channel.writer.count() >= BATCH_EVENTS) {
                channel.flush();
            }
        }
    }

    private void flushAll() throws Exception {
        for (OutChannel channel : outputs) {
            channel.flush();
        }
    }

    private void checkStopped() throws Stopped {
        if (stopped || !service.running()) {
            throw new Stopped();
        }
        String why = undeliverable.get();
        if (why != null) {
            throw new LegioException(why);
        }
    }

    // --- inputs -------------------------------------------------------------------------------

    /** One upstream subtask, as seen by this one. */
    private static final class Input {
        final int index;
        final TreeMap<Long, List<Event>> early = new TreeMap<>();
        final Deque<Batch> ready = new ArrayDeque<>();
        /** Batches of this input handled so far; the credit sent upstream. */
        final AtomicLong handled = new AtomicLong();

        final AtomicBoolean crediting = new AtomicBoolean();
        long expected = 1;
        long watermark = Long.MIN_VALUE;
        boolean idle;
        boolean ended;
        boolean blocked;

        Input(int index) {
            this.index = index;
        }

        void arrived(long sequence, byte[] events) {
            if (sequence < expected) {
                return; // a duplicate
            }
            early.put(sequence, Events.decode(events));
            List<Event> next;
            while ((next = early.remove(expected)) != null) {
                ready.add(new Batch(next));
                expected++;
            }
        }
    }

    private static final class Batch {
        final List<Event> events;
        int position;

        Batch(List<Event> events) {
            this.events = events;
        }
    }

    // --- outputs ------------------------------------------------------------------------------

    /** What the logic gives: routed to the downstream subtask of its key's hash. */
    private final class Output implements StreamRuntime.Output {
        int emitted;

        @Override
        public void emit(byte[] key, byte[] value, long time) {
            emitted++;
            if (outputs.length == 0) {
                return;
            }
            OutChannel channel =
                    outputs[key == null ? Math.floorMod(emitted, outputs.length) : route(key, outputs.length)];
            channel.writer.element(key, value, time);
            if (channel.writer.count() >= BATCH_EVENTS || channel.writer.size() >= BATCH_BYTES) {
                try {
                    channel.flush();
                } catch (Stopped e) {
                    throw new StoppedException();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new StoppedException();
                }
            }
        }

        @Override
        public void watermark(long watermark) {
            if (watermark > Subtask.this.watermark) {
                Subtask.this.watermark = watermark;
                idleDownstream = false;
                markAll(Events.WATERMARK, watermark);
            }
        }

        @Override
        public void idle() {
            if (!idleDownstream) {
                idleDownstream = true;
                markAll(Events.IDLE, 0);
            }
        }

        private void markAll(byte kind, long time) {
            for (OutChannel channel : outputs) {
                channel.writer.mark(kind, time);
            }
        }
    }

    /** The subtask of {@code parallelism} that receives the elements of {@code key}. */
    static int route(byte[] key, int parallelism) {
        return StreamRuntime.route(key, parallelism);
    }

    /** The channel to one downstream subtask. */
    private final class OutChannel {
        final int index;
        final Member member;
        final Events.Writer writer = new Events.Writer();
        /** Batches the receiver has handled, as last heard. */
        final AtomicLong handled = new AtomicLong();

        final AtomicReference<CompletableFuture<Void>> waiting = new AtomicReference<>();
        /** Batches sent. */
        long sequence;

        OutChannel(int index, Member member) {
            this.index = index;
            this.member = member;
        }

        void credit(long handledSoFar) {
            handled.accumulateAndGet(handledSoFar, Math::max);
            wake();
        }

        void wake() {
            CompletableFuture<Void> w = waiting.getAndSet(null);
            if (w != null) {
                w.complete(null);
            }
        }

        /** Whether the receiver gives a credit for one more batch. */
        private boolean credited() {
            return sequence - handled.get() < INITIAL_CREDITS;
        }

        /** Sends what the writer holds, once the receiver gives a credit. */
        void flush() throws Stopped, InterruptedException {
            if (writer.count() == 0) {
                return;
            }
            long waitedFrom = -1;
            while (!credited()) {
                checkStopped();
                if (waitedFrom < 0) {
                    waitedFrom = service.clock().millis();
                }
                CompletableFuture<Void> w = new CompletableFuture<>();
                waiting.set(w);
                if (credited() || stopped || undeliverable.get() != null) {
                    continue;
                }
                try {
                    service.scheduler().await(w, IDLE_WAIT);
                } catch (TimeoutException | ExecutionException e) {
                    // look again
                }
            }
            if (waitedFrom >= 0) {
                service.backpressure(service.clock().millis() - waitedFrom);
            }
            int elements = writer.elements();
            sequence++;
            service.out(elements);
            StreamMessages.Batch batch = new StreamMessages.Batch(
                    id.job(), generation, id.operator() + 1, index, id.index(), sequence, writer.take());
            service.sendUntilHeard(member, batch, Subtask.this::open).whenComplete((r, e) -> {
                if (e != null) {
                    undeliverable("cannot send a batch to subtask " + (id.operator() + 1) + "." + index + " on "
                            + member.address() + ": " + e.getMessage());
                }
            });
        }
    }

    // --- stopping -----------------------------------------------------------------------------

    /** The subtask was stopped while it waited. */
    static final class Stopped extends Exception {
        private static final long serialVersionUID = 1L;

        Stopped() {
            super(null, null, false, false);
        }
    }

    /** {@link Stopped} through the logic's code, which cannot throw it. */
    static final class StoppedException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StoppedException() {
            super(null, null, false, false);
        }
    }

    /** What comes to a subtask from other threads: batches, completed checkpoints, a wake-up. */
    static final class Inbox {
        record Item(int from, long sequence, byte[] events) {}

        final ConcurrentLinkedQueue<Item> batches = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<Long> completed = new ConcurrentLinkedQueue<>();
        private final AtomicReference<CompletableFuture<Void>> waiting = new AtomicReference<>();
        final long created;

        Inbox(long created) {
            this.created = created;
        }

        void batch(int from, long sequence, byte[] events) {
            batches.add(new Item(from, sequence, events));
            wake();
        }

        void completed(long checkpoint) {
            completed.add(checkpoint);
            wake();
        }

        void wake() {
            CompletableFuture<Void> w = waiting.getAndSet(null);
            if (w != null) {
                w.complete(null);
            }
        }

        /** Waits until something comes, or {@code millis} pass. */
        void await(StreamService service, long millis) throws InterruptedException {
            CompletableFuture<Void> w = new CompletableFuture<>();
            waiting.set(w);
            if (!batches.isEmpty() || !completed.isEmpty()) {
                return;
            }
            try {
                service.scheduler().await(w, Duration.ofMillis(millis));
            } catch (TimeoutException | ExecutionException e) {
                // time to look again
            }
        }
    }
}
