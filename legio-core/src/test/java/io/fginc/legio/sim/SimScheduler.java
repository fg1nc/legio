package io.fginc.legio.sim;

import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.random.RandomGenerator;

/**
 * Virtual time and one-at-a-time execution for a whole simulated cluster: the simulation's single
 * event loop. A seed fixes every choice it makes, so a seed replays a run step for step.
 *
 * <p>The loop holds a timeline of events ordered by virtual time, and a set of ready tasks. A step
 * either resumes one ready task, picked at random among them, until it waits or ends; or, when no
 * task is ready, jumps the clock to the next event and runs it. Time therefore only moves when
 * every task waits, and a simulated minute takes the time its steps take to compute.
 *
 * <p>Tasks run on threads used as coroutines: the 0.1 code blocks (on calls to other nodes, on
 * migrations), so each task needs a stack of its own. Exactly one of them runs at any moment, and
 * it hands control back only inside this scheduler's waits ({@link Scheduler#sleep},
 * {@link Scheduler#await}). Code that blocks any other way (a lock held across a wait, a JDK
 * timeout, another executor) stalls the loop; the loop then fails after {@link #STALL} of real
 * time with the stuck task's stack. Non-blocking code (callbacks on futures) needs no thread.
 *
 * <p>The loop runs on the thread that created the scheduler, the <em>driver</em>: the test. The
 * simulation only moves while the driver is inside the scheduler: in {@link #runFor}, in
 * {@link #runUntil}, or in a call to a node that waits (a map operation from the test waits by
 * running the loop until its answer arrives).
 *
 * <p>Each node runs in its own {@link Group}, the {@link Scheduler} it is given. A paused group
 * keeps its events and tasks until resumed; a closed group never runs again, as a killed process.
 */
public final class SimScheduler {

    /** Real time a task may run without handing control back before the loop declares it stuck. */
    static final Duration STALL = Duration.ofSeconds(30);

    /** Virtual time one {@link #runUntil} may cover before giving up: catches waits that never end. */
    private static final Duration WAIT_LIMIT = Duration.ofHours(1);

    /** Wall-clock time of virtual instant zero, as {@link Clock#millis()} reads it. */
    private static final long EPOCH_MILLIS =
            Instant.parse("2027-01-01T00:00:00Z").toEpochMilli();

    private final RandomGenerator random;
    /** Longest time the work of a node on its disk waits before it runs. */
    private final Duration diskTime;

    private final Thread driver = Thread.currentThread();
    private final Semaphore driverTurn = new Semaphore(0);
    private final PriorityQueue<Event> timeline = new PriorityQueue<>();
    private final List<Task> ready = new ArrayList<>();
    private final Set<Task> started = new LinkedHashSet<>();
    private final Trace trace = new Trace();
    private final Clock clock = new VirtualClock();
    private long now;
    private long sequence;
    private Task running;
    private Throwable failure;
    private boolean stalled;

    SimScheduler(RandomGenerator random) {
        this(random, Duration.ZERO);
    }

    /** {@code random} decides the order of tasks ready at the same time; {@code diskTime}: see {@link Simulation.Builder#diskTime}. */
    SimScheduler(RandomGenerator random, Duration diskTime) {
        this.random = random;
        this.diskTime = diskTime;
    }

    /** Reads virtual time: {@code nanos} from 0, {@code millis} from 1 January 2027. */
    public Clock clock() {
        return clock;
    }

    /** Virtual time elapsed since the start. */
    public Duration elapsed() {
        return Duration.ofNanos(now);
    }

    /** A new group of tasks, for one node; {@code name} labels its steps in the trace. */
    public Group group(String name) {
        return new Group(name);
    }

    /** Runs the simulation for {@code duration} of virtual time. Driver only. */
    public void runFor(Duration duration) {
        boolean[] reached = {false};
        Event marker = at(null, duration, "run for " + duration, () -> reached[0] = true);
        try {
            runUntil(() -> reached[0]);
        } finally {
            marker.cancelled = true;
        }
    }

    /**
     * Runs steps until {@code condition} holds; checks it before each step. Fails when nothing is
     * left to run, or after an hour of virtual time. Driver only.
     */
    public void runUntil(BooleanSupplier condition) {
        checkDriver();
        long limit = now + WAIT_LIMIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (now > limit) {
                throw new IllegalStateException("Still waiting after " + WAIT_LIMIT + " of virtual time");
            }
            if (!step()) {
                throw new IllegalStateException("Nothing left to run, and the awaited condition is false");
            }
        }
    }

    /** Hash of every step so far: two runs with the same seed have the same fingerprint. */
    public long fingerprint() {
        return trace.hash();
    }

    /** The last steps, one per line, oldest first: for failure messages. */
    public String recentSteps() {
        return trace.recent();
    }

    /**
     * Ends every task still alive (waiting, or frozen in a closed group) so that no thread outlives
     * the simulation. Driver only; the scheduler is unusable afterwards.
     */
    void halt() {
        checkDriver();
        ready.clear();
        timeline.clear();
        if (stalled) {
            started.forEach(t -> t.thread.interrupt());
            return;
        }
        for (Task task : List.copyOf(started)) {
            task.halted = true;
            running = task;
            task.turn.release();
            if (!awaitTurn()) {
                return;
            }
            running = null;
        }
    }

    // --- the loop -----------------------------------------------------------------------------

    /** One step; false when there is nothing left to run. */
    private boolean step() {
        if (failure != null) {
            Throwable f = failure;
            failure = null;
            throw new IllegalStateException("A simulated task failed", f);
        }
        Task task = pickReady();
        if (task != null) {
            trace.record(now, task.group.name, task.name);
            resume(task);
            return true;
        }
        Event event = nextEvent();
        if (event == null) {
            return false;
        }
        now = Math.max(now, event.at);
        trace.record(now, event.group == null ? "sim" : event.group.name, event.label);
        event.action.run();
        return true;
    }

    /** A random ready task of a running group; tasks of closed groups are dropped. */
    private Task pickReady() {
        ready.removeIf(t -> t.group.closed);
        List<Task> eligible = new ArrayList<>(ready.size());
        for (Task t : ready) {
            if (!t.group.paused && !t.group.closed) {
                eligible.add(t);
            }
        }
        if (eligible.isEmpty()) {
            return null;
        }
        Task chosen = eligible.get(eligible.size() == 1 ? 0 : random.nextInt(eligible.size()));
        ready.remove(chosen);
        return chosen;
    }

    /** The next live event; events of paused groups are set aside until the group resumes. */
    private Event nextEvent() {
        while (!timeline.isEmpty()) {
            Event e = timeline.poll();
            if (e.cancelled || (e.group != null && e.group.closed)) {
                continue;
            }
            if (e.group != null && e.group.paused) {
                e.group.held.add(e);
                continue;
            }
            return e;
        }
        return null;
    }

    private void resume(Task task) {
        running = task;
        if (task.thread == null) {
            task.thread = Thread.ofVirtual()
                    .name("sim-" + task.group.name + "-" + task.name)
                    .unstarted(() -> body(task));
            started.add(task);
            task.thread.start();
        } else {
            task.turn.release();
        }
        if (!awaitTurn()) {
            throw stall(task);
        }
        running = null;
    }

    private boolean awaitTurn() {
        try {
            return driverTurn.tryAcquire(STALL.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Driver interrupted", e);
        }
    }

    private IllegalStateException stall(Task task) {
        stalled = true;
        StringBuilder stack = new StringBuilder();
        for (StackTraceElement frame : task.thread.getStackTrace()) {
            stack.append("\n\tat ").append(frame);
        }
        return new IllegalStateException("Task " + task.group.name + "/" + task.name + " ran " + STALL
                + " of real time without handing control back: it blocks outside the scheduler" + stack);
    }

    private void body(Task task) {
        try {
            task.body.run();
        } catch (Halt halted) {
            // simulation over
        } catch (Throwable t) {
            if (failure == null) {
                failure = new IllegalStateException(task.group.name + "/" + task.name + " threw", t);
            }
        } finally {
            started.remove(task);
            driverTurn.release();
        }
    }

    // --- primitives used by groups and by the network ------------------------------------------

    /**
     * Runs {@code action} on the loop after {@code delay}, unless {@code group} is closed by then.
     * The action must not wait: it may complete futures, wake or start tasks.
     */
    Event at(Group group, Duration delay, String label, Runnable action) {
        Event e = new Event(now + Math.max(0, delay.toNanos()), sequence++, group, label, action);
        timeline.add(e);
        return e;
    }

    /** Makes a new task of {@code group} ready. */
    void spawn(Group group, String name, Runnable body) {
        if (!group.closed) {
            ready.add(new Task(group, name, body));
        }
    }

    private void sleep(Duration duration) {
        Task task = current();
        if (task == null) {
            runFor(duration);
            return;
        }
        long ticket = task.prepareWait();
        Event wake = at(null, duration, "wake " + task.name, () -> wake(task, ticket));
        park(task);
        wake.cancelled = true;
    }

    private <T> T await(CompletableFuture<T> future, Duration timeout)
            throws ExecutionException, TimeoutException, InterruptedException {
        if (!future.isDone()) {
            Task task = current();
            if (task == null) {
                awaitOnDriver(future, timeout);
            } else {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                long ticket = task.prepareWait();
                future.whenComplete((r, e) -> wake(task, ticket));
                Event expiry =
                        timeout == null ? null : at(null, timeout, "timeout " + task.name, () -> wake(task, ticket));
                task.awaiting = true;
                park(task);
                task.awaiting = false;
                if (expiry != null) {
                    expiry.cancelled = true;
                }
            }
        }
        if (!future.isDone()) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            throw new TimeoutException("no result within " + timeout);
        }
        return future.get();
    }

    private void awaitOnDriver(CompletableFuture<?> future, Duration timeout) {
        if (timeout == null) {
            runUntil(future::isDone);
            return;
        }
        boolean[] expired = {false};
        Event expiry = at(null, timeout, "driver timeout", () -> expired[0] = true);
        try {
            runUntil(() -> future.isDone() || expired[0]);
        } finally {
            expiry.cancelled = true;
        }
    }

    /**
     * Interrupts the task that runs on {@code thread}: its wait on a future ends, or its next one if it
     * waits on none. As with a real thread, a future done by the time the task runs again wins, and the
     * flag stays set. Sleeps go on. Driver only.
     */
    void interrupt(Thread thread) {
        checkDriver();
        for (Task task : started) {
            if (task.thread == thread) {
                thread.interrupt();
                if (task.awaiting) {
                    wake(task, task.ticket);
                }
                return;
            }
        }
        throw new IllegalArgumentException(thread + " runs no task of this simulation");
    }

    private void wake(Task task, long ticket) {
        if (task.waiting && task.ticket == ticket) {
            task.waiting = false;
            ready.add(task);
        }
    }

    /** Hands control back to the driver until the task is resumed. */
    private void park(Task task) {
        driverTurn.release();
        task.turn.acquireUninterruptibly();
        if (task.halted) {
            throw new Halt();
        }
    }

    /** The running task, or null on the driver; fails on any other thread. */
    private Task current() {
        Thread me = Thread.currentThread();
        if (running != null && running.thread == me) {
            if (running.halted) {
                throw new Halt();
            }
            return running;
        }
        if (me == driver && running == null) {
            return null;
        }
        throw new IllegalStateException(me + " is neither the simulation's driver nor one of its tasks");
    }

    private void checkDriver() {
        if (Thread.currentThread() != driver || running != null) {
            throw new IllegalStateException("Only the simulation's driver thread may run the loop");
        }
    }

    // --- types --------------------------------------------------------------------------------

    /**
     * The scheduler of one node: its tasks, timers and waits. Paused, it keeps them for later;
     * closed, it drops them, and its tasks never run again.
     */
    public final class Group implements Scheduler {
        private final String name;
        private final List<Event> held = new ArrayList<>();
        private boolean paused;
        private boolean closed;

        private Group(String name) {
            this.name = name;
        }

        public String name() {
            return name;
        }

        /** Freezes the group, as a stop-the-world pause would: nothing of it runs until {@link #resume()}. */
        public void pause() {
            paused = true;
        }

        /** Runs what the pause held, at the current virtual time, in its original order. */
        public void resume() {
            paused = false;
            for (Event e : held) {
                timeline.add(new Event(now, e.sequence, e.group, e.label, e.action));
            }
            held.clear();
        }

        /** Whether its node crashed or stopped. */
        public boolean isClosed() {
            return closed;
        }

        public boolean isPaused() {
            return paused;
        }

        @Override
        public void execute(String taskName, Runnable task) {
            if (diskTime.isPositive() && taskName.equals("persistence")) {
                Duration wait = Duration.ofNanos(random.nextLong(diskTime.toNanos()));
                at(this, wait, "disk", () -> spawn(this, taskName, task));
                return;
            }
            spawn(this, taskName, task);
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            Event e = at(this, delay, "timer", () -> spawn(this, "timer", task));
            return () -> e.cancelled = true;
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            Repetition repetition = new Repetition(this, period, task);
            repetition.arm();
            return repetition;
        }

        @Override
        public void sleep(Duration duration) {
            SimScheduler.this.sleep(duration);
        }

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            try {
                return SimScheduler.this.await(future, null);
            } catch (TimeoutException impossible) {
                throw new IllegalStateException(impossible);
            }
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            return SimScheduler.this.await(future, timeout);
        }

        @Override
        public void close() {
            closed = true;
            held.clear();
        }

        @Override
        public String toString() {
            return name;
        }
    }

    /** A periodic task: the next run is armed when the previous one ends. */
    private final class Repetition implements Scheduler.Cancellable {
        private final Group group;
        private final Duration period;
        private final Runnable task;
        private boolean cancelled;

        Repetition(Group group, Duration period, Runnable task) {
            this.group = group;
            this.period = period;
            this.task = task;
        }

        void arm() {
            at(
                    group,
                    period,
                    "repeat",
                    () -> spawn(group, "repeat", () -> {
                        task.run();
                        if (!cancelled) {
                            arm();
                        }
                    }));
        }

        @Override
        public void cancel() {
            cancelled = true;
        }
    }

    static final class Event implements Comparable<Event> {
        final long at;
        final long sequence;
        final Group group;
        final String label;
        final Runnable action;
        boolean cancelled;

        Event(long at, long sequence, Group group, String label, Runnable action) {
            this.at = at;
            this.sequence = sequence;
            this.group = group;
            this.label = label;
            this.action = action;
        }

        @Override
        public int compareTo(Event other) {
            int byTime = Long.compare(at, other.at);
            return byTime != 0 ? byTime : Long.compare(sequence, other.sequence);
        }
    }

    private static final class Task {
        final Group group;
        final String name;
        final Runnable body;
        final Semaphore turn = new Semaphore(0);
        Thread thread;
        long ticket;
        boolean waiting;
        /** Whether the wait is on a future, which an interruption ends. */
        boolean awaiting;

        boolean halted;

        Task(Group group, String name, Runnable body) {
            this.group = group;
            this.name = name;
            this.body = body;
        }

        /** Starts a new wait; wake-ups of earlier waits no longer count. */
        long prepareWait() {
            waiting = true;
            return ++ticket;
        }
    }

    /** Thrown inside tasks still alive when the simulation ends, to unwind them. */
    private static final class Halt extends Error {
        Halt() {
            super("simulation over", null, false, false);
        }
    }

    private final class VirtualClock implements Clock {
        @Override
        public long millis() {
            return EPOCH_MILLIS + TimeUnit.NANOSECONDS.toMillis(now);
        }

        @Override
        public long nanos() {
            return now;
        }
    }

    /** Running hash of every step, and the last ones in clear. */
    private static final class Trace {
        private static final int KEEP = 40;
        private final long[] times = new long[KEEP];
        private final String[] groups = new String[KEEP];
        private final String[] labels = new String[KEEP];
        private long count;
        private long hash = 0xcbf29ce484222325L;

        void record(long at, String group, String label) {
            hash = mix(mix(hash, at), group.hashCode() * 31L + label.hashCode());
            int slot = (int) (count++ % KEEP);
            times[slot] = at;
            groups[slot] = group;
            labels[slot] = label;
        }

        long hash() {
            return hash;
        }

        String recent() {
            StringBuilder out = new StringBuilder();
            for (long i = Math.max(0, count - KEEP); i < count; i++) {
                int slot = (int) (i % KEEP);
                out.append(String.format(
                        Locale.ROOT, "%10.3f s  %-10s %s%n", times[slot] / 1e9, groups[slot], labels[slot]));
            }
            return out.toString();
        }

        private static long mix(long h, long v) {
            return (h ^ v) * 0x100000001b3L;
        }
    }
}
