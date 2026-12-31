package io.fginc.legio.workflow;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Usage;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/// Conducts one workflow under one mandate, from the claim to the end or to the loss of the mandate.
///
/// The registry decides. A step is recorded as running before anything computes it, and as succeeded after its
/// output is published, so whoever reads the record knows what may exist. A conductor that lost its mandate can
/// no longer record anything. What it still does for the steps is harmless: each of these actions gives the
/// same result when another member repeats it, and none undoes a cancellation.
final class Conductor {
    /// Below the time after which the others take over, see [Conductors#LEASE].
    static final Duration RENEWAL = Duration.ofSeconds(3);

    /// Time between two looks at the steps, and before a step that failed unexpectedly is driven again.
    static final Duration TICK = Duration.ofSeconds(1);
    private static final Duration RETRY = Duration.ofMillis(200);
    private static final System.Logger LOG = System.getLogger(Workflows.class.getName());

    /// Shorter waits are part of any step, and are not kept in the history.
    static final Duration BRIEF = Duration.ofSeconds(1);

    /// What a step says while it runs. The next decision records it.
    interface Report {
        /// For what belongs to no history.
        Report NONE = new Report() {
            @Override
            public void waits(Cause cause, String reason) {}

            @Override
            public void proceeds() {}

            @Override
            public void failed(long attempt, Cause cause, String error) {}

            @Override
            public void used(Usage usage) {}
        };

        /// The step is held back, until the next call or its end. Call again as often as needed.
        ///
        /// @param reason text for [WorkflowStatus.Step#error], or null
        void waits(Cause cause, String reason);

        /// Nothing holds the step back.
        void proceeds();

        /// An attempt failed, whether another one follows or not.
        ///
        /// @param error class of the exception, or null
        void failed(long attempt, Cause cause, String error);

        /// @param usage replaces the former one
        void used(Usage usage);
    }

    /// What computes the steps. Both methods block, and can run on two members at once.
    interface Work {
        /// Runs a step to its end, from wherever a former conductor left it.
        ///
        /// @param report receives what happens to it
        /// @return a final state
        /// @throws InterruptedException if this member stops conducting first
        Progress.Step run(Definition.Task step, Report report) throws InterruptedException;

        /// Stops a failed or cancelled step for good, even across the stop of every member.
        ///
        /// @return attempts it made
        long settle(Definition.Task step) throws InterruptedException;
    }

    private final Mandates mandates;
    private final ServiceScheduler scheduler;
    private final Clock clock;
    private final Definition definition;
    private final List<Definition.Task> tasks;
    private final Work work;
    private final BooleanSupplier available;
    private final String id;
    private final long mandate;
    /// Set for the whole mandate: a cancellation takes a new one.
    private final boolean cancelled;

    private Entry entry;
    private Progress progress;
    private long written;
    private volatile boolean stopped;
    private volatile CompletableFuture<Void> signal = new CompletableFuture<>();

    /// Steps being driven here, by position.
    private final Set<Integer> driven = ConcurrentHashMap.newKeySet();
    /// Ends not recorded yet.
    private final Map<Integer, Progress.Step> ends = new ConcurrentHashMap<>();
    /// Failed steps that can no longer start.
    private final Set<Integer> settled = ConcurrentHashMap.newKeySet();

    /// What holds a step back.
    ///
    /// @param since when this cause began
    private record Waiting(Cause cause, String reason, long since) {}

    private final Map<Integer, Waiting> waiting = new ConcurrentHashMap<>();
    /// Events not recorded yet.
    private final ConcurrentLinkedQueue<History.Event> facts = new ConcurrentLinkedQueue<>();

    private final Map<Integer, Usage> used = new ConcurrentHashMap<>();

    /// @param entry record giving the mandate to this member
    /// @param available false when this member must stop conducting
    Conductor(
            Mandates mandates,
            ServiceScheduler scheduler,
            Clock clock,
            Definition definition,
            Work work,
            Entry entry,
            BooleanSupplier available) {
        this.mandates = mandates;
        this.scheduler = scheduler;
        this.clock = clock;
        this.definition = definition;
        this.work = work;
        this.entry = entry;
        this.available = available;
        tasks = Progress.tasks(definition);
        id = entry.id();
        mandate = entry.mandate();
        progress = Progress.decode(entry.checkpoint());
        cancelled = progress.cancelled();
        written = clock.nanos();
    }

    long mandate() {
        return mandate;
    }

    void stop() {
        stopped = true;
        wake();
    }

    boolean conducting() {
        return !stopped && available.getAsBoolean();
    }

    /// Returns when the workflow is over, or when another member decides for it.
    void run() {
        try {
            while (conducting()) {
                var next = progress.with(Map.copyOf(ends)).advanced(definition);
                boolean finished = next.over() && settled(next);
                boolean due = clock.nanos() - written >= RENEWAL.toNanos();
                if (finished || due || !next.equals(progress)) {
                    next = next.with(noted(next)).with(dated(next));
                    if (!record(next, finished)) return;
                    if (finished) {
                        LOG.log(System.Logger.Level.INFO, "Workflow " + id + " " + next.state(false));
                        return;
                    }
                }
                drive();
                pause(TICK);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException failure) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "This member stops conducting workflow " + id + ": " + failure.getMessage());
        } finally {
            stopped = true;
        }
    }

    private boolean settled(Progress progress) {
        for (int i = 0; i < tasks.size(); i++) {
            if (progress.steps().get(i).state() == StepState.FAILED && !settled.contains(i)) return false;
        }
        return true;
    }

    private Map<Integer, Progress.Step> noted(Progress progress) {
        var notes = new HashMap<Integer, Progress.Step>();
        for (int i = 0; i < tasks.size(); i++) {
            if (progress.steps().get(i).state() == StepState.RUNNING) {
                var held = waiting.get(i);
                notes.put(i, new Progress.Step(StepState.RUNNING, 0, held == null ? null : held.reason()));
            }
        }
        return notes;
    }

    /// The history with what happened since the last decision. What this takes is lost if the decision is not
    /// recorded: this member then conducts no more.
    private History dated(Progress next) {
        long now = clock.millis();
        var known = new ArrayList<History.Event>();
        for (var fact = facts.poll(); fact != null; fact = facts.poll()) known.add(fact);
        waiting.forEach((position, held) -> {
            if (next.steps().get(position).state() != StepState.RUNNING || !lasted(held, now)) return;
            known.add(History.Event.waits(position, held.cause(), held.since()));
        });
        return progress.history().decided(next.steps(), known, Map.copyOf(used), now);
    }

    private static boolean lasted(Waiting held, long now) {
        return now - held.since() >= BRIEF.toMillis();
    }

    // --- decisions

    /// @return false if this member no longer has the mandate
    private boolean record(Progress next, boolean terminal) throws InterruptedException {
        var decided = decide(next.encode(), terminal);
        if (decided == null) {
            LOG.log(System.Logger.Level.DEBUG, "Workflow " + id + " is conducted by another decision");
            return false;
        }
        entry = decided;
        progress = next;
        written = clock.nanos();
        return true;
    }

    private Entry decide(byte[] bytes, boolean terminal) throws InterruptedException {
        while (conducting()) {
            try {
                var decided = mandates.publish(entry, bytes, terminal);
                if (decided != null) return decided;
                return ours(mandates.read(id), bytes, terminal);
            } catch (LegioException unavailable) {
                if (unavailable instanceof ConsensusGroup.Refused) throw unavailable;
                scheduler.sleep(RETRY);
            }
            // The answer may have been lost, not the decision.
            try {
                var seen = mandates.read(id);
                if (seen == null || seen.revision() != entry.revision()) return ours(seen, bytes, terminal);
            } catch (LegioException unavailable) {
                scheduler.sleep(RETRY);
            }
        }
        return null;
    }

    /// {@return the record if it is exactly the one proposed after [#entry], or null}
    private Entry ours(Entry seen, byte[] bytes, boolean terminal) {
        return seen != null
                        && seen.mandate() == mandate
                        && seen.owner().equals(entry.owner())
                        && seen.revision() == entry.revision() + 1
                        && seen.active() != terminal
                        && Arrays.equals(seen.checkpoint(), bytes)
                ? seen
                : null;
    }

    // --- steps

    /// Starts what the record asks for and this member does not do yet.
    private void drive() {
        for (int i = 0; i < tasks.size(); i++) {
            var state = progress.steps().get(i).state();
            boolean runs = state == StepState.RUNNING && !ends.containsKey(i);
            boolean settles = state == StepState.FAILED && !settled.contains(i);
            if (!runs && !settles || !driven.add(i)) continue;
            var step = tasks.get(i);
            int position = i;
            scheduler.execute("workflow-step", () -> drive(position, step, settles));
        }
    }

    private void drive(int position, Definition.Task step, boolean settles) {
        try {
            if (settles) {
                work.settle(step);
                settled.add(position);
            } else if (cancelled) {
                ends.put(position, new Progress.Step(StepState.CANCELLED, work.settle(step), null));
            } else {
                var end = work.run(step, report(position));
                holds(position, null); // recorded with the end
                ends.put(position, end);
            }
        } catch (InterruptedException stopping) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | Error failure) {
            if (conducting()) {
                LOG.log(System.Logger.Level.WARNING, "Step " + step.name() + " of workflow " + id, failure);
                sleepBeforeRetry();
            }
        } finally {
            driven.remove(position); // driven again if it has no end
            wake();
        }
    }

    /// The end of a step wakes the conductor at once: a cause that lasts would keep both busy.
    private void sleepBeforeRetry() {
        try {
            scheduler.sleep(TICK);
        } catch (InterruptedException stopping) {
            Thread.currentThread().interrupt();
        }
    }

    private Report report(int position) {
        return new Report() {
            @Override
            public void waits(Cause cause, String reason) {
                holds(position, new Waiting(cause, reason, clock.millis()));
            }

            @Override
            public void proceeds() {
                holds(position, null);
            }

            @Override
            public void failed(long attempt, Cause cause, String error) {
                facts.add(History.Event.failed(position, clock.millis(), cause, attempt, error));
            }

            @Override
            public void used(Usage usage) {
                used.put(position, usage);
            }
        };
    }

    /// @param next what holds the step back from now on, or null
    private void holds(int position, Waiting next) {
        waiting.compute(position, (i, held) -> {
            if (held == null) return next;
            if (next != null && next.cause() == held.cause()) {
                return new Waiting(held.cause(), next.reason(), held.since());
            }
            long now = clock.millis();
            if (lasted(held, now)) facts.add(History.Event.waited(position, held.cause(), held.since(), now));
            return next;
        });
    }

    private void wake() {
        signal.complete(null);
    }

    private void pause(Duration time) throws InterruptedException {
        try {
            scheduler.await(signal, time);
        } catch (TimeoutException tick) {
            return;
        } catch (ExecutionException impossible) {
            throw new AssertionError(impossible);
        }
        // Whatever completed it is visible to the turn that starts now.
        signal = new CompletableFuture<>();
    }
}
