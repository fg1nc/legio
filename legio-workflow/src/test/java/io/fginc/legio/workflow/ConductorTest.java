package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Position;
import app.flow.Sum;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Event.Kind;
import io.fginc.legio.workflow.WorkflowHistory.Usage;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/// One mandate against the registry, with batches that are plain Java.
@Timeout(30)
class ConductorTest {
    private static Member member(String uuid) {
        return new Member(uuid, "host-" + uuid, 5701, false);
    }

    private static final Progress.Step DONE = new Progress.Step(StepState.SUCCEEDED, 1, null);

    /// Holds one record.
    private static final class Slot implements EngineHost.Registry {
        private byte[] value;
        private final AtomicInteger writes = new AtomicInteger();
        /// Writes lost before and after they are applied, one out of so many. 0 for none.
        private int lostBefore;

        private int lostAfter;

        @Override
        public synchronized byte[] read(String key) {
            return value;
        }

        @Override
        public synchronized boolean compareAndSet(String key, byte[] expected, byte[] next, boolean pending) {
            int write = writes.incrementAndGet();
            if (lostBefore > 0 && write % lostBefore == 0) throw new LegioException("no answer");
            if (!Arrays.equals(expected, value)) return false;
            value = next;
            if (lostAfter > 0 && write % lostAfter == 0) throw new LegioException("answer lost");
            return true;
        }

        @Override
        public List<String> keys(boolean activeOnly) {
            throw new UnsupportedOperationException();
        }
    }

    private static class Threads implements ServiceScheduler {
        @Override
        public void execute(String name, Runnable task) {
            Thread.ofVirtual().name(name).start(task);
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            Thread.sleep(duration.dividedBy(20));
        }

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            return future.get();
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            return future.get(timeout.dividedBy(20).toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /// Waits on the clock of the test only: nothing that sleeps goes on before the test moves it.
    private final class Clocked extends Threads {
        private final AtomicInteger sleeping = new AtomicInteger();

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            long until = nanos.get() + duration.toNanos();
            sleeping.incrementAndGet();
            while (nanos.get() < until) Thread.sleep(1);
            sleeping.decrementAndGet();
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            long until = nanos.get() + timeout.toNanos();
            while (!future.isDone()) {
                if (nanos.get() >= until) throw new TimeoutException();
                Thread.sleep(1);
            }
            return future.get();
        }
    }

    /// Records what is asked. `run` gives the end of each step.
    private static class Fake implements Conductor.Work {
        final ConcurrentLinkedQueue<String> asked = new ConcurrentLinkedQueue<>();

        @Override
        public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
            asked.add("run " + step.name());
            return DONE;
        }

        @Override
        public long settle(Definition.Task step) throws InterruptedException {
            asked.add("settle " + step.name());
            return 1;
        }
    }

    private final Slot slot = new Slot();
    private final AtomicLong nanos = new AtomicLong();
    private final AtomicLong millis = new AtomicLong(1_000);
    private final Clock clock = new Clock() {
        @Override
        public long millis() {
            return millis.get();
        }

        @Override
        public long nanos() {
            return nanos.get();
        }
    };

    /// `two` reads `one`.
    private static final Definition DEFINITION = chain();

    private static Definition chain() {
        var workflow = Workflow.named("test", new FrozenCode(Close.digest('c')));
        workflow.input("in", Close.snapshot("positions", Close.digest('1')), String.class, Position.class);
        var one = workflow.batch("one", 0, 1, new Longs(), Close.CREDITS);
        workflow.batch("two", 0, 1, new Sum("", "", 0, 0, one), Close.CREDITS);
        return workflow.build().definition();
    }

    record Longs() implements BatchTask<Long> {
        @Override
        public Long apply(long index, BatchInputs in) {
            return index;
        }
    }

    private final Mandates a = new Mandates(slot, "A");
    private final Mandates b = new Mandates(slot, "B");

    private Mandates.Entry created() {
        return a.create(
                "test", "plan", Progress.first(DEFINITION, member("A"), 1_000).encode());
    }

    private Conductor conductor(Mandates mandates, Mandates.Entry entry, Conductor.Work work) {
        return conductor(mandates, new Threads(), entry, work);
    }

    private Conductor conductor(
            Mandates mandates, ServiceScheduler scheduler, Mandates.Entry entry, Conductor.Work work) {
        return new Conductor(mandates, scheduler, clock, DEFINITION, work, entry, () -> true);
    }

    private Progress progress() {
        return Progress.decode(a.read("test").checkpoint());
    }

    @Test
    void aLateConductorRecordsNothing() throws Exception {
        var started = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var slow = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
                super.run(step, report);
                started.countDown();
                released.await();
                return new Progress.Step(StepState.FAILED, 9, "too late");
            }
        };
        var late = conductor(a, created(), slow);
        var thread = Thread.ofVirtual().start(late::run);
        started.await();

        // It is silent for a while, and another member takes a new mandate.
        var before = b.read("test");
        var claimed = b.claim(before, before.checkpoint());
        released.countDown();
        thread.join();
        assertFalse(late.conducting());
        assertEquals(claimed.revision(), b.read("test").revision());
        assertEquals(Progress.first(DEFINITION, member("A"), 1_000), progress());
        assertEquals(List.of("run one"), List.copyOf(slow.asked));

        var work = new Fake();
        conductor(b, claimed, work).run();
        assertEquals(List.of("run one", "run two"), List.copyOf(work.asked));
        assertFalse(b.read("test").active());
        assertEquals(State.SUCCEEDED, progress().state(false));
        // Not even the same member under its former mandate.
        assertNull(a.publish(before, before.checkpoint(), false));
    }

    @Test
    void anotherConductorTakesOverBetweenTwoSteps() {
        var work = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
                var end = super.run(step, report);
                var entry = b.read("test");
                b.claim(entry, entry.checkpoint());
                return end;
            }
        };
        conductor(a, created(), work).run();
        assertEquals(List.of("run one"), List.copyOf(work.asked), "the second step belongs to the next conductor");
        assertEquals("B", a.read("test").owner());
        assertEquals(StepState.RUNNING, progress().steps().getFirst().state());
    }

    @Test
    void lostAnswersNeitherRepeatNorLoseADecision() {
        for (int every : List.of(1, 2)) {
            for (boolean applied : List.of(true, false)) {
                if (!applied && every == 1) continue; // nothing would ever be written
                slot.value = null;
                slot.lostBefore = 0;
                slot.lostAfter = 0;
                var entry = created();
                slot.writes.set(0);
                if (applied) slot.lostAfter = every;
                else slot.lostBefore = every;
                var work = new Fake();
                conductor(a, entry, work).run();
                assertEquals(List.of("run one", "run two"), List.copyOf(work.asked));
                assertEquals(State.SUCCEEDED, progress().state(false));
                assertEquals(3, a.read("test").revision(), "one decision per step after the acceptance");
            }
        }
    }

    @Test
    void theBatchOfAFailedStepIsStoppedBeforeTheEnd() {
        var work = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
                super.run(step, report);
                return new Progress.Step(StepState.FAILED, 1, "No price");
            }

            @Override
            public long settle(Definition.Task step) throws InterruptedException {
                assertTrue(a.read("test").active());
                assertEquals(StepState.FAILED, progress().steps().getFirst().state(), "recorded first");
                super.settle(step);
                if (asked.size() < 3) throw new IllegalStateException("not yet");
                return 1;
            }
        };
        conductor(a, created(), work).run();
        assertEquals(List.of("run one", "settle one", "settle one"), List.copyOf(work.asked));
        assertFalse(a.read("test").active());
        assertEquals(State.FAILED, progress().state(false));
        assertEquals(StepState.BLOCKED, progress().steps().getLast().state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anUnexpectedErrorIsTriedAgainOncePerTick(boolean whileStopping) throws Exception {
        var calls = new AtomicInteger();
        var work = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) {
                if (whileStopping) return new Progress.Step(StepState.FAILED, 1, "No price");
                calls.incrementAndGet();
                throw new StackOverflowError();
            }

            @Override
            public long settle(Definition.Task step) {
                calls.incrementAndGet();
                throw new IllegalStateException("not yet");
            }
        };
        var scheduler = new Clocked();
        var conductor = conductor(a, scheduler, created(), work);
        var thread = Thread.ofVirtual().start(conductor::run);
        for (int tick = 1; tick <= 10; tick++) {
            while (calls.get() < tick || scheduler.sleeping.get() == 0) {
                assertTrue(calls.get() <= tick, "called again although no time passed");
                Thread.sleep(1);
            }
            assertEquals(tick, calls.get());
            nanos.addAndGet(Conductor.TICK.toNanos());
            while (calls.get() == tick) Thread.sleep(1);
        }
        assertTrue(a.read("test").active());
        assertTrue(conductor.conducting(), "it keeps its mandate meanwhile");
        conductor.stop();
        nanos.addAndGet(Conductor.TICK.toNanos());
        thread.join();
    }

    @Test
    void aCancelledWorkflowOnlyStopsWhatRuns() {
        var entry = created();
        var cancelled = b.claim(entry, progress().asCancelled().encode());
        var work = new Fake();
        conductor(b, cancelled, work).run();
        assertEquals(List.of("settle one"), List.copyOf(work.asked));
        assertEquals(State.CANCELLED, progress().state(false));
        assertEquals(
                List.of(StepState.CANCELLED, StepState.CANCELLED),
                progress().steps().stream().map(Progress.Step::state).toList());
    }

    @Test
    void aLongStepKeepsTheMandateAndSaysWhatItWaitsFor() throws Exception {
        var released = new CountDownLatch(1);
        var work = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
                report.waits(Cause.UNAVAILABLE, "a machine is away");
                released.await();
                return DONE;
            }
        };
        long first = created().revision();
        var thread = Thread.ofVirtual().start(conductor(a, a.read("test"), work)::run);
        Thread.sleep(300);
        assertEquals(first, a.read("test").revision(), "nothing to say yet");
        for (int renewal = 1; renewal <= 3; renewal++) {
            nanos.addAndGet(Conductor.RENEWAL.toNanos());
            while (a.read("test").revision() < first + renewal) Thread.sleep(5);
        }
        assertEquals("a machine is away", progress().steps().getFirst().error());
        assertTrue(Conductor.RENEWAL.multipliedBy(3).compareTo(Conductors.LEASE) < 0, "two renewals can be missed");
        released.countDown();
        thread.join();
        assertNull(progress().steps().getFirst().error());
    }

    private History history() {
        return progress().history();
    }

    @Test
    void theHistoryTellsWhenEachStepRanWhatItWaitedForAndWhatItConsumed() throws Exception {
        var waits = new CountDownLatch(1);
        var goesOn = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var usage = Usage.ofBatch(1, 1, 0);
        var work = new Fake() {
            @Override
            public Progress.Step run(Definition.Task step, Conductor.Report report) throws InterruptedException {
                if (step.name().equals("two")) return DONE;
                report.waits(Cause.QUEUED, null);
                millis.addAndGet(Conductor.BRIEF.toMillis() - 1);
                report.waits(Cause.UNAVAILABLE, "secret");
                report.failed(1, Cause.CLUSTER, "java.io.IOException");
                waits.countDown();
                goesOn.await();
                report.waits(Cause.UNAVAILABLE, "another text");
                report.proceeds();
                report.used(usage);
                released.await();
                millis.set(20_000);
                return DONE;
            }
        };
        var thread = Thread.ofVirtual().start(conductor(a, created(), work)::run);
        waits.await();
        long since = millis.get();
        millis.set(5_000);
        nanos.addAndGet(Conductor.RENEWAL.toNanos());
        while (history().events().size() < 2) Thread.sleep(1);
        assertEquals(
                List.of(
                        History.Event.waits(0, Cause.UNAVAILABLE, since),
                        History.Event.failed(0, since, Cause.CLUSTER, 1, "java.io.IOException")),
                history().events().stream()
                        .sorted(java.util.Comparator.comparing(event -> !event.lasts()))
                        .toList(),
                "less than one second in the queue is not worth an event");
        assertEquals(
                new History.Span(1_000, History.NEVER, null), history().steps().getFirst());

        millis.set(9_000);
        goesOn.countDown();
        while (history().steps().getFirst().usage() == null) {
            nanos.addAndGet(Conductor.RENEWAL.toNanos());
            Thread.sleep(1);
        }
        assertTrue(history().events().contains(History.Event.waited(0, Cause.UNAVAILABLE, since, 9_000)));
        released.countDown();
        thread.join();
        assertEquals(new History.Span(1_000, 20_000, usage), history().steps().getFirst());
        assertEquals(new History.Span(20_000, 20_000, null), history().steps().getLast());
        assertEquals(20_000, history().last());
        assertEquals(2, history().events().size());
    }

    @Test
    void aClockLateOnTheFormerOneNeverGoesBack() {
        millis.set(8_000);
        var entry = created();
        var progress = Progress.first(DEFINITION, member("A"), 8_000);
        millis.set(2_000); // the clock of B
        var claimed = b.claim(
                a.read("test"),
                progress.with(progress.history().takenOver(member("B"), Cause.SILENT, millis.get()))
                        .encode());
        assertTrue(claimed.revision() > entry.revision());
        conductor(b, claimed, new Fake()).run();
        for (var span : history().steps()) assertEquals(new History.Span(8_000, 8_000, null), span);
        var takeover = history().events().getFirst();
        assertEquals(Kind.TAKEOVER, takeover.kind());
        assertEquals(8_000, takeover.from());
        assertEquals(8_000, takeover.until());
    }
}
