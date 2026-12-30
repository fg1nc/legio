package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpSemaphore;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** A {@link CpSemaphore} of several members over a group that applies at once ({@link FakeStructuresGroup}). */
class CpSemaphoreTest {

    private static final Duration TTL = Duration.ofSeconds(1);

    private final FakeStructuresGroup group = new FakeStructuresGroup();
    private final ThreadScheduler scheduler = new ThreadScheduler();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final List<CpStructures> members = new ArrayList<>();

    @AfterEach
    void close() {
        members.forEach(CpStructures::close);
        threads.shutdownNow();
        scheduler.close();
    }

    private CpSemaphore semaphore(RaftGroup view) {
        CpStructures member =
                new CpStructures(view, scheduler, SystemClock.INSTANCE, TTL, TTL, new Random(members.size())::nextLong);
        members.add(member);
        return new SessionSemaphore("s", member);
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    @Test
    void onePermitIsTakenAndGivenBackWithoutACount() {
        CpSemaphore a = semaphore(group.view());
        CpSemaphore b = semaphore(group.view());
        a.init(2);
        a.acquire();
        assertTrue(b.tryAcquire());
        assertEquals(0, a.availablePermits());
        assertFalse(b.tryAcquire());
        assertFalse(b.tryAcquire(Duration.ofMillis(30)));
        a.release();
        assertTrue(b.tryAcquire(Duration.ZERO));
        b.release();
        b.release();
        assertThrows(IllegalStateException.class, b::release);
        assertEquals(2, a.availablePermits());
    }

    @Test
    void anIncreaseWakesAMemberThatWaitsAndAReductionHoldsTheNext() throws Exception {
        CpSemaphore a = semaphore(group.view());
        CpSemaphore b = semaphore(group.view());
        a.init(1);
        a.acquire();
        CompletableFuture<Void> waiting = CompletableFuture.runAsync(b::acquire, threads);
        Thread.sleep(100); // b takes its place in the queue
        assertFalse(waiting.isDone());
        a.increasePermits(1);
        waiting.get(5, TimeUnit.SECONDS);

        a.reducePermits(1);
        assertEquals(-1, b.availablePermits());
        a.release();
        assertFalse(a.tryAcquire(), "b holds the only permit left");
        b.release();
        assertTrue(a.tryAcquire());
    }

    @Test
    void theArgumentsAndTheBoundsAreChecked() {
        CpSemaphore a = semaphore(group.view());
        assertThrows(IllegalStateException.class, () -> a.increasePermits(1), "before init");
        assertThrows(IllegalStateException.class, () -> a.reducePermits(0), "before init");
        assertEquals(0, a.drainPermits());
        a.init(2);
        assertThrows(IllegalArgumentException.class, () -> a.increasePermits(-1));
        assertThrows(IllegalArgumentException.class, () -> a.reducePermits(-1));
        assertThrows(IllegalStateException.class, () -> a.increasePermits(Integer.MAX_VALUE));
        assertThrows(IllegalStateException.class, () -> a.reducePermits(3));
        a.increasePermits(0);
        a.reducePermits(0);
        assertEquals(2, a.availablePermits());
    }

    @Test
    void changesWhoseAnswersAreLostApplyOnce() {
        FakeStructuresGroup.View view = group.view();
        CpSemaphore a = semaphore(view);
        a.init(2);
        view.loseAnswers(3);
        a.increasePermits(4);
        assertEquals(6, a.availablePermits());
        view.loseAnswers(3);
        a.reducePermits(1);
        assertEquals(5, a.availablePermits());
        view.loseAnswers(3);
        assertEquals(5, a.drainPermits());
        a.release(5);
        assertThrows(IllegalStateException.class, a::release, "drained once: five held, not ten");
        assertEquals(5, a.availablePermits());
    }

    @Test
    void aChangeWithoutAnAnswerHasAnUnknownOutcomeButAnUnsentOneFailsPlainly() {
        FakeStructuresGroup.View view = group.view();
        CpSemaphore a = semaphore(view);
        a.init(2);
        view.loseAnswers(Integer.MAX_VALUE);
        assertThrows(UnknownOutcomeException.class, () -> a.increasePermits(1));
        view.loseAnswers(0);
        assertEquals(3, a.availablePermits(), "applied once by all the attempts");

        FakeStructuresGroup.View cut = group.view();
        CpSemaphore b = semaphore(cut);
        cut.down(true);
        LegioException unsent = assertThrows(LegioException.class, () -> b.reducePermits(1));
        assertFalse(unsent instanceof UnknownOutcomeException, "no session, so nothing was sent");
        assertEquals(3, a.availablePermits());
    }

    @Test
    void aDrainThatFailedAfterItAppliedGivesEverythingBack() throws Exception {
        FakeStructuresGroup.View view = group.view();
        CpSemaphore a = semaphore(view);
        CpSemaphore b = semaphore(group.view());
        a.init(3);
        view.loseAnswers(Integer.MAX_VALUE);
        assertThrows(LegioException.class, a::drainPermits);
        view.loseAnswers(0);
        await("the permits come back", () -> b.availablePermits() == 3);
    }

    @Test
    void aDrainWhoseCallerIsInterruptedGivesEverythingBack() throws Exception {
        FakeStructuresGroup.View view = group.view();
        CpSemaphore a = semaphore(view);
        CpSemaphore b = semaphore(group.view());
        a.init(3);
        a.acquire();
        view.hold = CpStructuresProtocol.SEMAPHORE_DRAIN;
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                a.drainPermits();
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        caller.start();
        await("the drain on its way", view::holding);
        caller.interrupt();
        caller.join();
        assertTrue(thrown.get() instanceof LegioException, String.valueOf(thrown.get()));
        view.letGo();
        await("the drained permits come back", () -> b.availablePermits() == 2);
        a.release();
        assertEquals(3, b.availablePermits());
    }

    @Test
    void drainedPermitsKeepTheSessionOpenUntilTheyAreGivenBack() throws Exception {
        CpSemaphore a = semaphore(group.view());
        a.init(3);
        assertEquals(3, a.drainPermits());
        a.release();
        CpStructuresStateMachine machine = (CpStructuresStateMachine) group.machine();
        Thread.sleep(3 * TTL.toMillis()); // idle, yet two permits are held
        assertEquals(1, machine.liveSessions());
        a.release(2);
        await("the idle session closes", () -> machine.liveSessions() == 0);
        assertEquals(3, semaphore(group.view()).availablePermits());
    }

    /** Eight threads on four members, while the number of permits goes up and down between 2 and 6. */
    @Test
    void noPermitLeaksWhileItsNumberChangesUnderLoad() throws Exception {
        List<CpSemaphore> semaphores = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            semaphores.add(semaphore(group.view()));
        }
        CpSemaphore admin = semaphore(group.view());
        admin.init(2);
        AtomicInteger inUse = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        AtomicBoolean stop = new AtomicBoolean();
        List<CompletableFuture<Void>> done = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            CpSemaphore mine = semaphores.get(t % 4);
            boolean drains = t == 0;
            done.add(CompletableFuture.runAsync(
                    () -> {
                        for (int i = 0; i < 300; i++) {
                            int permits = 1 + i % 2;
                            if (drains) {
                                permits = mine.drainPermits();
                            } else {
                                mine.acquire(permits);
                            }
                            most.accumulateAndGet(inUse.addAndGet(permits), Math::max);
                            Thread.yield();
                            inUse.addAndGet(-permits);
                            if (permits > 0) {
                                mine.release(permits);
                            }
                        }
                    },
                    threads));
        }
        CompletableFuture<Void> changes = CompletableFuture.runAsync(
                () -> {
                    while (!stop.get()) {
                        admin.increasePermits(4);
                        admin.reducePermits(3);
                        admin.reducePermits(1);
                    }
                },
                threads);
        CompletableFuture.allOf(done.toArray(CompletableFuture[]::new)).get(60, TimeUnit.SECONDS);
        stop.set(true);
        changes.get(10, TimeUnit.SECONDS);
        assertTrue(most.get() <= 6, most + " permits in use at once");
        assertEquals(2, admin.availablePermits(), "all back, and each change counted once");
    }
}
