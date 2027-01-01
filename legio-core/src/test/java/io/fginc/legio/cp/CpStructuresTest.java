package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The client side of the CP structures over a group that applies at once ({@link FakeStructuresGroup}). */
class CpStructuresTest {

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

    private CpStructures member(RaftGroup view) {
        CpStructures member = new CpStructures(
                view, scheduler, SystemClock.INSTANCE, TTL, Duration.ofSeconds(2), new java.util.Random(7)::nextLong);
        members.add(member);
        return member;
    }

    @Test
    void tokensIncreaseAcrossOwnersAndTheSameThreadReenters() throws Exception {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());

        long first = a.lock("l", 1, null);
        assertEquals(first, a.lock("l", 1, null), "reentrant: same token");
        assertEquals(CpStructures.NO_FENCE, b.lock("l", 1, Duration.ZERO));
        assertEquals(CpStructures.NO_FENCE, a.lock("l", 2, Duration.ofMillis(50)), "another thread waits");
        a.unlock("l", 1);
        assertTrue(b.isLocked("l"), "one hold left");
        a.unlock("l", 1);
        assertFalse(b.isLocked("l"));
        assertThrows(IllegalMonitorStateException.class, () -> a.unlock("l", 1));

        long second = b.lock("l", 1, null);
        assertTrue(second > first, second + " > " + first);
    }

    @Test
    void aNameTooLongForACommandIsRefusedAtOnce() {
        CpStructures member = member(group.view());
        String longest = "é".repeat(65_535 / 2) + "x";
        String tooLong = longest + "x";

        assertThrows(IllegalArgumentException.class, () -> new SessionLock(tooLong, member));
        assertThrows(IllegalArgumentException.class, () -> new SessionSemaphore(tooLong, member));
        assertThrows(IllegalArgumentException.class, () -> new AtomicCounter(tooLong, member));
        assertThrows(IllegalArgumentException.class, () -> new TransactionalMap<>(tooLong, null, null));

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            SessionLock lock = new SessionLock(longest, member);
            lock.lock();
            lock.unlock();
            assertTrue(new SessionSemaphore(longest, member).init(1));
            assertEquals(3, new AtomicCounter(longest, member).addAndGet(3));
        });
    }

    @Test
    void aWaiterGetsTheLockOnceReleased() throws Exception {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        long first = a.lock("l", 1, null);

        CompletableFuture<Long> waiting = CompletableFuture.supplyAsync(() -> b.lock("l", 1, null), threads);
        Thread.sleep(100);
        assertFalse(waiting.isDone());
        a.unlock("l", 1);
        long second = waiting.get(5, TimeUnit.SECONDS);
        assertTrue(second > first);
    }

    @Test
    void aWaiterSendsOneCommandHoweverLongItWaits() throws Exception {
        CpStructures a = member(group.view());
        FakeStructuresGroup.View view = group.view();
        CpStructures b = member(view);
        a.lock("l", 1, null);

        assertEquals(CpStructures.NO_FENCE, b.lock("l", 1, Duration.ofMillis(1500)));
        assertEquals(1, view.byType.get(CpStructuresProtocol.LOCK).get(), "one LOCK command, queued");
        assertEquals(1, view.byType.get(CpStructuresProtocol.CANCEL).get(), "and its giving up at the deadline");
        a.unlock("l", 1);
        assertFalse(a.isLocked("l"), "the waiter that gave up is not granted the lock");
    }

    @Test
    void waitersGetTheLockInTheOrderTheyAsked() throws Exception {
        CpStructures a = member(group.view());
        a.lock("l", 1, null);
        List<Integer> order = java.util.Collections.synchronizedList(new ArrayList<>());
        List<CompletableFuture<Void>> waiting = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            int waiter = i;
            CpStructures member = member(group.view());
            waiting.add(CompletableFuture.runAsync(
                    () -> {
                        member.lock("l", 1, null);
                        order.add(waiter);
                        member.unlock("l", 1);
                    },
                    threads));
            Thread.sleep(100); // each asks after the one before
        }
        a.unlock("l", 1);
        for (CompletableFuture<Void> w : waiting) {
            w.get(10, TimeUnit.SECONDS);
        }
        assertEquals(List.of(0, 1, 2, 3), order);
    }

    @Test
    void aCommandWhoseAnswerIsLostAppliesOnce() {
        FakeStructuresGroup.View view = group.view();
        CpStructures a = member(view);
        a.addAndGet("n", 1);
        view.loseAnswers(3);
        assertEquals(11, a.addAndGet("n", 10));
        assertEquals(11, a.get("n"));
        view.loseAnswers(1);
        long token = a.lock("l", 1, null);
        a.unlock("l", 1);
        assertFalse(a.isLocked("l"), "the retried lock took one hold, so one unlock frees it");
        assertTrue(token > 0);
    }

    @Test
    void losingEveryReleaseAnswerLeavesTheCallerUncertainAndAppliesEachCommandOnce() {
        var view = group.view();
        var owner = new CpStructures(
                view, scheduler, SystemClock.INSTANCE, TTL, Duration.ofMillis(200), new java.util.Random(7)::nextLong);
        members.add(owner);
        owner.lock("l", 1, null);
        owner.lock("l", 1, null);
        assertTrue(owner.initSemaphore("s", 4));
        assertTrue(owner.acquire("s", 4, Duration.ZERO));

        view.loseAnswers(Integer.MAX_VALUE);
        assertThrows(UnknownOutcomeException.class, () -> owner.unlock("l", 1));
        assertThrows(UnknownOutcomeException.class, () -> owner.release("s", 2));
        view.loseAnswers(0);
        assertEquals(1, owner.holdCount("l", 1));
        assertEquals(2, owner.availablePermits("s"));
    }

    @Test
    void aCommandFailsAfterTheOperationTimeoutWithoutMajority() {
        FakeStructuresGroup.View view = group.view();
        CpStructures a = member(view);
        view.down(true);
        assertThrows(LegioException.class, () -> a.addAndGet("n", 1));
        assertThrows(LegioException.class, () -> a.get("n"));
        view.down(false);
        assertEquals(1, a.addAndGet("n", 1));
    }

    @Test
    void aHolderCutOffForItsTtlLosesTheLockToAHigherToken() throws Exception {
        FakeStructuresGroup.View cut = group.view();
        CpStructures a = member(cut);
        CpStructures b = member(group.view());
        long first = a.lock("l", 1, null);
        assertFalse(a.acquire("s", 1, Duration.ZERO), "no permits before init");
        assertTrue(b.initSemaphore("s", 2));
        assertTrue(a.acquire("s", 2, Duration.ZERO));
        assertEquals(0, b.availablePermits("s"));

        cut.down(true);
        CompletableFuture<Long> waiting =
                CompletableFuture.supplyAsync(() -> b.lock("l", 1, Duration.ofSeconds(30)), threads);
        while (!waiting.isDone()) {
            Thread.sleep(20);
            group.advance(20); // the group's clock runs with the real one
        }
        long second = waiting.get();
        assertTrue(second > first, second + " > " + first);
        assertEquals(2, b.availablePermits("s"), "a's permits went back");

        cut.down(false);
        assertThrows(IllegalMonitorStateException.class, () -> a.unlock("l", 1));
        assertThrows(IllegalStateException.class, () -> a.release("s", 2));
        b.unlock("l", 1);
        long third = a.lock("l", 1, null);
        assertTrue(third > second, "a works again in a new session");
    }

    @Test
    void heartbeatsKeepAHolderAliveAndAnIdleSessionCloses() throws Exception {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        a.lock("l", 1, null);
        for (int i = 0; i < 6; i++) {
            Thread.sleep(TTL.toMillis() / 2);
            group.advance(TTL.toMillis() / 2);
        }
        assertEquals(CpStructures.NO_FENCE, b.lock("l", 1, Duration.ZERO), "a renewed its session");
        a.unlock("l", 1);

        CpStructuresStateMachine machine = (CpStructuresStateMachine) group.machine();
        await("idle sessions closed", () -> machine.liveSessions() == 0, Duration.ofSeconds(10));
    }

    @Test
    void semaphoreWaitsForPermits() throws Exception {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        assertTrue(a.initSemaphore("s", 1));
        assertFalse(b.initSemaphore("s", 5));
        assertTrue(a.acquire("s", 1, null));
        assertFalse(b.acquire("s", 1, Duration.ofMillis(30)));
        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> b.acquire("s", 1, null), threads);
        Thread.sleep(100);
        assertFalse(waiting.isDone());
        a.release("s", 1);
        assertTrue(waiting.get(5, TimeUnit.SECONDS));
        assertEquals(0, a.availablePermits("s"));
        assertThrows(IllegalStateException.class, () -> a.release("s", 1));
        b.release("s", 1);
        assertEquals(1, a.availablePermits("s"));
    }

    @Test
    void atomicLongs() {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        assertEquals(0, a.get("n"));
        a.set("n", 5);
        assertEquals(8, b.addAndGet("n", 3));
        assertFalse(a.compareAndSet("n", 5, 1));
        assertTrue(a.compareAndSet("n", 8, 1));
        assertEquals(1, b.get("n"));
    }

    @Test
    void concurrentAddsAreAllCounted() throws Exception {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        List<CompletableFuture<?>> adds = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            CpStructures member = t % 2 == 0 ? a : b;
            adds.add(CompletableFuture.runAsync(
                    () -> {
                        for (int i = 0; i < 50; i++) {
                            member.addAndGet("n", 1);
                        }
                    },
                    threads));
        }
        CompletableFuture.allOf(adds.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        assertEquals(400, a.get("n"));
    }

    @Test
    void closingFreesTheLocksAtOnce() {
        CpStructures a = member(group.view());
        CpStructures b = member(group.view());
        a.lock("l", 1, null);
        a.close();
        assertFalse(b.isLocked("l"));
        assertThrows(LegioException.class, () -> a.lock("l", 1, null));
    }

    private static void await(String what, BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long end = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }
}
