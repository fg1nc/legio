package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The CP structures client ({@link CpStructures}) over the real state machine, under the faults that
 * leave a grant nobody uses: lost answers, interrupted waiters, slow commits, expired sessions.
 * Commands apply at once in a {@link FakeStructuresGroup} whose time moves only when the test says
 * so: a session ends here only by an expiry the test causes, or by a CLOSE_SESSION of the client.
 */
class CpStructuresFailuresTest {

    /** What a member sees of the group, with the faults a test needs. */
    private static final class Gate implements RaftGroup {
        private final FakeStructuresGroup group;
        /** Commands of this type are applied but their answer is lost; 0: none. */
        volatile byte applyAndLose;
        /** After one lost answer of {@link #applyAndLose}, nothing reaches the group any more. */
        volatile boolean thenDown;

        volatile boolean down;
        /** Watches are never answered, as on a member whose timers stopped. */
        volatile boolean deaf;
        /** Commands of this type are kept, neither applied nor answered, until {@link #release}. */
        volatile byte hold;

        final AtomicReference<byte[]> heldCommand = new AtomicReference<>();
        final CompletableFuture<byte[]> heldFuture = new CompletableFuture<>();
        final AtomicBoolean lostOne = new AtomicBoolean();

        Gate(FakeStructuresGroup group) {
            this.group = group;
        }

        /** Applies the held command and answers it. */
        void release() {
            hold = 0;
            heldFuture.complete(group.apply(heldCommand.get()));
        }

        @Override
        public String name() {
            return CpStructures.GROUP;
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            if (command[0] == hold && hold != 0 && heldCommand.compareAndSet(null, command)) {
                return heldFuture;
            }
            byte[] answer = group.apply(command);
            if (command[0] == applyAndLose && applyAndLose != 0) {
                lostOne.set(true);
                if (thenDown) {
                    down = true;
                }
                return CompletableFuture.failedFuture(new LegioException("answer lost"));
            }
            return CompletableFuture.completedFuture(answer);
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            return CompletableFuture.completedFuture(group.query(query));
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            if (deaf) {
                return new CompletableFuture<>();
            }
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            return group.watch(query, wait);
        }

        @Override
        public Optional<Member> leader() {
            return Optional.empty();
        }

        @Override
        public List<Member> members() {
            return List.of();
        }
    }

    /** A scheduler whose waiting thread, once its future is done, is paused before it runs again. */
    private static final class SlowWake implements Scheduler {
        private final Scheduler delegate;
        volatile long pauseMillis;

        SlowWake(Scheduler delegate) {
            this.delegate = delegate;
        }

        @Override
        public void execute(String name, Runnable task) {
            delegate.execute(name, task);
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            return delegate.schedule(delay, task);
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            return delegate.repeat(period, task);
        }

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            delegate.sleep(duration);
        }

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            T value = delegate.await(future);
            if (pauseMillis > 0) {
                Thread.sleep(pauseMillis); // the thread is descheduled (GC, load) before it goes on
            }
            return value;
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            return delegate.await(future, timeout);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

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

    private CpStructures member(RaftGroup view, Scheduler s, Duration ttl, Duration operationTimeout) {
        CpStructures member = new CpStructures(
                view, s, SystemClock.INSTANCE, ttl, operationTimeout, new java.util.Random(members.size())::nextLong);
        members.add(member);
        return member;
    }

    /**
     * lock() fails after the operation timeout but its command was applied (answer lost): the hold
     * stays in the member's live session and no balanced lock/unlock of the application frees it.
     */
    @Test
    void aLockThatFailedOnTimeoutButAppliedIsNeverReleased() {
        Duration ttl = Duration.ofSeconds(30);
        Duration op = Duration.ofSeconds(1);
        Gate gate = new Gate(group);
        CpStructures a = member(gate, scheduler, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);
        a.addAndGet("n", 1);

        gate.applyAndLose = CpStructuresProtocol.LOCK;
        assertThrows(LegioException.class, () -> a.lock("l", 1, null), "no answer within the operation timeout");
        gate.applyAndLose = 0;
        assertTrue(gate.lostOne.get());

        // the application, told that lock() failed, later takes and releases the lock normally
        long token = a.lock("l", 1, null);
        assertTrue(token > 0);
        a.unlock("l", 1);
        a.addAndGet("n", 1); // and goes on using the CP structures: its session lives
        assertFalse(
                b.isLocked("l"),
                "every lock() that returned was unlocked, yet the lock is still held by a's session:"
                        + " b.tryLock gives " + b.lock("l", 1, Duration.ofMillis(200)));
    }

    /** The same with permits: acquire() fails but the permits are taken, and stay taken. */
    @Test
    void permitsOfAnAcquireThatFailedOnTimeoutButAppliedAreNeverGivenBack() {
        Duration ttl = Duration.ofSeconds(30);
        Duration op = Duration.ofSeconds(1);
        Gate gate = new Gate(group);
        CpStructures a = member(gate, scheduler, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);
        assertTrue(b.initSemaphore("s", 1));
        a.addAndGet("n", 1);

        gate.applyAndLose = CpStructuresProtocol.SEMAPHORE_ACQUIRE;
        assertThrows(LegioException.class, () -> a.acquire("s", 1, null));
        gate.applyAndLose = 0;

        a.addAndGet("n", 1);
        assertEquals(1, b.availablePermits("s"), "a.acquire() failed, a released nothing, a's session lives");
    }

    /**
     * cpSessionTtl < operationTimeout. A lock command is applied, its answer is lost, the session
     * expires and another member takes the lock; the retried command then gets the kept answer:
     * lock() returns the old token as a success while the other member holds the lock.
     * docs/ARCHITECTURE.fr.md: "Si la session a expiré pendant qu'une commande était rejouée, une prise de
     * verrou ou de permis recommence dans une nouvelle session".
     */
    @Test
    void aLockRetriedAcrossItsSessionExpiryReturnsAStaleTokenAsSuccess() throws Exception {
        Duration ttl = Duration.ofSeconds(1);
        Duration op = Duration.ofSeconds(8);
        Gate gate = new Gate(group);
        CpStructures a = member(gate, scheduler, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);
        a.addAndGet("n", 1);

        gate.thenDown = true;
        gate.applyAndLose = CpStructuresProtocol.LOCK;
        CompletableFuture<Long> onA =
                CompletableFuture.supplyAsync(() -> a.lock("l", 1, Duration.ofMillis(100)), threads);
        while (!gate.lostOne.get()) {
            Thread.sleep(5);
        }
        assertTrue(b.isLocked("l"), "a's command was applied");
        // a is cut off; the group goes on (entries less than half a TTL apart) and expires a's session
        for (int i = 0; i < 5; i++) {
            group.advance(400);
            b.addAndGet("n", 1);
        }
        assertFalse(b.isLocked("l"), "a's session expired: the lock is free");
        long second = b.lock("l", 1, null);

        gate.applyAndLose = 0;
        gate.down = false; // a is back, within its operation timeout: its retry reaches the group
        long first = onA.get(20, TimeUnit.SECONDS);
        assertTrue(b.isLocked("l"));
        assertTrue(
                first == CpStructures.NO_FENCE || first > second,
                "a.tryLock returned token " + first + " as a success while b holds the lock with token " + second);
    }

    /**
     * A waiting lock() is interrupted; the lock is granted to its place in the queue before its
     * giving up arrives, which then undoes the grant. A count of holds decremented for a grant
     * never counted would let the member close its session as idle. The count reaches 0 while another thread holds another lock: the
     * idle member closes its session, which frees that lock under its holder, with no failure at all.
     */
    @Test
    void anInterruptedWaiterMakesTheMemberCloseTheSessionThatHoldsAnotherLock() throws Exception {
        Duration ttl = Duration.ofSeconds(1);
        Duration op = Duration.ofSeconds(8);
        Gate gate = new Gate(group);
        CpStructures a = member(gate, scheduler, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);

        long x = a.lock("x", 1, null); // thread 1 of a holds x
        assertTrue(x > 0);
        b.lock("y", 1, null);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                a.lock("y", 2, null); // thread 2 of a waits for y
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        waiter.start();
        Thread.sleep(100); // thread 2 of a waits in the queue of y
        gate.hold = CpStructuresProtocol.CANCEL; // its giving up is on its way
        waiter.interrupt();
        waiter.join();
        assertTrue(thrown.get() instanceof LegioException, String.valueOf(thrown.get()));
        while (gate.heldCommand.get() == null) {
            Thread.sleep(5);
        }
        b.unlock("y", 1); // y goes to the first waiter: thread 2 of a, gone
        assertTrue(b.isLocked("y"));
        gate.release(); // the cancel applies: the grant is undone
        assertFalse(b.isLocked("y"), "the late grant was given back");
        assertTrue(b.isLocked("x"), "thread 1 of a holds x");

        // a is alive and connected, it only does nothing with the CP structures for a few TTLs
        Thread.sleep(3 * ttl.toMillis());
        assertTrue(
                b.isLocked("x"),
                "a holds x, is alive and reachable, and the group's time did not move:"
                        + " yet x is free (a closed its own session as idle)");
    }

    /**
     * The simplest way to the same state: lock() of a free lock on a thread whose interrupt flag is
     * set (a cancelled task). It throws, its grant is given back and counted as one hold less.
     */
    @Test
    void aLockCallOnAnInterruptedThreadMakesTheMemberCloseTheSessionThatHoldsAnotherLock() throws Exception {
        Duration ttl = Duration.ofSeconds(1);
        Duration op = Duration.ofSeconds(8);
        Gate gate = new Gate(group);
        CpStructures a = member(gate, scheduler, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);

        assertTrue(a.lock("x", 1, null) > 0); // thread 1 of a holds x
        gate.hold = CpStructuresProtocol.LOCK; // a real group answers later, not within the call
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread cancelled = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                a.lock("y", 2, null);
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        cancelled.start();
        cancelled.join();
        assertTrue(thrown.get() instanceof LegioException, String.valueOf(thrown.get()));
        gate.release(); // the command applies: granted, then given back
        Thread.sleep(200);
        assertFalse(b.isLocked("y"), "the grant of the interrupted call was given back");
        assertTrue(b.isLocked("x"), "thread 1 of a holds x");

        Thread.sleep(3 * ttl.toMillis());
        assertTrue(
                b.isLocked("x"),
                "a holds x, is alive and reachable, and the group's time did not move:"
                        + " yet x is free (a closed its own session as idle)");
    }

    /**
     * cpSessionTtl < the time a command takes (a slow commit, an election). The answer of a lock
     * arrives; before the calling thread counts the hold, a heartbeat finds the member idle (nothing
     * held, nothing outstanding, last use older than the TTL) and closes the session: lock() returns
     * a token for a lock that is already free.
     */
    @Test
    void aSlowLockIsGrantedThenFreedByTheIdleCheckBeforeItReturns() throws Exception {
        Duration ttl = Duration.ofMillis(300);
        Duration op = Duration.ofSeconds(8);
        Gate gate = new Gate(group);
        SlowWake slow = new SlowWake(scheduler);
        CpStructures a = member(gate, slow, ttl, op);
        CpStructures b = member(group.view(), scheduler, ttl, op);
        a.addAndGet("n", 1);

        gate.hold = CpStructuresProtocol.LOCK;
        slow.pauseMillis = 400;
        CompletableFuture<Long> onA = CompletableFuture.supplyAsync(() -> a.lock("l", 1, null), threads);
        while (gate.heldCommand.get() == null) {
            Thread.sleep(5);
        }
        Thread.sleep(500); // the commit takes longer than the TTL; a's heartbeats go on meanwhile
        gate.release();
        long token = onA.get(20, TimeUnit.SECONDS);
        slow.pauseMillis = 0;
        assertTrue(token > 0, "lock() returned a token");
        assertTrue(
                b.isLocked("l"),
                "a.lock() returned token " + token + " and the group's time did not move, yet the lock is free");
    }

    /** Every kind of wait of {@code member} for the lock l and the semaphore s, both taken. */
    private List<CompletableFuture<?>> waits(CpStructures member) {
        Duration hour = Duration.ofHours(1);
        return List.of(
                CompletableFuture.supplyAsync(() -> member.lock("l", 1, null), threads),
                CompletableFuture.supplyAsync(() -> member.lock("l", 2, hour), threads),
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return member.lockInterruptibly("l", 3);
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        },
                        threads),
                CompletableFuture.supplyAsync(() -> member.acquire("s", 1, null), threads),
                CompletableFuture.supplyAsync(() -> member.acquire("s", 1, hour), threads));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, what);
            Thread.sleep(5);
        }
    }

    private static <T extends Throwable> void assertAllFail(Class<T> with, List<CompletableFuture<?>> waits) {
        for (CompletableFuture<?> wait : waits) {
            ExecutionException e = assertThrows(ExecutionException.class, () -> wait.get(10, TimeUnit.SECONDS));
            assertEquals(with, e.getCause().getClass());
        }
    }

    private CpStructures holderOfBoth(Duration ttl, Duration op) {
        CpStructures holder = member(group.view(), scheduler, ttl, op);
        assertTrue(holder.lock("l", 1, null) > 0);
        assertTrue(holder.initSemaphore("s", 1));
        assertTrue(holder.acquire("s", 1, null));
        return holder;
    }

    /** Neither the group nor the timers of the member answer any more: closing it ends its waits. */
    @Test
    void theWaitsOfAMemberThatClosesEndWhateverTheGroupAnswers() throws Exception {
        Duration ttl = Duration.ofSeconds(30);
        CpStructures holder = holderOfBoth(ttl, Duration.ofSeconds(8));
        Gate gate = new Gate(group);
        ThreadScheduler own = new ThreadScheduler();
        CpStructures closing = member(gate, own, ttl, Duration.ofSeconds(8));
        List<CompletableFuture<?>> queued = waits(closing);
        await("the watches", () -> group.watching() == queued.size());
        gate.down = true;
        List<CompletableFuture<?>> notQueued = waits(closing);
        Thread.sleep(100); // their commands are sent again and again
        own.close();

        long before = System.nanoTime();
        closing.close();
        assertTrue(System.nanoTime() - before < TimeUnit.SECONDS.toNanos(1), "it waits for none of them");
        assertAllFail(LegioException.class, queued);
        assertAllFail(LegioException.class, notQueued);
        assertAllFail(LegioException.class, waits(closing)); // nor does a later call wait
        assertTrue(holder.isLocked("l"), "the others keep what they hold");
    }

    /**
     * A grant that comes once the member closed goes to nobody, and leaves with its session: nothing is
     * cancelled in the group.
     */
    @Test
    void aGrantThatComesAfterTheCloseIsHeldByNobody() throws Exception {
        Duration ttl = Duration.ofSeconds(30);
        CpStructures other = member(group.view(), scheduler, ttl, Duration.ofSeconds(8));
        FakeStructuresGroup.View view = group.view();
        CpStructures closing = member(view, scheduler, ttl, Duration.ofSeconds(8));
        assertTrue(other.lock("taken", 1, null) > 0);
        CompletableFuture<Long> queued = CompletableFuture.supplyAsync(() -> closing.lock("taken", 1, null), threads);
        await("a place in the queue", () -> group.watching() == 1);
        view.hold = CpStructuresProtocol.LOCK;
        CompletableFuture<Long> wait = CompletableFuture.supplyAsync(() -> closing.lock("l", 1, null), threads);
        await("the lock is on its way", view::holding);
        closing.close();
        assertAllFail(LegioException.class, List.of(queued, wait));
        view.letGo();
        assertEquals(null, view.byType.get(CpStructuresProtocol.CANCEL));
        assertTrue(other.lock("l", 1, Duration.ZERO) > 0, "the lock is free");
    }

    /** A call between two attempts, whose timer will never come: closing the member ends it. */
    @Test
    void theCallsSentAgainEndWhenTheirMemberCloses() throws Exception {
        Gate gate = new Gate(group);
        ThreadScheduler own = new ThreadScheduler();
        CpStructures closing = member(gate, own, Duration.ofSeconds(30), Duration.ofSeconds(8));
        closing.addAndGet("n", 1);
        own.close();
        gate.down = true;
        List<CompletableFuture<?>> reads = List.of(
                CompletableFuture.supplyAsync(() -> closing.get("n"), threads),
                CompletableFuture.supplyAsync(() -> closing.isLocked("l"), threads),
                CompletableFuture.supplyAsync(() -> closing.getCount("c"), threads));
        List<CompletableFuture<?>> changes = List.of(
                CompletableFuture.supplyAsync(() -> closing.addAndGet("n", 1), threads),
                CompletableFuture.supplyAsync(() -> closing.trySetCount("c", 1), threads),
                closing.addAndGetAsync("n", 1, 0));
        Thread.sleep(200);
        assertTrue(reads.stream().noneMatch(CompletableFuture::isDone));
        assertTrue(changes.stream().noneMatch(CompletableFuture::isDone));
        closing.close();
        assertAllFail(LegioException.class, reads);
        assertAllFail(UnknownOutcomeException.class, changes);
        assertAllFail(
                LegioException.class,
                List.of(
                        CompletableFuture.supplyAsync(() -> closing.get("n"), threads),
                        CompletableFuture.supplyAsync(() -> closing.addAndGet("n", 1), threads)));
    }

    /** A portable lease whose session is lost is closed already when its member stops. */
    @Test
    void theWaitsOfALeaseThatLostItsSessionEndAtTheCloseToo() throws Exception {
        Duration ttl = Duration.ofMillis(600);
        CpStructures holder = holderOfBoth(Duration.ofHours(1), Duration.ofSeconds(8));
        Gate gate = new Gate(group);
        gate.deaf = true;
        CpStructures lease = member(gate, scheduler, ttl, Duration.ofSeconds(8));
        lease.failOnSessionLoss();
        List<CompletableFuture<?>> waits = waits(lease);
        Thread.sleep(100); // queued
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!lease.isClosed()) { // until its heartbeat learns that the session expired
            assertTrue(System.nanoTime() < end, "the session does not expire");
            group.advance(ttl.toMillis() / 2); // the group sets a longer silence aside
            holder.addAndGet("n", 1);
        }
        lease.close();
        assertAllFail(Coordination.Lost.class, waits);
    }
}
