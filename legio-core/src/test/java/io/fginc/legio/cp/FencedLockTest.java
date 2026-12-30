package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpSnapshot;
import io.fginc.legio.FencedLock;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What a thread learns about its own {@link FencedLock}, and what an interruption leaves behind, over a
 * group that applies at once ({@link FakeStructuresGroup}). Each member is one test thread. The
 * races are forced: a command is kept on its way, or the grant arrives inside the interrupted wait.
 */
@Timeout(60)
class FencedLockTest {

    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration OPERATION = Duration.ofSeconds(1);

    /** What a member sees of the group: cut off, or with one command or its answer kept back. */
    private final class Link implements RaftGroup {
        private final FakeStructuresGroup.View view = group.view();
        final AtomicInteger calls = new AtomicInteger();
        /** The next command of this type is kept, neither applied nor answered, until {@link #letGo}; 0: none. */
        volatile byte hold;

        private volatile Runnable held;

        boolean holding() {
            return held != null;
        }

        void letGo() {
            held.run();
        }

        void cut(boolean value) {
            view.down(value);
        }

        void loseAnswers(int count) {
            view.loseAnswers(count);
        }

        int sent(byte type) {
            AtomicInteger count = view.byType.get(type);
            return count == null ? 0 : count.get();
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            calls.incrementAndGet();
            if (hold != 0 && command[0] == hold) {
                hold = 0;
                CompletableFuture<byte[]> later = new CompletableFuture<>();
                held = () -> later.complete(group.apply(command));
                return later;
            }
            return view.submit(command);
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            calls.incrementAndGet();
            return view.query(query);
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            calls.incrementAndGet();
            return view.watch(query, wait);
        }

        @Override
        public String name() {
            return view.name();
        }

        @Override
        public Optional<Member> leader() {
            return view.leader();
        }

        @Override
        public List<Member> members() {
            return view.members();
        }
    }

    /**
     * A scheduler whose next wait is interrupted at the worst moment: the grant completes the future
     * after the wait saw the interruption and before its caller acts on it.
     */
    private final class GrantDuringInterruption implements Scheduler {
        /** Makes the grant arrive; null: waits are normal. */
        volatile Runnable grant;

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            Runnable now = grant;
            if (now == null) {
                return scheduler.await(future);
            }
            grant = null;
            now.run();
            FencedLockTest.await("the grant", future::isDone);
            throw new InterruptedException();
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            return scheduler.await(future, timeout);
        }

        @Override
        public void execute(String name, Runnable task) {
            scheduler.execute(name, task);
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            return scheduler.schedule(delay, task);
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            return scheduler.repeat(period, task);
        }

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            scheduler.sleep(duration);
        }

        @Override
        public void close() {
            scheduler.close();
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

    private CpStructures member(RaftGroup view, Scheduler waits) {
        CpStructures member = new CpStructures(
                view, waits, SystemClock.INSTANCE, TTL, OPERATION, new Random(members.size())::nextLong);
        members.add(member);
        return member;
    }

    private FencedLock lock(RaftGroup view) {
        return new SessionLock("l", member(view, scheduler));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "timed out waiting for " + what);
            Thread.sleep(2);
        }
    }

    private int waiting() {
        List<CpSnapshot.HeldLock> locks;
        synchronized (group) {
            locks = ((CpStructuresStateMachine) group.machine()).heldLocks();
        }
        return locks.isEmpty() ? 0 : locks.getFirst().waiting();
    }

    private void awaitWaiting(int count) throws InterruptedException {
        await(count + " in the queue", () -> waiting() == count);
    }

    /** A thread that calls {@code body}, to interrupt it. */
    private static final class Caller<T> {
        private final CompletableFuture<T> result = new CompletableFuture<>();
        private final Thread thread;

        Caller(Callable<T> body) {
            thread = Thread.ofPlatform().daemon().start(() -> {
                try {
                    result.complete(body.call());
                } catch (Throwable e) {
                    result.completeExceptionally(e);
                }
            });
        }

        void interrupt() {
            thread.interrupt();
        }

        T get() throws Exception {
            return result.get(10, TimeUnit.SECONDS);
        }

        Throwable failure() {
            return assertThrows(ExecutionException.class, this::get).getCause();
        }
    }

    private <T> T onAnotherThread(Callable<T> body) throws Exception {
        return threads.submit(body).get(10, TimeUnit.SECONDS);
    }

    @Test
    void theHolderSeesItsHoldsAndNobodyElseDoes() throws Exception {
        FencedLock a = lock(group.view());
        FencedLock b = lock(group.view());
        long fence = a.lock();
        assertEquals(fence, a.lockInterruptibly(), "reentrant: the same token");
        assertEquals(2, a.getLockCount());
        assertEquals(fence, a.getFence());
        assertTrue(a.isLockedByCurrentThread());

        for (FencedLock other : List.of(a, b)) {
            assertFalse(onAnotherThread(other::isLockedByCurrentThread));
            assertEquals(0, onAnotherThread(other::getLockCount));
            onAnotherThread(() -> assertThrows(IllegalMonitorStateException.class, other::getFence));
            onAnotherThread(() -> assertThrows(IllegalMonitorStateException.class, other::unlock));
        }
        assertFalse(b.isLockedByCurrentThread(), "the same thread, on another member");
        assertTrue(b.isLocked());

        a.unlock();
        assertEquals(1, a.getLockCount());
        assertEquals(fence, a.getFence());
        a.unlock();
        assertEquals(0, a.getLockCount());
        assertFalse(a.isLockedByCurrentThread());
        assertThrows(IllegalMonitorStateException.class, a::getFence);

        long next = b.lockInterruptibly();
        assertTrue(next > fence, next + " > " + fence);
        assertEquals(next, b.getFence());
        assertFalse(a.isLockedByCurrentThread());
    }

    @Test
    void aThreadThatHoldsNothingAsksNobody() {
        Link link = new Link();
        FencedLock a = lock(link);
        link.cut(true);
        assertFalse(a.isLockedByCurrentThread());
        assertEquals(0, a.getLockCount());
        assertThrows(IllegalMonitorStateException.class, a::getFence);
        assertThrows(IllegalMonitorStateException.class, a::unlock);
        assertEquals(0, link.calls.get());
    }

    @Test
    void aHoldTheGroupGaveUpIsNotReportedThoughTheMemberWasNotTold() {
        Link link = new Link();
        FencedLock a = lock(link);
        FencedLock b = lock(group.view());
        long first = a.lock();
        a.lock();

        link.cut(true);
        assertThrows(LegioException.class, a::isLockedByCurrentThread, "neither yes nor no without a majority");
        assertThrows(LegioException.class, a::getLockCount);
        assertThrows(LegioException.class, a::getFence);

        // the group goes on without a, in steps shorter than half a TTL, until its session expires
        for (int i = 0; i < 4; i++) {
            assertEquals(FencedLock.INVALID_FENCE, b.tryLock(Duration.ZERO), "a's session lives");
            group.advance(10_000);
        }
        long second = b.tryLock(Duration.ZERO);
        assertTrue(second > first, second + " > " + first);

        link.cut(false);
        assertEquals(0, link.sent(CpStructuresProtocol.HEARTBEAT), "a learned nothing of its session");
        assertFalse(a.isLockedByCurrentThread());
        assertEquals(0, a.getLockCount());
        assertThrows(IllegalMonitorStateException.class, a::getFence);
        assertThrows(IllegalMonitorStateException.class, a::unlock);
        assertEquals(second, b.getFence());
        b.unlock();
        long third = a.lock();
        assertTrue(third > second);
        assertEquals(1, a.getLockCount(), "the holds of the lost session do not count");
        assertEquals(third, a.getFence());
    }

    @Test
    void anUnlockWithoutAnAnswerIsCountedAsTheGroupAppliedIt() {
        Link link = new Link();
        FencedLock a = lock(link);
        a.lock();
        a.lock();
        link.loseAnswers(Integer.MAX_VALUE);
        assertThrows(LegioException.class, a::unlock);
        link.loseAnswers(0);
        assertEquals(1, a.getLockCount());
        a.unlock();
        assertFalse(a.isLocked());
        assertFalse(a.isLockedByCurrentThread());
    }

    @Test
    void aClosedMemberHoldsNothing() {
        FencedLock a = lock(group.view());
        a.lock();
        members.getFirst().close();
        assertFalse(a.isLockedByCurrentThread());
        assertThrows(IllegalMonitorStateException.class, a::getFence);
        assertThrows(LegioException.class, a::lockInterruptibly);
    }

    @Test
    void aThreadAlreadyInterruptedSendsNothing() throws Exception {
        Link link = new Link();
        FencedLock a = lock(link);
        Caller<Long> caller = new Caller<>(() -> {
            Thread.currentThread().interrupt();
            try {
                return a.lockInterruptibly();
            } finally {
                assertFalse(Thread.currentThread().isInterrupted(), "the exception carries the interruption");
            }
        });
        assertInstanceOf(InterruptedException.class, caller.failure());
        assertEquals(0, link.calls.get());
        assertFalse(a.isLocked());
    }

    @Test
    void anInterruptedWaiterLeavesTheQueue() throws Exception {
        FencedLock a = lock(group.view());
        FencedLock b = lock(group.view());
        FencedLock c = lock(group.view());
        long first = a.lock();
        Caller<Long> interrupted = new Caller<>(b::lockInterruptibly);
        awaitWaiting(1);
        Future<Long> next = threads.submit(c::lockInterruptibly);
        awaitWaiting(2);

        interrupted.interrupt();
        assertInstanceOf(InterruptedException.class, interrupted.failure());
        awaitWaiting(1);
        assertEquals(first, a.getFence(), "the holder is not disturbed");
        a.unlock();
        assertTrue(next.get(10, TimeUnit.SECONDS) > first, "the lock goes to the one behind");
    }

    /**
     * The interruption first: the giving up of the waiter is still on its way when the lock is granted to
     * it. The waiter holds nothing meanwhile, cannot release what it does not hold, and the grant goes on
     * to the next in the queue.
     */
    @Test
    void aGrantAfterTheInterruptionIsGivenBack() throws Exception {
        FencedLock a = lock(group.view());
        Link link = new Link();
        FencedLock b = lock(link);
        FencedLock c = lock(group.view());
        long first = a.lock();
        link.hold = CpStructuresProtocol.CANCEL;
        CompletableFuture<Void> gone = new CompletableFuture<>();
        CompletableFuture<Void> granted = new CompletableFuture<>();
        Caller<Void> waiter = new Caller<>(() -> {
            assertThrows(InterruptedException.class, b::lockInterruptibly);
            gone.complete(null);
            granted.get(10, TimeUnit.SECONDS);
            assertFalse(b.isLockedByCurrentThread(), "granted in the group, but not to a caller");
            assertEquals(0, b.getLockCount());
            assertThrows(IllegalMonitorStateException.class, b::getFence);
            assertThrows(IllegalMonitorStateException.class, b::unlock);
            return null;
        });
        awaitWaiting(1);
        Future<Long> next = threads.submit(c::lockInterruptibly);
        awaitWaiting(2);
        waiter.interrupt();
        gone.get(10, TimeUnit.SECONDS);
        await("the giving up on its way", link::holding);

        a.unlock();
        assertEquals(1, waiting(), "granted to the waiter that is gone");
        granted.complete(null);
        waiter.get();
        assertFalse(next.isDone());
        link.letGo();
        assertTrue(next.get(10, TimeUnit.SECONDS) > first);
    }

    /** The same with a free lock: the command itself is on its way when the thread is interrupted. */
    @Test
    void aLockCommandThatAppliesAfterTheInterruptionIsGivenBack() throws Exception {
        Link link = new Link();
        FencedLock a = lock(link);
        FencedLock b = lock(group.view());
        link.hold = CpStructuresProtocol.LOCK;
        Caller<Long> caller = new Caller<>(a::lockInterruptibly);
        await("the command on its way", link::holding);
        caller.interrupt();
        assertInstanceOf(InterruptedException.class, caller.failure());
        link.letGo();
        assertEquals(1, link.sent(CpStructuresProtocol.CANCEL));
        assertFalse(b.isLocked());
    }

    /** A member that runs {@code step} once, as it counts the next grant it receives. */
    private CpStructures memberWithStep(RaftGroup view, AtomicReference<Runnable> step) {
        Clock clock = new Clock() {
            @Override
            public long millis() {
                Runnable now = step.getAndSet(null);
                if (now != null) {
                    now.run();
                }
                return SystemClock.INSTANCE.millis();
            }

            @Override
            public long nanos() {
                return SystemClock.INSTANCE.nanos();
            }
        };
        CpStructures member = new CpStructures(
                view, scheduler, clock, TTL, Duration.ofSeconds(30), new Random(members.size())::nextLong);
        members.add(member);
        return member;
    }

    /**
     * The member goes on with other commands while it gives a grant back: they must not tell the group to
     * forget that grant first, or it would stay held.
     */
    @Test
    void anotherCommandOfTheMemberDoesNotHideTheGrantToGiveBack() throws Exception {
        Link link = new Link();
        AtomicReference<Runnable> step = new AtomicReference<>();
        CpStructures busy = memberWithStep(link, step);
        FencedLock a = new SessionLock("l", busy);
        busy.addAndGet("n", 1);
        link.hold = CpStructuresProtocol.LOCK;
        Caller<Long> caller = new Caller<>(a::lockInterruptibly);
        await("the command on its way", link::holding);
        caller.interrupt();
        assertInstanceOf(InterruptedException.class, caller.failure());

        step.set(() -> busy.addAndGet("n", 1));
        link.letGo();
        assertEquals(2, busy.get("n"));
        assertFalse(a.isLocked());
    }

    /** The same for a grant of the queue, which the interruption overtakes as it arrives. */
    @Test
    void anotherCommandOfTheMemberDoesNotHideTheQueuedGrantToGiveBack() throws Exception {
        AtomicReference<Runnable> step = new AtomicReference<>();
        CpStructures busy = memberWithStep(group.view(), step);
        FencedLock a = new SessionLock("l", busy);
        FencedLock b = lock(group.view());
        busy.addAndGet("n", 1);
        b.lock();
        Caller<Long> caller = new Caller<>(a::lockInterruptibly);
        awaitWaiting(1);
        Thread.sleep(100); // the member watches its place

        step.set(() -> {
            caller.interrupt();
            assertInstanceOf(InterruptedException.class, caller.failure());
            busy.addAndGet("n", 1);
        });
        b.unlock();
        assertEquals(2, busy.get("n"));
        assertFalse(a.isLocked());
    }

    /** A nested acquisition is interrupted while it applies: the earlier one stays, alone. */
    @Test
    void anInterruptedNestedAcquisitionKeepsTheEarlierOne() throws Exception {
        Link link = new Link();
        FencedLock a = lock(link);
        FencedLock b = lock(group.view());
        CompletableFuture<Void> undone = new CompletableFuture<>();
        CompletableFuture<Void> counted = new CompletableFuture<>();
        Caller<Void> caller = new Caller<>(() -> {
            long fence = a.lockInterruptibly();
            link.hold = CpStructuresProtocol.LOCK;
            assertThrows(InterruptedException.class, a::lockInterruptibly);
            link.hold = CpStructuresProtocol.CANCEL;
            Runnable apply = link.held;
            link.held = null;
            apply.run(); // two holds in the group, until the giving up applies
            assertTrue(link.holding());
            assertEquals(1, a.getLockCount());
            assertEquals(fence, a.getFence());
            counted.complete(null);
            undone.get(10, TimeUnit.SECONDS);
            assertEquals(1, a.getLockCount());
            a.unlock();
            return null;
        });
        await("the nested command on its way", link::holding);
        caller.interrupt();
        CompletableFuture.anyOf(counted, caller.result).get(10, TimeUnit.SECONDS);
        link.letGo();
        undone.complete(null);
        caller.get();
        assertFalse(b.isLocked());
    }

    /**
     * The grant first: it settles the wait just before the interruption is taken into account. The caller
     * gets the lock, with its interrupt flag set, and can use and release it as such.
     */
    @Test
    void aGrantThatBeatsTheInterruptionIsHeld() throws Exception {
        FencedLock a = lock(group.view());
        GrantDuringInterruption waits = new GrantDuringInterruption();
        FencedLock b = new SessionLock("l", member(group.view(), waits));
        for (Callable<Long> acquisition :
                List.<Callable<Long>>of(b::lockInterruptibly, b::lock, () -> b.tryLock(Duration.ofSeconds(30)))) {
            CompletableFuture<Void> release = new CompletableFuture<>();
            CompletableFuture<Long> first = new CompletableFuture<>();
            Future<?> holder = threads.submit(() -> {
                first.complete(a.lock());
                release.join();
                a.unlock();
            });
            first.get(10, TimeUnit.SECONDS);
            waits.grant = () -> release.complete(null);
            Caller<Void> caller = new Caller<>(() -> {
                long fence = acquisition.call();
                assertTrue(Thread.currentThread().isInterrupted(), "the interruption is not lost");
                assertTrue(fence > first.join());
                assertEquals(fence, b.getFence());
                assertEquals(1, b.getLockCount());
                assertTrue(b.isLocked());
                b.unlock();
                assertTrue(Thread.currentThread().isInterrupted(), "nor by the release");
                return null;
            });
            caller.get();
            holder.get(10, TimeUnit.SECONDS);
            assertFalse(a.isLocked());
        }
    }

    /** A task cancelled while it holds the lock: its {@code finally} releases it, the flag set, on a slow group. */
    @Test
    void anInterruptedHolderReleasesTheLock() throws Exception {
        Link link = new Link();
        FencedLock a = lock(link);
        Caller<Void> caller = new Caller<>(() -> {
            a.lock();
            link.hold = CpStructuresProtocol.UNLOCK;
            Thread.currentThread().interrupt();
            a.unlock();
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, a.getLockCount());
            return null;
        });
        await("the release on its way", link::holding);
        caller.interrupt();
        Thread.sleep(50); // nothing to observe: the caller goes on waiting
        assertFalse(caller.result.isDone());
        link.letGo();
        caller.get();
        assertFalse(a.isLocked());
    }

    /** Permits wait the same way: those that beat the interruption are held, then released. */
    @Test
    void permitsThatBeatTheInterruptionAreHeld() throws Exception {
        CpStructures a = member(group.view(), scheduler);
        GrantDuringInterruption waits = new GrantDuringInterruption();
        CpStructures b = member(group.view(), waits);
        assertTrue(a.initSemaphore("s", 1));
        assertTrue(a.acquire("s", 1, null));
        waits.grant = () -> a.release("s", 1);
        Caller<Void> caller = new Caller<>(() -> {
            assertTrue(b.acquire("s", 1, null));
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, a.availablePermits("s"));
            b.release("s", 1);
            assertTrue(Thread.currentThread().isInterrupted());
            return null;
        });
        caller.get();
        assertEquals(1, a.availablePermits("s"));
    }

    /** A session that ends while its thread waits: the wait goes on in a new one, and can be interrupted there. */
    @Test
    void aWaitThatOutlivesItsSessionCanStillBeInterrupted() throws Exception {
        FencedLock a = lock(group.view());
        Link link = new Link();
        FencedLock b = lock(link);
        a.lock();
        Caller<Long> waiter = new Caller<>(b::lockInterruptibly);
        awaitWaiting(1);
        for (int i = 0; i < 4; i++) {
            group.advance(10_000);
            a.lock(); // renews the session of a, not the one of b
        }
        await("a second place in the queue", () -> link.sent(CpStructuresProtocol.LOCK) == 2 && waiting() == 1);
        waiter.interrupt();
        assertInstanceOf(InterruptedException.class, waiter.failure());
        awaitWaiting(0);
        assertEquals(5, a.getLockCount());
    }

    /** Eight contenders on four members, interrupted at random: one holder at a time, tokens in order, nothing left. */
    @RepeatedTest(5)
    void concurrentOwnersStayExclusiveUnderInterruptions() throws Exception {
        List<FencedLock> locks = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            locks.add(lock(group.view()));
        }
        AtomicInteger inside = new AtomicInteger();
        AtomicLong highest = new AtomicLong();
        AtomicReference<Thread> last = new AtomicReference<>();
        AtomicInteger taken = new AtomicInteger();
        AtomicInteger given = new AtomicInteger();
        AtomicBoolean stop = new AtomicBoolean();
        List<Caller<Void>> contenders = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            FencedLock lock = locks.get(t % 4);
            contenders.add(new Caller<>(() -> {
                while (!stop.get()) {
                    long fence;
                    try {
                        fence = lock.lockInterruptibly();
                    } catch (InterruptedException e) {
                        given.incrementAndGet();
                        assertFalse(lock.isLockedByCurrentThread());
                        continue;
                    }
                    assertEquals(1, inside.incrementAndGet(), "alone inside");
                    Thread owner = last.getAndSet(Thread.currentThread());
                    long before = highest.getAndSet(fence);
                    // a thread back before its interrupted attempt was given back may find its own token again
                    assertTrue(
                            fence > before || fence == before && owner == Thread.currentThread(),
                            fence + " > " + before);
                    assertEquals(fence, lock.getFence());
                    taken.incrementAndGet();
                    inside.decrementAndGet();
                    lock.unlock();
                }
                return null;
            }));
        }
        Random random = new Random(125);
        while (given.get() < 200 || taken.get() < 200) {
            contenders.get(random.nextInt(8)).interrupt();
            Thread.sleep(0, random.nextInt(500_000));
            for (Caller<Void> contender : contenders) {
                if (contender.result.isDone()) {
                    contender.get();
                }
            }
        }
        stop.set(true);
        long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < end && !contenders.stream().allMatch(c -> c.result.isDone())) {
            Thread.sleep(5);
        }
        // a failure first: the others wait for the lock of a contender that failed
        for (Caller<Void> contender : contenders) {
            if (contender.result.isCompletedExceptionally()) {
                contender.get();
            }
        }
        for (Caller<Void> contender : contenders) {
            assertTrue(
                    contender.result.isDone(),
                    () -> "stuck, " + waiting() + " waiting: " + Arrays.toString(contender.thread.getStackTrace()));
        }
        FencedLock after = lock(group.view());
        await("every place and grant given back", () -> !after.isLocked());
        assertTrue(after.lock() > highest.get());
    }
}
