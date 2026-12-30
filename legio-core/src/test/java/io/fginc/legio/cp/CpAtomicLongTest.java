package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.CpConflictException;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * {@link CpAtomicLong} over the real state machine, applied at once by a {@link FakeStructuresGroup}:
 * the value each operation gives, what a lost answer or a lost majority does to it, the rules of the
 * functions and the bounds of the asynchronous calls. Real Raft groups run in {@code
 * SimulatedCpAtomicLongTest}.
 */
class CpAtomicLongTest {

    private static final Duration TTL = Duration.ofSeconds(1);
    private static final Duration OPERATION = Duration.ofSeconds(10);
    /** The operation timeout of the tests that wait for its end. */
    private static final Duration SHORT = Duration.ofMillis(600);

    private final FakeStructuresGroup group = new FakeStructuresGroup();
    private final CountingScheduler scheduler = new CountingScheduler();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final List<CpStructures> members = new ArrayList<>();

    @AfterEach
    void close() {
        members.forEach(CpStructures::close);
        threads.shutdownNow();
        scheduler.close();
    }

    private CpAtomicLong counter(RaftGroup view) {
        return counter(view, OPERATION);
    }

    private CpAtomicLong counter(RaftGroup view, Duration operationTimeout) {
        CpStructures member = new CpStructures(
                view, scheduler, SystemClock.INSTANCE, TTL, operationTimeout, new java.util.Random(7)::nextLong);
        members.add(member);
        return new AtomicCounter("n", member);
    }

    /** Every change that takes the value from 5 to something else, and what it answers. */
    private record Case(Function<CpAtomicLong, Object> change, Object answer, long after) {}

    private static Map<String, Case> changes() {
        Map<String, Case> cases = new LinkedHashMap<>();
        cases.put("set", new Case(n -> done(() -> n.set(9)), null, 9));
        cases.put("getAndSet", new Case(n -> n.getAndSet(9), 5L, 9));
        cases.put("addAndGet", new Case(n -> n.addAndGet(-7), -2L, -2));
        cases.put("getAndAdd", new Case(n -> n.getAndAdd(3), 5L, 8));
        cases.put("incrementAndGet", new Case(CpAtomicLong::incrementAndGet, 6L, 6));
        cases.put("decrementAndGet", new Case(CpAtomicLong::decrementAndGet, 4L, 4));
        cases.put("getAndIncrement", new Case(CpAtomicLong::getAndIncrement, 5L, 6));
        cases.put("getAndDecrement", new Case(CpAtomicLong::getAndDecrement, 5L, 4));
        cases.put("compareAndSet", new Case(n -> n.compareAndSet(5, 9), true, 9));
        cases.put("alter", new Case(n -> done(() -> n.alter(v -> v * 2)), null, 10));
        cases.put("alterAndGet", new Case(n -> n.alterAndGet(v -> v * 2), 10L, 10));
        cases.put("getAndAlter", new Case(n -> n.getAndAlter(v -> v * 2), 5L, 10));
        cases.put("setAsync", new Case(n -> join(n.setAsync(9)), null, 9));
        cases.put("getAndSetAsync", new Case(n -> join(n.getAndSetAsync(9)), 5L, 9));
        cases.put("addAndGetAsync", new Case(n -> join(n.addAndGetAsync(-7)), -2L, -2));
        cases.put("getAndAddAsync", new Case(n -> join(n.getAndAddAsync(3)), 5L, 8));
        cases.put("incrementAndGetAsync", new Case(n -> join(n.incrementAndGetAsync()), 6L, 6));
        cases.put("decrementAndGetAsync", new Case(n -> join(n.decrementAndGetAsync()), 4L, 4));
        cases.put("getAndIncrementAsync", new Case(n -> join(n.getAndIncrementAsync()), 5L, 6));
        cases.put("getAndDecrementAsync", new Case(n -> join(n.getAndDecrementAsync()), 5L, 4));
        cases.put("compareAndSetAsync", new Case(n -> join(n.compareAndSetAsync(5, 9)), true, 9));
        cases.put("alterAsync", new Case(n -> join(n.alterAsync(v -> v * 2)), null, 10));
        cases.put("alterAndGetAsync", new Case(n -> join(n.alterAndGetAsync(v -> v * 2)), 10L, 10));
        cases.put("getAndAlterAsync", new Case(n -> join(n.getAndAlterAsync(v -> v * 2)), 5L, 10));
        return cases;
    }

    private static Object done(Runnable change) {
        change.run();
        return null;
    }

    /** The value of {@code future}, or its failure as a synchronous call would throw it. */
    private static <T> T join(CompletableFuture<T> future) {
        try {
            return future.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) {
                throw failure;
            }
            throw new AssertionError(e);
        } catch (InterruptedException | TimeoutException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void everyChangeGivesTheValueBeforeOrAfterIt() {
        CpAtomicLong n = counter(group.view());
        CpAtomicLong elsewhere = counter(group.view());
        changes().forEach((name, c) -> {
            n.set(5);
            assertEquals(c.answer(), c.change().apply(n), name);
            assertEquals(c.after(), elsewhere.get(), name + ", seen by another member");
            assertEquals(c.after(), join(elsewhere.getAsync()), name);
        });
    }

    @Test
    void aRefusedCompareAndSetChangesNothing() {
        CpAtomicLong n = counter(group.view());
        n.set(5);
        assertFalse(n.compareAndSet(4, 9));
        assertFalse(join(n.compareAndSetAsync(4, 9)));
        assertEquals(5, n.get());
    }

    @Test
    void applyReadsWithoutChanging() {
        CpAtomicLong n = counter(group.view());
        n.set(5);
        AtomicInteger runs = new AtomicInteger();
        assertEquals("5 lots", n.apply(v -> runs.incrementAndGet() + v - 1 + " lots"));
        assertEquals(1, runs.get());
        assertEquals("5 lots", join(n.applyAsync(v -> v + " lots")));
        assertNull(n.<String>apply(v -> null));
        assertNull(join(n.<String>applyAsync(v -> null)));
        assertEquals(5, n.get());
    }

    /** The command is applied each time, its first two answers lost: sent again, it must not count twice. */
    @Test
    void aChangeWhoseAnswerIsLostIsAppliedOnceAndAnsweredAsTheFirstTime() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view);
        changes().forEach((name, c) -> {
            n.set(5);
            view.loseAnswers(2);
            assertEquals(c.answer(), c.change().apply(n), name);
            assertEquals(c.after(), n.get(), name);
        });
    }

    @Test
    void aChangeWithoutMajorityHasAnUnknownOutcomeAndAReadJustFails() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view, SHORT);
        n.set(5); // opens the session
        view.down(true);
        for (Function<CpAtomicLong, Object> change : List.<Function<CpAtomicLong, Object>>of(
                c -> done(() -> c.set(9)),
                c -> c.getAndSet(9),
                CpAtomicLong::getAndIncrement,
                c -> c.compareAndSet(5, 9),
                c -> join(c.incrementAndGetAsync()),
                c -> join(c.getAndSetAsync(9)))) {
            assertThrows(UnknownOutcomeException.class, () -> change.apply(n));
        }
        // the read of a function fails before anything is sent
        for (Function<CpAtomicLong, Object> read : List.<Function<CpAtomicLong, Object>>of(
                CpAtomicLong::get, c -> join(c.getAsync()), c -> c.alterAndGet(v -> v + 1), c -> c.apply(v -> v))) {
            LegioException failure = assertThrows(LegioException.class, () -> read.apply(n));
            assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
        }
        view.down(false);
        assertEquals(5, n.get());
        assertEquals(6, n.incrementAndGet());
    }

    @Test
    void aChangeThatNeverGotASessionWasNotAppliedForSure() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view, SHORT);
        view.down(true);
        LegioException failure = assertThrows(LegioException.class, n::incrementAndGet);
        assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
        view.down(false);
        assertEquals(0, n.get());
    }

    @Test
    void aChangeRetriedAcrossTheExpiryOfItsSessionHasAnUnknownOutcome() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view);
        n.set(5);
        CpAtomicLong other = counter(group.view());
        other.get();
        view.down(true);
        CompletableFuture<Long> change = n.incrementAndGetAsync();
        await("an attempt failed", () -> view.submits.get() >= 3);
        for (int i = 0; i < 4; i++) {
            group.advance(TTL.toMillis() * 2 / 5);
            other.compareAndSet(0, 0); // an entry, so that the group sees the time pass
        }
        view.down(false);
        assertThrows(UnknownOutcomeException.class, () -> join(change));
        assertEquals(5, other.get());
    }

    @Test
    void anInterruptedCallerDoesNotKnowTheOutcomeAndTheChangeAppliesOnce() throws Exception {
        Held held = new Held();
        CpAtomicLong n = counter(held);
        n.set(5);
        held.holding = true;
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread caller = Thread.ofPlatform().start(() -> {
            try {
                n.incrementAndGet();
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        await("the command is on its way", () -> held.commands.size() == 1);
        caller.interrupt();
        caller.join();
        assertInstanceOf(UnknownOutcomeException.class, thrown.get());
        held.release();
        assertEquals(6, n.get());
    }

    // --- functions ---

    @Test
    void aFunctionRunsAgainWithTheFreshValueWhenAnotherChangeCameBetween() {
        CpAtomicLong n = counter(group.view());
        CpAtomicLong other = counter(group.view());
        n.set(1);
        List<Long> given = new ArrayList<>();
        long after = n.alterAndGet(v -> {
            given.add(v);
            if (given.size() <= 2) {
                other.addAndGet(10);
            }
            return v * 2;
        });
        assertEquals(List.of(1L, 11L, 21L), given);
        assertEquals(42, after);
        assertEquals(42, other.get());
        assertEquals(42, n.getAndAlter(v -> 7), "the value it replaced");
    }

    @Test
    void aFunctionDoesNotRunAgainOnceItsReplacementHasAnUnknownOutcome() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view, SHORT);
        n.set(5);
        AtomicInteger runs = new AtomicInteger();
        assertThrows(
                UnknownOutcomeException.class,
                () -> n.alter(v -> {
                    runs.incrementAndGet();
                    view.loseAnswers(Integer.MAX_VALUE);
                    return v + 1;
                }));
        view.loseAnswers(0);
        assertEquals(1, runs.get());
        assertEquals(6, n.get(), "applied, once, though its answer never came");
    }

    @Test
    void anExceptionOfAFunctionReachesTheCallerAndChangesNothing() {
        CpAtomicLong n = counter(group.view());
        n.set(5);
        IllegalStateException refused = new IllegalStateException("closed market");
        assertSame(
                refused,
                assertThrows(
                        IllegalStateException.class,
                        () -> n.alter(v -> {
                            throw refused;
                        })));
        assertSame(
                refused,
                assertThrows(
                        IllegalStateException.class,
                        () -> join(n.getAndAlterAsync(v -> {
                            throw refused;
                        }))));
        assertSame(
                refused,
                assertThrows(
                        IllegalStateException.class,
                        () -> join(n.applyAsync(v -> {
                            throw refused;
                        }))));
        assertEquals(5, n.get());
        assertThrows(NullPointerException.class, () -> n.alterAsync(null));
        assertThrows(NullPointerException.class, () -> n.apply(null));
    }

    @Test
    void aFunctionThatKeepsTheValueWritesNothing() {
        FakeStructuresGroup.View view = group.view();
        CpAtomicLong n = counter(view);
        n.set(5);
        assertEquals(5, n.alterAndGet(v -> Math.max(v, 3)));
        assertNull(view.byType.get(CpStructuresProtocol.LONG_CAS), "no command");
    }

    @Test
    void aFunctionGivesUpAfterAnOperationTimeoutOfConflictsWithNothingApplied() {
        CpAtomicLong n = counter(group.view(), SHORT);
        CpAtomicLong other = counter(group.view());
        AtomicInteger runs = new AtomicInteger();
        CpConflictException conflict = assertThrows(
                CpConflictException.class,
                () -> n.alter(v -> {
                    runs.incrementAndGet();
                    other.incrementAndGet();
                    return -1;
                }));
        assertEquals(runs.get(), conflict.attempts());
        assertTrue(runs.get() > 1, runs + " runs");
        assertEquals(runs.get(), n.get(), "only the other changes applied");
    }

    @Test
    void concurrentChangesOfEveryKindAreAllCounted() throws Exception {
        CpAtomicLong a = counter(group.view());
        CpAtomicLong b = counter(group.view());
        Set<Long> before = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<?>> clients = new ArrayList<>();
        int each = 40;
        for (int t = 0; t < 6; t++) {
            CpAtomicLong n = t % 2 == 0 ? a : b;
            int kind = t % 3;
            clients.add(CompletableFuture.runAsync(
                    () -> {
                        for (int i = 0; i < each; i++) {
                            before.add(
                                    switch (kind) {
                                        case 0 -> n.getAndIncrement();
                                        case 1 -> n.getAndAlter(v -> v + 1);
                                        default -> join(n.incrementAndGetAsync()) - 1;
                                    });
                        }
                    },
                    threads));
        }
        CompletableFuture.allOf(clients.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        assertEquals(6 * each, a.get());
        assertEquals(6 * each, before.size(), "each change replaced a value that no other one replaced");
    }

    // --- asynchronous calls ---

    @Test
    void asynchronousCallsHoldNoThreadAndAreBoundedPerMember() {
        Held held = new Held();
        CpAtomicLong n = counter(held);
        n.set(0);
        held.holding = true;
        List<CompletableFuture<Long>> pending = new ArrayList<>();
        for (int i = 0; i < CpAtomicLong.MAX_ASYNC; i++) {
            pending.add(n.incrementAndGetAsync());
        }
        await("every command is on its way", () -> held.commands.size() == CpAtomicLong.MAX_ASYNC);
        await("no task of the member waits for them", () -> scheduler.running.get() == 0);

        CompletableFuture<Long> refused = n.incrementAndGetAsync();
        assertTrue(refused.isDone(), "refused at once");
        LegioException failure = assertThrows(LegioException.class, () -> join(refused));
        assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
        pending.getFirst().cancel(true);
        assertThrows(LegioException.class, () -> join(n.getAsync()), "cancelling a future frees no place");

        held.release();
        long sum = 0;
        for (CompletableFuture<Long> p : pending.subList(1, pending.size())) {
            sum += join(p);
        }
        await("every place is free again", () -> !n.getAsync().isCompletedExceptionally());
        long all = CpAtomicLong.MAX_ASYNC;
        assertEquals(all, n.get(), "the cancelled call was applied, the refused one was not");
        assertTrue(sum >= all * (all + 1) / 2 - all, "distinct values");
    }

    @Test
    void theActionsOfAFutureRunAwayFromTheThreadThatAnswers() {
        Held held = new Held();
        CpAtomicLong n = counter(held);
        n.set(0);
        held.holding = true;
        AtomicReference<Thread> action = new AtomicReference<>();
        CompletableFuture<Long> chained = n.incrementAndGetAsync().thenApply(v -> {
            action.set(Thread.currentThread());
            return n.incrementAndGet(); // an action may block
        });
        await("the command is on its way", () -> held.commands.size() == 1);
        held.release();
        assertEquals(2, join(chained));
        assertNotSame(Thread.currentThread(), action.get());
        assertTrue(action.get().isVirtual());
    }

    /** Applies commands at once, or keeps them, neither applied nor answered, while {@link #holding}. */
    private final class Held implements RaftGroup {
        private final FakeStructuresGroup.View view = group.view();
        final ConcurrentLinkedQueue<Runnable> commands = new ConcurrentLinkedQueue<>();
        volatile boolean holding;

        void release() {
            holding = false;
            for (Runnable command = commands.poll(); command != null; command = commands.poll()) {
                command.run();
            }
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            if (!holding || command[0] == CpStructuresProtocol.HEARTBEAT) {
                return view.submit(command);
            }
            CompletableFuture<byte[]> answer = new CompletableFuture<>();
            commands.add(() -> answer.complete(group.apply(command)));
            return answer;
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            return view.query(query);
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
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

    /** The scheduler of a real node, which counts the tasks started now and not finished. */
    private static final class CountingScheduler implements Scheduler {
        private final ThreadScheduler delegate = new ThreadScheduler();
        final AtomicInteger running = new AtomicInteger();

        @Override
        public void execute(String name, Runnable task) {
            running.incrementAndGet();
            delegate.execute(name, () -> {
                try {
                    task.run();
                } finally {
                    running.decrementAndGet();
                }
            });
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
            return delegate.await(future);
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

    private static void await(String what, BooleanSupplier condition) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "timed out waiting for: " + what);
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
        }
    }
}
