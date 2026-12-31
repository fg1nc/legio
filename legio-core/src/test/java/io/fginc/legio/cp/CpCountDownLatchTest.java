package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link LegioCountDownLatch} on several members, over the real state machine applied at once by a {@link
 * FakeStructuresGroup}: rounds, waits, and what a lost answer or a lost majority does. Real Raft
 * groups run in {@code SimulatedCpCountDownLatchTest}.
 */
@Timeout(60)
class CpCountDownLatchTest {

    private static final Duration TTL = Duration.ofSeconds(1);
    private static final Duration OPERATION = Duration.ofSeconds(10);
    /** The operation timeout of the tests that wait for its end. */
    private static final Duration SHORT = Duration.ofMillis(600);
    /** Long enough never to pass in a test. */
    private static final Duration LONG = Duration.ofMinutes(5);

    private final FakeStructuresGroup group = new FakeStructuresGroup();
    private final ThreadScheduler scheduler = new ThreadScheduler();
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private final List<CpStructures> members = new ArrayList<>();

    @AfterEach
    void close() {
        members.forEach(CpStructures::close);
        threads.shutdownNow();
        scheduler.close();
    }

    private CpStructures member(RaftGroup view, Duration operationTimeout) {
        CpStructures member = new CpStructures(
                view, scheduler, SystemClock.INSTANCE, TTL, operationTimeout, new Random(members.size())::nextLong);
        members.add(member);
        return member;
    }

    private LegioCountDownLatch latch(RaftGroup view) {
        return new RaftCountDownLatch("l", member(view, OPERATION));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "timed out waiting for " + what);
            Thread.sleep(2);
        }
    }

    private Future<Boolean> waiting(LegioCountDownLatch latch) {
        return threads.submit(() -> latch.await(LONG));
    }

    @Test
    void everyMemberCountsOnTheSameLatchAndTheWaitersOfAllGoOnAtZero() throws Exception {
        List<LegioCountDownLatch> latches = new ArrayList<>();
        for (int i = 0; i < 4; i++) latches.add(latch(group.view()));
        assertEquals(0, latches.get(0).getCount());
        assertTrue(latches.get(0).await(Duration.ZERO), "nothing to wait for");
        assertTrue(latches.get(0).trySetCount(3));
        assertFalse(latches.get(1).trySetCount(9));
        assertFalse(latches.get(1).await(Duration.ZERO));

        List<Future<Boolean>> waiters = new ArrayList<>();
        for (int i = 0; i < 400; i++) waiters.add(waiting(latches.get(i % latches.size())));
        await("every waiter", () -> group.watching() == waiters.size());
        latches.get(1).countDown();
        latches.get(2).countDown();
        assertEquals(1, latches.get(3).getCount());
        assertTrue(waiters.stream().noneMatch(Future::isDone), "nobody goes on before zero");
        latches.get(3).countDown();
        for (Future<Boolean> waiter : waiters) assertTrue(waiter.get(30, TimeUnit.SECONDS));
        latches.get(3).countDown();
        assertEquals(0, latches.get(0).getCount(), "never below zero");
    }

    @Test
    void theCountIsExactWhenEveryoneCountsAtOnce() throws Exception {
        List<LegioCountDownLatch> latches = List.of(latch(group.view()), latch(group.view()), latch(group.view()));
        for (int round = 0; round < 30; round++) {
            assertTrue(latches.get(0).trySetCount(31));
            var together = new CountDownLatch(1);
            List<Future<?>> parties = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                var latch = latches.get(i % 3);
                parties.add(threads.submit(() -> {
                    together.await();
                    latch.countDown();
                    return null;
                }));
            }
            together.countDown();
            for (Future<?> party : parties) party.get(30, TimeUnit.SECONDS);
            assertEquals(1, latches.get(1).getCount());
            latches.get(2).countDown();
            assertTrue(latches.get(1).await(Duration.ZERO));
        }
    }

    @Test
    void aWaitEndsAtItsLimitAndSendsNoCommand() throws Exception {
        var view = group.view();
        var latch = latch(view);
        latch.trySetCount(1);
        int sent = view.byType.get(CpStructuresProtocol.LATCH_SET).get();
        long start = System.nanoTime();
        assertFalse(latch.await(Duration.ofMillis(50)));
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(49), "not before the limit");
        assertEquals(1, latch.getCount(), "a wait that ends counts for nobody");
        assertEquals(sent, view.byType.get(CpStructuresProtocol.LATCH_SET).get());
        assertFalse(view.byType.containsKey(CpStructuresProtocol.LATCH_COUNT_DOWN));

        latch.countDown();
        latch.countDown();
        assertEquals(
                1, view.byType.get(CpStructuresProtocol.LATCH_COUNT_DOWN).get(), "at zero, a count down sends nothing");
    }

    /** Runs something between the read that opens a wait and the watch that follows. */
    private record Between(RaftGroup to, AtomicReference<Runnable> beforeWatch) implements RaftGroup {
        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            Runnable run = beforeWatch.getAndSet(null);
            if (run != null) run.run();
            return to.watch(query, wait);
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            return to.submit(command);
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            return to.query(query);
        }

        @Override
        public String name() {
            return to.name();
        }

        @Override
        public Optional<Member> leader() {
            return to.leader();
        }

        @Override
        public List<Member> members() {
            return to.members();
        }
    }

    @Test
    void aRoundThatEndsBeforeTheWatchIsNotMissedEvenIfTheNextOneIsOpen() throws Exception {
        var other = latch(group.view());
        var ends = new AtomicReference<Runnable>();
        var latch = latch(new Between(group.view(), ends));
        other.trySetCount(1);
        ends.set(() -> {
            other.countDown();
            assertTrue(other.trySetCount(5));
        });
        assertTrue(latch.await(LONG));
        assertEquals(5, latch.getCount());
        assertFalse(latch.await(Duration.ZERO), "a new wait is for the new round");
    }

    @Test
    void aCountDownDelayedUntilTheNextRoundDoesNotCountInIt() throws Exception {
        var slow = group.view();
        var late = latch(slow);
        var other = latch(group.view());
        other.trySetCount(1);
        slow.hold = CpStructuresProtocol.LATCH_COUNT_DOWN;
        Future<?> delayed = threads.submit(late::countDown);
        await("the count down is on its way", slow::holding);
        other.countDown();
        assertTrue(other.trySetCount(2));
        slow.letGo();
        delayed.get(30, TimeUnit.SECONDS);
        assertEquals(2, other.getCount());
        late.countDown();
        assertEquals(1, other.getCount(), "a new call counts in the round open now");
    }

    @Test
    void aChangeWhoseAnswerIsLostIsAppliedOnceAndAnsweredAsTheFirstTime() {
        var view = group.view();
        var latch = latch(view);
        assertEquals(0, latch.getCount());
        view.loseAnswers(3); // of the session too
        assertTrue(latch.trySetCount(4), "never false because of its own first attempt");
        view.loseAnswers(3);
        latch.countDown();
        assertEquals(3, latch.getCount());
        assertTrue(view.byType.get(CpStructuresProtocol.LATCH_COUNT_DOWN).get() > 1, "it was sent again");
        view.loseAnswers(3);
        assertFalse(latch.trySetCount(9));
    }

    @Test
    void withoutAnAnswerAChangeIsUncertainAndAReadOrAWaitFails() {
        var view = group.view();
        var latch = new RaftCountDownLatch("l", member(view, SHORT));
        latch.trySetCount(3);
        view.loseAnswers(Integer.MAX_VALUE);
        assertThrows(UnknownOutcomeException.class, latch::countDown);
        assertThrows(UnknownOutcomeException.class, () -> latch.trySetCount(1));
        view.loseAnswers(0);
        assertEquals(2, latch.getCount(), "applied once, whatever the attempts");

        view.down(true);
        assertThrows(UnknownOutcomeException.class, () -> latch.trySetCount(1));
        // The round could not be read: no count was sent.
        for (Callable<?> call : List.<Callable<?>>of(
                () -> {
                    latch.countDown();
                    return null;
                },
                latch::getCount,
                () -> latch.await(LONG),
                () -> latch.await(Duration.ZERO))) {
            LegioException failure = assertThrows(LegioException.class, call::call);
            assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
        }
        view.down(false);
        assertEquals(2, latch.getCount());
    }

    @Test
    void aWaitGoesOnThroughAShortOutageAndFindsWhatEndedMeanwhile() throws Exception {
        var view = group.view();
        // The watches are short here, so that the outage meets one.
        var latch = new RaftCountDownLatch("l", member(view, Duration.ofSeconds(8)));
        var other = latch(group.view());
        other.trySetCount(1);
        Future<Boolean> waiter = waiting(latch);
        await("the watch", () -> group.watching() == 1);
        view.down(true);
        await("the watch ends without an answer", () -> group.watching() == 0);
        other.countDown();
        other.trySetCount(1);
        view.down(false);
        assertTrue(waiter.get(30, TimeUnit.SECONDS));
    }

    @Test
    void aWaitFailsWhenTheGroupStaysAwayAndEndsAtItsLimitBeforeThat() throws Exception {
        var view = group.view();
        var latch = new RaftCountDownLatch("l", member(view, SHORT));
        latch.trySetCount(1);
        Future<Boolean> waiter = waiting(latch);
        // Its watch is asked again after 2 s, and meets the outage.
        var patient = new RaftCountDownLatch("l", member(view, Duration.ofSeconds(4)));
        Future<Boolean> limited = threads.submit(() -> patient.await(Duration.ofMillis(2_500)));
        await("the watches", () -> group.watching() == 2);
        view.down(true);
        var failure = assertThrows(ExecutionException.class, () -> waiter.get(30, TimeUnit.SECONDS));
        assertInstanceOf(LegioException.class, failure.getCause());
        assertFalse(limited.get(30, TimeUnit.SECONDS), "the count was not zero when it was last read");
    }

    @Test
    void anInterruptedWaiterStopsAndAnInterruptedChangeIsUncertain() throws Exception {
        var view = group.view();
        var latch = latch(view);
        latch.trySetCount(2);
        var thrown = new AtomicReference<Throwable>();
        Thread waiter = Thread.ofVirtual().start(() -> {
            try {
                latch.await(LONG);
            } catch (Throwable e) {
                thrown.set(e);
            }
        });
        await("the watch", () -> group.watching() == 1);
        waiter.interrupt();
        assertTrue(waiter.join(Duration.ofSeconds(30)));
        assertInstanceOf(InterruptedException.class, thrown.get());

        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, () -> latch.await(Duration.ZERO));
        assertFalse(Thread.interrupted(), "cleared, as for every InterruptedException");
        assertEquals(2, latch.getCount());

        view.hold = CpStructuresProtocol.LATCH_COUNT_DOWN;
        Thread counting = Thread.ofVirtual().start(() -> {
            try {
                latch.countDown();
            } catch (Throwable e) {
                thrown.set(Thread.currentThread().isInterrupted() ? e : null);
            }
        });
        await("the count down is on its way", view::holding);
        counting.interrupt();
        assertTrue(counting.join(Duration.ofSeconds(30)));
        assertInstanceOf(UnknownOutcomeException.class, thrown.get(), "with the interrupt flag set");
        view.letGo();
        assertEquals(1, latch.getCount(), "applied after all");
    }

    @Test
    void aMemberThatStopsEndsItsWaitsAndItsNextCalls() throws Exception {
        var view = group.view();
        var structures = member(view, OPERATION);
        var latch = new RaftCountDownLatch("l", structures);
        latch.trySetCount(1);
        Future<Boolean> waiter = waiting(latch);
        await("the watch", () -> group.watching() == 1);
        view.down(true);
        scheduler.close(); // as a member does: no timer comes any more
        structures.close();
        var failure = assertThrows(ExecutionException.class, () -> waiter.get(30, TimeUnit.SECONDS));
        assertInstanceOf(LegioException.class, failure.getCause());
        assertThrows(LegioException.class, latch::getCount);
        assertThrows(LegioException.class, () -> latch.await(LONG));
        assertThrows(LegioException.class, () -> latch.trySetCount(1));
    }

    @Test
    void whatIsInvalidIsRefusedBeforeAnythingIsSent() {
        var view = group.view();
        var member = member(view, OPERATION);
        var latch = new RaftCountDownLatch("l", member);
        for (int count : new int[] {0, -1, Integer.MIN_VALUE})
            assertThrows(IllegalArgumentException.class, () -> latch.trySetCount(count));
        for (Duration timeout :
                List.of(Duration.ofMillis(-1), Duration.ofMinutes(5).plusMillis(1)))
            assertThrows(IllegalArgumentException.class, () -> latch.await(timeout));
        assertThrows(NullPointerException.class, () -> latch.await(null));
        for (String name : List.of("", " ", "__legio.x", "a\nb", "\ud800", "x".repeat(70_000)))
            assertThrows(IllegalArgumentException.class, () -> new RaftCountDownLatch(name, member));
        assertThrows(NullPointerException.class, () -> new RaftCountDownLatch(null, member));
        assertEquals(0, view.submits.get());
    }
}
