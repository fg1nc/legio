package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.raft.RaftGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * {@link LegioReference} on a member, over the real state machine applied at once by a {@link
 * FakeStructuresGroup}: what a lost answer, a lost majority or an interruption does to a change, and
 * what is refused before anything is sent. Real Raft groups run in {@code
 * SimulatedCpAtomicReferenceTest}.
 */
class CpAtomicReferenceTest {

    private static final Duration TTL = Duration.ofSeconds(1);
    private static final Duration OPERATION = Duration.ofSeconds(10);
    /** The operation timeout of the tests that wait for its end. */
    private static final Duration SHORT = Duration.ofMillis(600);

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

    private LegioReference<String> reference(RaftGroup view) {
        return reference(view, OPERATION);
    }

    private LegioReference<String> reference(RaftGroup view, Duration operationTimeout) {
        CpStructures member = new CpStructures(
                view, scheduler, SystemClock.INSTANCE, TTL, operationTimeout, new java.util.Random(7)::nextLong);
        members.add(member);
        return new RaftReference("r", member);
    }

    /** Every change that takes the value from "old" to something else, and what it answers. */
    private record Case(Function<LegioReference<String>, Object> change, Object answer, String after) {}

    private static Map<String, Case> changes() {
        Map<String, Case> cases = new LinkedHashMap<>();
        cases.put("set", new Case(r -> done(() -> r.set("new")), null, "new"));
        cases.put("set null", new Case(r -> done(() -> r.set(null)), null, null));
        cases.put("getAndSet", new Case(r -> r.getAndSet("new"), "old", "new"));
        cases.put("getAndSet null", new Case(r -> r.getAndSet(null), "old", null));
        cases.put("compareAndSet", new Case(r -> r.compareAndSet("old", "new"), true, "new"));
        cases.put("compareAndSet null", new Case(r -> r.compareAndSet("old", null), true, null));
        cases.put("refused compareAndSet", new Case(r -> r.compareAndSet("other", "new"), false, "old"));
        return cases;
    }

    private static Object done(Runnable change) {
        change.run();
        return null;
    }

    @Test
    void everyChangeIsSeenByTheOtherMembers() {
        var r = reference(group.view());
        var elsewhere = reference(group.view());
        assertNull(elsewhere.get());
        changes().forEach((name, c) -> {
            r.set("old");
            assertEquals(c.answer(), c.change().apply(r), name);
            assertEquals(c.after(), elsewhere.get(), name);
        });
    }

    /**
     * The command is applied each time, its first two answers lost. Applied again, a compareAndSet
     * would answer false though it made the replacement, and a getAndSet would answer its own value.
     */
    @Test
    void aChangeWhoseAnswerIsLostIsAppliedOnceAndAnsweredAsTheFirstTime() {
        var view = group.view();
        var r = reference(view);
        changes().forEach((name, c) -> {
            r.set("old");
            view.loseAnswers(2);
            assertEquals(c.answer(), c.change().apply(r), name);
            assertEquals(c.after(), r.get(), name);
        });
    }

    @Test
    void aChangeWithoutMajorityHasAnUnknownOutcomeAndAReadJustFails() {
        var view = group.view();
        var r = reference(view, SHORT);
        r.set("old"); // opens the session
        view.down(true);
        changes()
                .forEach((name, c) -> assertThrows(
                        UnknownOutcomeException.class, () -> c.change().apply(r), name));
        LegioException read = assertThrows(LegioException.class, r::get);
        assertFalse(read instanceof UnknownOutcomeException, read.toString());
        view.down(false);
        assertEquals("old", r.get());
        assertTrue(r.compareAndSet("old", "new"));
    }

    @Test
    void aChangeThatNeverGotASessionWasNotAppliedForSure() {
        var view = group.view();
        var r = reference(view, SHORT);
        view.down(true);
        LegioException failure = assertThrows(LegioException.class, () -> r.set("new"));
        assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
        view.down(false);
        assertNull(r.get());
    }

    /** Every answer is lost until the timeout: the caller finds out by reading a value only it writes. */
    @Test
    void aReplacementWithoutAnAnswerIsRecognisedByItsOwnValue() {
        var view = group.view();
        var r = reference(view, SHORT);
        r.set("old");
        view.loseAnswers(Integer.MAX_VALUE);
        assertThrows(UnknownOutcomeException.class, () -> r.compareAndSet("old", "mine"));
        view.loseAnswers(0);
        assertEquals("mine", r.get());
        assertFalse(r.compareAndSet("old", "mine"), "a second attempt of the caller is another replacement");
    }

    @Test
    void anInterruptedCallerDoesNotKnowTheOutcomeAndKeepsItsInterruption() throws Exception {
        var view = group.view();
        var r = reference(view);
        r.set("old");
        view.down(true);
        int sent = view.submits.get();
        var thrown = new AtomicReference<Throwable>();
        var flag = new AtomicReference<Boolean>();
        Thread caller = Thread.ofPlatform().start(() -> {
            try {
                r.set("new");
            } catch (Throwable e) {
                thrown.set(e);
            }
            flag.set(Thread.currentThread().isInterrupted());
        });
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (view.submits.get() == sent) {
            assertTrue(System.nanoTime() < end, "nothing sent");
            Thread.sleep(1);
        }
        caller.interrupt();
        caller.join();
        assertInstanceOf(UnknownOutcomeException.class, thrown.get());
        assertTrue(flag.get());
    }

    @Test
    void whatCannotBeStoredIsRefusedBeforeAnythingIsSent() {
        var view = group.view();
        var r = reference(view);
        r.set("old");
        String largest = "é".repeat(LegioReference.MAX_BYTES / 2);
        String tooLong = largest + "a";
        String invalid = "\ud800";
        int sent = view.submits.get();
        for (String value : List.of(tooLong, invalid)) {
            assertThrows(IllegalArgumentException.class, () -> r.set(value));
            assertThrows(IllegalArgumentException.class, () -> r.getAndSet(value));
            assertThrows(IllegalArgumentException.class, () -> r.compareAndSet("old", value));
            assertThrows(IllegalArgumentException.class, () -> r.compareAndSet(value, "new"));
        }
        assertEquals(sent, view.submits.get());
        assertEquals("old", r.getAndSet(largest));
        assertTrue(r.compareAndSet(largest, "a".repeat(LegioReference.MAX_BYTES)));

        CpStructures member = members.getFirst();
        for (String name : List.of("", " ", "__legio.x", "a\nb", invalid, "x".repeat(70_000))) {
            assertThrows(IllegalArgumentException.class, () -> new RaftReference(name, member));
        }
        assertThrows(NullPointerException.class, () -> new RaftReference(null, member));
    }

    @Test
    void aTypedReferenceComparesTheTextOfItsCodecAndNeverGivesItNull() {
        var text = reference(group.view());
        var versions = new AtomicInteger();
        Codec<String> unstable = Codec.of(v -> v + "#" + versions.incrementAndGet(), t -> t.split("#")[0]);
        var r = LegioReference.encoded(text, unstable);
        assertNull(r.get());
        assertNull(r.getAndSet(null));
        assertEquals(0, versions.get(), "null is not encoded");
        r.set("a");
        assertEquals("a", r.get());
        assertFalse(r.compareAndSet("a", "b"), "the same value, written otherwise");
        assertEquals("a#1", text.get());

        var lossy = LegioReference.encoded(text, Codec.of(String::toLowerCase, Function.identity()));
        lossy.set("Yes");
        assertTrue(lossy.compareAndSet("YES", "no"), "two values the codec writes alike");

        var numbers = LegioReference.encoded(text, Codec.INTEGER);
        assertThrows(NumberFormatException.class, () -> numbers.getAndSet(7));
        assertEquals(7, numbers.get(), "replaced although the old value could not be read");
        assertThrows(
                NullPointerException.class,
                () -> LegioReference.encoded(text, Codec.<String>of(v -> null, v -> v))
                        .set("x"));
        assertEquals(7, numbers.get());
    }

    @Test
    void ofTwoConcurrentReplacementsOfTheSameValueExactlyOneSucceeds() throws Exception {
        var a = reference(group.view());
        var b = reference(group.view());
        String current = null;
        for (int round = 0; round < 200; round++) {
            String expected = current, one = "a" + round, two = "b" + round;
            var together = new CyclicBarrier(2);
            var first = CompletableFuture.supplyAsync(() -> meetThen(together, a, expected, one), threads);
            var second = CompletableFuture.supplyAsync(() -> meetThen(together, b, expected, two), threads);
            boolean won = first.get(10, TimeUnit.SECONDS);
            assertEquals(!won, second.get(10, TimeUnit.SECONDS), "one winner in round " + round);
            current = won ? one : two;
            assertEquals(current, a.get());
        }
    }

    private static boolean meetThen(CyclicBarrier together, LegioReference<String> r, String expected, String update) {
        try {
            together.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        return r.compareAndSet(expected, update);
    }
}
