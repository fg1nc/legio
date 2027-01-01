package io.fginc.legio.cp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The end of a member's CP session, by its own idle check or by the group, while one of its commands is on its way: a
 * grant given to a caller belongs to the session the member goes on with, never to one it closes or knows is over.
 *
 * <p>Everything runs on the test's thread, in the order the test decides: the clock moves, the heartbeat runs and an
 * answer arrives only when it says so, and a caller that waits runs the next step of {@link #meanwhile}.
 */
class CpSessionEndTest {

    private static final Duration TTL = Duration.ofMillis(300);

    private final FakeStructuresGroup group = new FakeStructuresGroup();
    private final Gate gate = new Gate();
    private long now = 1_000_000;
    private Runnable heartbeat;
    /** What happens while the caller waits: one step each time it blocks on an answer that is not there yet. */
    private final Deque<Runnable> meanwhile = new ArrayDeque<>();
    /** Runs once, when the caller's answer is there and before the caller reads it. */
    private Runnable beforeWake;
    /** Runs once, when the next asynchronous call gives its result back: between two commands of this member. */
    private Runnable betweenCommands;

    private final CpStructures a = member(gate, 1);
    private final CpStructures b = member(group.view(), 2);

    @AfterEach
    void close() {
        a.close();
        b.close();
    }

    /** Takes something of the session: how each test runs for the lock, the permits and the drain. */
    private enum Taking {
        LOCK {
            @Override
            void take(CpStructures member) {
                assertTrue(member.lock("x", 1, Duration.ZERO) > 0);
            }

            @Override
            boolean taken(CpStructures other) {
                return other.isLocked("x");
            }

            @Override
            void giveBack(CpStructures member) {
                member.unlock("x", 1);
            }
        },
        ACQUIRE {
            @Override
            void take(CpStructures member) {
                assertTrue(member.acquire("x", 1, Duration.ZERO));
            }

            @Override
            boolean taken(CpStructures other) {
                return other.availablePermits("x") == 0;
            }

            @Override
            void giveBack(CpStructures member) {
                member.release("x", 1);
            }
        },
        DRAIN {
            @Override
            void take(CpStructures member) {
                assertEquals(1, member.drainPermits("x"));
            }

            @Override
            boolean taken(CpStructures other) {
                return other.availablePermits("x") == 0;
            }

            @Override
            void giveBack(CpStructures member) {
                member.release("x", 1);
            }
        };

        abstract void take(CpStructures member);

        abstract boolean taken(CpStructures other);

        abstract void giveBack(CpStructures member);
    }

    /**
     * A command gets its session, then stops for longer than a TTL before it is sent: the idle check closes that
     * session, and its close reaches the group after the command.
     */
    private void idleCloseBeforeTheCommandIsSent(Taking taking) {
        b.initSemaphore("x", 1);
        gate.hold = CpStructuresProtocol.OPEN_SESSION;
        CompletableFuture<?>[] change = new CompletableFuture<?>[1];
        meanwhile.add(() -> {
            // The second command to wait for the session goes first once it opens.
            change[0] = a.setAsync("n", 1);
            betweenCommands = () -> {
                gate.hold = CpStructuresProtocol.CLOSE_SESSION;
                now += TTL.toMillis() + 1;
                heartbeat.run();
                assertTrue(gate.holding(), "the session is closed as idle");
            };
            gate.letGo();
        });
        taking.take(a);
        change[0].join();
        gate.letGo(); // the close
        assertTrue(taking.taken(b), "the member has it, yet the group freed it");
        for (int i = 0; i < 5; i++) {
            now += TTL.toMillis();
            heartbeat.run();
        }
        assertTrue(taking.taken(b), "held, so its session is not idle");
        taking.giveBack(a);
        assertFalse(taking.taken(b));
    }

    @Test
    void aLockIsNotGrantedInASessionTheMemberCloses() {
        idleCloseBeforeTheCommandIsSent(Taking.LOCK);
        assertEquals(0, a.holdCount("x", 1));
    }

    @Test
    void permitsAreNotGrantedInASessionTheMemberCloses() {
        idleCloseBeforeTheCommandIsSent(Taking.ACQUIRE);
    }

    @Test
    void permitsAreNotDrainedInASessionTheMemberCloses() {
        idleCloseBeforeTheCommandIsSent(Taking.DRAIN);
    }

    /** The grant applied, then the session expired in the group; the member hears of the expiry first. */
    private void expiryHeardBeforeTheGrant(Taking taking) {
        b.initSemaphore("x", 1);
        a.set("n", 1);
        gate.holdAnswer = switch (taking) {
            case LOCK -> CpStructuresProtocol.LOCK;
            case ACQUIRE -> CpStructuresProtocol.SEMAPHORE_ACQUIRE;
            case DRAIN -> CpStructuresProtocol.SEMAPHORE_DRAIN;
        };
        meanwhile.add(() -> {
            expireSessionOfA();
            assertFalse(taking.taken(b), "freed with the session");
            gate.letGo();
        });
        taking.take(a);
        assertTrue(taking.taken(b), "the member has it, yet the group freed it");
        taking.giveBack(a);
        assertFalse(taking.taken(b));
    }

    @Test
    void aLockGrantedInASessionKnownToBeOverIsTakenAgain() {
        expiryHeardBeforeTheGrant(Taking.LOCK);
    }

    @Test
    void permitsGrantedInASessionKnownToBeOverAreTakenAgain() {
        expiryHeardBeforeTheGrant(Taking.ACQUIRE);
    }

    @Test
    void permitsDrainedInASessionKnownToBeOverAreTakenAgain() {
        expiryHeardBeforeTheGrant(Taking.DRAIN);
    }

    /** The same for a grant that comes through the queue: the caller takes its place again. */
    @Test
    void aQueuedLockGrantedInASessionKnownToBeOverIsWaitedForAgain() {
        a.set("n", 1);
        b.lock("x", 1, null);
        gate.holdWatch = true;
        meanwhile.add(() -> {
            b.unlock("x", 1); // granted to a
            expireSessionOfA();
            b.lock("x", 1, null);
            gate.letGo(); // the grant
        });
        meanwhile.add(() -> b.unlock("x", 1));
        long token = a.lock("x", 1, null);
        assertTrue(meanwhile.isEmpty(), "a waited for b");
        assertEquals(token, a.fence("x", 1));
        assertTrue(b.isLocked("x"));
    }

    /** The member closes, then gets the answer of a drain: the permits went back with the session. */
    @Test
    void permitsDrainedByAMemberThatClosedAreNotReturned() {
        b.initSemaphore("x", 1);
        a.set("n", 1);
        gate.holdAnswer = CpStructuresProtocol.SEMAPHORE_DRAIN;
        meanwhile.add(() -> {
            a.close();
            gate.letGo();
        });
        assertThrows(LegioException.class, () -> a.drainPermits("x"));
        assertEquals(1, b.availablePermits("x"));
    }

    /**
     * An unlock is answered, and before its caller runs again the session expires and another thread takes a lock in
     * the next one. What was given back counted in the old session: the new one still holds a lock, and is not idle.
     */
    @Test
    void whatWasGivenBackInTheOldSessionDoesNotCountInTheNextOne() {
        b.initSemaphore("s", 1);
        for (boolean permits : new boolean[] {false, true}) {
            if (permits) assertTrue(a.acquire("s", 1, Duration.ZERO));
            else a.lock("x", 1, Duration.ZERO);
            beforeWake = () -> {
                expireSessionOfA();
                a.lock("y", 2, Duration.ZERO);
            };
            if (permits) a.release("s", 1);
            else a.unlock("x", 1);
            assertNull(beforeWake);
            for (int i = 0; i < 5; i++) {
                now += TTL.toMillis();
                heartbeat.run();
            }
            assertTrue(b.isLocked("y"), "a closed as idle the session that holds y");
            a.unlock("y", 2);
        }
    }

    /** The group ends the session of a for want of a heartbeat, and the next one tells a. */
    private void expireSessionOfA() {
        for (int i = 0; i < 4; i++) {
            group.advance(TTL.toMillis() / 2);
            b.set("time", i); // the group's time moves with its commands
        }
        heartbeat.run();
    }

    private CpStructures member(RaftGroup view, long seed) {
        boolean first = view == gate;
        Clock clock = new Clock() {
            @Override
            public long millis() {
                return now;
            }

            @Override
            public long nanos() {
                return now * 1_000_000;
            }
        };
        return new CpStructures(
                view,
                new OneThread(first),
                clock,
                first ? TTL : Duration.ofHours(1),
                Duration.ofSeconds(8),
                new Random(seed)::nextLong);
    }

    /** Runs every task where it is asked; the heartbeat of the member under test only when the test does. */
    private final class OneThread implements Scheduler {
        private final boolean underTest;

        OneThread(boolean underTest) {
            this.underTest = underTest;
        }

        @Override
        public void execute(String name, Runnable task) {
            Runnable pause = betweenCommands;
            betweenCommands = null;
            if (pause != null) pause.run();
            task.run();
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            throw new AssertionError("nothing fails here, so nothing is sent again");
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            if (underTest) heartbeat = task;
            return () -> {};
        }

        @Override
        public void sleep(Duration duration) {
            throw new AssertionError("nobody sleeps");
        }

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            while (underTest && !future.isDone()) meanwhile.remove().run();
            Runnable last = underTest ? beforeWake : null;
            if (last != null) {
                beforeWake = null;
                last.run();
            }
            assertTrue(future.isDone(), "a wait without end");
            return future.get();
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, InterruptedException {
            return await(future);
        }

        @Override
        public void close() {}
    }

    /** What the member under test sees of the group: commands and answers can wait for {@link #letGo}. */
    private final class Gate implements RaftGroup {
        /** The next command of this type waits, neither applied nor answered; 0: none. */
        byte hold;
        /** The next command of this type is applied, its answer waits; 0: none. */
        byte holdAnswer;
        /** The next answer to a watch waits. */
        boolean holdWatch;

        private Runnable held;

        boolean holding() {
            return held != null;
        }

        void letGo() {
            Runnable next = held;
            held = null;
            next.run();
        }

        @Override
        public String name() {
            return CpStructures.GROUP;
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            CompletableFuture<byte[]> later = new CompletableFuture<>();
            if (command[0] == hold) {
                hold = 0;
                held = () -> later.complete(group.apply(command));
                return later;
            }
            byte[] answer = group.apply(command);
            if (command[0] == holdAnswer) {
                holdAnswer = 0;
                held = () -> later.complete(answer);
                return later;
            }
            return CompletableFuture.completedFuture(answer);
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            return CompletableFuture.completedFuture(group.query(query));
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            CompletableFuture<byte[]> answer = group.watch(query, wait);
            if (!holdWatch) return answer;
            holdWatch = false;
            CompletableFuture<byte[]> later = new CompletableFuture<>();
            held = () -> answer.thenAccept(later::complete);
            return later;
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
}
