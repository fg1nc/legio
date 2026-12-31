package io.fginc.legio.cp;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.Watches;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One state machine applied at once, in place of a Raft group, with a time set by the test. Each
 * member sees it through its own {@link View}, which the test can cut off or make lose answers.
 */
final class FakeStructuresGroup {

    private final StateMachine machine = CpStructures.stateMachine();
    private final AtomicLong time = new AtomicLong(1_000);
    private long index;
    private final Watches watches = new Watches();

    StateMachine machine() {
        return machine;
    }

    /** The time of the next entries. */
    void advance(long millis) {
        time.addAndGet(millis);
    }

    long time() {
        return time.get();
    }

    byte[] apply(byte[] command) {
        byte[] answer;
        List<Runnable> watched;
        synchronized (this) {
            answer = machine.apply(++index, time.get(), command);
            watched = watches.ready(machine);
        }
        watched.forEach(Runnable::run);
        return answer;
    }

    synchronized CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
        return watches.add(machine, query, wait, this);
    }

    /** How many watches wait for a state that is not reached. */
    synchronized int watching() {
        return watches.size();
    }

    synchronized byte[] query(byte[] query) {
        return machine.query(query);
    }

    View view() {
        return new View();
    }

    /** What one member sees of the group. */
    final class View implements RaftGroup {
        private volatile boolean down;
        private final AtomicInteger loseAnswers = new AtomicInteger();
        final AtomicInteger submits = new AtomicInteger();
        /** Submits of each command type, by its first byte. */
        final java.util.concurrent.ConcurrentHashMap<Byte, AtomicInteger> byType =
                new java.util.concurrent.ConcurrentHashMap<>();

        /** The next command of this type waits, neither applied nor answered, for {@link #letGo}; 0: none. */
        volatile byte hold;

        private volatile Runnable held;

        /** Whether a command waits for {@link #letGo}. */
        boolean holding() {
            return held != null;
        }

        /** Applies the command kept by {@link #hold}, and answers it. */
        void letGo() {
            held.run();
        }

        /** No majority reachable: every call fails, nothing applies. */
        void down(boolean value) {
            down = value;
        }

        /** The next {@code count} submits apply but their answers are lost. */
        void loseAnswers(int count) {
            loseAnswers.set(count);
        }

        @Override
        public String name() {
            return CpStructures.GROUP;
        }

        @Override
        public CompletableFuture<byte[]> submit(byte[] command) {
            submits.incrementAndGet();
            byType.computeIfAbsent(command[0], t -> new AtomicInteger()).incrementAndGet();
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            if (hold != 0 && command[0] == hold) {
                hold = 0;
                CompletableFuture<byte[]> later = new CompletableFuture<>();
                held = () -> later.complete(apply(command));
                return later;
            }
            byte[] answer = apply(command);
            if (loseAnswers.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                return CompletableFuture.failedFuture(new LegioException("answer lost"));
            }
            return CompletableFuture.completedFuture(answer);
        }

        @Override
        public CompletableFuture<byte[]> query(byte[] query) {
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            return CompletableFuture.completedFuture(FakeStructuresGroup.this.query(query));
        }

        @Override
        public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
            if (down) {
                return CompletableFuture.failedFuture(new LegioException("no majority"));
            }
            return FakeStructuresGroup.this.watch(query, wait);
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
