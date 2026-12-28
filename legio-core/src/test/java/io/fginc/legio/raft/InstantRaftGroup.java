package io.fginc.legio.raft;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * A {@link RaftGroup} without Raft: one state machine in this JVM that applies each submit at once,
 * for tests of the clients of a state machine. It can run code just before a submit is applied (a
 * concurrent writer) and lose answers (a leader that applied the command but whose answer never came
 * back), the two cases a client must handle.
 */
public final class InstantRaftGroup implements RaftGroup {

    private final String name;
    private final StateMachine machine;
    private long index;
    private final Watches watches = new Watches();
    private long time;
    private int submits;
    private int answersToLose;
    private int submitsToRefuse;
    private Runnable beforeSubmit = () -> {};

    public InstantRaftGroup(String name, StateMachine machine) {
        this.name = name;
        this.machine = machine;
    }

    /** Runs {@code action} just before the next submit is applied, once; it may submit itself. */
    public synchronized void beforeNextSubmit(Runnable action) {
        this.beforeSubmit = action;
    }

    /** The next {@code count} submits are applied but their futures fail, as after a lost answer. */
    public synchronized void loseAnswers(int count) {
        this.answersToLose = count;
    }

    /** The next {@code count} submits are not applied and their futures fail, as without a leader. */
    public synchronized void refuseSubmits(int count) {
        this.submitsToRefuse = count;
    }

    /** Moves the leader's clock forward. */
    public synchronized void advance(long millis) {
        time += millis;
    }

    /** How many submits arrived, refused ones included. */
    public synchronized int submits() {
        return submits;
    }

    public synchronized StateMachine machine() {
        return machine;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public CompletableFuture<byte[]> submit(byte[] command) {
        Runnable before;
        synchronized (this) {
            submits++;
            if (submitsToRefuse > 0) {
                submitsToRefuse--;
                return CompletableFuture.failedFuture(new LegioException("No leader (test)"));
            }
            before = beforeSubmit;
            beforeSubmit = () -> {};
        }
        before.run();
        byte[] answer;
        boolean lost;
        List<Runnable> watched;
        synchronized (this) {
            answer = machine.apply(++index, time, command);
            watched = watches.ready(machine);
            lost = answersToLose > 0;
            if (lost) {
                answersToLose--;
            }
        }
        watched.forEach(Runnable::run);
        return lost
                ? CompletableFuture.failedFuture(new LegioException("Answer lost (test)"))
                : CompletableFuture.completedFuture(answer);
    }

    @Override
    public synchronized CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
        return watches.add(machine, query, wait, this);
    }

    @Override
    public synchronized CompletableFuture<byte[]> query(byte[] query) {
        return CompletableFuture.completedFuture(machine.query(query));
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
