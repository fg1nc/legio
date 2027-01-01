package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpStructuresProtocol.CANCEL;
import static io.fginc.legio.cp.CpStructuresProtocol.CLOSE_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.DESTROY;
import static io.fginc.legio.cp.CpStructuresProtocol.EXPIRED;
import static io.fginc.legio.cp.CpStructuresProtocol.HEARTBEAT;
import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_COUNT_DOWN;
import static io.fginc.legio.cp.CpStructuresProtocol.LATCH_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_ADD;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_CAS;
import static io.fginc.legio.cp.CpStructuresProtocol.LONG_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.OK;
import static io.fginc.legio.cp.CpStructuresProtocol.OPEN_SESSION;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LATCH;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_LONG;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_MEASURES;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_OBJECTS;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_REFERENCE;
import static io.fginc.legio.cp.CpStructuresProtocol.QUERY_SEMAPHORE;
import static io.fginc.legio.cp.CpStructuresProtocol.QUEUED;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_CAS;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.REFUSED;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_ACQUIRE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_DRAIN;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INCREASE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INIT;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_REDUCE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_RELEASE;
import static io.fginc.legio.cp.CpStructuresProtocol.UNLOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.WAIT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_GRANT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_LATCH;
import static io.fginc.legio.cp.CpStructuresProtocol.drained;
import static io.fginc.legio.cp.CpStructuresProtocol.sessionCommand;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Kind;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The client side of the CP structures on one member: its CP session, the retries of its commands,
 * and the waits of locks and semaphores. One instance per member, over the group {@link #GROUP}.
 *
 * <p><b>Session.</b> Opened on the first command, kept alive by a heartbeat every third of the TTL
 * while the member holds a lock or permits or used the structures within the last TTL, and closed
 * when it has been idle for a TTL with nothing held (the next command opens a new one). If the
 * member cannot reach a majority for a TTL, the group expires the session and frees what it held:
 * the next unlock or release here fails, and the fencing token of the next owner is higher.
 *
 * <p><b>Retries.</b> A command whose submit fails is submitted again with the same session and
 * sequence until the operation timeout, so the group applies it once. A command refused because the
 * session expired was not applied in that attempt: a lock or an acquire starts again in a new
 * session (what an earlier attempt took was freed with the session); a counter change or an init
 * starts again only if no earlier attempt may have applied, and fails otherwise rather than count
 * twice; an unlock or a release fails, since what it would release is already free. A counter change
 * or an init that was sent and got no answer in time fails with {@link UnknownOutcomeException}; any
 * other failure of theirs means that nothing was applied.
 *
 * <p><b>Asynchronous calls.</b> The commands and queries are futures all along, down to the group: a
 * synchronous call blocks on one, an asynchronous call gives it back. No thread waits meanwhile, and
 * neither the caller's actions nor its functions run on a thread of the group ({@link #async}). At
 * most {@link CpAtomicLong#MAX_ASYNC} are in progress: the group keeps the answers of the session
 * from its oldest command in progress on, so their number must stay bounded.
 *
 * <p><b>Waits.</b> A lock or permits that are not free put the command in the queue of the lock
 * or the semaphore, in the group: one command in the log, whatever the wait. Whatever frees them
 * grants them to the first in the queue. Meanwhile the member watches its queued command on the
 * leader ({@link ConsensusGroup#watch}, no log entry), which answers as soon as the grant is applied;
 * the waiting thread blocks on a future. A timed wait that ends first gives its place up with a
 * {@code CANCEL}. A lock taken with no wait ({@code tryLock}) never queues. A member that closes ends
 * its waits itself, whatever the group answers: its caller holds nothing, since the session ends too.
 *
 * <p><b>Latches.</b> A wait needs no session and no command: it reads the open round, then watches its
 * end by its number, so an end that comes between the two is not missed, nor one followed at once by
 * another round. A count down reads the round too, and counts for that one only.
 *
 * <p><b>Grants nobody uses.</b> A lock or acquire whose caller is gone (its operation timed out
 * while the command may have applied, or its thread was interrupted) is given up by a {@code
 * CANCEL} of its sequence, sent again until the group answers or the session ends: the group
 * undoes the grant if there was one, or refuses the command if it arrives later. An interruption and
 * a grant that come together are settled once, by the future the caller waits on: the caller gets
 * either the grant, with its interrupt flag set, or the interruption, and then the grant is given
 * back. The member counts
 * what it holds when the grant arrives, before the caller wakes, and stops counting it only when
 * it is released or cancelled, so it never closes as idle a session that still holds something, nor one
 * that a command was just sent in. A grant that comes once this member knows that its session is over is
 * given to nobody, and asked for again in the next session.
 *
 * <p><b>Who holds a lock here.</b> {@link #fence} and {@link #holdCount} answer for one thread. What
 * the member remembers of its own grants decides alone when it says no: a grant on its way back
 * belongs to nobody. When it says yes, the group confirms it, since the session may have expired
 * without this member knowing.
 */
public final class CpStructures {

    /** Name of the Raft group of sessions, locks, semaphores, atomic longs, references and latches. */
    public static final String GROUP = "cp-structures";

    /** The fencing token of an acquisition that failed: real tokens are log indexes, from 1. */
    public static final long NO_FENCE = 0;

    private static final System.Logger LOG = System.getLogger(CpStructures.class.getName());
    private static final Duration RETRY_DELAY = Duration.ofMillis(50);
    private static final Duration CLOSE_WAIT = Duration.ofSeconds(2);

    private final ConsensusGroup group;
    private final ServiceScheduler scheduler;
    private final Clock clock;
    private final long ttlMillis;
    private final Duration operationTimeout;
    private final Duration maxWatch;
    private final LongSupplier secrets;
    private final OptimisticChange changes;
    /** Asynchronous calls whose future is not completed yet. */
    private final AtomicInteger asyncCalls = new AtomicInteger();
    /**
     * The waits in progress for a lock, permits, the end of a round or the next attempt of a call: closing
     * this member ends them.
     */
    private final Set<CompletableFuture<?>> waits = ConcurrentHashMap.newKeySet();

    // Guarded by this.
    // A portable lease must fail closed instead of silently adopting a new owner after a partition.
    private boolean failOnLoss;

    public synchronized void failOnSessionLoss() {
        failOnLoss = true;
    }

    public synchronized boolean isClosed() {
        return closed;
    }

    private long session;
    private long secret;
    private CompletableFuture<Session> opening;
    private long nextSequence = 1;
    private final TreeSet<Long> outstanding = new TreeSet<>();
    /** Lock holds and permits granted in the current session and not given back or cancelled. */
    private long held;
    /** The lock holds given to the callers of the current session and not released yet. */
    private final Map<Holder, Hold> holds = new HashMap<>();

    private long lastUse;
    private ServiceScheduler.Cancellable heartbeat;
    private boolean closed;

    /**
     * @param group            the group made with {@link #stateMachine()}, usually {@link #GROUP}
     * @param sessionTtl       how long the session of this member outlives its last command
     * @param operationTimeout how long a command is retried before it fails
     * @param secrets          random numbers that other members cannot guess, one per session, also
     *                         drawn for the pauses between two conflicting changes
     */
    public CpStructures(
            ConsensusGroup group,
            ServiceScheduler scheduler,
            Clock clock,
            Duration sessionTtl,
            Duration operationTimeout,
            LongSupplier secrets) {
        this.group = group;
        this.secrets = secrets;
        this.scheduler = scheduler;
        this.clock = clock;
        this.ttlMillis = Math.max(1, sessionTtl.toMillis());
        this.operationTimeout = operationTimeout;
        this.maxWatch = Duration.ofMillis(Math.max(1, operationTimeout.toMillis() / 2));
        this.changes = new OptimisticChange(scheduler, clock, secrets, operationTimeout);
    }

    /** A fresh state machine of the group {@link #GROUP}; every member registers it at start. */
    public static StateMachine stateMachine() {
        return new CpStructuresStateMachine();
    }

    // --- locks ---

    /**
     * Takes the lock {@code name} for {@code thread} of this member, waiting until {@code timeout}
     * ({@code null}: no limit).
     *
     * @return the fencing token, or {@link #NO_FENCE} when the lock stayed taken until the timeout
     */
    public long lock(String name, long thread, Duration timeout) {
        return taken(name, thread, await(waitForLock(name, thread, waitDeadline(timeout))));
    }

    /**
     * Takes the lock {@code name} for {@code thread} of this member, waiting without limit unless the
     * calling thread is interrupted. A grant that comes before the interruption is taken into account
     * is returned, with the interrupt flag set; after an {@link InterruptedException} this call holds
     * nothing.
     *
     * @return the fencing token
     */
    public long lockInterruptibly(String name, long thread) throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        return taken(name, thread, awaitInterruptibly(waitForLock(name, thread, Long.MAX_VALUE)));
    }

    private CompletableFuture<byte[]> waitForLock(String name, long thread, long deadline) {
        boolean queue = deadline > clock.millis();
        return wait(LOCK, out -> out.writeString(name).writeLong(thread).writeBoolean(queue), 1, deadline);
    }

    /** Remembers the hold given by {@code answer}, if any; its fencing token. */
    private synchronized long taken(String name, long thread, byte[] answer) {
        if (answer[0] != OK) {
            return NO_FENCE;
        }
        long fence = payloadLong(answer);
        holds.merge(
                new Holder(name, thread),
                new Hold(fence, 1),
                (before, first) -> before.fence() == fence ? new Hold(fence, before.count() + 1) : first);
        return fence;
    }

    /**
     * Releases one hold of the lock {@code name} by {@code thread} of this member. An interrupted
     * caller waits for the answer all the same and keeps its interrupt flag.
     *
     * @throws IllegalMonitorStateException when this thread does not hold it, for instance because
     *     the session of this member expired and the lock was freed
     */
    public void unlock(String name, long thread) {
        Holder holder = new Holder(name, thread);
        synchronized (this) {
            if (!closed && !holds.containsKey(holder)) {
                // the group may still count a grant on its way back: its cancel frees it, not this call
                throw new IllegalMonitorStateException("The lock " + name + " is not held by this thread");
            }
        }
        byte[] answer = awaitUninterruptibly(
                call(UNLOCK, out -> out.writeString(name).writeLong(thread), -1, Renew.NEVER, opDeadline()));
        if (answer[0] == OK) {
            synchronized (this) {
                holds.computeIfPresent(
                        holder, (h, hold) -> hold.count() == 1 ? null : new Hold(hold.fence(), hold.count() - 1));
            }
            return;
        }
        synchronized (this) {
            holds.remove(holder);
        }
        throw new IllegalMonitorStateException("The lock " + name + " is not held by this thread"
                + (answer[0] == EXPIRED ? ": the CP session of this member expired, which released it" : ""));
    }

    /** Whether some owner holds the lock {@code name} (linearizable read). */
    public boolean isLocked(String name) {
        return new In(skipStatus(
                        await(query(new Out(QUERY_LOCK).writeString(name).toBytes()))))
                .readBoolean();
    }

    /**
     * The fencing token of {@code thread} of this member on the lock {@code name}, {@link #NO_FENCE}
     * when it does not hold it. See {@link #holdCount} for what is asked of the group.
     */
    public long fence(String name, long thread) {
        Hold hold = confirmed(new Holder(name, thread));
        return hold == null ? NO_FENCE : hold.fence();
    }

    /**
     * How many times {@code thread} of this member holds the lock {@code name}, 0 when it does not.
     * Sends nothing when this member knows of no hold, otherwise reads the group (linearizable); fails
     * when no majority answers, since the hold can then be neither confirmed nor denied. An interrupted
     * caller gets its answer and keeps its interrupt flag.
     */
    public int holdCount(String name, long thread) {
        Hold hold = confirmed(new Holder(name, thread));
        return hold == null ? 0 : hold.count();
    }

    /** A thread of this member, on one lock. */
    private record Holder(String lock, long thread) {}

    /** The fencing token identifies the grant: another owner, or a later grant, has another one. */
    private record Hold(long fence, int count) {}

    /** What {@code holder} holds according to both this member and the group, null for nothing. */
    private Hold confirmed(Holder holder) {
        Hold known;
        synchronized (this) {
            known = holds.get(holder);
        }
        if (known == null) {
            return null;
        }
        In lock = new In(skipStatus(awaitUninterruptibly(
                query(new Out(QUERY_LOCK).writeString(holder.lock()).toBytes()))));
        boolean locked = lock.readBoolean();
        long fence = lock.readLong();
        long owner = lock.readLong();
        int count = lock.readInt();
        synchronized (this) {
            if (locked && fence == known.fence() && owner == session) {
                // the group may count a grant on its way back, this member an unlock whose answer was lost
                return new Hold(fence, Math.min(count, known.count()));
            }
            holds.remove(holder, known);
            return null;
        }
    }

    // --- semaphores ---

    /** Sets the permits of semaphore {@code name} if it has none yet; whether it did. */
    public boolean initSemaphore(String name, int permits) {
        return payloadBoolean(
                awaitChange(change(SEMAPHORE_INIT, out -> out.writeString(name).writeInt(permits))));
    }

    /**
     * Takes {@code permits} of semaphore {@code name} for this member, waiting until {@code timeout}
     * ({@code null}: no limit); whether it took them.
     */
    public boolean acquire(String name, int permits, Duration timeout) {
        long deadline = waitDeadline(timeout);
        boolean queue = deadline > clock.millis();
        byte[] answer = await(wait(
                SEMAPHORE_ACQUIRE,
                out -> out.writeString(name).writeInt(permits).writeBoolean(queue),
                permits,
                deadline));
        return answer[0] == OK;
    }

    /**
     * Gives back {@code permits} of semaphore {@code name} taken by this member.
     *
     * @throws IllegalStateException when this member holds fewer, for instance because its session
     *     expired and its permits went back to the semaphore
     */
    public void release(String name, int permits) {
        byte[] answer = awaitUninterruptibly(call(
                SEMAPHORE_RELEASE,
                out -> out.writeString(name).writeInt(permits),
                -permits,
                Renew.NEVER,
                opDeadline()));
        if (answer[0] == OK) {
            return;
        }
        throw new IllegalStateException("This member holds fewer than " + permits + " permits of " + name
                + (answer[0] == EXPIRED ? ": its CP session expired, which gave them back" : ""));
    }

    /** Takes every free permit of semaphore {@code name} for this member, without waiting; how many. */
    public int drainPermits(String name) {
        return drained(await(call(SEMAPHORE_DRAIN, out -> out.writeString(name), 1, Renew.ALWAYS, opDeadline())));
    }

    /**
     * Adds {@code permits} to semaphore {@code name}, and serves the waiters that can now go.
     *
     * @throws IllegalStateException when it was never initialized, or its total would exceed {@link
     *     Integer#MAX_VALUE}
     */
    public void increasePermits(String name, int permits) {
        byte[] answer = awaitChange(
                change(SEMAPHORE_INCREASE, out -> out.writeString(name).writeInt(permits)));
        if (answer[0] != OK) {
            throw new IllegalStateException("Cannot add " + permits + " permits to " + name
                    + ": it was never initialized, or it would have more than " + Integer.MAX_VALUE);
        }
    }

    /**
     * Removes {@code permits} from semaphore {@code name}, taking none back from its holders.
     *
     * @throws IllegalStateException when it was never initialized or has fewer, the free and the held
     *     ones together
     */
    public void reducePermits(String name, int permits) {
        byte[] answer = awaitChange(
                change(SEMAPHORE_REDUCE, out -> out.writeString(name).writeInt(permits)));
        if (answer[0] != OK) {
            throw new IllegalStateException("Cannot remove " + permits + " permits from " + name
                    + ": it was never initialized, or it has fewer, free and held together");
        }
    }

    /** Permits of semaphore {@code name} free now, below 0 after a reduction (linearizable read). */
    public int availablePermits(String name) {
        return new In(skipStatus(
                        await(query(new Out(QUERY_SEMAPHORE).writeString(name).toBytes()))))
                .readInt();
    }

    // --- atomic longs ---

    /** The value of atomic long {@code name}, 0 until set (linearizable read). */
    public long get(String name) {
        return payloadLong(await(readLong(name)));
    }

    /** Sets atomic long {@code name}. */
    public void set(String name, long value) {
        awaitChange(setLong(name, value));
    }

    /** Sets atomic long {@code name}; the value it replaced. */
    public long getAndSet(String name, long value) {
        return payloadLong(awaitChange(setLong(name, value)));
    }

    /** Adds {@code delta} to atomic long {@code name}; the new value. */
    public long addAndGet(String name, long delta) {
        return payloadLong(awaitChange(addLong(name, delta)));
    }

    /** Sets atomic long {@code name} to {@code update} if it is {@code expected}; whether it did. */
    public boolean compareAndSet(String name, long expected, long update) {
        return payloadBoolean(awaitChange(compareAndSetLong(name, expected, update)));
    }

    /** {@link #get} as an {@linkplain #async asynchronous call}. */
    CompletableFuture<Long> getAsync(String name) {
        return async(() -> readLong(name).thenApply(CpStructures::payloadLong));
    }

    /** {@link #set} as an {@linkplain #async asynchronous call}. */
    CompletableFuture<Void> setAsync(String name, long value) {
        return async(() -> setLong(name, value).thenApply(answer -> null));
    }

    /** {@link #getAndSet} as an {@linkplain #async asynchronous call}. */
    CompletableFuture<Long> getAndSetAsync(String name, long value) {
        return async(() -> setLong(name, value).thenApply(CpStructures::payloadLong));
    }

    /**
     * {@link #addAndGet} as an {@linkplain #async asynchronous call}, its answer less {@code
     * subtracted}: {@code delta} itself gives the value before the change.
     */
    CompletableFuture<Long> addAndGetAsync(String name, long delta, long subtracted) {
        return async(() -> addLong(name, delta).thenApply(answer -> payloadLong(answer) - subtracted));
    }

    /** {@link #compareAndSet} as an {@linkplain #async asynchronous call}. */
    CompletableFuture<Boolean> compareAndSetAsync(String name, long expected, long update) {
        return async(() -> compareAndSetLong(name, expected, update).thenApply(CpStructures::payloadBoolean));
    }

    private CompletableFuture<byte[]> readLong(String name) {
        return query(new Out(QUERY_LONG).writeString(name).toBytes());
    }

    private CompletableFuture<byte[]> setLong(String name, long value) {
        return change(LONG_SET, out -> out.writeString(name).writeLong(value));
    }

    private CompletableFuture<byte[]> addLong(String name, long delta) {
        return change(LONG_ADD, out -> out.writeString(name).writeLong(delta));
    }

    private CompletableFuture<byte[]> compareAndSetLong(String name, long expected, long update) {
        return change(LONG_CAS, out -> out.writeString(name).writeLong(expected).writeLong(update));
    }

    // --- atomic references ---

    /** The value of reference {@code name}, null while it has none (linearizable read). */
    byte[] getReference(String name) {
        return payloadNullable(
                await(query(new Out(QUERY_REFERENCE).writeString(name).toBytes())));
    }

    /** Gives reference {@code name} a value, or none for null. */
    void setReference(String name, byte[] value) {
        awaitChange(changeReference(name, value, false));
    }

    /** Like {@link #setReference}; the value it replaced. */
    byte[] getAndSetReference(String name, byte[] value) {
        return payloadNullable(awaitChange(changeReference(name, value, true)));
    }

    /** Replaces the value of reference {@code name} if its bytes are {@code expected}; whether it did. */
    boolean compareAndSetReference(String name, byte[] expected, byte[] update) {
        return payloadBoolean(awaitChange(change(
                REFERENCE_CAS,
                out -> out.writeString(name).writeNullable(expected).writeNullable(update))));
    }

    private CompletableFuture<byte[]> changeReference(String name, byte[] value, boolean answerReplaced) {
        return change(
                REFERENCE_SET, out -> out.writeString(name).writeNullable(value).writeBoolean(answerReplaced));
    }

    // --- latches ---

    /** Opens a round of {@code count} on latch {@code name} if none is open; whether it did. */
    boolean trySetCount(String name, int count) {
        return payloadBoolean(
                awaitChange(change(LATCH_SET, out -> out.writeString(name).writeInt(count))));
    }

    /** Takes 1 from the count of the round of latch {@code name} open now, if there is one. */
    void countDown(String name) {
        Round open = round(await(readLatch(name)));
        if (open.count() > 0) {
            awaitChange(change(LATCH_COUNT_DOWN, out -> out.writeString(name).writeLong(open.number())));
        }
    }

    /** What is left to count on latch {@code name}, 0 when no round is open (linearizable read). */
    int getCount(String name) {
        return round(await(readLatch(name))).count();
    }

    /**
     * Waits until the round of latch {@code name} open now is over, at most {@code timeout}; whether it
     * is, or none was open. The first read is retried for the operation timeout, whatever the limit.
     */
    boolean awaitLatch(String name, Duration timeout) throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        long deadline = waitDeadline(timeout);
        Round open = round(awaitInterruptibly(readLatch(name)));
        if (open.count() == 0) {
            return true;
        }
        CompletableFuture<Boolean> over = new CompletableFuture<>();
        endOnClose(over);
        new LatchWait(name, open.number(), deadline, over).watch(clock.millis());
        return awaitInterruptibly(over);
    }

    /** A round of a latch and what is left to count; both 0 when none is open. */
    private record Round(long number, int count) {}

    private CompletableFuture<byte[]> readLatch(String name) {
        return query(new Out(QUERY_LATCH).writeString(name).toBytes());
    }

    private static Round round(byte[] answer) {
        In in = new In(skipStatus(answer));
        return new Round(in.readLong(), in.readInt());
    }

    // --- lifecycle of the objects ---

    /** The names of every object of {@code kind}. An object created or destroyed meanwhile may be missing. */
    java.util.List<String> names(Kind kind) {
        java.util.List<String> names = new ArrayList<>();
        boolean more = true;
        while (more) {
            In in = new In(skipStatus(await(query(new Out(QUERY_OBJECTS)
                    .writeString(names.isEmpty() ? "" : names.getLast())
                    .writeByte(kind.code)
                    .writeBoolean(names.isEmpty())
                    .toBytes()))));
            more = in.readBoolean();
            for (int i = in.readCount(); i > 0; i--) names.add(in.readString());
        }
        return names;
    }

    /** The measures of an object, zeros when it does not exist. */
    Map<String, Long> measures(Kind kind, String name) {
        In in = new In(skipStatus(await(query(new Out(QUERY_MEASURES)
                .writeString(CpStructuresProtocol.checkedName(name))
                .writeByte(kind.code)
                .toBytes()))));
        Map<String, Long> measures = new TreeMap<>();
        for (int i = in.readCount(); i > 0; i--) measures.put(in.readString(), in.readLong());
        return measures;
    }

    /**
     * Forgets an object: the next command that names it starts a new one.
     *
     * @return whether it existed
     * @throws IllegalStateException when a session holds the lock or permits, or waits for them, or when the latch
     *                               is above 0; nothing changed
     */
    boolean destroy(Kind kind, String name) {
        CpStructuresProtocol.checkedName(name);
        byte[] answer = awaitChange(change(DESTROY, out -> out.writeString(name).writeByte(kind.code)));
        if (answer[0] == REFUSED)
            throw new IllegalStateException(
                    kind == Kind.COUNT_DOWN_LATCH
                            ? "\"" + name + "\" still counts: only its last countDown ends it"
                            : "\"" + name + "\" is held or waited for: release it before you destroy it");
        return payloadBoolean(answer);
    }

    // --- functions and asynchronous calls ---

    /** Changes a value of this group with a function of the caller, retried for the operation timeout. */
    OptimisticChange changes() {
        return changes;
    }

    /** Runs {@code operation}, which may block, on one virtual thread as an {@linkplain #async asynchronous call}. */
    <T> CompletableFuture<T> runAsync(Supplier<T> operation) {
        return async(() -> CompletableFuture.completedFuture(operation.get()));
    }

    /**
     * Starts {@code operation} without blocking the caller, not even to send it. The future given back
     * completes on a thread of its own, never on one of the group or the network: whatever the caller
     * chains to it may block. Fails at once, with nothing started, when {@link
     * CpAtomicLong#MAX_ASYNC} calls are in progress; a call counts until its operation ends, whatever
     * the caller does with the future.
     */
    private <T> CompletableFuture<T> async(Supplier<CompletableFuture<T>> operation) {
        if (asyncCalls.incrementAndGet() > CpAtomicLong.MAX_ASYNC) {
            asyncCalls.decrementAndGet();
            return CompletableFuture.failedFuture(new LegioException("This member already has " + CpAtomicLong.MAX_ASYNC
                    + " asynchronous CP calls in progress: this one was not started"));
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        scheduler.execute("cp-async", () -> {
            CompletableFuture<T> running;
            try {
                running = operation.get();
            } catch (RuntimeException | Error e) {
                running = CompletableFuture.failedFuture(e);
            }
            if (running.isDone()) {
                finish(running, result);
            } else {
                CompletableFuture<T> pending = running;
                pending.whenComplete((value, failure) -> scheduler.execute("cp-async", () -> finish(pending, result)));
            }
        });
        return result;
    }

    private <T> void finish(CompletableFuture<T> done, CompletableFuture<T> result) {
        asyncCalls.decrementAndGet(); // before the caller's actions, which may start the next call
        done.whenComplete((value, failure) -> {
            if (failure == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(unwrap(failure));
            }
        });
    }

    // --- lifecycle ---

    /**
     * Closes the session of this member, which frees its locks and permits now; waits up to two
     * seconds for the group, after which the session expires by itself. The callers that wait for a
     * lock, permits or a latch fail at once. Idempotent.
     */
    public void close() {
        long id;
        long key;
        synchronized (this) {
            closed = true; // already so after a loss of the session (failOnLoss), which ends no wait
            id = session;
            key = secret;
            session = 0;
            holds.clear();
            if (heartbeat != null) {
                heartbeat.cancel();
            }
        }
        // The timers that would end them stop with the member. Nothing is cancelled in the group: a place
        // in a queue, or a grant on its way, goes with the session.
        waits.forEach(wait -> wait.completeExceptionally(stops()));
        if (id == 0) {
            return;
        }
        CompletableFuture<byte[]> sent;
        try {
            sent = group.submit(
                    new Out(CLOSE_SESSION).writeLong(id).writeLong(key).toBytes());
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "CP session not closed");
            return;
        }
        try {
            scheduler.await(sent, CLOSE_WAIT);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            LOG.log(System.Logger.Level.DEBUG, "CP session {0} not closed, it expires after its TTL", id);
        }
    }

    /** Fails {@code wait} when this member closes, or now if it is closed, unless it is over before. */
    private void endOnClose(CompletableFuture<?> wait) {
        waits.add(wait); // before the check: close() sees it, or this call sees the close
        wait.whenComplete((value, failure) -> waits.remove(wait));
        if (isClosed()) {
            wait.completeExceptionally(stops());
        }
    }

    private static LegioException stops() {
        return new LegioException("This member stops: the wait ended, and its caller holds nothing");
    }

    // --- commands ---

    /** What a command does when the group answers that the session it was sent in expired. */
    private enum Renew {
        /**
         * Starts again in a new session: whatever it took in the old one was freed with it (a lock,
         * permits).
         */
        ALWAYS,
        /**
         * Starts again in a new session only if it was not applied in the old one: when an attempt
         * failed before, the expired session may have applied it and forgotten the answer, and
         * applying it again could count it twice, so the command fails instead.
         */
        IF_NOT_APPLIED,
        /** Answers {@code EXPIRED}: what it would release is already free (unlock, release). */
        NEVER
    }

    /** The session a command went in: its id and its secret. */
    private record Session(long id, long secret) {}

    /**
     * Submits a command of the session, again on failure until {@code deadline}. On a session that
     * expired, does as {@code renew} says. A command that takes a lock or permits counts {@code
     * grants} as held when the group grants it, or as many as its answer says for a {@code
     * SEMAPHORE_DRAIN}; if the outcome stays unknown (no answer before the deadline), the command is
     * cancelled. {@code grants} is 0 for a command that takes nothing, below 0 for one that gives back as
     * many. What a command takes or gives back counts in the session it was sent in, and only there.
     */
    private CompletableFuture<byte[]> call(byte type, Consumer<Out> fields, int grants, Renew renew, long deadline) {
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        attempt(type, fields, grants, renew, deadline, result, null);
        return result;
    }

    /**
     * Submits a command that takes nothing the session holds, a counter change for instance. Fails with
     * {@link UnknownOutcomeException} when it may have been applied, otherwise it was not.
     */
    private CompletableFuture<byte[]> change(byte type, Consumer<Out> fields) {
        return call(type, fields, 0, Renew.IF_NOT_APPLIED, opDeadline());
    }

    /** What a command that waits in a queue of the group does next: sequence and session it waits in. */
    private interface Queued {
        void waiting(Session open, long sequence);
    }

    /**
     * One attempt of a command; completes {@code result} with its answer, except a {@code QUEUED}
     * answer, given to {@code onQueued} with the command's sequence still outstanding. A grant that
     * {@code result} can no longer take (its caller is gone) is cancelled.
     */
    private void attempt(
            byte type,
            Consumer<Out> fields,
            int grants,
            Renew renew,
            long deadline,
            CompletableFuture<byte[]> result,
            Queued onQueued) {
        session(deadline).whenComplete((open, failure) -> {
            if (failure != null) {
                Throwable cause = unwrap(failure);
                result.completeExceptionally(
                        cause instanceof ConsensusGroup.Refused
                                ? cause
                                : new LegioException(
                                        "No CP session for this member, so the command was not sent: "
                                                + cause.getMessage(),
                                        cause));
                return;
            }
            Slot slot = begin(open);
            if (slot == null) {
                renewed(type, fields, grants, renew, false, deadline, result, onQueued);
                return;
            }
            long sequence = slot.sequence();
            Out out = sessionCommand(type, open.id(), open.secret(), sequence, slot.floor());
            fields.accept(out);
            AtomicBoolean uncertain = new AtomicBoolean();
            submit(out.toBytes(), deadline, uncertain).whenComplete((answer, error) -> {
                int taken = error != null || grants == 0 || answer[0] != OK
                        ? 0
                        : type == SEMAPHORE_DRAIN ? drained(answer) : grants;
                boolean queued = error == null && answer[0] == QUEUED && onQueued != null;
                boolean over;
                synchronized (this) {
                    // a grant of a session known to be over is free already: nobody gets it
                    over = taken > 0 && session != open.id();
                    if ((error == null && !queued && taken == 0) || grants <= 0 || over) {
                        outstanding.remove(sequence);
                    }
                    if (taken != 0 && session == open.id()) {
                        held = Math.max(0, held + taken);
                        lastUse = clock.millis();
                    }
                }
                if (error != null) {
                    if (grants > 0) {
                        // it may have been granted: give it up, the sequence stays outstanding meanwhile
                        cancel(open, sequence, type, fields, grants, false);
                    }
                    result.completeExceptionally(
                            renew == Renew.IF_NOT_APPLIED
                                            && uncertain.get()
                                            && !(error instanceof ConsensusGroup.Refused)
                                    ? new UnknownOutcomeException(
                                            "The answer to a CP command was lost: it may have been applied, once;"
                                                    + " read the value before trying again",
                                            error)
                                    : error);
                } else if (answer[0] == EXPIRED || over) {
                    lost(open.id());
                    renewed(type, fields, grants, renew, uncertain.get(), deadline, result, onQueued);
                } else if (answer[0] == CpStructuresProtocol.STALE) {
                    result.completeExceptionally(new LegioException("CP command refused as already given up"));
                } else if (queued) {
                    onQueued.waiting(open, sequence);
                } else if (result.complete(answer)) {
                    settled(sequence);
                } else if (taken > 0) {
                    // the caller stopped waiting (interrupted) before the grant arrived
                    cancel(open, sequence, type, fields, taken, true);
                }
            });
        });
    }

    /** The place of a command in its session, and the oldest one still in progress. */
    private record Slot(long sequence, long floor) {}

    /**
     * Counts a command in {@code open}, which the idle check then leaves open until the command is settled; null,
     * with nothing counted, when this member no longer uses that session.
     */
    private synchronized Slot begin(Session open) {
        if (session != open.id()) {
            return null;
        }
        long sequence = nextSequence++;
        outstanding.add(sequence);
        lastUse = clock.millis();
        return new Slot(sequence, outstanding.first());
    }

    /**
     * The session of a command is over, and whatever the command took with it: does as {@code renew} says.
     * {@code uncertain}: whether the command may have applied all the same.
     */
    private void renewed(
            byte type,
            Consumer<Out> fields,
            int grants,
            Renew renew,
            boolean uncertain,
            long deadline,
            CompletableFuture<byte[]> result,
            Queued onQueued) {
        if (renew == Renew.NEVER) {
            result.complete(CpStructuresProtocol.status(EXPIRED));
        } else if (renew == Renew.IF_NOT_APPLIED && uncertain) {
            result.completeExceptionally(new UnknownOutcomeException(
                    "The CP session of this member expired while the command was retried: it may have been"
                            + " applied, once; read the value before trying again",
                    null));
        } else if (clock.millis() < deadline) {
            attempt(type, fields, grants, renew, deadline, result, onQueued);
        } else {
            result.completeExceptionally(
                    new LegioException("The CP session of this member expired before the command applied"));
        }
    }

    /**
     * The caller has the grant of command {@code sequence}: the group may forget its answer. A grant that
     * is to be cancelled stays outstanding instead, since the group undoes only an answer it still has.
     */
    private synchronized void settled(long sequence) {
        outstanding.remove(sequence);
    }

    /**
     * Gives up command {@code target} of session {@code open}, sent again until the group answers or
     * the session ends; keeps {@code target} outstanding until then, so that the group keeps its
     * answer. {@code counted}: whether {@code grants} were counted as held.
     */
    private void cancel(Session open, long target, byte type, Consumer<Out> fields, int grants, boolean counted) {
        long sequence;
        long floor;
        synchronized (this) {
            if (session != open.id() || closed) {
                outstanding.remove(target);
                return;
            }
            outstanding.add(target);
            sequence = nextSequence++;
            outstanding.add(sequence);
            floor = outstanding.first();
        }
        Out out = sessionCommand(CANCEL, open.id(), open.secret(), sequence, floor)
                .writeLong(target)
                .writeByte(type);
        fields.accept(out);
        submit(out.toBytes(), opDeadline(), new AtomicBoolean()).whenComplete((answer, error) -> {
            synchronized (this) {
                outstanding.remove(sequence);
                if (error == null) {
                    outstanding.remove(target);
                }
                if (error == null
                        && answer[0] == OK
                        && counted
                        && session == open.id()
                        && new In(skipStatus(answer)).readBoolean()) {
                    held = Math.max(0, held - grants);
                }
            }
            if (error != null) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        "CP cancel not applied yet, sent again: {0}",
                        error.getClass().getSimpleName());
                scheduler.schedule(heartbeatPeriod(), () -> cancel(open, target, type, fields, grants, counted));
            } else if (answer[0] == EXPIRED) {
                lost(open.id());
            }
        });
    }

    /**
     * Takes a lock or permits, waiting in the group's queue until {@code waitDeadline}; completes
     * with the grant, or {@code WAIT} once the deadline passed. Fails when this member closes.
     */
    private CompletableFuture<byte[]> wait(byte type, Consumer<Out> fields, int grants, long waitDeadline) {
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        endOnClose(result);
        enqueue(type, fields, grants, waitDeadline, result);
        return result;
    }

    private void enqueue(
            byte type, Consumer<Out> fields, int grants, long waitDeadline, CompletableFuture<byte[]> result) {
        attempt(type, fields, grants, Renew.ALWAYS, opDeadline(), result, (open, sequence) -> {
            Waiting waiting = new Waiting(type, fields, grants, waitDeadline, result, open, sequence);
            // a caller that stops waiting (interrupted) gives its place up at once
            result.whenComplete((answer, failure) -> waiting.giveUp());
            waiting.watch(clock.millis());
        });
    }

    /**
     * Something waited for in the group, watched on the leader until it comes, the deadline passes or
     * nobody waits for it any more. No log entry, and no thread meanwhile.
     */
    private abstract class Watching {
        final byte[] query;
        final long waitDeadline;

        Watching(byte[] query, long waitDeadline) {
            this.query = query;
            this.waitDeadline = waitDeadline;
        }

        /** Whether nobody waits any more. */
        abstract boolean over();

        abstract void answered(byte[] answer);

        /** The deadline passed first. */
        abstract void timedOut();

        /** The group did not answer for the operation timeout, or this member stops. */
        abstract void failed(LegioException cause);

        /** Asks the leader once more; {@code since}: when the watches started failing, or now. */
        final void watch(long since) {
            if (over()) {
                return;
            }
            long left = waitDeadline - clock.millis();
            if (left <= 0) {
                timedOut();
                return;
            }
            Duration wait = left < maxWatch.toMillis() ? Duration.ofMillis(left) : maxWatch;
            CompletableFuture<byte[]> sent;
            try {
                sent = group.watch(query, wait);
            } catch (RuntimeException e) {
                sent = CompletableFuture.failedFuture(e);
            }
            sent.whenComplete((answer, failure) -> {
                if (failure != null) {
                    again(since, unwrap(failure));
                } else if (answer.length == 0) {
                    watch(clock.millis());
                } else {
                    answered(answer);
                }
            });
        }

        private void again(long since, Throwable cause) {
            if (clock.millis() - since < operationTimeout.toMillis() && cause instanceof LegioException) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        "CP watch failed, asked again: {0}",
                        cause.getClass().getSimpleName());
                scheduler.schedule(RETRY_DELAY, () -> watch(since));
            } else {
                failed(
                        cause instanceof LegioException legio
                                ? legio
                                : new LegioException("CP operation failed", cause));
            }
        }
    }

    /** The end of one round of a latch, for one caller. */
    private final class LatchWait extends Watching {
        final CompletableFuture<Boolean> result;

        LatchWait(String name, long round, long waitDeadline, CompletableFuture<Boolean> result) {
            super(new Out(WATCH_LATCH).writeString(name).writeLong(round).toBytes(), waitDeadline);
            this.result = result;
        }

        @Override
        boolean over() {
            return result.isDone();
        }

        @Override
        void answered(byte[] answer) {
            result.complete(true);
        }

        @Override
        void timedOut() {
            result.complete(false);
        }

        @Override
        void failed(LegioException cause) {
            result.completeExceptionally(cause);
        }
    }

    /**
     * A command queued in the group as {@code sequence} of session {@code open}: watched on the
     * leader until it is granted, its session ends or its caller stops waiting. Exactly one of
     * the grant and the giving up settles it.
     */
    private final class Waiting extends Watching {
        final byte type;
        final Consumer<Out> fields;
        final int grants;
        final CompletableFuture<byte[]> result;
        final Session open;
        final long sequence;
        final AtomicBoolean settled = new AtomicBoolean();

        Waiting(
                byte type,
                Consumer<Out> fields,
                int grants,
                long waitDeadline,
                CompletableFuture<byte[]> result,
                Session open,
                long sequence) {
            super(new Out(WATCH_GRANT).writeLong(open.id()).writeLong(sequence).toBytes(), waitDeadline);
            this.type = type;
            this.fields = fields;
            this.grants = grants;
            this.result = result;
            this.open = open;
            this.sequence = sequence;
        }

        /** Gives the place up, or the grant if it came meanwhile: the cancel undoes either. */
        boolean giveUp() {
            if (!settled.compareAndSet(false, true)) {
                return false;
            }
            cancel(open, sequence, type, fields, grants, false);
            return true;
        }

        @Override
        boolean over() {
            return settled.get();
        }

        @Override
        void timedOut() {
            if (giveUp()) {
                result.complete(CpStructuresProtocol.status(WAIT));
            }
        }

        @Override
        void failed(LegioException cause) {
            if (giveUp()) {
                result.completeExceptionally(cause);
            }
        }

        @Override
        void answered(byte[] answer) {
            if (answer[0] == OK) {
                if (!settled.compareAndSet(false, true)) {
                    return; // given up meanwhile: the cancel undoes the grant
                }
                boolean over;
                synchronized (CpStructures.this) {
                    over = session != open.id();
                    if (over) {
                        outstanding.remove(sequence);
                    } else {
                        held += grants;
                        lastUse = clock.millis();
                    }
                }
                if (over) {
                    enqueue(type, fields, grants, waitDeadline, result); // freed with the session already
                } else if (result.complete(answer)) {
                    settled(sequence);
                } else {
                    cancel(open, sequence, type, fields, grants, true);
                }
                return;
            }
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            synchronized (CpStructures.this) {
                outstanding.remove(sequence);
            }
            if (answer[0] == EXPIRED) {
                // the place went with the session: queue again in a new one
                lost(open.id());
                enqueue(type, fields, grants, waitDeadline, result);
            } else {
                result.completeExceptionally(new LegioException("CP command refused as already given up"));
            }
        }
    }

    /** The session of this member, opened if there is none. */
    private CompletableFuture<Session> session(long deadline) {
        CompletableFuture<Session> open;
        synchronized (this) {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new LegioException("The CP structures of this member are closed"));
            }
            if (session != 0) {
                return CompletableFuture.completedFuture(new Session(session, secret));
            }
            if (opening != null) {
                return opening;
            }
            open = new CompletableFuture<>();
            opening = open;
        }
        long key = secrets.getAsLong();
        byte[] command = new Out(OPEN_SESSION)
                .writeLong(ttlMillis)
                .writeLong(saturatedAdd(ttlMillis, 2 * operationTimeout.toMillis()))
                .writeLong(key)
                .toBytes();
        submit(command, deadline, new AtomicBoolean()).whenComplete((answer, failure) -> {
            long id = failure == null ? payloadLong(answer) : 0;
            synchronized (this) {
                opening = null;
                if (id != 0 && !closed) {
                    session = id;
                    secret = key;
                    held = 0;
                    lastUse = clock.millis();
                    if (heartbeat == null) {
                        heartbeat = scheduler.repeat(heartbeatPeriod(), this::heartbeat);
                    }
                }
            }
            if (failure != null) {
                open.completeExceptionally(failure);
            } else {
                open.complete(new Session(id, key));
            }
        });
        return open;
    }

    private Duration heartbeatPeriod() {
        return Duration.ofMillis(Math.max(1, ttlMillis / 3));
    }

    /** Renews the session, or closes it when idle with nothing held. */
    private void heartbeat() {
        long id;
        long key;
        boolean idle;
        synchronized (this) {
            id = session;
            key = secret;
            if (id == 0 || closed) {
                return;
            }
            idle = held == 0 && outstanding.isEmpty() && clock.millis() - lastUse > ttlMillis;
            if (idle) {
                session = 0;
            }
        }
        if (idle) {
            submitQuietly(new Out(CLOSE_SESSION).writeLong(id).writeLong(key).toBytes());
            return;
        }
        CompletableFuture<byte[]> sent;
        try {
            sent = group.submit(new Out(HEARTBEAT).writeLong(id).writeLong(key).toBytes());
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "CP session heartbeat not sent");
            return;
        }
        sent.whenComplete((answer, failure) -> {
            if (failure == null && answer[0] == EXPIRED) {
                lost(id);
            } else if (failure != null) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        "CP session heartbeat failed: {0}",
                        failure.getClass().getSimpleName());
            }
        });
    }

    /** The group says session {@code id} is over: what it held is free. */
    private void lost(long id) {
        boolean wasHolding;
        synchronized (this) {
            if (session != id) {
                return;
            }
            session = 0;
            if (failOnLoss) {
                closed = true;
                if (heartbeat != null) heartbeat.cancel();
            }
            wasHolding = held > 0;
            held = 0;
            holds.clear();
        }
        if (wasHolding) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "The CP session {0} of this member expired: its locks and permits were released",
                    id);
        }
    }

    private void submitQuietly(byte[] command) {
        try {
            group.submit(command).whenComplete((answer, failure) -> {
                if (failure != null) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            "CP command not applied: {0}",
                            failure.getClass().getSimpleName());
                }
            });
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "CP command not sent");
        }
    }

    /** Submits {@code command}; sets {@code uncertain} when an attempt failed, so may have applied. */
    private CompletableFuture<byte[]> submit(byte[] command, long deadline, AtomicBoolean uncertain) {
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        retry(true, command, deadline, result, uncertain);
        return result;
    }

    private CompletableFuture<byte[]> query(byte[] query) {
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        retry(false, query, opDeadline(), result, new AtomicBoolean());
        return result;
    }

    /** Submits or queries again on failure, the same bytes, until {@code deadline} or this member closes. */
    private void retry(
            boolean submit, byte[] bytes, long deadline, CompletableFuture<byte[]> result, AtomicBoolean uncertain) {
        CompletableFuture<byte[]> sent;
        try {
            sent = submit ? group.submit(bytes) : group.query(bytes);
        } catch (RuntimeException e) {
            sent = CompletableFuture.failedFuture(e);
        }
        sent.whenComplete((answer, failure) -> {
            if (failure == null) {
                result.complete(answer);
                return;
            }
            Throwable cause = unwrap(failure);
            if (cause instanceof ConsensusGroup.Refused) {
                result.completeExceptionally(cause); // refused or failed the same way on every copy: no attempt again
                return;
            }
            uncertain.set(true);
            if (cause instanceof LegioException && clock.millis() + RETRY_DELAY.toMillis() < deadline) {
                CompletableFuture<Void> pause = new CompletableFuture<>();
                pause.whenComplete((due, closed) -> {
                    if (closed == null) {
                        retry(submit, bytes, deadline, result, uncertain);
                    } else {
                        result.completeExceptionally(cause);
                    }
                });
                endOnClose(pause);
                scheduler.schedule(RETRY_DELAY, () -> pause.complete(null));
            } else {
                result.completeExceptionally(
                        cause instanceof LegioException ? cause : new LegioException("CP operation failed", cause));
            }
        });
    }

    private long opDeadline() {
        return saturatedAdd(clock.millis(), operationTimeout.toMillis());
    }

    private long waitDeadline(Duration timeout) {
        return timeout == null ? Long.MAX_VALUE : saturatedAdd(clock.millis(), Math.max(0, timeout.toMillis()));
    }

    private static long saturatedAdd(long a, long b) {
        long sum = a + b;
        return ((a ^ sum) & (b ^ sum)) < 0 ? Long.MAX_VALUE : sum;
    }

    /** Blocks through the scheduler; a failure is thrown as it is, or as a {@link LegioException}. */
    private <T> T await(CompletableFuture<T> future) {
        return await(future, false);
    }

    /** Like {@link #await}, for a {@link #change}: a caller that stops waiting does not know its outcome. */
    private byte[] awaitChange(CompletableFuture<byte[]> change) {
        return await(change, true);
    }

    private <T> T await(CompletableFuture<T> future, boolean change) {
        try {
            return awaitInterruptibly(future);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (change) {
                throw new UnknownOutcomeException(
                        "Interrupted while waiting for the answer to a CP command: it may be applied, once", e);
            }
            throw new LegioException("Interrupted while waiting for the CP subsystem", e);
        }
    }

    /**
     * Blocks through the scheduler until {@code future} is done or the caller is interrupted, whichever
     * settles the future first. An answer already there wins: it is returned (or its failure thrown)
     * with the interrupt flag set, since a grant it carries counts as taken. Otherwise the future is
     * failed, which makes the command give back what it takes, and the interruption is thrown.
     */
    private <T> T awaitInterruptibly(CompletableFuture<T> future) throws InterruptedException {
        try {
            return result(future, null);
        } catch (InterruptedException e) {
            if (future.completeExceptionally(new CancellationException("interrupted"))) {
                throw e;
            }
            Thread.currentThread().interrupt();
            return awaitUninterruptibly(future);
        }
    }

    /**
     * Blocks until {@code future} is done, whatever the interruptions, and sets the interrupt flag again.
     * Once interrupted, waits at most twice the operation timeout more: a member that shuts down may
     * never answer.
     */
    private <T> T awaitUninterruptibly(CompletableFuture<T> future) {
        boolean interrupted = Thread.interrupted();
        try {
            while (true) {
                try {
                    return result(future, interrupted ? operationTimeout.multipliedBy(2) : null);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Blocks through the scheduler, at most {@code limit} (null: no limit); the value, or the failure as
     * the callers of this class see it.
     */
    private <T> T result(CompletableFuture<T> future, Duration limit) throws InterruptedException {
        try {
            T value = limit == null ? scheduler.await(future) : scheduler.await(future, limit);
            if (failOnLoss && isClosed()) throw new io.fginc.legio.api.Coordination.Lost();
            return value;
        } catch (TimeoutException e) {
            throw new LegioException("Interrupted, then no answer from the CP subsystem", e);
        } catch (ExecutionException e) {
            if (failOnLoss && isClosed()) throw new io.fginc.legio.api.Coordination.Lost();
            Throwable cause = e.getCause();
            if (cause instanceof UnknownOutcomeException unknown) {
                throw new UnknownOutcomeException(unknown.getMessage(), unknown);
            }
            if (cause instanceof LegioException legio) {
                throw new LegioException(legio.getMessage(), legio);
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new LegioException("CP operation failed", cause);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable cause = failure;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static byte[] skipStatus(byte[] answer) {
        byte[] payload = new byte[answer.length - 1];
        System.arraycopy(answer, 1, payload, 0, payload.length);
        return payload;
    }

    private static long payloadLong(byte[] answer) {
        return new In(skipStatus(answer)).readLong();
    }

    private static byte[] payloadNullable(byte[] answer) {
        return new In(skipStatus(answer)).readNullable();
    }

    private static boolean payloadBoolean(byte[] answer) {
        return new In(skipStatus(answer)).readBoolean();
    }
}
