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
import static io.fginc.legio.cp.CpStructuresProtocol.OBJECTS_PAGE;
import static io.fginc.legio.cp.CpStructuresProtocol.OBJECTS_PAGE_BYTES;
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
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_MAX;
import static io.fginc.legio.cp.CpStructuresProtocol.REFERENCE_SET;
import static io.fginc.legio.cp.CpStructuresProtocol.REFUSED;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_ACQUIRE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_DRAIN;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INCREASE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_INIT;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_REDUCE;
import static io.fginc.legio.cp.CpStructuresProtocol.SEMAPHORE_RELEASE;
import static io.fginc.legio.cp.CpStructuresProtocol.STALE;
import static io.fginc.legio.cp.CpStructuresProtocol.UNLOCK;
import static io.fginc.legio.cp.CpStructuresProtocol.WAIT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_GRANT;
import static io.fginc.legio.cp.CpStructuresProtocol.WATCH_LATCH;
import static io.fginc.legio.cp.CpStructuresProtocol.drained;
import static io.fginc.legio.cp.CpStructuresProtocol.ok;
import static io.fginc.legio.cp.CpStructuresProtocol.okNullable;
import static io.fginc.legio.cp.CpStructuresProtocol.status;

import io.fginc.legio.CpSnapshot;
import io.fginc.legio.cp.CpStructuresProtocol.In;
import io.fginc.legio.cp.CpStructuresProtocol.Kind;
import io.fginc.legio.cp.CpStructuresProtocol.Out;
import io.fginc.legio.spi.StateMachine;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The replicated state of the CP structures: sessions, fenced locks, semaphores, atomic longs, references
 * and latches, all in one group so that an expired session frees, in the same step, every lock and permit it
 * held.
 *
 * <p><b>Sessions.</b> A session is opened by a command, which gives its id (the log index of that
 * command), its time to live and its secret, drawn by the member that opened it: a command naming
 * the session with another secret is refused and changes nothing, so a member cannot release the
 * locks of another member's session. Each command of the session, heartbeats included, renews it. When
 * a command arrives more than the TTL after the last one, measured with the leader's {@code time}
 * of the entries, the session expires before that command applies: its locks become free and its
 * permits go back to their semaphores. A closed or expired session never comes back; its commands
 * answer {@link CpStructuresProtocol#EXPIRED} and change nothing.
 *
 * <p><b>Silences of the log.</b> While its group has no leader (an election, a lost majority) no
 * session can renew. So when an entry comes more than half a session's TTL after the previous one,
 * which a live member's heartbeats (every third of the TTL) never let happen, the session counts as
 * renewed by that entry, if its own last command is less than a TTL older than the silence: an
 * unavailable group never expires a live member, and a dead member's session runs out one TTL of
 * activity after the group is back, even when the live members write less often than its TTL asks
 * (a longer TTL of their own).
 *
 * <p><b>Once only.</b> A session command carries a sequence number. Its answer is kept until the
 * client's floor passes it, and a retry with the same sequence gets the kept answer instead of
 * applying twice; a sequence below the floor was given up by the client and is refused. An expired
 * session keeps its answers for the time its client may retry (given when it opened), so a retry
 * that crosses the expiry still learns what happened; but a lock or permits it was granted were
 * freed with it, so such a retry answers {@link CpStructuresProtocol#EXPIRED} rather than the grant.
 * {@link CpStructuresProtocol#CANCEL} gives up a lock or acquire the client will not use: it undoes
 * the grant if there was one, or makes the command refused if it arrives later.
 *
 * <p><b>Waits.</b> A lock or acquire that cannot be granted now, and asks to wait, joins the lock's
 * or the semaphore's queue and answers {@link CpStructuresProtocol#QUEUED}. Whatever frees the lock
 * or permits (an unlock, a release, a cancel, a session that ends, an init, an increase) grants them, in the same
 * entry, to the waiters in the order they arrived; a new demand never passes a waiter. The kept
 * answer of the waiting command becomes its grant, which the client learns by {@link #watch}, with no
 * new command.
 *
 * <p><b>Permits.</b> The total of a semaphore, its free permits plus those the sessions hold, stays
 * between 0 and {@link Integer#MAX_VALUE}. Only an init, an increase and a reduce change it. A reduce
 * takes nothing from a holder: when the free permits are too few, their number goes below 0, and what
 * is given back next brings it up again before anything is granted.
 *
 * <p><b>Latches.</b> Setting the count of a latch opens a round, named by the log index of that command:
 * no other round has it. The latch is kept while its count is above 0 and dropped at 0, so the ones that
 * are over cost nothing. A count down names the round it is for: a late one finds no such round and
 * changes nothing. A waiter watches the end of its round by the same name.
 *
 * <p><b>Destruction.</b> {@link CpStructuresProtocol#DESTROY} forgets one object that nobody holds or waits for, never a latch above 0.
 * The next command that names it starts a new one. A destroyed lock or semaphore leaves nothing behind that a late
 * command could release: fencing tokens keep growing, and permits belong to the sessions that took them.
 *
 * <p><b>Fencing.</b> A lock granted to a new owner takes the log index of the granting command as
 * its fencing token: indexes strictly increase, so tokens do across owners, leaders and restarts.
 * A reentrant acquisition by the same owner (session and thread) gets the same token.
 */
final class CpStructuresStateMachine implements StateMachine {

    private static final class Session {
        final long id;
        final long ttl;
        /** How long the answers stay after the session ends. */
        final long keep;

        final long secret;

        long lastSeen;
        /** The time of the session's own last command, for the silences of the log. */
        long lastOwn;

        long floor;
        /** When an expired session's kept answers go; unused while it lives. */
        long forgetAt;

        final TreeMap<Long, byte[]> answers = new TreeMap<>();

        Session(long id, long ttl, long keep, long secret, long lastSeen) {
            this.id = id;
            this.ttl = ttl;
            this.keep = keep;
            this.secret = secret;
            this.lastSeen = lastSeen;
            this.lastOwn = lastSeen;
        }

        void seen(long time) {
            lastSeen = time;
            lastOwn = time;
        }
    }

    private static final class Lock {
        final long session;
        final long thread;
        final long fence;
        int holds;

        Lock(long session, long thread, long fence, int holds) {
            this.session = session;
            this.thread = thread;
            this.fence = fence;
            this.holds = holds;
        }
    }

    /** A command waiting in a queue: its session and sequence, and the thread or the permits. */
    private record Waiter(long session, long sequence, long thread, int permits) {}

    private static final class Semaphore {
        /** Below 0 after a reduce, by the permits that must come back before the next grant. */
        int available;

        final TreeMap<Long, Integer> held = new TreeMap<>();

        Semaphore(int available) {
            this.available = available;
        }
    }

    /** An open round of a latch; {@code count} is above 0. */
    private record Latch(long round, int count) {}

    // Called with the Raft node monitor held. Never export session IDs, secrets, threads or fences.
    int heldCount() {
        return locks.size();
    }

    List<CpSnapshot.HeldLock> heldLocks() {
        return locks.entrySet().stream()
                .limit(100)
                .map(e -> {
                    String name = e.getKey();
                    var waiters = lockQueues.get(name);
                    if (name.length() > 128 && name.codePointCount(0, name.length()) > 128)
                        name = name.substring(0, name.offsetByCodePoints(0, 128)) + "…";
                    return new CpSnapshot.HeldLock(name, e.getValue().holds, waiters == null ? 0 : waiters.size());
                })
                .toList();
    }

    private final TreeMap<Long, Session> sessions = new TreeMap<>();
    private final TreeMap<Long, Session> expired = new TreeMap<>();
    private final TreeMap<String, Lock> locks = new TreeMap<>();
    private final TreeMap<String, Semaphore> semaphores = new TreeMap<>();
    /** The waiters of each lock and semaphore, in arrival order; no empty queue is kept. */
    private final TreeMap<String, ArrayDeque<Waiter>> lockQueues = new TreeMap<>();

    private final TreeMap<String, ArrayDeque<Waiter>> semaphoreQueues = new TreeMap<>();
    private final TreeMap<String, Long> longs = new TreeMap<>();
    /** The references that hold a value; the bytes of a value never change. */
    private final TreeMap<String, byte[]> references = new TreeMap<>();
    /** The latches with an open round. */
    private final TreeMap<String, Latch> latches = new TreeMap<>();
    /** The time of the last entry applied; {@link Long#MIN_VALUE} before the first. */
    private long lastTime = Long.MIN_VALUE;

    @Override
    public void check(byte[] command) {
        In in = new In(command);
        byte type = in.readByte();
        switch (type) {
            case OPEN_SESSION -> {
                in.readLong();
                in.readLong();
                in.readLong();
            }
            case HEARTBEAT, CLOSE_SESSION -> {
                in.readLong();
                in.readLong();
            }
            case LOCK,
                    UNLOCK,
                    LONG_SET,
                    LONG_ADD,
                    LONG_CAS,
                    REFERENCE_SET,
                    REFERENCE_CAS,
                    LATCH_SET,
                    LATCH_COUNT_DOWN,
                    SEMAPHORE_INIT,
                    SEMAPHORE_ACQUIRE,
                    SEMAPHORE_RELEASE,
                    SEMAPHORE_DRAIN,
                    SEMAPHORE_INCREASE,
                    SEMAPHORE_REDUCE,
                    DESTROY -> {
                sessionHeader(in);
                fields(type, in);
            }
            case CANCEL -> {
                sessionHeader(in);
                in.readLong();
                byte target = in.readByte();
                if (target != LOCK && target != SEMAPHORE_ACQUIRE && target != SEMAPHORE_DRAIN) {
                    throw new IllegalArgumentException("A CP cancel of command type " + target);
                }
                fields(target, in);
            }
            default -> throw new IllegalArgumentException("Unknown CP command " + type);
        }
        in.end();
    }

    /** Session, secret, sequence and floor. */
    private static void sessionHeader(In in) {
        in.readLong();
        in.readLong();
        in.readLong();
        in.readLong();
    }

    /** The fields of a session command of {@code type}, after its header. */
    private static void fields(byte type, In in) {
        in.readString();
        switch (type) {
            case LOCK -> {
                in.readLong();
                in.readBoolean();
            }
            case UNLOCK, LONG_SET, LONG_ADD, LATCH_COUNT_DOWN -> in.readLong();
            case LONG_CAS -> {
                in.readLong();
                in.readLong();
            }
            case REFERENCE_SET -> {
                referenceValue(in);
                in.readBoolean();
            }
            case REFERENCE_CAS -> {
                referenceValue(in);
                referenceValue(in);
            }
            case SEMAPHORE_ACQUIRE -> {
                in.readInt();
                in.readBoolean();
            }
            case SEMAPHORE_DRAIN -> {}
            case DESTROY -> Kind.of(in.readByte());
            default -> in.readInt();
        }
    }

    private static void referenceValue(In in) {
        byte[] value = in.readNullable();
        if (value != null && value.length > REFERENCE_MAX) {
            throw new IllegalArgumentException(
                    "A CP reference of " + value.length + " bytes, beyond the " + REFERENCE_MAX + " allowed");
        }
    }

    @Override
    public byte[] apply(long index, long time, byte[] command) {
        if (lastTime != Long.MIN_VALUE) {
            long silence = time - lastTime;
            for (Session session : sessions.values()) {
                if (silence > session.ttl / 2 && lastTime - session.lastOwn <= session.ttl) {
                    session.lastSeen = Math.max(session.lastSeen, time);
                }
            }
        }
        lastTime = time;
        expireSessions(index, time);
        In in = new In(command);
        byte type = in.readByte();
        switch (type) {
            case OPEN_SESSION -> {
                long ttl = Math.max(1, in.readLong());
                long keep = Math.max(ttl, in.readLong());
                sessions.put(index, new Session(index, ttl, keep, in.readLong(), time));
                return ok(index);
            }
            case HEARTBEAT -> {
                Session session = sessions.get(in.readLong());
                if (session == null) {
                    return status(EXPIRED);
                }
                if (session.secret != in.readLong()) {
                    return status(REFUSED);
                }
                session.seen(time);
                return status(OK);
            }
            case CLOSE_SESSION -> {
                Session session = sessions.get(in.readLong());
                if (session != null && session.secret != in.readLong()) {
                    return status(REFUSED);
                }
                if (session != null) {
                    end(session, index, time);
                }
                return status(OK);
            }
            default -> {
                return applySessionCommand(index, time, type, in);
            }
        }
    }

    private byte[] applySessionCommand(long index, long time, byte type, In in) {
        long id = in.readLong();
        long secret = in.readLong();
        long sequence = in.readLong();
        long floor = in.readLong();
        Session session = sessions.get(id);
        if (session == null) {
            Session gone = expired.get(id);
            if (gone != null && gone.secret != secret) {
                return status(REFUSED);
            }
            byte[] kept = gone == null ? null : gone.answers.get(sequence);
            // a lock or permits granted to an ended session, or waited for, were freed with it
            boolean grant = type == LOCK || type == SEMAPHORE_ACQUIRE || type == SEMAPHORE_DRAIN;
            return kept != null && !(grant && (kept[0] == OK || kept[0] == QUEUED)) ? kept : status(EXPIRED);
        }
        if (session.secret != secret) {
            return status(REFUSED);
        }
        session.seen(time);
        if (floor > session.floor) {
            session.floor = floor;
            session.answers.headMap(floor).clear();
        }
        if (sequence < session.floor) {
            return status(STALE);
        }
        byte[] kept = session.answers.get(sequence);
        if (kept != null) {
            return kept;
        }
        byte[] answer = type == CANCEL ? cancel(index, session, in) : execute(index, type, session, sequence, in);
        session.answers.put(sequence, answer);
        return answer;
    }

    /**
     * Gives up the target command of {@code session}: takes it out of its queue if it waits, undoes
     * its grant if it was granted, and makes it refused ({@code STALE}) if it was not applied yet.
     */
    private byte[] cancel(long index, Session session, In in) {
        long target = in.readLong();
        byte type = in.readByte();
        String name = in.readString();
        byte[] kept = session.answers.get(target);
        session.answers.put(target, status(STALE));
        if (kept != null && kept[0] == QUEUED) {
            leave(
                    type == LOCK ? lockQueues : semaphoreQueues,
                    name,
                    w -> w.session() == session.id && w.sequence() == target);
            if (type != LOCK) {
                drain(name);
            }
            return ok(false);
        }
        if (kept == null || kept[0] != OK) {
            return ok(false);
        }
        if (type == LOCK) {
            long thread = in.readLong();
            Lock lock = locks.get(name);
            if (lock == null || lock.session != session.id || lock.thread != thread) {
                return ok(false);
            }
            if (--lock.holds == 0) {
                free(name, index);
            }
            return ok(true);
        }
        int permits = type == SEMAPHORE_DRAIN ? drained(kept) : in.readInt();
        Semaphore semaphore = semaphores.get(name);
        int held = semaphore == null ? 0 : semaphore.held.getOrDefault(session.id, 0);
        if (semaphore == null || permits <= 0 || held < permits) {
            return ok(false); // nothing of that semaphore to give back: no grant this cancel can undo
        }
        giveBack(semaphore, session.id, held, permits);
        drain(name);
        return ok(true);
    }

    /** Removes the waiters of {@code name} that {@code which} selects; drops the queue once empty. */
    private static void leave(
            TreeMap<String, ArrayDeque<Waiter>> queues, String name, java.util.function.Predicate<Waiter> which) {
        ArrayDeque<Waiter> queue = queues.get(name);
        if (queue != null) {
            queue.removeIf(which);
            if (queue.isEmpty()) {
                queues.remove(name);
            }
        }
    }

    private static void giveBack(Semaphore semaphore, long session, int held, int permits) {
        semaphore.available += permits;
        if (held == permits) {
            semaphore.held.remove(session);
        } else {
            semaphore.held.put(session, held - permits);
        }
    }

    private byte[] execute(long index, byte type, Session owner, long sequence, In in) {
        long session = owner.id;
        String name = in.readString();
        return switch (type) {
            case LOCK -> lock(index, session, sequence, name, in.readLong(), in.readBoolean());
            case UNLOCK -> unlock(index, session, name, in.readLong());
            case SEMAPHORE_INIT -> {
                int permits = in.readInt();
                if (permits < 0) {
                    yield status(REFUSED);
                }
                if (semaphores.containsKey(name)) {
                    yield ok(false);
                }
                semaphores.put(name, new Semaphore(permits));
                drain(name);
                yield ok(true);
            }
            case SEMAPHORE_ACQUIRE -> {
                int permits = in.readInt();
                boolean queue = in.readBoolean();
                Semaphore semaphore = semaphores.get(name);
                if (permits <= 0) {
                    yield status(REFUSED);
                }
                if (semaphore != null && !semaphoreQueues.containsKey(name) && semaphore.available >= permits) {
                    semaphore.available -= permits;
                    semaphore.held.merge(session, permits, Integer::sum);
                    yield status(OK);
                }
                if (!queue) {
                    yield status(WAIT);
                }
                semaphoreQueues
                        .computeIfAbsent(name, n -> new ArrayDeque<>())
                        .add(new Waiter(session, sequence, 0, permits));
                yield status(QUEUED);
            }
            case SEMAPHORE_RELEASE -> {
                int permits = in.readInt();
                Semaphore semaphore = semaphores.get(name);
                int held = semaphore == null ? 0 : semaphore.held.getOrDefault(session, 0);
                if (permits <= 0 || held < permits) {
                    yield status(REFUSED);
                }
                giveBack(semaphore, session, held, permits);
                drain(name);
                yield status(OK);
            }
            case SEMAPHORE_DRAIN -> {
                Semaphore semaphore = semaphores.get(name);
                if (semaphore == null || semaphoreQueues.containsKey(name) || semaphore.available <= 0) {
                    yield drained(0);
                }
                int permits = semaphore.available;
                semaphore.available = 0;
                semaphore.held.merge(session, permits, Integer::sum);
                yield drained(permits);
            }
            case SEMAPHORE_INCREASE -> changeTotal(name, in.readInt(), 1);
            case SEMAPHORE_REDUCE -> changeTotal(name, in.readInt(), -1);
            case LONG_SET -> {
                Long replaced = longs.put(name, in.readLong());
                yield ok(replaced == null ? 0 : replaced);
            }
            case LONG_ADD -> {
                long value = longs.getOrDefault(name, 0L) + in.readLong();
                longs.put(name, value);
                yield ok(value);
            }
            case LONG_CAS -> {
                long expected = in.readLong();
                long update = in.readLong();
                if (longs.getOrDefault(name, 0L) != expected) {
                    yield ok(false);
                }
                longs.put(name, update);
                yield ok(true);
            }
            case REFERENCE_SET -> {
                byte[] replaced = refer(name, in.readNullable());
                yield in.readBoolean() ? okNullable(replaced) : status(OK);
            }
            case REFERENCE_CAS -> {
                byte[] expected = in.readNullable();
                if (!Arrays.equals(references.get(name), expected)) {
                    yield ok(false);
                }
                refer(name, in.readNullable());
                yield ok(true);
            }
            case LATCH_SET -> {
                int count = in.readInt();
                if (count < 1) {
                    yield status(REFUSED);
                }
                yield ok(latches.putIfAbsent(name, new Latch(index, count)) == null);
            }
            case LATCH_COUNT_DOWN -> {
                long round = in.readLong();
                latches.computeIfPresent(
                        name,
                        (n, latch) -> latch.round() != round
                                ? latch
                                : latch.count() == 1 ? null : new Latch(round, latch.count() - 1));
                yield status(OK);
            }
            case DESTROY -> {
                Kind kind = Kind.of(in.readByte());
                yield inUse(kind, name) ? status(REFUSED) : ok(objects(kind).remove(name) != null);
            }
            default -> throw new IllegalArgumentException("Unknown CP command " + type);
        };
    }

    /** What this group keeps of each object of {@code kind}, by name. */
    private TreeMap<String, ?> objects(Kind kind) {
        return switch (kind) {
            case LOCK -> locks;
            case SEMAPHORE -> semaphores;
            case ATOMIC_LONG -> longs;
            case ATOMIC_REFERENCE -> references;
            case COUNT_DOWN_LATCH -> latches;
        };
    }

    /**
     * Whether a session holds something of the object or waits for it. The state does not know who waits for a latch:
     * a latch above 0 is in use, because its end would tell its waiters that everything was counted.
     */
    private boolean inUse(Kind kind, String name) {
        return switch (kind) {
            case LOCK -> locks.containsKey(name);
            case SEMAPHORE -> {
                Semaphore semaphore = semaphores.get(name);
                yield semaphoreQueues.containsKey(name) || semaphore != null && !semaphore.held.isEmpty();
            }
            case COUNT_DOWN_LATCH -> latches.containsKey(name);
            case ATOMIC_LONG, ATOMIC_REFERENCE -> false;
        };
    }

    private Map<String, Long> measures(Kind kind, String name) {
        return switch (kind) {
            case LOCK -> {
                Lock lock = locks.get(name);
                yield Map.of("holds", lock == null ? 0L : lock.holds, "waiters", waiters(lockQueues, name));
            }
            case SEMAPHORE -> {
                Semaphore semaphore = semaphores.get(name);
                long held = 0;
                if (semaphore != null) for (int permits : semaphore.held.values()) held += permits;
                yield Map.of(
                        "available",
                        semaphore == null ? 0L : semaphore.available,
                        "held",
                        held,
                        "waiters",
                        waiters(semaphoreQueues, name));
            }
            case ATOMIC_LONG -> Map.of("value", longs.getOrDefault(name, 0L));
            case ATOMIC_REFERENCE -> {
                byte[] value = references.get(name);
                yield Map.of("bytes", value == null ? 0L : value.length);
            }
            case COUNT_DOWN_LATCH -> {
                Latch latch = latches.get(name);
                yield Map.of("count", latch == null ? 0L : latch.count());
            }
        };
    }

    private static long waiters(TreeMap<String, ArrayDeque<Waiter>> queues, String name) {
        ArrayDeque<Waiter> queue = queues.get(name);
        return queue == null ? 0 : queue.size();
    }

    /** Adds or removes {@code permits}, and serves the waiters that can now go. */
    private byte[] changeTotal(String name, int permits, int sign) {
        Semaphore semaphore = semaphores.get(name);
        if (semaphore == null || permits < 0) {
            return status(REFUSED);
        }
        long total = semaphore.available + (long) sign * permits;
        for (int held : semaphore.held.values()) {
            total += held;
        }
        if (total < 0 || total > Integer.MAX_VALUE) {
            return status(REFUSED);
        }
        semaphore.available += sign * permits;
        drain(name);
        return status(OK);
    }

    /** Gives reference {@code name} a value, or none for null; the value replaced. */
    private byte[] refer(String name, byte[] value) {
        return value == null ? references.remove(name) : references.put(name, value);
    }

    private byte[] lock(long index, long session, long sequence, String name, long thread, boolean queue) {
        Lock lock = locks.get(name);
        if (lock == null) {
            // a free lock has no waiter: the release granted it to the first one
            locks.put(name, new Lock(session, thread, index, 1));
            return ok(index);
        }
        if (lock.session == session && lock.thread == thread) {
            lock.holds++;
            return ok(lock.fence);
        }
        if (!queue) {
            return status(WAIT);
        }
        lockQueues.computeIfAbsent(name, n -> new ArrayDeque<>()).add(new Waiter(session, sequence, thread, 1));
        return status(QUEUED);
    }

    private byte[] unlock(long index, long session, String name, long thread) {
        Lock lock = locks.get(name);
        if (lock == null || lock.session != session || lock.thread != thread) {
            return status(REFUSED);
        }
        if (--lock.holds == 0) {
            free(name, index);
        }
        return ok(lock.holds);
    }

    /** Frees lock {@code name} at entry {@code index}: grants it to its first waiter, if any. */
    private void free(String name, long index) {
        locks.remove(name);
        ArrayDeque<Waiter> queue = lockQueues.get(name);
        if (queue == null) {
            return;
        }
        Waiter next = queue.poll();
        if (queue.isEmpty()) {
            lockQueues.remove(name);
        }
        locks.put(name, new Lock(next.session(), next.thread(), index, 1));
        sessions.get(next.session()).answers.put(next.sequence(), ok(index));
    }

    /** Grants the free permits of semaphore {@code name} to its waiters, first come first served. */
    private void drain(String name) {
        Semaphore semaphore = semaphores.get(name);
        ArrayDeque<Waiter> queue = semaphoreQueues.get(name);
        if (semaphore == null || queue == null) {
            return;
        }
        while (!queue.isEmpty() && semaphore.available >= queue.peek().permits()) {
            Waiter next = queue.poll();
            semaphore.available -= next.permits();
            semaphore.held.merge(next.session(), next.permits(), Integer::sum);
            sessions.get(next.session()).answers.put(next.sequence(), status(OK));
        }
        if (queue.isEmpty()) {
            semaphoreQueues.remove(name);
        }
    }

    private void expireSessions(long index, long time) {
        expired.values().removeIf(session -> session.forgetAt <= time);
        List<Session> ended = new ArrayList<>();
        for (Session session : sessions.values()) {
            if (time - session.lastSeen > session.ttl) {
                ended.add(session);
            }
        }
        ended.forEach(session -> end(session, index, time));
    }

    /**
     * Ends {@code session} at entry {@code index}: it leaves every queue, its locks and permits go to
     * the next waiters, its answers are kept one more TTL.
     */
    private void end(Session session, long index, long time) {
        sessions.remove(session.id);
        for (String name : List.copyOf(lockQueues.keySet())) {
            leave(lockQueues, name, w -> w.session() == session.id);
        }
        for (String name : List.copyOf(semaphoreQueues.keySet())) {
            leave(semaphoreQueues, name, w -> w.session() == session.id);
        }
        List<String> held = new ArrayList<>();
        locks.forEach((name, lock) -> {
            if (lock.session == session.id) {
                held.add(name);
            }
        });
        held.forEach(name -> free(name, index));
        for (Map.Entry<String, Semaphore> e : semaphores.entrySet()) {
            Integer permits = e.getValue().held.remove(session.id);
            if (permits != null) {
                e.getValue().available += permits;
            }
        }
        for (String name : List.copyOf(semaphores.keySet())) {
            drain(name);
        }
        session.forgetAt = time + session.keep;
        expired.put(session.id, session);
    }

    /**
     * Answers {@link CpStructuresProtocol#WATCH_GRANT} (session, sequence) once the command no longer
     * waits: its grant ({@code OK}), {@code STALE} once cancelled or forgotten, {@code EXPIRED} once
     * the session ended; null while it waits in a queue. Answers {@link
     * CpStructuresProtocol#WATCH_LATCH} (name, round) {@code OK} once the round is over, null before.
     */
    @Override
    public byte[] watch(byte[] query) {
        In in = new In(query);
        byte type = in.readByte();
        if (type == WATCH_LATCH) {
            Latch latch = latches.get(in.readString());
            return latch != null && latch.round() == in.readLong() ? null : status(OK);
        }
        if (type != WATCH_GRANT) {
            throw new IllegalArgumentException("Unknown CP watch");
        }
        Session session = sessions.get(in.readLong());
        if (session == null) {
            return status(EXPIRED);
        }
        byte[] kept = session.answers.get(in.readLong());
        if (kept == null) {
            return status(STALE);
        }
        return kept[0] == QUEUED ? null : kept;
    }

    @Override
    public byte[] query(byte[] query) {
        In in = new In(query);
        byte type = in.readByte();
        String name = in.readString();
        return switch (type) {
            case QUERY_LOCK -> {
                Lock lock = locks.get(name);
                yield lock == null
                        ? new Out(OK)
                                .writeBoolean(false)
                                .writeLong(0)
                                .writeLong(0)
                                .writeInt(0)
                                .toBytes()
                        : new Out(OK)
                                .writeBoolean(true)
                                .writeLong(lock.fence)
                                .writeLong(lock.session)
                                .writeInt(lock.holds)
                                .toBytes();
            }
            case QUERY_SEMAPHORE -> {
                Semaphore semaphore = semaphores.get(name);
                yield new Out(OK)
                        .writeInt(semaphore == null ? 0 : semaphore.available)
                        .toBytes();
            }
            case QUERY_LONG -> ok(longs.getOrDefault(name, 0L));
            case QUERY_REFERENCE -> okNullable(references.get(name));
            case QUERY_LATCH -> {
                Latch latch = latches.get(name);
                yield new Out(OK)
                        .writeLong(latch == null ? 0 : latch.round())
                        .writeInt(latch == null ? 0 : latch.count())
                        .toBytes();
            }
            case QUERY_OBJECTS -> {
                var from = objects(Kind.of(in.readByte()))
                        .tailMap(name, in.readBoolean())
                        .keySet()
                        .iterator();
                List<String> names = new ArrayList<>();
                int bytes = 0;
                while (from.hasNext() && names.size() < OBJECTS_PAGE && bytes < OBJECTS_PAGE_BYTES) {
                    names.add(from.next());
                    bytes += names.getLast().length();
                }
                Out out = new Out(OK).writeBoolean(from.hasNext()).writeInt(names.size());
                names.forEach(out::writeString);
                yield out.toBytes();
            }
            case QUERY_MEASURES -> {
                Map<String, Long> measures = measures(Kind.of(in.readByte()), name);
                Out out = new Out(OK).writeInt(measures.size());
                measures.forEach((measure, value) -> out.writeString(measure).writeLong(value));
                yield out.toBytes();
            }
            default -> throw new IllegalArgumentException("Unknown CP query " + type);
        };
    }

    @Override
    public Supplier<byte[]> captureSnapshot() {
        // Waiters, latch rounds and answer bytes never change. The queues and every other mutable
        // object belong to one copy only, including grants and session retry floors.
        CpStructuresStateMachine frozen = new CpStructuresStateMachine();
        frozen.lastTime = lastTime;
        sessions.forEach((id, session) -> frozen.sessions.put(id, copy(session)));
        expired.forEach((id, session) -> frozen.expired.put(id, copy(session)));
        locks.forEach(
                (name, lock) -> frozen.locks.put(name, new Lock(lock.session, lock.thread, lock.fence, lock.holds)));
        semaphores.forEach((name, semaphore) -> {
            Semaphore copy = new Semaphore(semaphore.available);
            copy.held.putAll(semaphore.held);
            frozen.semaphores.put(name, copy);
        });
        frozen.longs.putAll(longs);
        frozen.references.putAll(references);
        frozen.latches.putAll(latches);
        lockQueues.forEach((name, queue) -> frozen.lockQueues.put(name, new ArrayDeque<>(queue)));
        semaphoreQueues.forEach((name, queue) -> frozen.semaphoreQueues.put(name, new ArrayDeque<>(queue)));
        return frozen::snapshot;
    }

    private static Session copy(Session session) {
        Session copy = new Session(session.id, session.ttl, session.keep, session.secret, session.lastSeen);
        copy.lastOwn = session.lastOwn;
        copy.floor = session.floor;
        copy.forgetAt = session.forgetAt;
        copy.answers.putAll(session.answers);
        return copy;
    }

    /**
     * Version 2 is version 1 followed by the references, version 3 is version 2 followed by the open
     * latches. The lowest version that holds the state is written, so that a CP member that knows only
     * that one can still restore it.
     */
    @Override
    public byte[] snapshot() {
        int version = !latches.isEmpty() ? 3 : references.isEmpty() ? 1 : 2;
        Out out = new Out((byte) version);
        out.writeLong(lastTime);
        writeSessions(out, sessions);
        writeSessions(out, expired);
        out.writeInt(locks.size());
        for (Map.Entry<String, Lock> e : locks.entrySet()) {
            Lock lock = e.getValue();
            out.writeString(e.getKey())
                    .writeLong(lock.session)
                    .writeLong(lock.thread)
                    .writeLong(lock.fence)
                    .writeInt(lock.holds);
        }
        out.writeInt(semaphores.size());
        for (Map.Entry<String, Semaphore> e : semaphores.entrySet()) {
            Semaphore semaphore = e.getValue();
            out.writeString(e.getKey()).writeInt(semaphore.available).writeInt(semaphore.held.size());
            semaphore.held.forEach((session, permits) -> out.writeLong(session).writeInt(permits));
        }
        out.writeInt(longs.size());
        longs.forEach((name, value) -> out.writeString(name).writeLong(value));
        writeQueues(out, lockQueues);
        writeQueues(out, semaphoreQueues);
        if (version >= 2) {
            out.writeInt(references.size());
            references.forEach((name, value) -> out.writeString(name).writeBytes(value));
        }
        if (version >= 3) {
            out.writeInt(latches.size());
            latches.forEach((name, latch) ->
                    out.writeString(name).writeLong(latch.round()).writeInt(latch.count()));
        }
        return out.toBytes();
    }

    @Override
    public void restore(byte[] snapshot) {
        sessions.clear();
        expired.clear();
        locks.clear();
        semaphores.clear();
        longs.clear();
        references.clear();
        latches.clear();
        lockQueues.clear();
        semaphoreQueues.clear();
        In in = new In(snapshot);
        byte version = in.readByte();
        if (version < 1 || version > 3) {
            throw new IllegalArgumentException("Unknown CP snapshot version " + version);
        }
        lastTime = in.readLong();
        readSessions(in, sessions);
        readSessions(in, expired);
        for (int i = in.readInt(); i > 0; i--) {
            String name = in.readString();
            locks.put(name, new Lock(in.readLong(), in.readLong(), in.readLong(), in.readInt()));
        }
        for (int i = in.readInt(); i > 0; i--) {
            String name = in.readString();
            Semaphore semaphore = new Semaphore(in.readInt());
            for (int j = in.readInt(); j > 0; j--) {
                semaphore.held.put(in.readLong(), in.readInt());
            }
            semaphores.put(name, semaphore);
        }
        for (int i = in.readInt(); i > 0; i--) {
            longs.put(in.readString(), in.readLong());
        }
        readQueues(in, lockQueues);
        readQueues(in, semaphoreQueues);
        if (version >= 2) {
            for (int i = in.readInt(); i > 0; i--) {
                references.put(in.readString(), in.readBytes());
            }
        }
        if (version >= 3) {
            for (int i = in.readInt(); i > 0; i--) {
                latches.put(in.readString(), new Latch(in.readLong(), in.readInt()));
            }
        }
    }

    private static void writeQueues(Out out, TreeMap<String, ArrayDeque<Waiter>> queues) {
        out.writeInt(queues.size());
        queues.forEach((name, queue) -> {
            out.writeString(name).writeInt(queue.size());
            for (Waiter w : queue) {
                out.writeLong(w.session())
                        .writeLong(w.sequence())
                        .writeLong(w.thread())
                        .writeInt(w.permits());
            }
        });
    }

    private static void readQueues(In in, TreeMap<String, ArrayDeque<Waiter>> into) {
        for (int i = in.readInt(); i > 0; i--) {
            String name = in.readString();
            ArrayDeque<Waiter> queue = new ArrayDeque<>();
            for (int j = in.readInt(); j > 0; j--) {
                queue.add(new Waiter(in.readLong(), in.readLong(), in.readLong(), in.readInt()));
            }
            into.put(name, queue);
        }
    }

    private static void writeSessions(Out out, TreeMap<Long, Session> sessions) {
        out.writeInt(sessions.size());
        for (Session session : sessions.values()) {
            out.writeLong(session.id)
                    .writeLong(session.ttl)
                    .writeLong(session.keep)
                    .writeLong(session.secret)
                    .writeLong(session.lastSeen)
                    .writeLong(session.lastOwn)
                    .writeLong(session.floor)
                    .writeLong(session.forgetAt)
                    .writeInt(session.answers.size());
            session.answers.forEach(
                    (sequence, answer) -> out.writeLong(sequence).writeBytes(answer));
        }
    }

    private static void readSessions(In in, TreeMap<Long, Session> into) {
        for (int i = in.readInt(); i > 0; i--) {
            Session session = new Session(in.readLong(), in.readLong(), in.readLong(), in.readLong(), in.readLong());
            session.lastOwn = in.readLong();
            session.floor = in.readLong();
            session.forgetAt = in.readLong();
            for (int j = in.readInt(); j > 0; j--) {
                session.answers.put(in.readLong(), in.readBytes());
            }
            into.put(session.id, session);
        }
    }

    /** Sessions alive now, for tests. */
    int liveSessions() {
        return sessions.size();
    }

    /** Whether {@code session} is alive, for tests. */
    boolean alive(long session) {
        return sessions.containsKey(session);
    }
}
