package io.fginc.legio.cp;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpMapProtocol.In;
import io.fginc.legio.cp.CpMapProtocol.Out;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * The client side of the CP maps on one member: reads through {@link ConsensusGroup#query} and writes
 * through {@link ConsensusGroup#submit} of the group {@value #GROUP}, in the bytes of {@link
 * CpMapProtocol}. Every map of the cluster lives in that one group, so a transaction may span maps.
 *
 * <p>Every write is a transaction with an id drawn here. When its submit fails (no leader answered
 * in time) it is submitted again with the same id, marked as sent again, up to {@value
 * #SUBMIT_ATTEMPTS} times: the state machine applies it once and answers each submit the same way.
 * When every submit fails, or the state machine no longer knows whether the first one applied (its
 * answers are bounded, in number and in time), the outcome is unknown and the call throws an {@link
 * UnknownOutcomeException}. It never takes its own first submit for the write of another. A call in
 * progress when this member stops ends the same way, and a call made later fails with nothing sent.
 *
 * <p>Reads are repeated the same way when they get no answer. Calls block the calling thread through
 * the node's {@link ServiceScheduler}.
 */
public final class CpMaps {

    /** The Raft group of every CP map. */
    public static final String GROUP = "legio.cp.maps";

    /** How many times a write is submitted, with the same id, before its outcome is unknown. */
    static final int SUBMIT_ATTEMPTS = 3;

    /** A key of a map, by its bytes. */
    public record Key(String map, byte[] key) {
        public Key {
            Objects.requireNonNull(map, "map");
            Objects.requireNonNull(key, "key");
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && map.equals(k.map) && Arrays.equals(key, k.key);
        }

        @Override
        public int hashCode() {
            return 31 * map.hashCode() + Arrays.hashCode(key);
        }

        @Override
        public String toString() {
            return map + "/" + Arrays.toString(key);
        }
    }

    /** A key's value ({@code null} when absent) and version (0 when absent). */
    public record Versioned(byte[] value, long version) {}

    /** A write: {@code value} null removes the key. */
    public record Write(Key key, byte[] value) {}

    /**
     * What a transaction did. When asked for, {@code previous} holds the values its writes replaced,
     * or, when it was not committed, the values of the keys it expected something of.
     */
    public record Outcome(boolean committed, List<byte[]> previous) {}

    private final ConsensusGroup group;
    private final ServiceScheduler scheduler;
    private final Clock clock;
    private final Duration timeout;
    private final Supplier<String> ids;

    /**
     * @param timeout the operation timeout: a call waits for a future at most twice as long, since
     *                the group already fails it after one
     * @param ids     unique transaction ids, such as random UUIDs
     */
    public CpMaps(
            ConsensusGroup group, ServiceScheduler scheduler, Clock clock, Duration timeout, Supplier<String> ids) {
        this.group = group;
        this.scheduler = scheduler;
        this.clock = clock;
        this.timeout = timeout;
        this.ids = ids;
    }

    /** A fresh state machine of the group, for {@link io.fginc.legio.MemberConsensus}. */
    public static StateMachine stateMachine() {
        return new CpMapStateMachine();
    }

    /** A new unique id, also a source of randomness for the callers' backoff. */
    public String newId() {
        return ids.get();
    }

    public ServiceScheduler scheduler() {
        return scheduler;
    }

    /** The values and versions of {@code keys}, read together, linearizably. */
    public List<Versioned> read(List<Key> keys) {
        Out out = new Out().writeByte(CpMapProtocol.READ).writeInt(keys.size());
        for (Key k : keys) {
            out.writeString(k.map()).writeBytes(k.key());
        }
        In in = new In(query(out, "read"));
        int count = in.readCount();
        List<Versioned> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            values.add(new Versioned(in.readBytes(), in.readLong()));
        }
        return values;
    }

    /** Whether every key still has the version given, linearizably and without a log entry. */
    public boolean unchanged(Map<Key, Long> versions) {
        Out out = new Out().writeByte(CpMapProtocol.VALIDATE);
        writeVersions(out, versions);
        return new In(query(out, "validation")).readBoolean();
    }

    /** The number of keys of {@code map}. */
    public int size(String map) {
        Out out = new Out().writeByte(CpMapProtocol.SIZE).writeString(map);
        return new In(query(out, "size")).readInt();
    }

    /** The keys of {@code map}, in the order of their bytes. */
    public List<byte[]> keys(String map) {
        Out out = new Out().writeByte(CpMapProtocol.KEYS).writeString(map);
        In in = new In(query(out, "key listing"));
        int count = in.readCount();
        List<byte[]> keys = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            keys.add(in.readBytes());
        }
        return keys;
    }

    /** The names of the maps that hold a key. A map created or destroyed meanwhile may be missing. */
    List<String> names() {
        List<String> names = new ArrayList<>();
        boolean more = true;
        while (more) {
            Out out = new Out()
                    .writeByte(CpMapProtocol.MAPS)
                    .writeString(names.isEmpty() ? "" : names.getLast())
                    .writeBoolean(names.isEmpty());
            In in = new In(query(out, "map listing"));
            more = in.readBoolean();
            for (int i = in.readCount(); i > 0; i--) names.add(in.readString());
        }
        return names;
    }

    /** The keys of {@code map} and the bytes of its keys and values. */
    Map<String, Long> measures(String map) {
        In in = new In(query(new Out().writeByte(CpMapProtocol.MEASURES).writeString(map), "measure"));
        return Map.of("entries", in.readLong(), "bytes", in.readLong());
    }

    /**
     * Removes every key of {@code map} in one step. An open transaction that read one of them is refused when it
     * commits.
     *
     * @return whether it held a key
     * @throws UnknownOutcomeException when the answer is lost: the map may or may not be destroyed
     */
    boolean destroy(String map) {
        CpStructuresProtocol.checkedName(map);
        String id = ids.get();
        return submit(resent -> new Out()
                        .writeByte(CpMapProtocol.DESTROY)
                        .writeString(id)
                        .writeBoolean(resent)
                        .writeString(map)
                        .toByteArray())
                .in()
                .readBoolean();
    }

    /**
     * Applies {@code writes} atomically if every key of {@code reads} still has its version and
     * every key of {@code expected} still has its value (null: absent).
     *
     * @param previous whether the outcome lists the values the writes replaced, in their order, or
     *                 those of {@code expected} when it is not committed
     * @throws UnknownOutcomeException when the answer is lost: the transaction may or may not be applied
     */
    public Outcome commit(Map<Key, Long> reads, Map<Key, byte[]> expected, List<Write> writes, boolean previous) {
        String id = ids.get();
        Answer answer = submit(resent -> transaction(id, resent, reads, expected, writes, previous));
        List<byte[]> values = new ArrayList<>();
        if (previous) {
            int count = answer.in().readInt();
            for (int i = 0; i < count; i++) {
                values.add(answer.in().readBytes());
            }
        }
        return new Outcome(answer.status() == CpMapProtocol.COMMITTED, values);
    }

    /** The status of a write, and its answer after it. */
    private record Answer(byte status, In in) {}

    /** Submits a write, given whether it was sent before, until its answer comes. */
    private Answer submit(java.util.function.Function<Boolean, byte[]> command) {
        Supplier<byte[]> again = () -> command.apply(true);
        LegioException last = null;
        long wall = clock.millis();
        long nanos = clock.nanos();
        int submits = 0;
        while (submits < SUBMIT_ATTEMPTS && (submits == 0 || answerKept(wall, nanos))) {
            byte[] answer;
            try {
                answer = await(
                        submits++ == 0 ? group.submit(command.apply(false), again) : group.submit(again.get()),
                        "transaction");
            } catch (LegioException e) {
                if (e instanceof ConsensusGroup.Refused) throw e;
                if (e instanceof ConsensusGroup.Stopped) {
                    if (last == null) throw e;
                    submits--; // this one was not sent
                    break;
                }
                last = e;
                continue;
            }
            In in = new In(answer);
            byte status = in.readByte();
            if (status == CpMapProtocol.UNKNOWN) {
                throw new UnknownOutcomeException(
                        "The answer to a CP map write was lost and the group no longer knows whether it applied:"
                                + " it may or may not be applied; read the keys before trying again",
                        last);
            }
            return new Answer(status, in);
        }
        throw new UnknownOutcomeException(
                "No answer to a CP map write after " + submits + (submits == 1 ? " submit" : " submits")
                        + ": it may or may not be applied; read the keys before trying again",
                last);
    }

    /**
     * Whether a write first submitted at {@code wall} and {@code nanos} can be submitted again: the
     * state machine still knows its first answer when the new submit reaches it. Later it would take
     * the write for a new one. The larger reading counts, since a monotonic clock may stop while the
     * machine sleeps and a wall clock may be set back.
     */
    private boolean answerKept(long wall, long nanos) {
        long elapsed = Math.max(clock.millis() - wall, (clock.nanos() - nanos) / 1_000_000);
        return elapsed + timeout.toMillis() < CpMapStateMachine.DONE_RETENTION_MILLIS;
    }

    /** The bytes of a transaction; {@code resent} for the attempts after the first. */
    public static byte[] transaction(
            String id,
            boolean resent,
            Map<Key, Long> reads,
            Map<Key, byte[]> expected,
            List<Write> writes,
            boolean previous) {
        Out out = new Out().writeByte(CpMapProtocol.TRANSACTION).writeString(id).writeBoolean(resent);
        writeVersions(out, reads);
        out.writeInt(expected.size());
        for (Map.Entry<Key, byte[]> e : expected.entrySet()) {
            out.writeString(e.getKey().map()).writeBytes(e.getKey().key()).writeBytes(e.getValue());
        }
        out.writeInt(writes.size());
        for (Write w : writes) {
            out.writeString(w.key().map()).writeBytes(w.key().key()).writeBytes(w.value());
        }
        out.writeBoolean(previous);
        return out.toByteArray();
    }

    private static void writeVersions(Out out, Map<Key, Long> versions) {
        out.writeInt(versions.size());
        for (Map.Entry<Key, Long> e : versions.entrySet()) {
            out.writeString(e.getKey().map()).writeBytes(e.getKey().key()).writeLong(e.getValue());
        }
    }

    /** Runs a query, again when it gets no answer (reads are safe to repeat), up to {@value #SUBMIT_ATTEMPTS} times. */
    private byte[] query(Out query, String what) {
        byte[] bytes = query.toByteArray();
        for (int attempt = 1; ; attempt++) {
            try {
                return await(group.query(bytes), what);
            } catch (LegioException e) {
                if (attempt == SUBMIT_ATTEMPTS
                        || e instanceof ConsensusGroup.Refused
                        || e instanceof ConsensusGroup.Stopped) {
                    throw e;
                }
            }
        }
    }

    private byte[] await(CompletableFuture<byte[]> future, String what) {
        try {
            return scheduler.await(future, timeout.multipliedBy(2));
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof LegioException definitive
                    && (cause instanceof ConsensusGroup.Refused || cause instanceof ConsensusGroup.Stopped))
                throw definitive;
            if (cause instanceof LegioException) {
                throw new LegioException("CP map " + what + " failed: " + cause.getMessage(), cause);
            }
            throw new LegioException("CP map " + what + " failed: " + cause, cause);
        } catch (TimeoutException e) {
            throw new LegioException("CP map " + what + " got no answer within " + timeout.multipliedBy(2), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted during a CP map " + what, e);
        }
    }
}
