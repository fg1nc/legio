package io.fginc.legio.raft;

import io.fginc.legio.spi.StateMachine;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A state machine for tests: the list of the {@code long} values of its commands, and a hash chained
 * over them. Every instance of a test reports, at each index it applies, the hash it reached to a
 * shared {@link Oracle}: two members that applied the same index with different states are caught
 * the moment the second one does.
 *
 * <p>Command: 8 bytes, a value. Answer: the number of values after it. Query: any; answer: the
 * values, 8 bytes each. {@link #check} refuses any other command.
 */
public final class ChainMachine implements StateMachine {

    /** What every instance of a test applied: the hash at each index, and the violations seen. */
    public static final class Oracle {
        private final Map<Long, Long> hashes = new TreeMap<>();
        private final List<String> violations = new ArrayList<>();
        private volatile boolean unchecked;

        synchronized void applied(long index, long hash) {
            Long known = hashes.putIfAbsent(index, hash);
            if (known != null && known != hash) {
                violations.add("two states at index " + index);
            }
        }

        synchronized void violation(String what) {
            violations.add(what);
        }

        /**
         * While on, every machine of the test accepts any command in {@link #check}: what a leader
         * that does not check appends.
         */
        public void unchecked(boolean on) {
            unchecked = on;
        }

        /** The violations seen so far; empty when the state machines agreed. */
        public synchronized List<String> violations() {
            return List.copyOf(violations);
        }
    }

    private final Oracle oracle;
    private final List<Long> values = new ArrayList<>();
    private long index;
    private long time;
    private long hash = 17;

    public ChainMachine(Oracle oracle) {
        this.oracle = oracle;
    }

    /**
     * A value whose command fails in {@link #apply} after it was added: a bug of the machine, met
     * the same way on every copy.
     */
    public static final long FAILS = Long.MIN_VALUE;

    /** The command that adds {@code value}. */
    public static byte[] command(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }

    /** The values of a query's answer. */
    public static List<Long> values(byte[] answer) {
        ByteBuffer in = ByteBuffer.wrap(answer);
        List<Long> out = new ArrayList<>();
        while (in.remaining() >= 8) {
            out.add(in.getLong());
        }
        return out;
    }

    @Override
    public byte[] apply(long index, long time, byte[] command) {
        if (index <= this.index) {
            oracle.violation("index " + index + " applied after " + this.index);
        }
        if (time < this.time) {
            oracle.violation("time " + time + " at index " + index + " before " + this.time);
        }
        this.index = index;
        this.time = time;
        long value = ByteBuffer.wrap(command).getLong();
        values.add(value);
        if (value == FAILS) {
            throw new IllegalStateException("fails after a change");
        }
        hash = hash * 31 + value * 1_000_003 + index;
        oracle.applied(index, hash);
        return ByteBuffer.allocate(8).putLong(values.size()).array();
    }

    @Override
    public void check(byte[] command) {
        if (!oracle.unchecked && command.length != 8) {
            throw new IllegalArgumentException("Not a command: " + command.length + " bytes");
        }
    }

    @Override
    public byte[] query(byte[] query) {
        ByteBuffer out = ByteBuffer.allocate(8 * values.size());
        values.forEach(out::putLong);
        return out.array();
    }

    @Override
    public Supplier<byte[]> captureSnapshot() {
        long capturedIndex = index;
        long capturedTime = time;
        long capturedHash = hash;
        List<Long> captured = List.copyOf(values);
        return () -> {
            ByteBuffer out = ByteBuffer.allocate(8 * 4 + 8 * captured.size());
            out.putLong(capturedIndex)
                    .putLong(capturedTime)
                    .putLong(capturedHash)
                    .putLong(captured.size());
            captured.forEach(out::putLong);
            return out.array();
        };
    }

    @Override
    public void restore(byte[] snapshot) {
        ByteBuffer in = ByteBuffer.wrap(snapshot);
        values.clear();
        if (!in.hasRemaining()) {
            index = 0;
            time = 0;
            hash = 17;
            return;
        }
        index = in.getLong();
        time = in.getLong();
        hash = in.getLong();
        long n = in.getLong();
        for (long i = 0; i < n; i++) {
            values.add(in.getLong());
        }
        oracle.applied(index, hash);
    }
}
