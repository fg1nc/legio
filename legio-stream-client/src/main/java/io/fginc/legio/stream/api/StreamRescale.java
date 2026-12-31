package io.fginc.legio.stream.api;

import static io.fginc.legio.spi.BoundedInput.count;
import static io.fginc.legio.stream.api.StreamSubtask.readNullable;
import static io.fginc.legio.stream.api.StreamSubtask.writeNullable;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.stream.api.StreamSubtask.ByteKey;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Redistributes a complete operator's version 2 checkpoints to one new subtask.
 * Keys and values stay in the serializer's wire format. Decode only the framing and
 * the keys used by the shuffle. A savepoint starts a new job after the old sink
 * transactions have settled; their handles must never be committed by this job.
 */
final class StreamRescale {
    private static final int VERSION = 2;

    private enum Type {
        SOURCE,
        WINDOW,
        PROCESS
    }

    private final Type type;
    private final int sinks;
    private final int index;
    private final int parallelism;
    private final Set<String> splits = new HashSet<>();
    private final Entries positions = new Entries();
    private final Entries keys = new Entries();
    private final Entries timers = new Entries();
    private long watermark = Long.MAX_VALUE;

    private StreamRescale(Type type, int sinks, int index, int parallelism) {
        this.type = type;
        this.sinks = sinks;
        this.index = index;
        this.parallelism = parallelism;
    }

    /** Snapshots are in the previous deployment's subtask index order. */
    static byte[] restore(StreamPlan plan, int operator, int index, int parallelism, List<byte[]> snapshots)
            throws IOException {
        var operators = plan.operators();
        if (operator < 0 || operator >= operators.size() || index < 0 || index >= parallelism || snapshots.isEmpty()) {
            throw new IOException("Invalid savepoint operator or parallelism");
        }
        var steps = operators.get(operator);
        int sinks = (int)
                steps.stream().filter(StreamPlan.SinkStep.class::isInstance).count();
        Type type = Type.SOURCE;
        if (operator > 0) {
            if (steps.size() < 2) throw new IOException("Missing keyed step");
            type = switch (steps.get(1)) {
                case StreamPlan.WindowStep w -> {
                    if (w.late() != null) sinks++;
                    yield Type.WINDOW;
                }
                case StreamPlan.ProcessStep ignored -> Type.PROCESS;
                default -> throw new IOException("Unexpected keyed step");
            };
        }
        var target = new StreamRescale(type, sinks, index, parallelism);
        for (int old = 0; old < snapshots.size(); old++) {
            target.read(snapshots.get(old), old, snapshots.size());
        }
        return target.encode();
    }

    static void validateSplits(StreamPlan plan, List<StreamRuntime.Split> listed) throws IOException {
        var saved = StreamSavepoint.fromBytes(plan.seed());
        var steps = plan.operators().getFirst();
        int sinks = (int)
                steps.stream().filter(StreamPlan.SinkStep.class::isInstance).count();
        var target = new StreamRescale(Type.SOURCE, sinks, 0, 1);
        for (byte[] state : saved.snapshots(0)) target.read(state, 0, 1);
        for (var split : listed) target.splits.remove(split.id());
        if (!target.splits.isEmpty()) throw new IOException("Missing saved source splits: " + target.splits.size());
    }

    private void read(byte[] snapshot, int old, int previous) throws IOException {
        if (snapshot == null) throw new IOException("Missing subtask snapshot");
        try (var in = new BoundedInput(snapshot)) {
            if (in.readInt() != VERSION) throw new IOException("Unknown stream snapshot version");
            int readers = count(in, 15);
            if (type != Type.SOURCE && readers != 0) throw new IOException("Readers on a keyed operator");
            // Assignment is determined at deployment. StreamSubtask opens only its assigned ids.
            for (int i = 0; i < readers; i++) {
                int start = in.remaining();
                if (!splits.add(in.readUTF())) throw new IOException("Duplicate split in savepoint");
                flag(in);
                skipBytes(in, true);
                in.readLong();
                positions.copy(snapshot, start, in.remaining());
            }
            if (count(in, 4) != sinks) throw new IOException("Savepoint sink count changed");
            for (int i = 0; i < sinks; i++) {
                int prepared = count(in, 12);
                for (int j = 0; j < prepared; j++) {
                    in.readLong();
                    skipBytes(in, true);
                }
            }
            byte[] state = readNullable(in);
            if ((state == null) != (type == Type.SOURCE) || in.remaining() != 0) {
                throw new IOException("Invalid operator snapshot");
            }
            if (state != null) readKeys(state, old, previous);
        }
    }

    private void readKeys(byte[] state, int old, int previous) throws IOException {
        try (var in = new BoundedInput(state)) {
            if (type == Type.WINDOW) {
                // A faster previous subtask must not expire a slower one's open sessions.
                long reached = in.readLong();
                if (previous != parallelism || old == index) watermark = Math.min(watermark, reached);
            }
            int n = count(in, 8);
            Set<ByteKey> seen = new HashSet<>();
            for (int i = 0; i < n; i++) {
                int start = in.remaining();
                ByteKey key = key(in);
                if (route(key.bytes(), previous) != old || !seen.add(key)) {
                    throw new IOException("Misplaced or duplicate key in savepoint");
                }
                if (type == Type.WINDOW) windows(in);
                else values(in);
                if (route(key.bytes(), parallelism) == index) keys.copy(state, start, in.remaining());
            }
            if (type == Type.PROCESS) {
                int size = count(in, 12);
                for (int i = 0; i < size; i++) {
                    int start = in.remaining();
                    in.readLong();
                    var key = key(in);
                    if (!seen.contains(key)) throw new IOException("Timer without key in savepoint");
                    if (route(key.bytes(), parallelism) == index) timers.copy(state, start, in.remaining());
                }
            }
            if (in.remaining() != 0) throw new IOException("Trailing keyed state");
        }
    }

    private static void windows(BoundedInput in) throws IOException {
        int n = count(in, 21);
        if (n == 0) throw new IOException("Empty window list");
        long last = Long.MIN_VALUE;
        for (int i = 0; i < n; i++) {
            long start = in.readLong();
            long end = in.readLong();
            if ((i > 0 && start <= last) || end <= start) throw new IOException("Invalid window bounds");
            last = start;
            flag(in);
            skipBytes(in, true);
        }
    }

    private static void values(BoundedInput in) throws IOException {
        int n = count(in, 6);
        Set<String> names = new HashSet<>();
        for (int i = 0; i < n; i++) {
            if (!names.add(in.readUTF())) throw new IOException("Duplicate value name");
            skipBytes(in, false);
        }
    }

    private static void flag(BoundedInput in) throws IOException {
        if (in.readUnsignedByte() > 1) throw new IOException("Invalid snapshot flag");
    }

    private static ByteKey key(BoundedInput in) throws IOException {
        byte[] bytes = readNullable(in);
        if (bytes == null) throw new IOException("Null key in savepoint");
        return new ByteKey(bytes);
    }

    private static void skipBytes(BoundedInput in, boolean nullable) throws IOException {
        int length = in.readInt();
        if (nullable && length == -1) return;
        in.skipNBytes(BoundedInput.checked(in, length, 1));
    }

    // Same hash as the stream engine's Subtask.route.
    static int route(byte[] key, int parallelism) {
        return StreamRuntime.route(key, parallelism);
    }

    private byte[] encode() throws IOException {
        var snapshot = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(snapshot)) {
            out.writeInt(VERSION);
            positions.write(out);
            out.writeInt(sinks);
            for (int i = 0; i < sinks; i++) out.writeInt(0);
            if (type == Type.SOURCE) {
                writeNullable(out, null);
            } else {
                var state = new ByteArrayOutputStream();
                try (var keyed = new DataOutputStream(state)) {
                    if (type == Type.WINDOW) keyed.writeLong(watermark);
                    keys.write(keyed);
                    if (type == Type.PROCESS) timers.write(keyed);
                }
                out.writeInt(state.size());
                state.writeTo(out);
            }
        }
        return snapshot.toByteArray();
    }

    /** Retains only the selected slices, including their original framing. */
    private static final class Entries {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private int size;

        void copy(byte[] from, int before, int after) {
            bytes.write(from, from.length - before, before - after);
            size++;
        }

        void write(DataOutputStream out) throws IOException {
            out.writeInt(size);
            bytes.writeTo(out);
        }
    }
}
