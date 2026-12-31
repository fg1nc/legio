package io.fginc.legio.stream.api;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;

/// A user-owned copy of one complete checkpoint. Its binary form contains source offsets,
/// operator state and prepared sink metadata. Store it privately. Only load trusted files.
/// A checksum detects accidental damage. Restoring needs the same serialized plan, application
/// state schema and codecs. The original job's transactions must be settled before a new job starts.
public final class StreamSavepoint {
    private static final int MAGIC = 0x4c535001;
    private static final int HASH = 32;
    private final String job;
    private final long checkpoint;
    private final String schema;
    private final byte[] fingerprint;
    private final List<List<byte[]>> operators;

    private StreamSavepoint(
            String job, long checkpoint, String schema, byte[] fingerprint, List<List<byte[]>> operators) {
        this.job = job;
        this.checkpoint = checkpoint;
        this.schema = schema;
        this.fingerprint = fingerprint;
        this.operators = operators;
    }

    static StreamSavepoint from(String job, String schema, StreamEngine.Saved saved, StreamPlan plan) {
        if (schema.isBlank() || schema.length() > 1024)
            throw new IllegalArgumentException("Expected a short state schema id");
        var prior = plan.seed() == null ? null : decode(plan.seed());
        if (prior != null && !prior.schema.equals(schema)) throw new IllegalArgumentException("State schema changed");
        return new StreamSavepoint(
                job,
                saved.checkpoint(),
                schema,
                prior == null ? digest(saved.plan()) : prior.fingerprint,
                saved.operators());
    }

    /// {@return original job identifier}
    public String job() {
        return job;
    }
    /// {@return number of the complete checkpoint copied from that job}
    public long checkpoint() {
        return checkpoint;
    }
    /// {@return application-defined state schema identifier}
    public String schema() {
        return schema;
    }

    List<byte[]> snapshots(int operator) {
        return operators.get(operator);
    }

    private static byte[] digest(byte[] plan) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(plan);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    StreamPlan apply(StreamPlan plan, String expected) {
        if (!schema.equals(expected) || !Arrays.equals(fingerprint, digest(JavaStreamRuntime.encode(plan))))
            throw new IllegalArgumentException("Incompatible stream plan or state schema");
        if (plan.operators().size() != operators.size())
            throw new IllegalArgumentException("Incompatible operator count");
        for (var step : plan.steps()) {
            if ((step instanceof StreamPlan.SinkStep sink && !sink.sink().supportsSavepointReplay())
                    || (step instanceof StreamPlan.WindowStep window
                            && window.late() != null
                            && !window.late().supportsSavepointReplay())) {
                throw new IllegalArgumentException("Destination does not support savepoint replay");
            }
        }
        return new StreamPlan(plan.source(), plan.watermarks(), plan.steps(), toBytes());
    }

    /// {@return a fresh copy for independent storage outside the cluster}
    public byte[] toBytes() {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.writeInt(MAGIC);
            out.writeUTF(job);
            out.writeLong(checkpoint);
            out.writeUTF(schema);
            out.write(fingerprint);
            out.writeInt(operators.size());
            for (var states : operators) {
                out.writeInt(states.size());
                for (byte[] state : states) {
                    out.writeInt(state.length);
                    out.write(state);
                }
            }
            var checksum = new CRC32C();
            checksum.update(buffer.toByteArray());
            out.writeInt((int) checksum.getValue());
            return buffer.toByteArray();
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
    }

    /// Reads an archived savepoint without loading application classes.
    /// @param bytes complete trusted file written by [#toBytes()]
    /// @return the decoded savepoint
    /// @throws IOException for damaged, incomplete or unsupported data
    public static StreamSavepoint fromBytes(byte[] bytes) throws IOException {
        Objects.requireNonNull(bytes);
        if (bytes.length < 8) throw new IOException("Incomplete savepoint");
        int length = bytes.length - Integer.BYTES;
        var checksum = new CRC32C();
        checksum.update(bytes, 0, length);
        if ((int) checksum.getValue() != ByteBuffer.wrap(bytes, length, 4).getInt())
            throw new IOException("Damaged savepoint");
        try (var in = new BoundedInput(bytes, 0, length)) {
            if (in.readInt() != MAGIC) throw new IOException("Unknown savepoint version");
            String job = in.readUTF();
            long checkpoint = in.readLong();
            String schema = in.readUTF();
            if (job.isBlank() || checkpoint <= 0 || schema.isBlank() || schema.length() > 1024)
                throw new IOException("Invalid savepoint metadata");
            byte[] fingerprint = new byte[HASH];
            in.readFully(fingerprint);
            int size = BoundedInput.count(in, 4);
            var operators = new ArrayList<List<byte[]>>();
            for (int i = 0; i < size; i++) {
                int count = BoundedInput.count(in, 4);
                if (count == 0) throw new IOException("Missing operator state");
                var states = new ArrayList<byte[]>();
                for (int j = 0; j < count; j++) {
                    int n = BoundedInput.count(in, 1);
                    if (n == 0) throw new IOException("Empty subtask state");
                    states.add(in.readNBytes(n));
                }
                operators.add(List.copyOf(states));
            }
            if (in.remaining() != 0 || operators.isEmpty()) throw new IOException("Invalid savepoint contents");
            return new StreamSavepoint(job, checkpoint, schema, fingerprint, List.copyOf(operators));
        }
    }

    static StreamSavepoint decode(byte[] saved) {
        try {
            return fromBytes(saved);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Cannot read savepoint", invalid);
        }
    }
}
