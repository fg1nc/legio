package io.fginc.legio.internal.data;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.data.DataMessages.PageStart;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Messages of the operations on the entries that match a predicate (ids 120–121); see {@link MatchingEntries}. */
public final class MatchMessages {

    private MatchMessages() {}

    /**
     * Runs {@code operation} on the entries {@code selection} chooses in the partitions of {@code starts}
     * the receiver is primary for, each from its start on; answered by a {@link MatchResponse}.
     * {@code issuedAt} dates the request when it leaves. {@code level} is {@code null} for the default policy.
     */
    public record MatchRequest(
            Consistency level,
            long issuedAt,
            String map,
            byte[] selection,
            MapOperation operation,
            List<PageStart> starts)
            implements Message {
        public static final MessageType<MatchRequest> TYPE = new MessageType<>(120, MatchRequest.class, in -> {
            String level = in.readBoolean() ? in.readUTF() : null;
            return new MatchRequest(
                    level == null ? null : Consistency.valueOf(level),
                    in.readLong(),
                    in.readUTF(),
                    Wire.readBytes(in),
                    MapOperation.read(in.readByte(), in),
                    readStarts(in));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(level != null);
            if (level != null) out.writeUTF(level.name());
            out.writeLong(issuedAt);
            out.writeUTF(map);
            Wire.writeBytes(out, selection);
            out.writeByte(operation.code());
            operation.writeArguments(out);
            writeStarts(out, starts);
        }
    }

    /**
     * What a member did with a {@link MatchRequest}. Every entry it does not account for here was left
     * alone, and is found again from {@code retry}.
     *
     * @param progress whether it handled an entry or ended a partition
     * @param ran      entries the operation ran on
     * @param results  what the operation returned, for the entries where it returned something
     * @param failed   entries left unchanged because the predicate or the processor threw
     * @param errors   the first exceptions, serialized
     * @param retry    partitions to go on with, each after the last entry handled here
     * @param refusal  why the member stopped for good, {@code null} when it did not
     * @param applied  with a refusal: whether the entry refused may have been changed all the same
     */
    public record MatchResponse(
            boolean progress,
            long ran,
            List<Maps.KeyValue> results,
            long failed,
            List<byte[]> errors,
            List<PageStart> retry,
            String refusal,
            boolean applied)
            implements Message {
        public static final MessageType<MatchResponse> TYPE = new MessageType<>(121, MatchResponse.class, in -> {
            boolean progress = in.readBoolean();
            long ran = in.readLong();
            int n = BoundedInput.count(in, 8);
            List<Maps.KeyValue> results = new ArrayList<>(n);
            for (int i = 0; i < n; i++) results.add(new Maps.KeyValue(Wire.readBytes(in), Wire.readBytes(in)));
            long failed = in.readLong();
            int e = BoundedInput.count(in, 4);
            List<byte[]> errors = new ArrayList<>(e);
            for (int i = 0; i < e; i++) errors.add(Wire.readBytes(in));
            List<PageStart> retry = readStarts(in);
            byte[] refusal = Wire.readBytes(in);
            return new MatchResponse(
                    progress,
                    ran,
                    results,
                    failed,
                    errors,
                    retry,
                    refusal == null ? null : new String(refusal, java.nio.charset.StandardCharsets.UTF_8),
                    in.readBoolean());
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(progress);
            out.writeLong(ran);
            out.writeInt(results.size());
            for (Maps.KeyValue r : results) {
                Wire.writeBytes(out, r.key());
                Wire.writeBytes(out, r.value());
            }
            out.writeLong(failed);
            out.writeInt(errors.size());
            for (byte[] error : errors) Wire.writeBytes(out, error);
            writeStarts(out, retry);
            Wire.writeBytes(out, refusal == null ? null : refusal.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            out.writeBoolean(applied);
        }
    }

    private static void writeStarts(DataOutput out, List<PageStart> starts) throws IOException {
        out.writeInt(starts.size());
        for (PageStart s : starts) {
            out.writeInt(s.partition());
            Wire.writeBytes(out, s.after());
        }
    }

    private static List<PageStart> readStarts(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 8);
        List<PageStart> starts = new ArrayList<>(n);
        for (int i = 0; i < n; i++) starts.add(new PageStart(in.readInt(), Wire.readBytes(in)));
        return starts;
    }
}
