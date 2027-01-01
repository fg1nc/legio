package io.fginc.legio.internal.data;

import io.fginc.legio.MapStats;
import io.fginc.legio.MapSummary;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.partition.CopyStatus;
import io.fginc.legio.internal.partition.EventMark;
import io.fginc.legio.internal.partition.PartitionService.BackupVerdict;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Messages of the map service (ids 50–69, 74, 75, 84–88, 95 and 96). */
public final class DataMessages {

    private DataMessages() {}

    /**
     * Separate id so older members cannot silently ignore an explicit threshold. The {@link
     * MapRequest} ends the body: a field added to either goes at the end of the request.
     */
    public record ConsistentRequest(Consistency level, long issuedAt, MapRequest request) implements Message {
        public static final MessageType<ConsistentRequest> TYPE = new MessageType<>(
                60,
                ConsistentRequest.class,
                in -> new ConsistentRequest(
                        Consistency.valueOf(in.readUTF()),
                        in.readLong(),
                        MapRequest.TYPE.reader().read(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(level.name());
            out.writeLong(issuedAt);
            request.write(out);
        }
    }

    /** The requested write predates the version already present at the primary. */
    public record Superseded() implements Message {
        public static final MessageType<Superseded> TYPE =
                new MessageType<>(64, Superseded.class, in -> new Superseded());

        @Override
        public void write(DataOutput out) {}
    }

    /**
     * Fewer copies than required took part.
     *
     * @param confirmed copies that did, primary included
     * @param applied   whether the primary applied the write (its missing copies follow later)
     * @param refusal   why a copy refused the write for good (no room), empty when it may pass later
     */
    public record Unavailable(int required, int confirmed, boolean applied, String refusal) implements Message {
        public Unavailable {
            refusal = Wire.refusal(refusal);
        }

        public static final MessageType<Unavailable> TYPE = new MessageType<>(
                61,
                Unavailable.class,
                in -> new Unavailable(in.readInt(), in.readInt(), in.readBoolean(), in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(required);
            out.writeInt(confirmed);
            out.writeBoolean(applied);
            out.writeUTF(refusal);
        }
    }

    /**
     * The primary could not keep the write (its block store is full, its disk failed): final, the
     * caller does not retry elsewhere. Sent only to a caller whose {@link MapRequest#readsRefused}
     * says it knows this message.
     */
    public record Refused(String reason) implements Message {
        public Refused {
            reason = Wire.refusal(reason);
        }

        public static final MessageType<Refused> TYPE =
                new MessageType<>(68, Refused.class, in -> new Refused(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(reason);
        }
    }

    /** Returns the stored bytes, including removal markers, without a user-visible read. */
    public record Probe(int partition, long epoch, String map, byte[] key) implements Message {
        public static final MessageType<Probe> TYPE = new MessageType<>(
                62, Probe.class, in -> new Probe(in.readInt(), in.readLong(), in.readUTF(), Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeUTF(map);
            Wire.writeBytes(out, key);
        }
    }

    public record Copy(BackupVerdict verdict, Versioned value) implements Message {
        public static final MessageType<Copy> TYPE = new MessageType<>(
                63,
                Copy.class,
                in -> new Copy(
                        BackupVerdict.values()[in.readByte()], in.readBoolean() ? Wire.readVersioned(in) : null));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeByte(verdict.ordinal());
            out.writeBoolean(value != null);
            if (value != null) Wire.writeVersioned(out, value);
        }
    }

    /**
     * The member that sends a write without a level, and its process: a member that restarts under
     * the same identity starts a new generation. Its hybrid clock never gives two attempts the same
     * time, so the time an attempt left names it ({@link WriteReceipts}).
     */
    public record Writer(String uuid, long generation) {
        static Writer read(DataInput in) throws IOException {
            return new Writer(in.readUTF(), in.readLong());
        }

        void write(DataOutput out) throws IOException {
            out.writeUTF(uuid);
            out.writeLong(generation);
        }

        static Writer readOptional(DataInput in) throws IOException {
            return in.readBoolean() ? read(in) : null;
        }

        static void writeOptional(DataOutput out, Writer writer) throws IOException {
            out.writeBoolean(writer != null);
            if (writer != null) writer.write(out);
        }
    }

    /**
     * A write without a level as its primary applied it, copied to the backups with the write: who
     * sent it, when the attempt that first carried it left, whether it names its key (a batch: the
     * key of the {@link Backup}) and the flag the primary answered.
     */
    public record WriteReceipt(Writer writer, long sentAt, boolean keyed, boolean flag) {
        static WriteReceipt read(DataInput in) throws IOException {
            return new WriteReceipt(Writer.read(in), in.readLong(), in.readBoolean(), in.readBoolean());
        }

        void write(DataOutput out) throws IOException {
            writer.write(out);
            out.writeLong(sentAt);
            out.writeBoolean(keyed);
            out.writeBoolean(flag);
        }
    }

    /**
     * A single-key operation sent to the key's primary.
     *
     * @param readsRefused the caller reads a {@link Refused} answer; false from a member of a
     *                     generation that predates it, which gets a {@link
     *                     io.fginc.legio.internal.net.Failure} saying the same
     * @param sentAt       hybrid time this attempt left its caller; {@link Long#MAX_VALUE} for a read,
     *                     or from a caller that predates the field
     * @param resentSince  hybrid time the attempt whose answer was lost left, when this one sends
     *                     the same write again; {@link Long#MAX_VALUE} otherwise
     * @param writer       who sends a write without a level that can be sent again ({@link
     *                     MapOperation#repeatable}), so that its primary records it; {@code null}
     *                     otherwise
     */
    public record MapRequest(
            String map,
            byte[] key,
            MapOperation operation,
            boolean readsRefused,
            long sentAt,
            long resentSince,
            Writer writer)
            implements Message {
        public static final MessageType<MapRequest> TYPE = new MessageType<>(50, MapRequest.class, in -> {
            String map = in.readUTF();
            byte[] key = Wire.readBytes(in);
            MapOperation operation = MapOperation.read(in.readByte(), in);
            boolean readsRefused = in.readBoolean();
            long sentAt = in.readLong();
            long resentSince = in.readLong();
            return new MapRequest(map, key, operation, readsRefused, sentAt, resentSince, Writer.readOptional(in));
        });

        /** A request that reads every answer, without a date: never refused as late. */
        public MapRequest(String map, byte[] key, MapOperation operation) {
            this(map, key, operation, true, Long.MAX_VALUE, Long.MAX_VALUE, null);
        }

        /** A request without a date: never refused as late. */
        public MapRequest(String map, byte[] key, MapOperation operation, boolean readsRefused) {
            this(map, key, operation, readsRefused, Long.MAX_VALUE, Long.MAX_VALUE, null);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            Wire.writeBytes(out, key);
            out.writeByte(operation.code());
            operation.writeArguments(out);
            out.writeBoolean(readsRefused);
            out.writeLong(sentAt);
            out.writeLong(resentSince);
            Writer.writeOptional(out, writer);
        }
    }

    /**
     * Keys of one partition a batch visits on its primary.
     *
     * @param keys     the serialized keys; {@code null} for every live key of the partition
     * @param values   the value each key is set to, same order as {@code keys}, for a batch of
     *                 {@link MapOperation.Set} whose keys each have their own value ({@code putAll});
     *                 {@code null} when every key runs the batch's operation as it is. Refused with
     *                 any other operation
     * @param liveOnly skip keys found absent (or expired) when their turn comes
     */
    public record Slice(int partition, List<byte[]> keys, List<byte[]> values, boolean liveOnly) {

        public Slice {
            if (values != null && (keys == null || keys.size() != values.size())) {
                throw new IllegalArgumentException("One value per key");
            }
        }

        public Slice(int partition, List<byte[]> keys, boolean liveOnly) {
            this(partition, keys, null, liveOnly);
        }

        /** The first {@code count} keys, with their values. */
        Slice head(int count) {
            return new Slice(
                    partition,
                    List.copyOf(keys.subList(0, count)),
                    values == null ? null : List.copyOf(values.subList(0, count)),
                    liveOnly);
        }

        /** The keys from {@code from} on, with their values. */
        Slice from(int from) {
            return new Slice(
                    partition,
                    List.copyOf(keys.subList(from, keys.size())),
                    values == null ? null : List.copyOf(values.subList(from, values.size())),
                    liveOnly);
        }

        static void write(DataOutput out, List<Slice> slices) throws IOException {
            out.writeInt(slices.size());
            for (Slice s : slices) {
                out.writeInt(s.partition);
                out.writeBoolean(s.liveOnly);
                out.writeInt(s.keys == null ? -1 : s.keys.size());
                if (s.keys != null) {
                    for (byte[] key : s.keys) Wire.writeBytes(out, key);
                    out.writeBoolean(s.values != null);
                    if (s.values != null) {
                        for (byte[] value : s.values) Wire.writeBytes(out, value);
                    }
                }
            }
        }

        static List<Slice> read(java.io.DataInput in) throws IOException {
            int n = BoundedInput.count(in, 1);
            List<Slice> slices = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int partition = in.readInt();
                boolean liveOnly = in.readBoolean();
                int k = in.readInt(); // -1: every key of the partition
                List<byte[]> keys = null;
                List<byte[]> values = null;
                if (k != -1) {
                    keys = new ArrayList<>(BoundedInput.checked(in, k, 4));
                    for (int j = 0; j < k; j++) keys.add(Wire.readBytes(in));
                    if (in.readBoolean()) {
                        values = new ArrayList<>(BoundedInput.checked(in, k, 4));
                        for (int j = 0; j < k; j++) values.add(Wire.readBytes(in));
                    }
                }
                slices.add(new Slice(partition, keys, values, liveOnly));
            }
            return slices;
        }
    }

    /**
     * One operation run on many keys by the member that is primary for their partitions, answered
     * by a {@link BatchResponse}. {@code level} is {@code null} for the default policy.
     * {@code issuedAt} dates the writes ({@link Long#MAX_VALUE}: no date); {@code resentSince}, for a
     * batch of {@code set} sent again after a lost answer, is when the attempt whose answer was lost
     * left ({@link Long#MAX_VALUE} otherwise), and {@code writer} who sends a batch of {@code set}
     * without a level, as for a single {@code set} ({@link MapRequest}).
     */
    public record BatchRequest(
            Consistency level,
            long issuedAt,
            long resentSince,
            String map,
            MapOperation operation,
            List<Slice> slices,
            Writer writer)
            implements Message {
        public static final MessageType<BatchRequest> TYPE = new MessageType<>(65, BatchRequest.class, in -> {
            String level = in.readBoolean() ? in.readUTF() : null;
            long issuedAt = in.readLong();
            long resentSince = in.readLong();
            String map = in.readUTF();
            MapOperation operation = MapOperation.read(in.readByte(), in);
            return new BatchRequest(
                    level == null ? null : Consistency.valueOf(level),
                    issuedAt,
                    resentSince,
                    map,
                    operation,
                    Slice.read(in),
                    Writer.readOptional(in));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(level != null);
            if (level != null) out.writeUTF(level.name());
            out.writeLong(issuedAt);
            out.writeLong(resentSince);
            out.writeUTF(map);
            out.writeByte(operation.code());
            operation.writeArguments(out);
            Slice.write(out, slices);
            Writer.writeOptional(out, writer);
        }
    }

    /**
     * What a member did with a {@link BatchRequest}: the result of each key it ran, and the keys
     * left to run on another primary ({@code retry}: partitions it does not serve, or the rest of a
     * partition it lost on the way).
     */
    public record BatchResponse(List<KeyOutcome> outcomes, List<Slice> retry) implements Message {
        public static final MessageType<BatchResponse> TYPE = new MessageType<>(69, BatchResponse.class, in -> {
            int n = BoundedInput.count(in, 1);
            List<KeyOutcome> outcomes = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                outcomes.add(new KeyOutcome(
                        Wire.readBytes(in), KeyOutcome.Status.values()[in.readByte()], Wire.readBytes(in)));
            }
            return new BatchResponse(outcomes, Slice.read(in));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(outcomes.size());
            for (KeyOutcome o : outcomes) {
                Wire.writeBytes(out, o.key());
                out.writeByte(o.status().ordinal());
                Wire.writeBytes(out, o.value());
            }
            Slice.write(out, retry);
        }
    }

    /** The result of one key of a batch. */
    public record KeyOutcome(byte[] key, Status status, byte[] value) {
        public enum Status {
            /** Ran; flag false. */
            FALSE,
            /** Ran; flag true. */
            TRUE,
            /** Too few copies for the requested level; may be partially applied. */
            UNAVAILABLE,
            /** A newer version superseded this write. */
            SUPERSEDED
        }
    }

    /**
     * {@code primary} false: the receiver does not own the key's partition, ask again later.
     * {@code epoch}: the epoch of the primary's event stream when it served the operation (a near
     * cache ignores an answer older than the stream it follows); absent, 0, from the previous
     * generation. A GET hit appends the remaining lifetime in milliseconds. An older response
     * has no known lifetime and its value is not cached.
     */
    public record MapResponse(boolean primary, byte[] value, boolean flag, long epoch, long cacheMillis)
            implements Message {
        public static final MessageType<MapResponse> TYPE = new MessageType<>(
                51,
                MapResponse.class,
                in -> new MapResponse(
                        in.readBoolean(),
                        Wire.readBytes(in),
                        in.readBoolean(),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readLong, 0L)));

        static final MapResponse NOT_PRIMARY = new MapResponse(false, null, false);

        /** An answer without the primary's epoch. */
        MapResponse(boolean primary, byte[] value, boolean flag) {
            this(primary, value, flag, 0, 0);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(primary);
            Wire.writeBytes(out, value);
            out.writeBoolean(flag);
            out.writeLong(epoch);
            if (cacheMillis != 0) out.writeLong(cacheMillis);
        }
    }

    /**
     * A write the primary copies to a backup, stamped with the primary's epoch of the partition and
     * the places of the event it gave out for the write ({@link EventStamp#NONE} for a repair), and the
     * receipt of the write the backup records ({@link WriteReceipts}; {@code null} for none);
     * answered by a {@link BackupAck}.
     */
    public record Backup(
            String map, int partition, long epoch, byte[] key, Versioned value, EventStamp event, WriteReceipt receipt)
            implements Message {
        public static final MessageType<Backup> TYPE = new MessageType<>(
                52,
                Backup.class,
                in -> new Backup(
                        in.readUTF(),
                        in.readInt(),
                        in.readLong(),
                        Wire.readBytes(in),
                        Wire.readVersioned(in),
                        EventStamp.of(EventMark.read(in)),
                        in.readBoolean() ? WriteReceipt.read(in) : null,
                        Wire.appended(in, EventStamp::readFiltered, List.of())));

        private Backup(
                String map,
                int partition,
                long epoch,
                byte[] key,
                Versioned value,
                EventStamp event,
                WriteReceipt receipt,
                List<EventStamp.Place> filtered) {
            this(map, partition, epoch, key, value, event.with(filtered), receipt);
        }

        /** A copy without event nor receipt: a repair, a hint. */
        public Backup(String map, int partition, long epoch, byte[] key, Versioned value) {
            this(map, partition, epoch, key, value, EventStamp.NONE, null);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            out.writeInt(partition);
            out.writeLong(epoch);
            Wire.writeBytes(out, key);
            Wire.writeVersioned(out, value);
            event.mark().write(out);
            out.writeBoolean(receipt != null);
            if (receipt != null) receipt.write(out);
            event.writeFiltered(out);
        }
    }

    /**
     * Writes of one map in one partition that the primary copies to a backup together: the backup
     * makes them durable at once, then answers for all of them, by a {@link BackupAck}, or by a {@link
     * io.fginc.legio.internal.net.Failure} when it could not keep one of them.
     */
    public record Backups(String map, int partition, long epoch, List<Write> writes) implements Message {

        /** One write of the group; the fields of {@link Backup}. */
        public record Write(byte[] key, Versioned value, EventStamp event, WriteReceipt receipt) {}

        public static final MessageType<Backups> TYPE = new MessageType<>(84, Backups.class, in -> {
            String map = in.readUTF();
            int partition = in.readInt();
            long epoch = in.readLong();
            int n = BoundedInput.count(in, 1);
            List<Write> writes = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                byte[] key = Wire.readBytes(in);
                Versioned value = Wire.readVersioned(in);
                EventStamp event = EventStamp.of(EventMark.read(in)).with(EventStamp.readFiltered(in));
                writes.add(new Write(key, value, event, in.readBoolean() ? WriteReceipt.read(in) : null));
            }
            return new Backups(map, partition, epoch, writes);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeInt(writes.size());
            for (Write w : writes) {
                Wire.writeBytes(out, w.key);
                Wire.writeVersioned(out, w.value);
                w.event.mark().write(out);
                w.event.writeFiltered(out);
                out.writeBoolean(w.receipt != null);
                if (w.receipt != null) w.receipt.write(out);
            }
        }
    }

    /** What a backup did with a {@link Backup} or a {@link Backups}, and the highest epoch it knows for the partition. */
    public record BackupAck(BackupVerdict verdict, long epoch) implements Message {
        public static final MessageType<BackupAck> TYPE = new MessageType<>(
                59, BackupAck.class, in -> new BackupAck(BackupVerdict.values()[in.readByte()], in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeByte(verdict.ordinal());
            out.writeLong(epoch);
        }
    }

    /**
     * Asks a member to count the entries of the partitions it is primary for, or to clear every
     * partition it holds. The entries themselves are listed partition by partition, as a query
     * without a predicate ({@link QueryMessages.QueryRequest}), or page by page ({@link PageRequest}),
     * so that no answer grows with the map.
     */
    public record Scan(Kind kind, String map) implements Message {
        public enum Kind {
            SIZE,
            CLEAR
        }

        public static final MessageType<Scan> TYPE =
                new MessageType<>(53, Scan.class, in -> new Scan(Kind.values()[in.readByte()], in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeByte(kind.ordinal());
            out.writeUTF(map);
        }
    }

    /** What a member counted for a {@link Scan}. */
    public record ScanResult(long count) implements Message {
        public static final MessageType<ScanResult> TYPE =
                new MessageType<>(54, ScanResult.class, in -> new ScanResult(in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(count);
        }
    }

    /**
     * Asks a member to destroy an object in the partitions it is primary for among {@code partitions}.
     *
     * @param call       the same for every request of one call: a repeated one destroys nothing more
     * @param object     names the object in a map that holds many, empty for the whole map
     * @param partitions none to only learn whether the member would do it
     */
    public record Destroy(String call, String map, byte[] object, BitSet partitions) implements Message {
        public static final MessageType<Destroy> TYPE = new MessageType<>(
                97,
                Destroy.class,
                in -> new Destroy(in.readUTF(), in.readUTF(), Wire.readBytes(in), BitSet.valueOf(Wire.readBytes(in))));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(call);
            out.writeUTF(map);
            Wire.writeBytes(out, object);
            Wire.writeBytes(out, partitions.toByteArray());
        }
    }

    /**
     * Answers a {@link Destroy}.
     *
     * @param partitions where the object is destroyed, on every copy
     * @param existed    whether one of them held a live entry of it
     */
    public record Destroyed(BitSet partitions, boolean existed) implements Message {
        public static final MessageType<Destroyed> TYPE = new MessageType<>(
                98, Destroyed.class, in -> new Destroyed(BitSet.valueOf(Wire.readBytes(in)), in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            Wire.writeBytes(out, partitions.toByteArray());
            out.writeBoolean(existed);
        }
    }

    /**
     * Asks a member which objects a reserved map holds in the partitions it serves, in the order of their bytes.
     *
     * @param object only this one, {@code null} for all
     * @param after  the last one already listed, {@code null} at the start
     */
    public record ObjectQuery(String map, byte[] object, byte[] after) implements Message {
        public static final MessageType<ObjectQuery> TYPE = new MessageType<>(
                103,
                ObjectQuery.class,
                in -> new ObjectQuery(
                        in.readUTF(),
                        in.readBoolean() ? Wire.readBytes(in) : null,
                        in.readBoolean() ? Wire.readBytes(in) : null));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            out.writeBoolean(object != null);
            if (object != null) Wire.writeBytes(out, object);
            out.writeBoolean(after != null);
            if (after != null) Wire.writeBytes(out, after);
        }
    }

    /**
     * Answers an {@link ObjectQuery}.
     *
     * @param partitions those counted
     * @param more       whether other objects follow the last one
     */
    public record ObjectList(BitSet partitions, boolean more, List<Maps.ObjectCount> objects) implements Message {
        public static final MessageType<ObjectList> TYPE = new MessageType<>(104, ObjectList.class, in -> {
            BitSet partitions = BitSet.valueOf(Wire.readBytes(in));
            boolean more = in.readBoolean();
            int n = BoundedInput.count(in, Integer.BYTES + 2 * Long.BYTES);
            List<Maps.ObjectCount> objects = new ArrayList<>(n);
            for (int i = 0; i < n; i++)
                objects.add(new Maps.ObjectCount(Wire.readBytes(in), in.readLong(), in.readLong()));
            if (more && objects.isEmpty()) throw new IOException("Malformed message: nothing to go on from");
            return new ObjectList(partitions, more, objects);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            Wire.writeBytes(out, partitions.toByteArray());
            out.writeBoolean(more);
            out.writeInt(objects.size());
            for (Maps.ObjectCount o : objects) {
                Wire.writeBytes(out, o.object());
                out.writeLong(o.entries());
                out.writeLong(o.bytes());
            }
        }
    }

    /**
     * Where a page of a map starts in one partition: after the key {@code after} in the order of
     * key bytes, or at its first key when {@code after} is {@code null}.
     */
    public record PageStart(int partition, byte[] after) {}

    /**
     * Asks a member for the next live entries of {@code map} in the partitions it is primary for
     * among {@code starts}, visited in their order, at most {@code limit} entries in all; answered by
     * a {@link PageResponse}.
     */
    public record PageRequest(String map, int limit, List<PageStart> starts) implements Message {
        public static final MessageType<PageRequest> TYPE = new MessageType<>(85, PageRequest.class, in -> {
            String map = in.readUTF();
            int limit = in.readInt();
            int n = BoundedInput.count(in, 5);
            List<PageStart> starts = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int partition = in.readInt();
                starts.add(new PageStart(partition, in.readBoolean() ? Wire.readBytes(in) : null));
            }
            return new PageRequest(map, limit, starts);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            out.writeInt(limit);
            out.writeInt(starts.size());
            for (PageStart s : starts) {
                out.writeInt(s.partition());
                out.writeBoolean(s.after() != null);
                if (s.after() != null) Wire.writeBytes(out, s.after());
            }
        }
    }

    /**
     * The entries of one partition a {@link PageRequest} read, in the order of their key bytes.
     *
     * @param served   whether the member serves the partition; when false, nothing was read
     * @param complete whether these are all the partition's entries after the start
     */
    public record PartitionPage(
            int partition, boolean served, boolean complete, List<byte[]> keys, List<byte[]> values) {}

    /**
     * What a member read for a {@link PageRequest}: one {@link PartitionPage} per partition it
     * visited, in the request's order. It stops once it has {@code limit} entries: the partitions
     * after are missing.
     */
    public record PageResponse(List<PartitionPage> partitions) implements Message {
        public static final MessageType<PageResponse> TYPE = new MessageType<>(86, PageResponse.class, in -> {
            int n = BoundedInput.count(in, 6);
            List<PartitionPage> pages = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int partition = in.readInt();
                boolean served = in.readBoolean();
                boolean complete = in.readBoolean();
                int k = BoundedInput.count(in, 8);
                List<byte[]> keys = new ArrayList<>(k);
                List<byte[]> values = new ArrayList<>(k);
                for (int j = 0; j < k; j++) {
                    keys.add(Wire.readBytes(in));
                    values.add(Wire.readBytes(in));
                }
                pages.add(new PartitionPage(partition, served, complete, keys, values));
            }
            return new PageResponse(pages);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partitions.size());
            for (PartitionPage p : partitions) {
                out.writeInt(p.partition());
                out.writeBoolean(p.served());
                out.writeBoolean(p.complete());
                out.writeInt(p.keys().size());
                for (int j = 0; j < p.keys().size(); j++) {
                    Wire.writeBytes(out, p.keys().get(j));
                    Wire.writeBytes(out, p.values().get(j));
                }
            }
        }
    }

    /**
     * Asks a partition's primary to queue again, for its map's write-behind store, the current value
     * of keys a former primary stored after the partition moved: the store then ends with the map's
     * value, not with the late batch's.
     */
    public record Requeue(String map, int partition, List<byte[]> keys) implements Message {
        public static final MessageType<Requeue> TYPE = new MessageType<>(78, Requeue.class, in -> {
            String map = in.readUTF();
            int partition = in.readInt();
            int n = BoundedInput.count(in, Integer.BYTES);
            List<byte[]> keys = new ArrayList<>(n);
            for (int i = 0; i < n; i++) keys.add(Wire.readBytes(in));
            return new Requeue(map, partition, keys);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            out.writeInt(partition);
            out.writeInt(keys.size());
            for (byte[] key : keys) Wire.writeBytes(out, key);
        }
    }

    /**
     * Asks the primary of {@code partitions} to write to the external store what is queued for {@code map}
     * there, whatever its write delay; answered by a {@link FlushResponse}.
     */
    public record FlushRequest(String map, List<Unflushed> partitions) implements Message {
        public static final MessageType<FlushRequest> TYPE =
                new MessageType<>(95, FlushRequest.class, in -> new FlushRequest(in.readUTF(), Unflushed.readAll(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            Unflushed.writeAll(out, partitions);
        }
    }

    /**
     * A partition to flush: its writes first queued at {@code until} at the latest, {@link #ALL} for those
     * its primary has when it is asked first.
     */
    public record Unflushed(int partition, long until) {
        static final long ALL = -1;

        private static void writeAll(DataOutput out, List<Unflushed> partitions) throws IOException {
            out.writeInt(partitions.size());
            for (Unflushed p : partitions) {
                out.writeInt(p.partition);
                out.writeLong(p.until);
            }
        }

        private static List<Unflushed> readAll(DataInput in) throws IOException {
            int n = BoundedInput.count(in, Integer.BYTES + Long.BYTES);
            List<Unflushed> partitions = new ArrayList<>(n);
            for (int i = 0; i < n; i++) partitions.add(new Unflushed(in.readInt(), in.readLong()));
            return partitions;
        }
    }

    /**
     * What a member did of a {@link FlushRequest}: the partitions not in {@code left} are flushed.
     *
     * @param left   partitions to ask again, of their primary of the moment
     * @param stored writes this member has given to external stores since it started, to tell a slow store from a
     *               stuck one; 0 when what is left waits for something else
     * @param failed the store refused a write: asking again at once is of no use
     * @param reason why partitions are left, empty when none is or only time ran out
     */
    public record FlushResponse(List<Unflushed> left, long stored, boolean failed, String reason) implements Message {
        public FlushResponse {
            reason = Wire.refusal(reason);
        }

        public static final MessageType<FlushResponse> TYPE = new MessageType<>(
                96,
                FlushResponse.class,
                in -> new FlushResponse(Unflushed.readAll(in), in.readLong(), in.readBoolean(), in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            Unflushed.writeAll(out, left);
            out.writeLong(stored);
            out.writeBoolean(failed);
            out.writeUTF(reason);
        }
    }

    /**
     * Entries the primary dropped without a new write: expired ones (each copy keeps the removal
     * marker of the version) or evicted ones (each copy forgets the key). A copy holding a newer
     * version keeps it; a copy that knows a higher epoch than the sender's ignores the message.
     */
    public record Discard(int partition, long epoch, List<Dropped> entries) implements Message {
        public static final MessageType<Discard> TYPE = new MessageType<>(55, Discard.class, in -> {
            int partition = in.readInt();
            long epoch = in.readLong();
            int n = BoundedInput.count(in, 1);
            List<Dropped> entries = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                entries.add(new Dropped(
                        in.readUTF(),
                        Wire.readBytes(in),
                        in.readLong(),
                        in.readUTF(),
                        in.readBoolean(),
                        EventStamp.NONE));
            }
            List<EventMark> events = Wire.appended(in, Discard::readEvents, List.of());
            if (!events.isEmpty() && events.size() != n) {
                throw new IOException("Discard of " + n + " entries carries " + events.size() + " events");
            }
            for (int i = 0; i < events.size(); i++) {
                List<EventStamp.Place> filtered = Wire.appended(in, EventStamp::readFiltered, List.of());
                entries.set(i, entries.get(i).withEvent(new EventStamp(events.get(i), filtered)));
            }
            return new Discard(partition, epoch, entries);
        });

        /** The entries, then their events in the same order: a field added to the entries goes after them. */
        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(partition);
            out.writeLong(epoch);
            out.writeInt(entries.size());
            for (Dropped d : entries) {
                out.writeUTF(d.map());
                Wire.writeBytes(out, d.key());
                out.writeLong(d.timestamp());
                out.writeUTF(d.writer());
                out.writeBoolean(d.expired());
            }
            out.writeInt(entries.size());
            for (Dropped d : entries) {
                d.event().mark().write(out);
            }
            for (Dropped d : entries) {
                d.event().writeFiltered(out);
            }
        }

        private static List<EventMark> readEvents(DataInput in) throws IOException {
            int n = BoundedInput.count(in, 1);
            List<EventMark> events = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                events.add(EventMark.read(in));
            }
            return events;
        }
    }

    /**
     * One dropped entry: the version that was dropped, and why.
     *
     * @param expired true: expired, the copies keep a removal marker; false: evicted, the copies forget it
     * @param event   the places of the event the primary gave out for it, {@link EventStamp#NONE} for none
     */
    public record Dropped(String map, byte[] key, long timestamp, String writer, boolean expired, EventStamp event) {
        static Dropped of(String map, byte[] key, Versioned version, boolean expired, EventStamp event) {
            return new Dropped(map, key, version.timestamp(), version.writer(), expired, event);
        }

        Dropped withEvent(EventStamp stamp) {
            return new Dropped(map, key, timestamp, writer, expired, stamp);
        }

        Versioned marker() {
            return new Versioned(null, timestamp, writer);
        }
    }

    private static int comparisonSize(DataInput in, int bytes) throws IOException {
        int n = BoundedInput.count(in, bytes);
        if (n > MapSummary.LIMIT) throw new IOException("Too many maps to compare");
        return n;
    }

    /** Bounded diagnostics query, in display order. */
    public record CompareMaps(List<String> names) implements Message {
        public static final MessageType<CompareMaps> TYPE = new MessageType<>(87, CompareMaps.class, in -> {
            int n = comparisonSize(in, 2);
            List<String> names = new ArrayList<>(n);
            for (int i = 0; i < n; i++) names.add(in.readUTF());
            return new CompareMaps(names);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(names.size());
            for (String name : names) out.writeUTF(name);
        }
    }

    /** Fixed-width rows. Do not rely on optional trailing fields across row boundaries. */
    public record MapComparison(List<MapStats> rows) implements Message {
        public static final MessageType<MapComparison> TYPE = new MessageType<>(88, MapComparison.class, in -> {
            int n = comparisonSize(in, 13 * Long.BYTES);
            List<MapStats> rows = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                rows.add(new MapStats(
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong()));
            }
            return new MapComparison(rows);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(rows.size());
            for (MapStats s : rows) new StatsResult(s).write(out);
        }
    }

    /** Asks a member for its local statistics of a map. */
    public record StatsRequest(String map) implements Message {
        public static final MessageType<StatsRequest> TYPE =
                new MessageType<>(56, StatsRequest.class, in -> new StatsRequest(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
        }
    }

    public record StatsResult(MapStats stats) implements Message {
        public static final MessageType<StatsResult> TYPE = new MessageType<>(
                57,
                StatsResult.class,
                in -> new StatsResult(new MapStats(
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readLong, 0L),
                        Wire.appended(in, DataInput::readLong, 0L))));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(stats.entries());
            out.writeLong(stats.backupEntries());
            out.writeLong(stats.memoryBytes());
            out.writeLong(stats.hits());
            out.writeLong(stats.misses());
            out.writeLong(stats.puts());
            out.writeLong(stats.removals());
            out.writeLong(stats.expirations());
            out.writeLong(stats.evictions());
            out.writeLong(stats.processorRuns());
            out.writeLong(stats.events());
            out.writeLong(stats.listeners());
            out.writeLong(stats.pendingStoreWrites());
        }
    }

    /** Asks a member what it stores and the state of its partition copies; answered by a {@link StorageReport}. */
    public record StorageQuery() implements Message {
        public static final MessageType<StorageQuery> TYPE =
                new MessageType<>(66, StorageQuery.class, in -> new StorageQuery());

        @Override
        public void write(DataOutput out) {}
    }

    /** Asks a member how many file blocks it holds in the partitions whose primary is {@code primary}. */
    public record BlockCountsQuery(String primary) implements Message {
        public static final MessageType<BlockCountsQuery> TYPE =
                new MessageType<>(74, BlockCountsQuery.class, in -> new BlockCountsQuery(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(primary);
        }
    }

    /** File blocks held, by partition; one without any is left out. */
    public record BlockCounts(Map<Integer, Integer> blocks) implements Message {
        public static final MessageType<BlockCounts> TYPE = new MessageType<>(75, BlockCounts.class, in -> {
            int n = BoundedInput.count(in, 2 * Integer.BYTES);
            Map<Integer, Integer> blocks = new HashMap<>();
            for (int i = 0; i < n; i++) {
                blocks.put(in.readInt(), in.readInt());
            }
            return new BlockCounts(blocks);
        });

        public BlockCounts {
            blocks = Map.copyOf(blocks);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(blocks.size());
            for (Map.Entry<Integer, Integer> e : blocks.entrySet()) {
                out.writeInt(e.getKey());
                out.writeInt(e.getValue());
            }
        }
    }

    /**
     * What a member stores: by map, the state and epoch of each copy, the native memory of its
     * off-heap maps ({@link MemberInfo.OffHeap#NONE} from a member of the generation before them), and
     * the file blocks without all their copies in the partitions it is primary for ({@link BlockCopies}).
     */
    public record StorageReport(
            List<MapStorage> maps,
            List<CopyStatus> copies,
            MemberInfo.OffHeap offHeap,
            long blocksAtRisk,
            Map<Integer, PartitionInfo.Load> loads)
            implements Message {
        public static final MessageType<StorageReport> TYPE = new MessageType<>(67, StorageReport.class, in -> {
            int n = BoundedInput.count(in, 1);
            List<MapStorage> maps = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                maps.add(new MapStorage(in.readUTF(), in.readLong(), in.readLong(), in.readLong(), in.readLong()));
            }
            int c = BoundedInput.count(in, 1);
            List<CopyStatus> copies = new ArrayList<>(c);
            for (int i = 0; i < c; i++) {
                copies.add(new CopyStatus(in.readInt(), ReplicaState.values()[in.readByte()], in.readLong()));
            }
            MemberInfo.OffHeap offHeap = Wire.appended(
                    in, i -> new MemberInfo.OffHeap(i.readLong(), i.readLong(), i.readLong()), MemberInfo.OffHeap.NONE);
            long blocks = Wire.appended(in, DataInput::readLong, 0L);
            return new StorageReport(
                    maps, copies, offHeap, blocks, Wire.appended(in, StorageReport::readLoads, Map.of()));
        });

        // Appended to the existing reply. An older primary has no observations, never zero load.
        private static Map<Integer, PartitionInfo.Load> readLoads(DataInput in) throws IOException {
            int n = BoundedInput.count(in, Integer.BYTES + 2 * Long.BYTES);
            Map<Integer, PartitionInfo.Load> loads = new HashMap<>();
            for (int i = 0; i < n; i++) {
                int partition = in.readInt();
                long bytes = in.readLong(), operations = in.readLong();
                if (partition < 0 || bytes < 0 || operations < 0 || loads.containsKey(partition)) {
                    throw new IOException("Malformed primary counters");
                }
                loads.put(partition, new PartitionInfo.Load(bytes, operations));
            }
            return loads;
        }

        public StorageReport(
                List<MapStorage> maps, List<CopyStatus> copies, MemberInfo.OffHeap offHeap, long blocksAtRisk) {
            this(maps, copies, offHeap, blocksAtRisk, Map.of());
        }

        public StorageReport {
            loads = Map.copyOf(loads);
            maps = List.copyOf(maps);
            copies = List.copyOf(copies);
            Objects.requireNonNull(offHeap, "offHeap");
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(maps.size());
            for (MapStorage m : maps) {
                out.writeUTF(m.map());
                out.writeLong(m.entries());
                out.writeLong(m.bytes());
                out.writeLong(m.backupEntries());
                out.writeLong(m.backupBytes());
            }
            out.writeInt(copies.size());
            for (CopyStatus copy : copies) {
                out.writeInt(copy.partition());
                out.writeByte(copy.state().ordinal());
                out.writeLong(copy.epoch());
            }
            out.writeLong(offHeap.usedBytes());
            out.writeLong(offHeap.reservedBytes());
            out.writeLong(offHeap.maxBytes());
            out.writeLong(blocksAtRisk);
            out.writeInt(loads.size());
            for (var entry : loads.entrySet()) {
                out.writeInt(entry.getKey());
                out.writeLong(entry.getValue().bytes());
                out.writeLong(entry.getValue().operations());
            }
        }
    }

    /**
     * What one member stores of one map, live entries only (removal markers are not counted);
     * bytes are the serialized keys and values.
     *
     * @param entries       entries of the partitions the member is primary for
     * @param backupEntries entries of its backup copies
     */
    public record MapStorage(String map, long entries, long bytes, long backupEntries, long backupBytes) {}
}
