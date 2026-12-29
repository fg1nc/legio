package io.fginc.legio.compute;

import io.fginc.legio.Member;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageType;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Messages of the compute service (ids 70–89). */
public final class ComputeMessages {

    private ComputeMessages() {}

    /** What a task does on the member that runs it. */
    public enum Kind {
        /** Runs the task once. */
        CALL,
        /** Runs the task once, on the primary of {@code key}'s partition; any other member refuses it. */
        KEY_OWNER,
        /** Runs a partition function on each listed partition this member is primary for. */
        AGGREGATE
    }

    /**
     * Asks a member to run a task and send a {@link TaskResult} back to {@code caller}. The member
     * answers at once with a {@link TaskAnswer}; the task runs afterwards. {@code id} is unique per
     * attempt within the caller's process, which {@code generation} names: a restarted caller counts
     * its ids from 1 again, under a higher generation.
     */
    public record TaskRequest(
            long id,
            long generation,
            Member caller,
            Kind kind,
            String map,
            byte[] key,
            int[] partitions,
            byte[] payload,
            Compute.Context context)
            implements Message {
        public TaskRequest(
                long id,
                long generation,
                Member caller,
                Kind kind,
                String map,
                byte[] key,
                int[] partitions,
                byte[] payload) {
            this(id, generation, caller, kind, map, key, partitions, payload, null);
        }

        public static final MessageType<TaskRequest> TYPE = new MessageType<>(70, TaskRequest.class, in -> {
            long id = in.readLong();
            long generation = in.readLong();
            Member caller = Fields.readMember(in);
            Kind kind = Kind.values()[in.readByte()];
            String map = in.readBoolean() ? in.readUTF() : null;
            byte[] key = Fields.readBytes(in);
            int[] partitions = new int[BoundedInput.count(in, 4)];
            for (int i = 0; i < partitions.length; i++) {
                partitions[i] = in.readInt();
            }
            return new TaskRequest(
                    id,
                    generation,
                    caller,
                    kind,
                    map,
                    key,
                    partitions,
                    Fields.readBytes(in),
                    Fields.appended(
                            in,
                            body -> new Compute.Context(
                                    body.readUTF(), body.readUTF(), body.readInt(), body.readLong()),
                            null));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(id);
            out.writeLong(generation);
            Fields.writeMember(out, caller);
            out.writeByte(kind.ordinal());
            out.writeBoolean(map != null);
            if (map != null) {
                out.writeUTF(map);
            }
            Fields.writeBytes(out, key);
            out.writeInt(partitions.length);
            for (int p : partitions) {
                out.writeInt(p);
            }
            Fields.writeBytes(out, payload);
            if (context != null) {
                out.writeUTF(context.job());
                out.writeUTF(context.kind());
                out.writeInt(context.stage());
                out.writeLong(context.attempt());
            }
        }
    }

    /// Keep operation 70 byte-compatible with 1.6.2, including its optional context.
    /// Only workers advertising compute.payer receive this envelope.
    record PaidTask(String payer, TaskRequest task) implements Message {
        static final MessageType<PaidTask> TYPE = new MessageType<>(
                84,
                PaidTask.class,
                in -> new PaidTask(in.readUTF(), TaskRequest.TYPE.reader().read(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(payer);
            task.write(out);
        }
    }

    /** {@code accepted} false: the member will not run the task; {@code reason} says why. */
    public record TaskAnswer(boolean accepted, String reason) implements Message {
        public TaskAnswer {
            reason = Fields.refusal(reason);
        }

        public static final MessageType<TaskAnswer> TYPE =
                new MessageType<>(71, TaskAnswer.class, in -> new TaskAnswer(in.readBoolean(), in.readUTF()));

        static final TaskAnswer ACCEPTED = new TaskAnswer(true, "");

        static TaskAnswer refused(String reason) {
            return new TaskAnswer(false, reason);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(accepted);
            out.writeUTF(reason);
        }
    }

    /**
     * Outcome of a task, sent by the member that ran it to the caller; {@code id} and
     * {@code generation} are those of the {@link TaskRequest}. On success {@code value} is
     * the serialized result ({@code null} for a null result) and, for {@link Kind#AGGREGATE}, {@code parts}
     * holds one result per partition the member was primary for from start to end. On failure
     * {@code value} is the serialized exception, {@code null} when it could not be serialized, and
     * {@code error} its text.
     */
    public record TaskResult(
            long id, long generation, boolean failed, byte[] value, String error, Map<Integer, byte[]> parts)
            implements Message {
        public static final MessageType<TaskResult> TYPE = new MessageType<>(72, TaskResult.class, TaskResult::read);

        static TaskResult success(long id, long generation, byte[] value, Map<Integer, byte[]> parts) {
            return new TaskResult(id, generation, false, value, "", parts);
        }

        static TaskResult failure(long id, long generation, byte[] exception, String error) {
            return new TaskResult(id, generation, true, exception, error, Map.of());
        }

        private static TaskResult read(DataInput in) throws IOException {
            long id = in.readLong();
            long generation = in.readLong();
            boolean failed = in.readBoolean();
            byte[] value = Fields.readBytes(in);
            String error = in.readUTF();
            return new TaskResult(id, generation, failed, value, error, readParts(in));
        }

        /** About the bytes of the values it carries. */
        long size() {
            long bytes = value == null ? 0 : value.length;
            for (byte[] part : parts.values()) {
                bytes += part == null ? 0 : part.length;
            }
            return bytes;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(id);
            out.writeLong(generation);
            out.writeBoolean(failed);
            Fields.writeBytes(out, value);
            String text = String.valueOf(error);
            out.writeUTF(text.length() > 4000 ? text.substring(0, 4000) : text);
            out.writeInt(parts.size());
            for (Map.Entry<Integer, byte[]> e : parts.entrySet()) {
                out.writeInt(e.getKey());
                Fields.writeBytes(out, e.getValue());
            }
        }

        private static Map<Integer, byte[]> readParts(DataInput in) throws IOException {
            int n = BoundedInput.count(in, 8);
            Map<Integer, byte[]> parts = new LinkedHashMap<>();
            for (int i = 0; i < n; i++) {
                parts.put(in.readInt(), Fields.readBytes(in));
            }
            return parts;
        }
    }

    /** The caller no longer wants the result of task {@code id}: the member interrupts it. */
    public record TaskCancel(String caller, long generation, long id) implements Message {
        public static final MessageType<TaskCancel> TYPE = new MessageType<>(
                73, TaskCancel.class, in -> new TaskCancel(in.readUTF(), in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(caller);
            out.writeLong(generation);
            out.writeLong(id);
        }
    }

    /**
     * The caller asks after tasks it placed on the member and still waits for: process
     * {@code generation} of {@code caller}, attempts {@code ids}. Answered by a {@link TaskStates}.
     */
    public record TaskStatus(String caller, long generation, long[] ids) implements Message {
        public static final MessageType<TaskStatus> TYPE = new MessageType<>(76, TaskStatus.class, in -> {
            String caller = in.readUTF();
            long generation = in.readLong();
            long[] ids = new long[BoundedInput.count(in, 8)];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = in.readLong();
            }
            return new TaskStatus(caller, generation, ids);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(caller);
            out.writeLong(generation);
            out.writeInt(ids.length);
            for (long id : ids) {
                out.writeLong(id);
            }
        }
    }

    /**
     * Asks a member whether it still works on the {@code claim} a job registration gives it; answered by
     * the same message, {@code held} set.
     */
    public record JobClaim(String claim, boolean held) implements Message {
        public static final MessageType<JobClaim> TYPE =
                new MessageType<>(79, JobClaim.class, in -> new JobClaim(in.readUTF(), in.readBoolean()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(claim);
            out.writeBoolean(held);
        }
    }

    /** What the member knows of one task a {@link TaskStatus} asked after. */
    public enum TaskState {
        /** Waiting for a slot, running, or done with a result still on its way to the caller. */
        HELD,
        /** Done: the result comes with the answer. */
        DONE,
        /** Never accepted, cancelled, dropped, or its result already delivered. */
        UNKNOWN
    }

    /**
     * Answer to a {@link TaskStatus}, one entry per id asked, in the same order. A {@link TaskState#DONE}
     * entry carries the task's result; a result that does not fit in the answer stays {@link TaskState#HELD}.
     */
    public record TaskStates(List<Entry> entries) implements Message {
        public static final MessageType<TaskStates> TYPE = new MessageType<>(77, TaskStates.class, in -> {
            int n = BoundedInput.count(in, 9);
            List<Entry> entries = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long id = in.readLong();
                TaskState state = TaskState.values()[in.readByte()];
                entries.add(new Entry(id, state, state == TaskState.DONE ? TaskResult.read(in) : null));
            }
            return new TaskStates(entries);
        });

        /** {@code result} is set only for {@link TaskState#DONE}. */
        public record Entry(long id, TaskState state, TaskResult result) {}

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(entries.size());
            for (Entry e : entries) {
                out.writeLong(e.id());
                out.writeByte(e.state().ordinal());
                if (e.state() == TaskState.DONE) {
                    e.result().write(out);
                }
            }
        }
    }
}
