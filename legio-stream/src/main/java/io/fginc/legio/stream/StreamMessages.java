package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageType;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Messages of the stream engine (ids 130–139). */
public final class StreamMessages {

    private StreamMessages() {}

    /**
     * Runs {@code subtasks} of generation {@code generation} of job {@code job} on the member that
     * receives it, after stopping its subtasks of earlier generations. {@code placement} holds the
     * member of every subtask, operator after operator ({@code parallelism[i]} for operator i): where
     * each subtask sends its elements and returns credits. The plan is read from the job's entry.
     * {@code checkpointing} says whether the job takes checkpoints, whatever this member's own setting;
     * every subtask starts from the snapshots of checkpoint {@code restore} taken by generation
     * {@code restoreGeneration} ({@code restore} -1: none).
     */
    public record Deploy(
            String job,
            long generation,
            Member coordinator,
            long process,
            Set<Capability> requirements,
            boolean checkpointing,
            long restore,
            long restoreGeneration,
            int[] parallelism,
            List<Member> placement,
            List<Assigned> subtasks)
            implements Message {
        public static final MessageType<Deploy> TYPE = new MessageType<>(130, Deploy.class, in -> {
            String job = in.readUTF();
            long generation = in.readLong();
            Member coordinator = Fields.readMember(in);
            long process = in.readLong();
            var requirements = Fields.readCapabilities(in);
            boolean checkpointing = in.readBoolean();
            long restore = in.readLong();
            long restoreGeneration = in.readLong();
            int n = BoundedInput.count(in, 4);
            int[] parallelism = new int[n];
            for (int i = 0; i < n; i++) {
                parallelism[i] = in.readInt();
            }
            List<Member> placement = Fields.readMembers(in);
            int count = BoundedInput.count(in, 1);
            List<Assigned> subtasks = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                subtasks.add(Assigned.read(in));
            }
            return new Deploy(
                    job,
                    generation,
                    coordinator,
                    process,
                    requirements,
                    checkpointing,
                    restore,
                    restoreGeneration,
                    parallelism,
                    placement,
                    subtasks);
        });

        public Deploy {
            requirements = Set.copyOf(requirements);
            placement = List.copyOf(placement);
            subtasks = List.copyOf(subtasks);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(generation);
            Fields.writeMember(out, coordinator);
            out.writeLong(process);
            Fields.writeCapabilities(out, requirements);
            out.writeBoolean(checkpointing);
            out.writeLong(restore);
            out.writeLong(restoreGeneration);
            out.writeInt(parallelism.length);
            for (int p : parallelism) {
                out.writeInt(p);
            }
            Fields.writeMembers(out, placement);
            out.writeInt(subtasks.size());
            for (Assigned a : subtasks) {
                a.write(out);
            }
        }
    }

    /** A hint from the map scanner. The receiving worker rechecks the owner and lease. */
    public record Inspect(String job) implements Message {
        public static final MessageType<Inspect> TYPE =
                new MessageType<>(135, Inspect.class, in -> new Inspect(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
        }
    }

    /** Subtask {@code index} of operator {@code operator}, with the splits it reads (operator 0 only). */
    public record Assigned(int operator, int index, List<byte[]> splits) {

        public Assigned {
            splits = List.copyOf(splits);
        }

        static Assigned read(DataInput in) throws IOException {
            int operator = in.readInt();
            int index = in.readInt();
            int n = BoundedInput.count(in, 1);
            List<byte[]> splits = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                splits.add(Fields.readBytes(in));
            }
            return new Assigned(operator, index, splits);
        }

        void write(DataOutput out) throws IOException {
            out.writeInt(operator);
            out.writeInt(index);
            out.writeInt(splits.size());
            for (byte[] split : splits) {
                Fields.writeBytes(out, split);
            }
        }
    }

    /**
     * Stops the subtasks of job {@code job} up to generation {@code generation} included
     * ({@link Long#MAX_VALUE} for all: the job ended). {@code committed} is then the job's last
     * complete checkpoint: what the sinks prepared up to it is committed, the rest aborted (-1: none).
     * Sent again until the member answers.
     */
    public record Stop(String job, long generation, long committed) implements Message {
        public static final MessageType<Stop> TYPE =
                new MessageType<>(131, Stop.class, in -> new Stop(in.readUTF(), in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(generation);
            out.writeLong(committed);
        }
    }

    /**
     * Events for subtask {@code index} of operator {@code operator} from subtask {@code from} of the
     * operator before it: batch {@code sequence} (from 1) of that channel, which the receiver takes
     * in order, dropping a copy of one it already has. {@code events} is a few kilobytes at most,
     * encoded by {@link Events}, unless one element is larger.
     */
    public record Batch(String job, long generation, int operator, int index, int from, long sequence, byte[] events)
            implements Message {
        public static final MessageType<Batch> TYPE = new MessageType<>(
                132,
                Batch.class,
                in -> new Batch(
                        in.readUTF(),
                        in.readLong(),
                        in.readInt(),
                        in.readInt(),
                        in.readInt(),
                        in.readLong(),
                        Fields.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(generation);
            out.writeInt(operator);
            out.writeInt(index);
            out.writeInt(from);
            out.writeLong(sequence);
            Fields.writeBytes(out, events);
        }
    }

    /**
     * Subtask {@code to} of operator {@code operator + 1} has handled the first {@code handled}
     * batches from subtask {@code index} of operator {@code operator}, which may have that many plus
     * its initial credits sent in all. The count is cumulative: a credit lost, or delivered twice,
     * is made good by the next one.
     */
    public record Credit(String job, long generation, int operator, int index, int to, long handled)
            implements Message {
        public static final MessageType<Credit> TYPE = new MessageType<>(
                133,
                Credit.class,
                in -> new Credit(in.readUTF(), in.readLong(), in.readInt(), in.readInt(), in.readInt(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(generation);
            out.writeInt(operator);
            out.writeInt(index);
            out.writeInt(to);
            out.writeLong(handled);
        }
    }

    /**
     * To the coordinator: subtask {@code index} of operator {@code operator} has ended
     * ({@code error} null: its inputs ended and it wrote everything) or failed ({@code error} says
     * why). Sent again until the coordinator's member answers: the coordinator ignores a copy.
     */
    public record Report(String job, long generation, int operator, int index, String error) implements Message {
        public static final MessageType<Report> TYPE = new MessageType<>(134, Report.class, in -> {
            String job = in.readUTF();
            long generation = in.readLong();
            int operator = in.readInt();
            int index = in.readInt();
            String error = in.readBoolean() ? in.readUTF() : null;
            return new Report(job, generation, operator, index, error);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(generation);
            out.writeInt(operator);
            out.writeInt(index);
            out.writeBoolean(error != null);
            if (error != null) {
                out.writeUTF(error.length() > 2000 ? error.substring(0, 2000) : error);
            }
        }
    }
}
