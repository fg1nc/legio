package io.fginc.legio.stream;

import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageType;
import io.fginc.legio.engine.Fields;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/** Messages of the stream checkpoints (ids 140–149). All are sent without waiting for an answer. */
public final class CheckpointMessages {

    private CheckpointMessages() {}

    /**
     * Where the checkpoints of {@code job} stand, from the member that triggers them to every member:
     * the checkpoint whose barrier the sources of generation {@code generation} inject
     * ({@code pending}), and the last complete one.
     * Sent at each change and again every second; a member keeps the one of the highest
     * {@code version}.
     */
    public record Status(String job, String owner, long version, long pending, long lastComplete, long generation)
            implements Message {
        public static final MessageType<Status> TYPE = new MessageType<>(
                140,
                Status.class,
                in -> new Status(
                        in.readUTF(),
                        in.readUTF(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        Fields.appended(in, DataInput::readLong, 0L)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeUTF(owner);
            out.writeLong(version);
            out.writeLong(pending);
            out.writeLong(lastComplete);
            out.writeLong(generation);
        }
    }

    /**
     * Subtask {@code operator}/{@code index} of generation {@code generation} of {@code job} has
     * passed checkpoint {@code checkpoint}, and its snapshot is stored in {@code chunks} pieces. Sent
     * to the member that triggers the checkpoints once the snapshot is written.
     */
    public record Acknowledged(
            String job,
            long checkpoint,
            int operator,
            int index,
            int chunks,
            long generation,
            String worker,
            long process)
            implements Message {
        public static final MessageType<Acknowledged> TYPE = new MessageType<>(
                141,
                Acknowledged.class,
                in -> new Acknowledged(
                        in.readUTF(),
                        in.readLong(),
                        in.readInt(),
                        in.readInt(),
                        in.readInt(),
                        in.readLong(),
                        in.readUTF(),
                        in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeLong(checkpoint);
            out.writeInt(operator);
            out.writeInt(index);
            out.writeInt(chunks);
            out.writeLong(generation);
            out.writeUTF(worker);
            out.writeLong(process);
        }
    }

    /** Job {@code job} has ended: members forget its checkpoints. */
    public record Ended(String job) implements Message {
        public static final MessageType<Ended> TYPE =
                new MessageType<>(142, Ended.class, in -> new Ended(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
        }
    }
}
