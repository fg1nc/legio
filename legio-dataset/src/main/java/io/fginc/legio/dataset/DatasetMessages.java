package io.fginc.legio.dataset;

import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.compute.protocol.MessageType;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Messages of the dataset engine (ids 100–119). Tasks themselves travel as compute tasks. */
public final class DatasetMessages {

    private DatasetMessages() {}

    /**
     * Asks a member for a range of its blocks of reduce partition {@code partition} of shuffle
     * {@code shuffle}: for each map output (map partition {@code mapPartitions[i]} at attempt
     * {@code attempts[i]}), at most {@code max} bytes from byte {@code offsets[i]} of its block.
     */
    public record FetchBlocks(
            String job, int shuffle, int partition, int[] mapPartitions, long[] attempts, long[] offsets, int max)
            implements Message {
        public static final MessageType<FetchBlocks> TYPE = new MessageType<>(100, FetchBlocks.class, in -> {
            String job = in.readUTF();
            int shuffle = in.readInt();
            int partition = in.readInt();
            int n = BoundedInput.count(in, 20);
            int[] maps = new int[n];
            long[] attempts = new long[n];
            long[] offsets = new long[n];
            for (int i = 0; i < n; i++) {
                maps[i] = in.readInt();
                attempts[i] = in.readLong();
                offsets[i] = in.readLong();
            }
            int max = in.readInt();
            return new FetchBlocks(job, shuffle, partition, maps, attempts, offsets, max);
        });

        public FetchBlocks {
            if (mapPartitions.length != attempts.length || mapPartitions.length != offsets.length) {
                throw new IllegalArgumentException("One attempt and one offset per map partition");
            }
            if (max < 1) {
                throw new IllegalArgumentException("At least one byte per block: " + max);
            }
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeInt(shuffle);
            out.writeInt(partition);
            out.writeInt(mapPartitions.length);
            for (int i = 0; i < mapPartitions.length; i++) {
                out.writeInt(mapPartitions[i]);
                out.writeLong(attempts[i]);
                out.writeLong(offsets[i]);
            }
            out.writeInt(max);
        }
    }

    /**
     * The ranges asked by a {@link FetchBlocks}, in its order, with the size of each whole block.
     * {@code complete} false: at least one output is not on this member (it restarted, or released
     * the job), and both lists are empty.
     */
    public record Blocks(boolean complete, List<byte[]> blocks, long[] sizes) implements Message {
        public static final MessageType<Blocks> TYPE = new MessageType<>(101, Blocks.class, in -> {
            boolean complete = in.readBoolean();
            int n = BoundedInput.count(in, 12);
            List<byte[]> blocks = new ArrayList<>(n);
            long[] sizes = new long[n];
            for (int i = 0; i < n; i++) {
                blocks.add(Fields.readBytes(in));
                sizes[i] = in.readLong();
            }
            return new Blocks(complete, blocks, sizes);
        });

        static final Blocks MISSING = new Blocks(false, List.of(), new long[0]);

        public Blocks {
            if (blocks.size() != sizes.length) {
                throw new IllegalArgumentException("One size per block");
            }
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeBoolean(complete);
            out.writeInt(blocks.size());
            for (int i = 0; i < blocks.size(); i++) {
                Fields.writeBytes(out, blocks.get(i));
                out.writeLong(sizes[i]);
            }
        }
    }

    /** Job {@code job} has ended: its shuffle outputs can go. Sent without waiting for an answer. */
    public record ReleaseJob(String job) implements Message {
        public static final MessageType<ReleaseJob> TYPE =
                new MessageType<>(102, ReleaseJob.class, in -> new ReleaseJob(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
        }
    }

    /**
     * The map output of partition {@code mapPartition} of shuffle {@code shuffle}, attempt
     * {@code attempt}, will never be read: a copy of its task answered first. Sent without waiting
     * for an answer.
     */
    public record ReleaseOutput(String job, int shuffle, int mapPartition, long attempt) implements Message {
        public static final MessageType<ReleaseOutput> TYPE = new MessageType<>(
                103,
                ReleaseOutput.class,
                in -> new ReleaseOutput(in.readUTF(), in.readInt(), in.readInt(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(job);
            out.writeInt(shuffle);
            out.writeInt(mapPartition);
            out.writeLong(attempt);
        }
    }
}
