package io.fginc.legio.internal.data;

import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Messages that load the partitions of a followed map (ids 122–123); see {@link MapFollows}. */
public final class FollowMessages {

    private FollowMessages() {}

    /**
     * Where to state the entries of a partition from: after the key {@code after}, {@code null} for the first.
     *
     * @param request sent back at the end of the answer ({@link EventMessages.Item#request}): the subscriber
     *                only heeds the end of its latest request for the partition, whose numbers grow
     */
    public record Start(int partition, long request, byte[] after) {}

    /**
     * Asks a primary to state, in the stream of the subscription {@code id}, the entries that match in the
     * partitions of {@code starts}. Answered by a {@link LoadAnswer}; the entries come with the events.
     */
    public record Load(String id, String map, List<Start> starts) implements Message {
        public static final MessageType<Load> TYPE = new MessageType<>(122, Load.class, in -> {
            String id = in.readUTF();
            String map = in.readUTF();
            int n = BoundedInput.count(in, 16);
            List<Start> starts = new ArrayList<>(n);
            for (int i = 0; i < n; i++) starts.add(new Start(in.readInt(), in.readLong(), Wire.readBytes(in)));
            return new Load(id, map, starts);
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(id);
            out.writeUTF(map);
            out.writeInt(starts.size());
            for (Start start : starts) {
                out.writeInt(start.partition());
                out.writeLong(start.request());
                Wire.writeBytes(out, start.after());
            }
        }
    }

    /**
     * What a primary did with a {@link Load}: the end of every partition of neither list is in the stream.
     *
     * @param later   partitions it had no room for in this answer: ask again at once
     * @param refused partitions it does not serve now, or a subscription it does not have yet: ask later
     */
    public record LoadAnswer(List<Integer> later, List<Integer> refused) implements Message {
        public static final MessageType<LoadAnswer> TYPE =
                new MessageType<>(123, LoadAnswer.class, in -> new LoadAnswer(partitions(in), partitions(in)));

        private static List<Integer> partitions(DataInput in) throws IOException {
            int n = BoundedInput.count(in, Integer.BYTES);
            List<Integer> partitions = new ArrayList<>(n);
            for (int i = 0; i < n; i++) partitions.add(in.readInt());
            return partitions;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            for (List<Integer> partitions : List.of(later, refused)) {
                out.writeInt(partitions.size());
                for (int partition : partitions) out.writeInt(partition);
            }
        }
    }
}
