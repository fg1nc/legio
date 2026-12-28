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

/** Messages of distributed queries (ids 80–89): a query sent to a member for some partitions, and its answer. */
public final class QueryMessages {

    private QueryMessages() {}

    /**
     * Runs {@code query} (serialized by the API's runtime) on {@code partitions} of {@code map} that
     * the receiver serves as primary; answered by a {@link QueryResponse}.
     */
    public record QueryRequest(String map, byte[] query, int[] partitions) implements Message {
        public static final MessageType<QueryRequest> TYPE = new MessageType<>(
                80, QueryRequest.class, in -> new QueryRequest(in.readUTF(), Wire.readBytes(in), readInts(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(map);
            Wire.writeBytes(out, query);
            writeInts(out, partitions);
        }
    }

    /**
     * What a member did with a {@link QueryRequest}: the items of each partition it read, and the
     * partitions to ask their primary of the moment ({@code retry}: not served here). {@code error},
     * when not {@code null}, is the exception the query threw here, serialized.
     */
    public record QueryResponse(List<QueryPart> parts, int[] retry, byte[] error) implements Message {
        public static final MessageType<QueryResponse> TYPE = new MessageType<>(81, QueryResponse.class, in -> {
            int n = BoundedInput.count(in, 1);
            List<QueryPart> parts = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int partition = in.readInt();
                int count = BoundedInput.count(in, 1);
                List<byte[]> items = new ArrayList<>(count);
                for (int j = 0; j < count; j++) {
                    items.add(Wire.readBytes(in));
                }
                parts.add(new QueryPart(partition, items));
            }
            return new QueryResponse(parts, readInts(in), Wire.readBytes(in));
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(parts.size());
            for (QueryPart part : parts) {
                out.writeInt(part.partition());
                out.writeInt(part.items().size());
                for (byte[] item : part.items()) {
                    Wire.writeBytes(out, item);
                }
            }
            writeInts(out, retry);
            Wire.writeBytes(out, error);
        }
    }

    /** The items one partition returned. */
    public record QueryPart(int partition, List<byte[]> items) {}

    private static void writeInts(DataOutput out, int[] values) throws IOException {
        out.writeInt(values.length);
        for (int v : values) {
            out.writeInt(v);
        }
    }

    private static int[] readInts(DataInput in) throws IOException {
        int[] values = new int[BoundedInput.count(in, 4)];
        for (int i = 0; i < values.length; i++) {
            values[i] = in.readInt();
        }
        return values;
    }
}
