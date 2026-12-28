package io.fginc.legio.batch;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/// Consecutive results written as one object. Its digest covers the digest of the segment before it, so
/// the head kept by the registry vouches for every result of the batch.
///
/// @param start index of the first row
/// @param previous digest of the segment ending at `start`, empty for the first one
/// @param rows encoded [Batch.Result]s in index order
record Segment(long start, String previous, List<byte[]> rows) {
    static final String KIND = "segment";
    private static final int FORMAT = 0x4c534701;

    long end() {
        return start + rows.size();
    }

    byte[] encode() {
        return Codec.encode(out -> {
            out.writeInt(FORMAT);
            out.writeLong(start);
            out.writeUTF(previous);
            out.writeInt(rows.size());
            for (byte[] row : rows) Fields.writeBytes(out, row);
        });
    }

    static Segment decode(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            if (in.readInt() != FORMAT) throw new IOException("Unsupported batch segment format");
            long start = in.readLong();
            String previous = in.readUTF();
            var rows = new ArrayList<byte[]>();
            for (int i = BoundedInput.count(in, 4); i > 0; i--) rows.add(Fields.readBytes(in));
            return new Segment(start, previous, List.copyOf(rows));
        });
    }
}
