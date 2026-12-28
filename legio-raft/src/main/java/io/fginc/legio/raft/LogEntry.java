package io.fginc.legio.raft;

import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

/**
 * One entry of a Raft log. Its index is its position in the log, not a field.
 *
 * @param term the leader's term when it appended the entry
 * @param time the time of the log, in milliseconds, when the leader appended the entry: the time the
 *             leaders counted on their monotonic clocks, not a date; never below the time
 *             of the entry before
 * @param kind {@link #COMMAND}, {@link #NOOP} or {@link #CONFIG}
 * @param data the command, or the encoded peers of a {@link #CONFIG} entry
 */
public record LogEntry(long term, long time, byte kind, byte[] data) {

    /** A command for the state machine. */
    public static final byte COMMAND = 0;

    /** The entry a new leader appends to commit what its predecessors left. */
    public static final byte NOOP = 1;

    /** The voting members of the group from this entry on, appended or not yet committed. */
    public static final byte CONFIG = 2;

    /** Bytes an entry takes besides its data, for batching under a byte budget. */
    static final int OVERHEAD = 8 + 8 + 1 + 4;

    /** A configuration entry. */
    static LogEntry config(long term, long time, List<Peer> peers) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            Peer.writeAll(out, peers);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new LogEntry(term, time, CONFIG, bytes.toByteArray());
    }

    /** The peers of a {@link #CONFIG} entry. */
    List<Peer> peers() {
        try {
            return Peer.readAll(new BoundedInput(data));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    int size() {
        return OVERHEAD + data.length;
    }

    static void write(DataOutput out, LogEntry e) throws IOException {
        out.writeLong(e.term);
        out.writeLong(e.time);
        out.writeByte(e.kind);
        Fields.writeBytes(out, e.data);
    }

    static LogEntry read(DataInput in) throws IOException {
        long term = in.readLong();
        long time = in.readLong();
        byte kind = in.readByte();
        byte[] data = Fields.readBytes(in);
        return new LogEntry(term, time, kind, data == null ? new byte[0] : data);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LogEntry e
                && term == e.term
                && time == e.time
                && kind == e.kind
                && java.util.Arrays.equals(data, e.data);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(term) * 31 + java.util.Arrays.hashCode(data);
    }

    @Override
    public String toString() {
        return "LogEntry[term=" + term + ", time=" + time + ", kind=" + kind + ", " + data.length + " bytes]";
    }
}
