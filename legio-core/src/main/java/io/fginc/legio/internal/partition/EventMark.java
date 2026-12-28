package io.fginc.legio.internal.partition;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * A place in the event stream of a partition: event {@code seq} of the primary of epoch
 * {@code epoch}. Each primary numbers the events of its partition 1, 2, 3... from the epoch it
 * claimed; marks compare by epoch, then sequence.
 */
public record EventMark(long epoch, long seq) implements Comparable<EventMark> {

    /** Before any event. */
    public static final EventMark NONE = new EventMark(0, 0);

    @Override
    public int compareTo(EventMark o) {
        int byEpoch = Long.compare(epoch, o.epoch);
        return byEpoch != 0 ? byEpoch : Long.compare(seq, o.seq);
    }

    /** Reads what {@link #write} wrote: epoch, then sequence. */
    public static EventMark read(DataInput in) throws IOException {
        return new EventMark(in.readLong(), in.readLong());
    }

    public void write(DataOutput out) throws IOException {
        out.writeLong(epoch);
        out.writeLong(seq);
    }

    /** The later of the two. */
    public EventMark max(EventMark o) {
        return compareTo(o) >= 0 ? this : o;
    }
}
