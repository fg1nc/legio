package io.fginc.legio.internal.data;

import io.fginc.legio.internal.partition.EventMark;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The places a change was given in the event streams of its partition, copied to the backups with
 * the change: a backup that becomes primary tells each subscriber what it should have seen by then.
 *
 * @param mark     the place in the stream of the whole map, {@link EventMark#NONE} without event
 * @param filtered the place in the stream of each filtered subscription that selected the change
 */
public record EventStamp(EventMark mark, List<Place> filtered) {

    /** A place in the stream of one filtered subscription. */
    public record Place(String subscription, EventMark mark) {}

    public static final EventStamp NONE = new EventStamp(EventMark.NONE, List.of());

    static EventStamp of(EventMark mark) {
        return mark.equals(EventMark.NONE) ? NONE : new EventStamp(mark, List.of());
    }

    EventStamp with(List<Place> filtered) {
        return filtered.isEmpty() ? this : new EventStamp(mark, filtered);
    }

    /**
     * The {@link #filtered} places alone: messages carry them after every other field, for a member of the
     * previous generation, which knows the mark only.
     */
    static List<Place> readFiltered(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        if (n == 0) {
            return List.of();
        }
        List<Place> filtered = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            filtered.add(new Place(in.readUTF(), EventMark.read(in)));
        }
        return filtered;
    }

    void writeFiltered(DataOutput out) throws IOException {
        out.writeInt(filtered.size());
        for (Place place : filtered) {
            out.writeUTF(place.subscription());
            place.mark().write(out);
        }
    }
}
