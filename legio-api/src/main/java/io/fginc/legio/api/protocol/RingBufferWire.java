package io.fginc.legio.api.protocol;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioRingBuffer.Batch;
import io.fginc.legio.api.LegioRingBuffer.Bounds;
import io.fginc.legio.api.LegioRingBuffer.Element;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.api.TextEntries;
import java.util.ArrayList;
import java.util.List;

/** Checks and {@link ServiceWire} fields of a ring buffer, shared by the members, the server and the client. */
public final class RingBufferWire {
    private RingBufferWire() {}

    public static int capacity(int capacity) {
        if (capacity < 1 || capacity > LegioRingBuffer.MAX_CAPACITY)
            throw new IllegalArgumentException("Expected a capacity of 1 to " + LegioRingBuffer.MAX_CAPACITY);
        return capacity;
    }

    public static void range(long from, int max) {
        if (from < LegioRingBuffer.OLDEST) throw new IllegalArgumentException("Invalid sequence");
        if (max < 1 || max > LegioRingBuffer.MAX_CAPACITY)
            throw new IllegalArgumentException("Expected 1 to " + LegioRingBuffer.MAX_CAPACITY + " elements");
    }

    /** The bytes of a valid element. */
    public static byte[] element(String value) {
        byte[] bytes = TextEntries.value(value).getBytes(UTF_8);
        if (bytes.length > LegioRingBuffer.MAX_ELEMENT_BYTES)
            throw new IllegalArgumentException(
                    "An element holds at most " + LegioRingBuffer.MAX_ELEMENT_BYTES + " bytes");
        return bytes;
    }

    /** The next position, then the sequence and the value of each element. */
    public static String encode(Batch<String> batch) {
        var fields = new ArrayList<Object>();
        fields.add(batch.next());
        for (var element : batch.elements()) {
            fields.add(element.sequence());
            fields.add(element.value());
        }
        return ServiceWire.fields(fields.toArray());
    }

    public static Batch<String> batch(String line) {
        var fields = required(line);
        if (fields.size() % 2 == 0) throw new IllegalArgumentException("Invalid ring buffer batch");
        List<Element<String>> elements = new ArrayList<>(fields.size() / 2);
        for (int i = 1; i < fields.size(); i += 2)
            elements.add(new Element<>(Long.parseLong(fields.get(i)), fields.get(i + 1)));
        return new Batch<>(elements, Long.parseLong(fields.get(0)));
    }

    public static String encode(Bounds bounds) {
        return ServiceWire.fields(bounds.head(), bounds.tail(), bounds.size());
    }

    public static Bounds bounds(String line) {
        var fields = required(line);
        if (fields.size() != 3) throw new IllegalArgumentException("Invalid ring buffer bounds");
        return new Bounds(
                Long.parseLong(fields.get(0)), Long.parseLong(fields.get(1)), Integer.parseInt(fields.get(2)));
    }

    /** The body of an HTTP 410: the position requested, the oldest sequence, then where to resume. */
    public static String encode(SequenceGoneException gone) {
        return ServiceWire.fields(gone.requested(), gone.oldest(), gone.resumeAt());
    }

    public static SequenceGoneException gone(String buffer, String line) {
        var fields = required(line);
        if (fields.size() != 3) throw new IllegalArgumentException("Invalid ring buffer gap");
        return new SequenceGoneException(
                buffer,
                Long.parseLong(fields.get(0)),
                Long.parseLong(fields.get(1)),
                Long.parseLong(fields.get(2)));
    }

    private static List<String> required(String line) {
        var fields = ServiceWire.parse(line);
        if (fields.contains(null)) throw new IllegalArgumentException("Missing ring buffer field");
        return fields;
    }
}
