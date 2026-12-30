package io.fginc.legio.api.protocol;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.LegioList.Page;
import io.fginc.legio.api.TextEntries;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.List;

/** Checks, failures and {@link ServiceWire} fields of a list, shared by the members, the server and the client. */
public final class ListWire {
    private ListWire() {}

    /**
     * What a cursor carries.
     *
     * @param index where the next page starts
     * @param order the arrangement of the list that this index belongs to, never 0
     */
    public record Position(int index, long order) {
        /** The text given to the caller. */
        public String cursor() {
            return index + "." + Long.toHexString(order);
        }
    }

    /** Reads a cursor that is not null. */
    public static Position position(String cursor) {
        int dot = cursor.indexOf('.');
        if (dot > 0) {
            try {
                var position = new Position(
                        Integer.parseInt(cursor, 0, dot, 10),
                        Long.parseUnsignedLong(cursor, dot + 1, cursor.length(), 16));
                if (position.index() > 0
                        && position.order() != 0
                        && position.cursor().equals(cursor)) return position;
            } catch (NumberFormatException e) {
                // refused below
            }
        }
        throw new IllegalArgumentException("Invalid list cursor");
    }

    /** An index that some list can have. */
    public static int index(int index) {
        if (index < 0) throw new IndexOutOfBoundsException(index);
        return index;
    }

    public static int limit(int limit) {
        if (limit < 1 || limit > LegioList.MAX_SIZE)
            throw new IllegalArgumentException("Expected 1 to " + LegioList.MAX_SIZE + " elements");
        return limit;
    }

    /** The bytes of an element that a list can hold. */
    public static byte[] element(String value) {
        byte[] bytes = TextEntries.value(value).getBytes(UTF_8);
        if (bytes.length > LegioList.MAX_BYTES) throw tooManyBytes();
        return bytes;
    }

    public static IllegalStateException tooManyBytes() {
        return new IllegalStateException(
                "The elements would exceed " + LegioList.MAX_BYTES + " bytes, the most a list keeps");
    }

    public static ConcurrentModificationException moved(String list) {
        return new ConcurrentModificationException(
                "The elements of " + list + " have moved since the previous page. Start again from the first one");
    }

    /** The next cursor, then the elements. */
    public static String encode(Page<String> page) {
        var fields = new ArrayList<Object>();
        fields.add(page.next());
        fields.addAll(page.elements());
        return ServiceWire.fields(fields.toArray());
    }

    public static Page<String> page(String line) {
        var fields = ServiceWire.parse(line);
        if (fields.isEmpty()) throw new IllegalArgumentException("Invalid list page");
        List<String> elements = fields.subList(1, fields.size());
        if (elements.contains(null)) throw new IllegalArgumentException("Missing list element");
        return new Page<>(elements, fields.get(0));
    }
}
