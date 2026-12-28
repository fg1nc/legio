package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.BroadcastTooLarge;
import io.fginc.legio.dataset.api.LookupRecords;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.engine.TaskFailure;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Records found by key in a table shared by the tasks of a member. */
class BroadcastTableTest {

    @Test
    void theValuesOfAKeyComeInOrderNullsAndEmptyOnesIncluded() {
        List<Record> records = List.of(
                record("a", "1"), record("", "empty key"), record("b", null), record("a", ""), record("a", "1"));
        BroadcastTable table = table(records);

        assertEquals(List.of("1", "", "1"), values(table, "a"));
        assertEquals(List.of("empty key"), values(table, ""));
        assertEquals(Arrays.asList((String) null), values(table, "b"));
        assertEquals(List.of(), values(table, "c"));

        LookupRecords all = table.open();
        for (Record expected : records) {
            Record read = all.next();
            assertArrayEquals(expected.key(), read.key());
            assertArrayEquals(expected.value(), read.value());
        }
        assertFalse(all.hasNext());
    }

    @Test
    void everyKeyIsFoundWhateverTheSize() {
        for (int count : new int[] {0, 1, 2, 3, 5, 11, 1_000, 20_000}) {
            List<Record> records = IntStream.range(0, count)
                    .mapToObj(i -> record("k" + i, "v" + i))
                    .toList();
            BroadcastTable table = table(records);
            for (int i = 0; i < count; i++) {
                assertEquals(List.of("v" + i), values(table, "k" + i));
            }
            assertEquals(List.of(), values(table, "k" + count));
            // What BroadcastLimit says a member holds.
            assertFalse(table.bytes() > size(records) + 20L * Math.max(1, count), "for " + count + " records");
        }
    }

    @Test
    void theSizeAnnouncedMustBeTheSizeRead() {
        List<Record> records = List.of(record("a", "1"), record("b", null));
        assertThrows(
                IllegalStateException.class,
                () -> BroadcastTable.of(records.iterator(), size(records) - 1).open());
        assertThrows(
                IllegalStateException.class,
                () -> BroadcastTable.of(records.iterator(), size(records) + 1).open());
    }

    @Test
    void aFailedJobSaysWhetherItsBroadcastWasTooLarge() {
        for (boolean started : new boolean[] {true, false}) {
            LegioException failure = BroadcastTooLarge.failure("too large", BroadcastTooLarge.encoded(started));
            assertEquals("too large", failure.getMessage());
            assertEquals(started, ((BroadcastTooLarge) failure).resultStarted());
        }
        assertEquals(
                LegioException.class, BroadcastTooLarge.failure("other", null).getClass());
        assertEquals(
                TaskFailure.class,
                BroadcastTooLarge.failure("thrown", new byte[] {1, 2, 3}).getClass());
    }

    private static BroadcastTable table(List<Record> records) {
        return BroadcastTable.of(records.iterator(), size(records));
    }

    private static int size(List<Record> records) {
        return records.stream()
                .mapToInt(r -> 8 + r.key().length + (r.value() == null ? 0 : r.value().length))
                .sum();
    }

    private static List<String> values(BroadcastTable table, String key) {
        List<String> values = new ArrayList<>();
        table.open()
                .values(key.getBytes(StandardCharsets.UTF_8))
                .forEach(v -> values.add(v == null ? null : new String(v, StandardCharsets.UTF_8)));
        return values;
    }

    private static Record record(String key, String value) {
        return new Record(
                key.getBytes(StandardCharsets.UTF_8), value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }
}
