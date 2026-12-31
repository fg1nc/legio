package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioList;
import io.fginc.legio.spi.EntryCommand;
import io.fginc.legio.spi.EntryCommand.Primary;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** The operations that change and read a list on its primary. */
class ListCommandsTest {
    private long now = 1_000;

    /** The same primary, later. */
    private Primary primary() {
        return primary("a/1");
    }

    private Primary primary(String term) {
        return new Primary(now++, term);
    }

    @Test
    void theMeasuresCountTheElementsAndTheirBytes() {
        assertEquals(Map.of("elements", 0L, "bytes", 0L), ListCommands.measures(null));
        byte[] entry = written(null, new ListCommands.Insert(ListCommands.END, bytes("été")));
        entry = written(entry, new ListCommands.Insert(ListCommands.END, bytes("a")));
        assertEquals(Map.of("elements", 2L, "bytes", 6L), ListCommands.measures(entry));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }

    private static int number(byte[] value) {
        assertEquals(Integer.BYTES, value.length);
        return ByteBuffer.wrap(value).getInt();
    }

    private byte[] written(byte[] entry, EntryCommand command) {
        return written(entry, command, primary());
    }

    private static byte[] written(byte[] entry, EntryCommand command, Primary primary) {
        var outcome = command.apply(entry, primary);
        assertTrue(outcome.flag());
        return outcome.written();
    }

    private static ListCommands.Insert add(String element) {
        return new ListCommands.Insert(ListCommands.END, bytes(element));
    }

    private byte[] entry(String... elements) {
        byte[] entry = null;
        for (String element : elements) entry = written(entry, add(element));
        return entry;
    }

    private static ListCommands.Found found(byte[] entry, int index, int max) {
        var outcome = new ListCommands.Read(index, ListCommands.ANY, max).apply(entry);
        assertTrue(outcome.flag());
        assertNull(outcome.written());
        return ListCommands.Found.decode(outcome.value());
    }

    private static List<String> texts(byte[] entry) {
        return found(entry, 0, LegioList.MAX_SIZE).elements().stream()
                .map(ListCommandsTest::text)
                .toList();
    }

    private static long order(byte[] entry) {
        return found(entry, 0, 0).order();
    }

    /** Whether a reader that has seen {@code index} elements in this order can go on. */
    private static boolean goesOn(byte[] entry, int index, long order) {
        return new ListCommands.Read(index, order, 1).apply(entry).flag();
    }

    @Test
    void randomOperationsDoWhatAnArrayListDoes() {
        var random = new Random(7);
        var expected = new ArrayList<String>();
        byte[] entry = null;
        for (int i = 0; i < 5_000; i++) {
            int size = expected.size();
            String element = "x".repeat(random.nextInt(4)) + random.nextInt(5);
            // Two indexes beyond each end are tried too.
            int index = random.nextInt(-2, size + 3);
            boolean known = index >= 0 && index < size;
            int kind = random.nextInt(size > 12 ? 5 : 4);
            var command = switch (kind) {
                case 0 -> add(element);
                case 1 -> new ListCommands.Insert(index == ListCommands.END ? -2 : index, bytes(element));
                case 2 -> new ListCommands.Set(index, bytes(element));
                default -> new ListCommands.Remove(index);
            };
            byte[] before = entry == null ? null : entry.clone();
            var outcome = command.apply(entry, primary());
            assertArrayEquals(before, entry, "a command never changes the stored bytes");
            boolean done = kind == 0 || known || kind == 1 && index == size;
            assertEquals(done, outcome.flag());
            if (!done) {
                assertEquals(size, number(outcome.value()));
                assertNull(outcome.written());
                assertFalse(outcome.removed());
                continue;
            }
            switch (kind) {
                case 0 -> {
                    assertEquals(size, number(outcome.value()));
                    expected.add(element);
                }
                case 1 -> {
                    assertEquals(index, number(outcome.value()));
                    expected.add(index, element);
                }
                case 2 -> assertEquals(expected.set(index, element), text(outcome.value()));
                default -> assertEquals(expected.remove(index), text(outcome.value()));
            }
            assertEquals(expected.isEmpty(), outcome.removed(), "an empty list keeps no entry");
            entry = outcome.written();
            assertEquals(expected, texts(entry));
            int from = random.nextInt(expected.size() + 2);
            int max = random.nextInt(4);
            var page = found(entry, from, max);
            assertEquals(expected.size(), page.size());
            assertEquals(
                    expected.stream().skip(from).limit(max).toList(),
                    page.elements().stream().map(ListCommandsTest::text).toList());
        }
    }

    @Test
    void theOrderOnlyLastsWhileTheFirstElementsStayWhereTheyAre() {
        byte[] entry = entry("a", "b", "c");
        long order = order(entry);
        assertNotEquals(ListCommands.ANY, order);
        for (EntryCommand still :
                List.of(add("d"), new ListCommands.Insert(3, bytes("d")), new ListCommands.Set(0, bytes("z")))) {
            byte[] next = written(entry, still);
            assertEquals(order, order(next), still::toString);
            assertTrue(goesOn(next, 2, order));
        }
        for (EntryCommand moves : List.of(
                new ListCommands.Insert(0, bytes("d")),
                new ListCommands.Insert(2, bytes("d")),
                new ListCommands.Remove(0),
                new ListCommands.Remove(2))) {
            byte[] next = written(entry, moves);
            assertNotEquals(order, order(next), moves::toString);
            assertFalse(goesOn(next, 2, order));
            assertNotEquals(order(next), order(written(entry, moves)), "never the same order twice");
        }
        assertFalse(goesOn(null, 2, order), "emptied");
        assertFalse(goesOn(entry("a", "b", "c"), 2, order), "emptied, then filled again");
    }

    @Test
    void anotherPrimaryStartsAnotherOrder() {
        byte[] backup = entry("a", "b", "c");
        long order = order(backup);
        byte[] shown = written(written(backup, add("lost")), add("lost too"));
        assertTrue(goesOn(shown, 4, order));
        // The next primary has not received the last two elements.
        assertFalse(goesOn(backup, 4, order), "fewer elements than the reader has seen");
        assertTrue(goesOn(backup, 3, order));
        for (EntryCommand first : List.of(add("x"), new ListCommands.Set(0, bytes("x")))) {
            byte[] next = written(backup, first, primary("b/2"));
            next = written(next, add("y"), primary("b/2"));
            next = written(next, add("z"), primary("b/2"));
            assertFalse(goesOn(next, 4, order), "it would jump over an element");
            assertTrue(goesOn(next, 4, order(next)));
        }
    }

    @Test
    void twoPrimariesInTheSameMillisecondGiveTwoOrders() {
        assertNotEquals(
                ListCommands.newOrder(new Primary(65_536_000, "a/1")),
                ListCommands.newOrder(new Primary(65_536_000, "b/1")));
        // Whatever the clock and the term, zero stands for no order.
        long hash = (long) "a/1".hashCode() << Integer.SIZE;
        assertNotEquals(ListCommands.ANY, ListCommands.newOrder(new Primary(hash, "a/1")));
    }

    @Test
    void aFullListRefusesToGrow() {
        byte[] entry = null;
        for (int i = 0; i < LegioList.MAX_SIZE; i++) entry = written(entry, add("e"));
        for (EntryCommand more : List.of(add("x"), new ListCommands.Insert(0, bytes("x")))) {
            var refused = more.apply(entry, primary());
            assertFalse(refused.flag());
            assertNull(refused.written());
            assertArrayEquals(new byte[] {ListCommands.TOO_MANY_ELEMENTS}, refused.value());
        }
        assertEquals(
                "e",
                text(new ListCommands.Set(9_999, bytes("x"))
                        .apply(entry, primary())
                        .value()));
        entry = written(entry, new ListCommands.Remove(0));
        assertEquals(LegioList.MAX_SIZE, found(written(entry, add("x")), 0, 0).size());
    }

    @Test
    void theBytesOfTheElementsAloneCount() {
        String half = "x".repeat(LegioList.MAX_BYTES / 2);
        byte[] entry = entry(half, half);
        byte[] refusal = {ListCommands.TOO_MANY_BYTES};
        assertArrayEquals(refusal, add("y").apply(entry, primary()).value());
        assertTrue(add("").apply(entry, primary()).flag());
        assertArrayEquals(
                refusal,
                new ListCommands.Set(1, bytes(half + "y"))
                        .apply(entry, primary())
                        .value());
        assertTrue(new ListCommands.Set(1, bytes(half.replace('x', 'y')))
                .apply(entry, primary())
                .flag());
        assertArrayEquals(
                refusal,
                new ListCommands.Insert(0, new byte[LegioList.MAX_BYTES + 1])
                        .apply(null, primary())
                        .value());
    }

    @Test
    void theOperationsCrossTheWire() throws Exception {
        byte[] entry = entry("a", "b");
        for (EntryCommand command : List.of(
                add("c"),
                new ListCommands.Insert(1, bytes("c")),
                new ListCommands.Set(1, bytes("")),
                new ListCommands.Remove(1),
                new ListCommands.Read(1, order(entry), 2),
                new ListCommands.Read(1, 5, 2))) {
            var out = new ByteArrayOutputStream();
            command.writeArguments(new DataOutputStream(out));
            var in = new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
            EntryCommand back = new BufferCommands().read(command.code(), in);
            assertEquals(-1, in.read());
            assertEquals(command.getClass(), back.getClass());
            assertEquals(command instanceof ListCommands.Read, back.isRead());
            var primary = primary();
            var expected = command.apply(entry, primary);
            var outcome = back.apply(entry, primary);
            assertArrayEquals(expected.written(), outcome.written());
            assertArrayEquals(expected.value(), outcome.value());
            assertEquals(expected.flag(), outcome.flag());
        }
        assertThrows(UnsupportedOperationException.class, () -> add("c").apply(entry));
    }

    @Test
    void aCorruptEntryIsRefused() {
        byte[] entry = entry("a", "b");
        ByteBuffer.wrap(entry).putInt(entry.length - 5, 1_000);
        assertThrows(UncheckedIOException.class, () -> found(entry, 0, 2));
        assertThrows(UncheckedIOException.class, () -> new ListCommands.Remove(1).apply(entry, primary()));
    }
}
