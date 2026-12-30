package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.spi.EntryCommand;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The operations that change and read the values of one key on its primary. */
class MultiMapCommandsTest {
    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] entry(String... values) {
        byte[] entry = null;
        for (String value : values)
            entry = new MultiMapCommands.Add(bytes(value)).apply(entry).written();
        return entry;
    }

    private static List<String> texts(byte[] entry) {
        return MultiMapCommands.values(entry).stream()
                .map(value -> new String(value, StandardCharsets.UTF_8))
                .toList();
    }

    @Test
    void valuesKeepTheOrderOfTheirFirstAddition() {
        byte[] entry = entry("b", "", "a");
        byte[] before = entry.clone();
        var again = new MultiMapCommands.Add(bytes("b")).apply(entry);
        assertFalse(again.flag());
        assertNull(again.written());
        assertNull(again.value());
        assertEquals(List.of("b", "", "a"), texts(entry));
        assertEquals(List.of("b", "", "a", "ab"), texts(entry("b", "", "a", "ab")));
        assertArrayEquals(before, entry, "a command never changes the stored bytes");
        assertEquals(
                3,
                ByteBuffer.wrap(new MultiMapCommands.Count().apply(entry).value())
                        .getInt());
    }

    @Test
    void aRemovalTakesOneValueAndTheLastOneTakesTheEntry() {
        byte[] entry = entry("a", "b", "c");
        for (String value : List.of("a", "b", "c")) {
            var rest = new MultiMapCommands.Remove(bytes(value)).apply(entry);
            assertTrue(rest.flag());
            assertEquals(
                    List.of("a", "b", "c").stream()
                            .filter(v -> !v.equals(value))
                            .toList(),
                    texts(rest.written()));
        }
        assertFalse(new MultiMapCommands.Remove(bytes("d")).apply(entry).flag());
        var last = new MultiMapCommands.Remove(bytes("a")).apply(entry("a"));
        assertTrue(last.flag() && last.removed());
        assertNull(last.written());
        var all = new MultiMapCommands.RemoveAll().apply(entry);
        assertTrue(all.flag() && all.removed());
        assertEquals(List.of("a", "b", "c"), texts(all.value()));
        for (EntryCommand command :
                List.of(new MultiMapCommands.Remove(bytes("a")), new MultiMapCommands.RemoveAll())) {
            var absent = command.apply(null);
            assertFalse(absent.flag() || absent.removed());
        }
    }

    @Test
    void aFullKeyRefusesOnlyNewValues() {
        ByteBuffer full = ByteBuffer.allocate(4 + LegioMultiMap.MAX_VALUES * 8).putInt(LegioMultiMap.MAX_VALUES);
        for (int i = 0; i < LegioMultiMap.MAX_VALUES; i++) full.putInt(4).putInt(i);
        byte[] entry = full.array();
        var refused = new MultiMapCommands.Add(bytes("new")).apply(entry);
        assertNull(refused.written());
        assertArrayEquals(new byte[] {MultiMapCommands.TOO_MANY_VALUES}, refused.value());
        var known = new MultiMapCommands.Add(new byte[4]).apply(entry);
        assertNull(known.value(), "already held: not a refusal");
        assertFalse(known.flag());
    }

    @Test
    void theBytesOfTheValuesAloneCount() {
        byte[] half = new byte[LegioMultiMap.MAX_BYTES / 2];
        byte[] other = new byte[LegioMultiMap.MAX_BYTES / 2];
        other[0] = 1;
        byte[] entry = new MultiMapCommands.Add(half).apply(null).written();
        entry = new MultiMapCommands.Add(other).apply(entry).written();
        assertEquals(2, MultiMapCommands.values(entry).size());
        assertArrayEquals(
                new byte[] {MultiMapCommands.TOO_MANY_BYTES},
                new MultiMapCommands.Add(new byte[] {7}).apply(entry).value());
        assertArrayEquals(
                new byte[] {MultiMapCommands.TOO_MANY_BYTES},
                new MultiMapCommands.Add(new byte[LegioMultiMap.MAX_BYTES + 1])
                        .apply(null)
                        .value());
    }

    @Test
    void theOperationsCrossTheWire() throws Exception {
        byte[] entry = entry("a", "b");
        for (EntryCommand command : List.of(
                new MultiMapCommands.Add(bytes("c")),
                new MultiMapCommands.Remove(bytes("a")),
                new MultiMapCommands.RemoveAll(),
                new MultiMapCommands.Values(),
                new MultiMapCommands.Count())) {
            var out = new ByteArrayOutputStream();
            command.writeArguments(new DataOutputStream(out));
            var in = new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
            EntryCommand back = new BufferCommands().read(command.code(), in);
            assertEquals(-1, in.read());
            assertEquals(command.getClass(), back.getClass());
            assertEquals(command.isRead(), back.isRead());
            var expected = command.apply(entry);
            var outcome = back.apply(entry);
            assertArrayEquals(expected.written(), outcome.written());
            assertArrayEquals(expected.value(), outcome.value());
        }
        assertThrows(
                IOException.class,
                () -> new BufferCommands().read((byte) 99, new DataInputStream(new ByteArrayInputStream(new byte[0]))));
    }
}
