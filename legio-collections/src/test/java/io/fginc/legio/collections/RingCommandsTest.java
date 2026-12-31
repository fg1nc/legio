package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.spi.EntryCommand;
import io.fginc.legio.spi.EntryCommand.Primary;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The operations that add to and read a ring buffer on its primary. */
class RingCommandsTest {
    private static final int CAPACITY = 3;
    private static final Primary FIRST = at(1_000, "a/1");
    /** The number of the first element that {@link #FIRST} adds. */
    private static final long START = RingCommands.start(FIRST);

    private static Primary at(long millis, String term) {
        return new Primary(millis << 16, term);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static EntryCommand.Outcome add(byte[] entry, Primary primary, String value) {
        return new RingCommands.Add(CAPACITY, true, bytes(value)).apply(entry, primary);
    }

    private static long sequence(EntryCommand.Outcome outcome) {
        assertTrue(outcome.flag());
        return ByteBuffer.wrap(outcome.value()).getLong();
    }

    private static byte[] entry(Primary primary, int from, int to, byte[] before) {
        for (int i = from; i < to; i++) before = add(before, primary, "v" + i).written();
        return before;
    }

    private static RingCommands.Found found(byte[] entry, long from, int max) {
        var outcome = new RingCommands.Read(CAPACITY, from, max).apply(entry);
        assertTrue(outcome.flag(), "position " + from);
        assertNull(outcome.written());
        return RingCommands.Found.decode(outcome.value());
    }

    private static List<Long> sequences(byte[] entry, long from, int max) {
        return found(entry, from, max).items().stream()
                .map(BufferEntry.Item::sequence)
                .toList();
    }

    private static RingCommands.Gap gap(byte[] entry, long from) {
        var outcome = new RingCommands.Read(CAPACITY, from, 10).apply(entry);
        assertFalse(outcome.flag(), "position " + from);
        assertEquals(RingCommands.Gap.BYTES, outcome.value().length);
        return RingCommands.Gap.decode(outcome.value());
    }

    @Test
    void sequencesFollowOneAnotherOverSeveralTurns() {
        byte[] entry = null;
        for (int i = 0; i < 4 * CAPACITY; i++) {
            // The clock goes on, but the run keeps its own numbers.
            var added = add(entry, at(1_000 + i, "a/1"), "v" + i);
            assertEquals(START + i, sequence(added));
            entry = added.written();
            var kept = found(entry, LegioRingBuffer.OLDEST, 10);
            int first = Math.max(0, i - CAPACITY + 1);
            assertEquals(START + first, kept.oldest());
            assertEquals(START + i + 1, kept.next());
            assertEquals(i - first + 1, kept.size());
            assertEquals(kept.size(), kept.items().size());
            assertArrayEquals(bytes("v" + i), kept.items().getLast().payload());
        }
    }

    @Test
    void aReadAnswersFromTheOldestTheMiddleOrTheEnd() {
        byte[] entry = entry(FIRST, 0, 3, null);
        byte[] before = entry.clone();
        assertEquals(List.of(START, START + 1), sequences(entry, LegioRingBuffer.OLDEST, 2));
        assertEquals(List.of(START, START + 1, START + 2), sequences(entry, 0, 10), "0 = before the first element");
        assertEquals(List.of(START + 1, START + 2), sequences(entry, START + 1, 10));
        assertEquals(List.of(), sequences(entry, START + 3, 10), "not added yet");
        assertEquals(List.of(), sequences(entry, LegioRingBuffer.OLDEST, 0), "the bounds alone");
        assertArrayEquals(before, entry, "a command never changes the stored bytes");
    }

    @Test
    void anAbsentBufferIsEmpty() {
        for (long from : new long[] {LegioRingBuffer.OLDEST, 0}) {
            var none = found(null, from, 10);
            assertEquals(0, none.next());
            assertEquals(0, none.size());
        }
        assertEquals(new RingCommands.Gap(0, 0), gap(null, START), "it had elements, all lost");
    }

    @Test
    void anOverwrittenPositionIsGone() {
        byte[] entry = entry(FIRST, 0, 5, null);
        var gone = new RingCommands.Gap(START + 2, START + 2);
        assertEquals(gone, gap(entry, 0));
        assertEquals(gone, gap(entry, START));
        assertEquals(gone, gap(entry, START + 1));
        assertEquals(List.of(START + 2, START + 3, START + 4), sequences(entry, START + 2, 10));
    }

    @Test
    void aPositionAfterTheEndIsGone() {
        byte[] entry = entry(FIRST, 0, 2, null);
        assertEquals(new RingCommands.Gap(START, START + 2), gap(entry, START + 3));
    }

    @Test
    void anotherPrimaryJumpsAndReadersCrossTheJump() {
        byte[] entry = entry(FIRST, 0, 2, null);
        Primary second = at(1_005, "b/2");
        long later = RingCommands.start(second);
        entry = add(entry, second, "v2").written();
        assertEquals(List.of(START, START + 1, later), sequences(entry, LegioRingBuffer.OLDEST, 10));
        assertEquals(List.of(later), sequences(entry, START + 2, 10), "nothing known is missing");
        assertEquals(new RingCommands.Gap(START, later), gap(entry, START + 3), "a number that was lost");
        assertEquals(new RingCommands.Gap(START, later), gap(entry, later - 1));

        // The two elements before the jump are overwritten: it stays crossed.
        entry = entry(at(1_006, "b/2"), 3, 5, entry);
        assertEquals(List.of(later, later + 1, later + 2), sequences(entry, START + 2, 10));
        assertEquals(new RingCommands.Gap(later, later), gap(entry, START + 1));
    }

    @Test
    void aPrimaryThatMissedAdditionsGivesNoNumberAgain() {
        var given = new HashSet<Long>();
        byte[] stale = entry(FIRST, 0, 2, null);
        byte[] entry = stale;
        for (int i = 0; i < 4; i++) {
            var added = add(entry, FIRST, "seen");
            assertTrue(given.add(sequence(added)));
            entry = added.written();
        }
        for (byte[] copy : new byte[][] {stale, null}) {
            var added = add(copy, at(copy == null ? 1_007 : 1_006, "b/2"), "after");
            assertTrue(given.add(sequence(added)));
            long read = START + 6;
            assertEquals(sequence(added), gap(added.written(), read).resumeAt(), "the reader hears of the loss");
        }
        assertEquals(new RingCommands.Gap(START, START + 2), gap(stale, START + 6));
    }

    @Test
    void aRunEndsWithTheNumbersOfItsMillisecond() {
        // hashCode of the term = 65535: the run starts at the last number of its millisecond.
        Primary last = at(1_000, "\uffff");
        byte[] entry = add(null, last, "x").written();
        long end = RingCommands.start(last) + 1;
        assertEquals(1_001L << 16, end);
        Primary later = at(1_009, "\uffff");
        assertEquals(RingCommands.start(later), sequence(add(entry, later, "y")));
        // Whatever the clock says, the numbers grow.
        assertEquals(end, sequence(add(entry, FIRST, "y")));
        assertEquals(end, sequence(add(entry, new Primary(5, "b/2"), "y")));
    }

    @Test
    void twoPrimariesInTheSameMillisecondStartApart() {
        long other = RingCommands.start(at(1_000, "b/1"));
        assertEquals(START >> 16, other >> 16);
        assertTrue(Math.abs(START - other) > CAPACITY);
    }

    @Test
    void aFullBufferRefusesOnlyWhenAsked() {
        byte[] entry = entry(FIRST, 0, CAPACITY, null);
        var refused = new RingCommands.Add(CAPACITY, false, bytes("no")).apply(entry, FIRST);
        assertEquals(LegioRingBuffer.FULL, sequence(refused));
        assertNull(refused.written());
        assertEquals(START + CAPACITY, sequence(add(entry, FIRST, "yes")));
        var room = new RingCommands.Add(CAPACITY, false, bytes("ok")).apply(entry(FIRST, 0, 2, null), FIRST);
        assertEquals(START + 2, sequence(room));
        assertNotNull(room.written());
    }

    @Test
    void theBytesOfTheElementsAreLimitedTogether() {
        byte[] large = new byte[LegioRingBuffer.MAX_ELEMENT_BYTES];
        byte[] entry = null;
        for (int i = 0; i < 4; i++)
            entry = new RingCommands.Add(9, false, large).apply(entry, FIRST).written();
        assertEquals(LegioRingBuffer.FULL, sequence(new RingCommands.Add(9, false, bytes("x")).apply(entry, FIRST)));
        assertEquals(START + 4, sequence(new RingCommands.Add(9, false, new byte[0]).apply(entry, FIRST)));
        entry = new RingCommands.Add(9, true, bytes("x")).apply(entry, FIRST).written();
        var kept = RingCommands.Found.decode(
                new RingCommands.Read(9, LegioRingBuffer.OLDEST, 0).apply(entry).value());
        assertEquals(4, kept.size(), "one large element made room");
        assertEquals(START + 1, kept.oldest());
    }

    @Test
    void anotherCapacityIsRefusedWithTheOneStored() {
        byte[] entry = entry(FIRST, 0, 1, null);
        for (var outcome : List.of(
                new RingCommands.Add(4, true, bytes("x")).apply(entry, FIRST),
                new RingCommands.Read(4, LegioRingBuffer.OLDEST, 1).apply(entry))) {
            assertFalse(outcome.flag());
            assertNull(outcome.written());
            assertEquals(Integer.BYTES, outcome.value().length);
            assertEquals(CAPACITY, ByteBuffer.wrap(outcome.value()).getInt());
        }
    }

    @Test
    void theOperationsCrossTheWire() throws Exception {
        byte[] entry = entry(FIRST, 0, 2, null);
        for (EntryCommand command : List.of(
                new RingCommands.Add(CAPACITY, true, bytes("x")),
                new RingCommands.Add(2, false, bytes("x")),
                new RingCommands.Read(CAPACITY, START + 1, 7))) {
            var out = new ByteArrayOutputStream();
            command.writeArguments(new DataOutputStream(out));
            var in = new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
            EntryCommand back = new BufferCommands().read(command.code(), in);
            assertEquals(-1, in.read());
            assertEquals(command.isRead(), back.isRead());
            var expected = command.apply(entry, FIRST);
            var outcome = back.apply(entry, FIRST);
            assertArrayEquals(expected.written(), outcome.written());
            assertArrayEquals(expected.value(), outcome.value());
            assertEquals(expected.flag(), outcome.flag());
        }
        assertThrows(UnsupportedOperationException.class, () -> new RingCommands.Add(1, true, new byte[0]).apply(null));
    }

    @Test
    void theNumbersOfABufferCreatedAgainFollowItsDestruction() {
        long floor = (2_000L << 16) + 7;
        // The clock of the new primary is behind the destruction.
        var primary = new Primary(1_000L << 16, "b/1", floor);
        long first = sequence(add(null, primary, "v"));
        assertTrue(first > START + (1L << 20), "far past the old numbers: " + first);
        assertTrue(first >= RingCommands.start(at(2_000, "a/1")), first + " is before the destruction");
    }
}
