package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.EntryCommand;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The operations that append to and read a queue or topic entry on its primary. */
class BufferOperationsTest {

    private static List<byte[]> payloads(int from, int to) {
        return IntStream.range(from, to)
                .mapToObj(i -> ("m" + i).getBytes(StandardCharsets.UTF_8))
                .toList();
    }

    private static byte[] stored(EntryCommand.Outcome outcome) {
        return outcome.written();
    }

    @Test
    void aTopicAppendsAndDropsItsOldestWhenFull() {
        EntryCommand.Outcome first = new BufferCommands.BufferAppend(3, true, payloads(0, 2)).apply(null);
        assertEquals(new BufferEntry.Appended(0, 2), BufferEntry.Appended.decode(first.value()));
        EntryCommand.Outcome second = new BufferCommands.BufferAppend(3, true, payloads(2, 5)).apply(stored(first));
        assertEquals(new BufferEntry.Appended(2, 3), BufferEntry.Appended.decode(second.value()));
        BufferEntry entry = BufferEntry.decode(second.written());
        assertEquals(2, entry.oldest());
        assertEquals(5, entry.next());
    }

    @Test
    void aFullQueueAppendsNothingAndWritesNothing() {
        EntryCommand.Outcome full = new BufferCommands.BufferAppend(2, false, payloads(0, 3)).apply(null);
        assertEquals(new BufferEntry.Appended(0, 2), BufferEntry.Appended.decode(full.value()));
        EntryCommand.Outcome again = new BufferCommands.BufferAppend(2, false, payloads(3, 4)).apply(stored(full));
        assertEquals(0, BufferEntry.Appended.decode(again.value()).count());
        assertNull(again.written(), "nothing to write");
    }

    private static List<String> texts(byte[] raw) {
        return BufferEntry.items(raw).stream()
                .map(item -> item.sequence() + "=" + new String(item.payload(), StandardCharsets.UTF_8))
                .toList();
    }

    @Test
    void theListenersOfAQueueGetOnlyTheElementsConcerned() {
        var first = new BufferCommands.BufferAppend(9, false, payloads(0, 2));
        byte[] two = first.apply(null).written();
        assertEquals(List.of("0=m0", "1=m1"), texts(first.change(null, two).after()));

        var second = new BufferCommands.BufferAppend(9, false, payloads(2, 4));
        byte[] four = second.apply(two).written();
        assertNull(second.change(two, four).before());
        assertEquals(List.of("2=m2", "3=m3"), texts(second.change(two, four).after()));

        var poll = new BufferCommands.BufferPoll(9, -1);
        byte[] rest = poll.apply(four).written();
        assertEquals(List.of("0=m0"), texts(poll.change(four, rest).before()));
        assertNull(poll.change(four, rest).after());

        var topic = new BufferCommands.BufferAppend(9, true, payloads(4, 5));
        assertEquals(two, topic.change(two, four).before(), "a topic keeps both values");
        assertEquals(four, topic.change(two, four).after());
    }

    @Test
    void aReadSendsBackOnlyTheMessagesAsked() {
        byte[] entry = new BufferCommands.BufferAppend(100, true, payloads(0, 100))
                .apply(null)
                .written();
        EntryCommand.Outcome read = new BufferCommands.BufferRead(100, 97, 10).apply(entry);
        assertTrue(read.flag());
        assertNull(read.written());
        BufferEntry.Slice slice = BufferEntry.Slice.decode(read.value());
        assertEquals(0, slice.oldest());
        assertEquals(100, slice.next());
        assertEquals(97, slice.first());
        assertEquals(
                List.of("m97", "m98", "m99"),
                slice.payloads().stream()
                        .map(p -> new String(p, StandardCharsets.UTF_8))
                        .toList());
        assertTrue(read.value().length < 100, read.value().length + " bytes for three messages");
        BufferEntry.Slice bounds = BufferEntry.Slice.decode(new BufferCommands.BufferRead(100, Long.MAX_VALUE, 0)
                .apply(entry)
                .value());
        assertEquals(List.of(), bounds.payloads());
        assertEquals(100, bounds.next());
    }

    @Test
    void anotherCapacityIsRefusedAndNamed() {
        byte[] entry = new BufferCommands.BufferAppend(5, true, payloads(0, 1))
                .apply(null)
                .written();
        for (EntryCommand op : List.of(
                new BufferCommands.BufferRead(6, 0, 1), new BufferCommands.BufferAppend(6, true, payloads(1, 2)))) {
            EntryCommand.Outcome outcome = op.apply(entry);
            assertFalse(outcome.flag());
            assertNull(outcome.written());
            assertEquals(5, ByteBuffer.wrap(outcome.value()).getInt());
        }
    }

    @Test
    void theOperationsCrossTheWire() throws Exception {
        for (EntryCommand op : List.of(
                new BufferCommands.BufferRead(7, 3, 9),
                new BufferCommands.BufferPoll(7, 3),
                new BufferCommands.BufferDrain(7, 3, 5, 8, false),
                new BufferCommands.BufferDrain(7, -1, 5, 8, true),
                new BufferCommands.BufferAppend(7, false, payloads(0, 3)))) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            op.writeArguments(new DataOutputStream(bytes));
            EntryCommand back = new BufferCommands()
                    .read(op.code(), new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            if (op instanceof BufferCommands.BufferAppend append) {
                BufferCommands.BufferAppend other = (BufferCommands.BufferAppend) back;
                assertEquals(append.capacity(), other.capacity());
                assertEquals(append.overwrite(), other.overwrite());
                for (int i = 0; i < 3; i++) {
                    assertArrayEquals(append.payloads().get(i), other.payloads().get(i));
                }
            } else {
                assertEquals(op, back);
            }
        }
    }

    /** A count or a length beyond the bytes that follow is refused before anything is sized by it. */
    @Test
    void lengthsBeyondTheBytesLeftAreRefused() throws IOException {
        BufferEntry entry = BufferEntry.empty(10);
        entry.append(new byte[] {1, 2, 3}, false);
        byte[] raw = entry.encode();
        int items = Integer.BYTES + Long.BYTES;
        int payload = items + Integer.BYTES + Long.BYTES;
        byte[] slice = entry.slice(0, 10).encode();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new BufferCommands.BufferAppend(10, true, payloads(0, 2)).writeArguments(new DataOutputStream(bytes));
        for (int length : new int[] {Integer.MAX_VALUE, 100, -1}) {
            assertThrows(UncheckedIOException.class, () -> BufferEntry.decode(with(raw, items, length)));
            assertThrows(UncheckedIOException.class, () -> BufferEntry.decode(with(raw, payload, length)));
            assertThrows(UncheckedIOException.class, () -> BufferEntry.slice(with(raw, payload, length), 10, 0, 10));
            assertThrows(UncheckedIOException.class, () -> BufferEntry.take(with(raw, payload, length), -1, 9, 99));
            assertThrows(UncheckedIOException.class, () -> BufferEntry.Slice.decode(with(slice, 24, length)));
            assertThrows(
                    IOException.class,
                    () -> BufferCommands.BufferAppend.readArguments(
                            new BoundedInput(with(bytes.toByteArray(), Integer.BYTES + 1, length))));
        }
    }

    private static byte[] with(byte[] raw, int offset, int value) {
        byte[] changed = raw.clone();
        ByteBuffer.wrap(changed).putInt(offset, value);
        return changed;
    }

    @Test
    void aQueuePollTakesTheHeadOnThePrimary() {
        byte[] entry = stored(new BufferCommands.BufferAppend(5, false, payloads(0, 3)).apply(null));
        EntryCommand.Outcome first = new BufferCommands.BufferPoll(5, -1).apply(entry);
        assertEquals("m0", new String(first.value(), StandardCharsets.UTF_8));
        BufferEntry rest = BufferEntry.decode(stored(first));
        assertEquals(2, rest.items().size());
        assertEquals(1, rest.oldest());
        assertEquals(3, rest.next());
        EntryCommand.Outcome second = new BufferCommands.BufferPoll(5, -1).apply(stored(first));
        assertEquals("m1", new String(second.value(), StandardCharsets.UTF_8));
        EntryCommand.Outcome third = new BufferCommands.BufferPoll(5, -1).apply(stored(second));
        EntryCommand.Outcome empty = new BufferCommands.BufferPoll(5, -1).apply(stored(third));
        assertNull(empty.written(), "nothing to write when empty");
        assertNull(empty.value());
        assertEquals(3, BufferEntry.decode(stored(third)).next(), "the sequence goes on");
        assertNull(new BufferCommands.BufferPoll(5, -1).apply(null).written(), "an absent queue stays absent");
        assertFalse(new BufferCommands.BufferPoll(4, -1).apply(entry).flag(), "another capacity");
        EntryCommand.Outcome other = new BufferCommands.BufferPoll(5, 1).apply(entry);
        assertFalse(other.flag(), "the head is 0, not 1");
        assertNull(other.written());
        assertEquals(
                "m0",
                new String(new BufferCommands.BufferPoll(5, 0).apply(entry).value(), StandardCharsets.UTF_8));
    }

    private static BufferEntry.Slice drained(EntryCommand.Outcome outcome) {
        assertTrue(outcome.flag());
        return BufferEntry.Slice.decode(outcome.value());
    }

    private static List<String> texts(BufferEntry.Slice slice) {
        return slice.payloads().stream()
                .map(p -> new String(p, StandardCharsets.UTF_8))
                .toList();
    }

    private static BufferCommands.BufferDrain drain(long expected, int max, int maxBytes) {
        return new BufferCommands.BufferDrain(9, expected, max, maxBytes, false);
    }

    @Test
    void aDrainTakesTheFirstElementsInOneWrite() {
        byte[] entry = stored(new BufferCommands.BufferAppend(9, false, payloads(0, 5)).apply(null));
        EntryCommand.Outcome first = drain(-1, 3, 1000).apply(entry);
        assertEquals(List.of("m0", "m1", "m2"), texts(drained(first)));
        assertEquals(3, drained(first).oldest(), "what is left starts at 3");
        assertEquals(5, drained(first).next());
        assertEquals(List.of("3=m3", "4=m4"), texts(first.written()), "the sequences stay");
        assertEquals(
                List.of("0=m0", "1=m1", "2=m2"),
                texts(drain(-1, 3, 1000).change(entry, first.written()).before()));
        assertNull(drain(-1, 3, 1000).change(entry, first.written()).after());

        EntryCommand.Outcome rest = drain(-1, 3, 1000).apply(first.written());
        assertEquals(List.of("m3", "m4"), texts(drained(rest)));
        assertEquals(drained(rest).next(), drained(rest).oldest(), "nothing left");
        assertEquals(5, BufferEntry.decode(rest.written()).next(), "the sequence goes on");

        EntryCommand.Outcome empty = drain(-1, 3, 1000).apply(rest.written());
        assertNull(empty.written(), "nothing to write when empty");
        assertEquals(List.of(), texts(drained(empty)));
        assertEquals(drained(empty).next(), drained(empty).oldest());
        assertNull(drain(-1, 3, 1000).apply(null).written(), "an absent queue stays absent");
        assertEquals(List.of(), texts(drained(drain(-1, 3, 1000).apply(null))));
        EntryCommand.Outcome other = new BufferCommands.BufferDrain(4, -1, 3, 1000, false).apply(entry);
        assertFalse(other.flag(), "another capacity");
        assertNull(other.written());
        assertEquals(9, ByteBuffer.wrap(other.value()).getInt());
    }

    @Test
    void aDrainStopsBeforeTooManyBytesButTakesOneElement() {
        byte[] entry = stored(new BufferCommands.BufferAppend(9, false, payloads(0, 5)).apply(null));
        assertEquals(List.of("m0", "m1"), texts(drained(drain(-1, 9, 4).apply(entry))));
        assertEquals(List.of("m0", "m1"), texts(drained(drain(-1, 9, 5).apply(entry))));
        assertEquals(List.of("m0"), texts(drained(drain(-1, 9, 0).apply(entry))));
    }

    @Test
    void aCheckedDrainTakesOnlyTheElementsThatFollowTheExpectedOne() {
        byte[] entry = stored(new BufferCommands.BufferAppend(9, false, payloads(0, 5)).apply(null));
        var peek = new BufferCommands.BufferDrain(9, -1, 3, 1000, true);
        assertTrue(peek.isRead() && !drain(-1, 3, 1000).isRead());
        assertNull(peek.apply(entry).written());
        assertEquals(List.of("m0", "m1", "m2"), texts(drained(peek.apply(entry))));
        assertEquals(0, drained(peek.apply(entry)).first());

        assertEquals(List.of("m0", "m1", "m2"), texts(drained(drain(0, 3, 1000).apply(entry))));
        EntryCommand.Outcome late =
                drain(0, 3, 1000).apply(drain(-1, 1, 1000).apply(entry).written());
        assertNull(late.written(), "another reader took the first one");
        assertEquals(List.of(), texts(drained(late)));
        assertEquals(1, drained(late).oldest());

        BufferEntry holed = BufferEntry.decode(entry);
        holed.items().removeIf(item -> item.sequence() == 1);
        EntryCommand.Outcome before = drain(0, 3, 1000).apply(holed.encode());
        assertEquals(List.of("m0"), texts(drained(before)), "the third one was not among those checked");
        assertEquals(2, drained(before).oldest());
        assertEquals(List.of("m0", "m2", "m3"), texts(drained(drain(-1, 3, 1000).apply(holed.encode()))));
    }

    private static EntryCommand.Primary since(long floor) {
        return new EntryCommand.Primary(1_000L << 16, "a/1", floor);
    }

    @Test
    void theNumbersOfATopicCreatedAgainFollowItsDestruction() {
        long floor = 900L << 16;
        var first = new BufferCommands.BufferAppend(3, true, payloads(0, 2)).apply(null, since(floor));
        long start = BufferEntry.Appended.decode(first.value()).first();
        assertTrue(start >= floor, start + " below " + floor);
        var next = new BufferCommands.BufferAppend(3, true, payloads(2, 3)).apply(first.written(), since(floor));
        assertEquals(start + 2, BufferEntry.Appended.decode(next.value()).first());

        var slice = BufferEntry.Slice.decode(new BufferCommands.BufferRead(3, 1, 10)
                .apply(null, since(floor))
                .value());
        assertEquals(start, slice.start(), "a reader of the old topic learns where the new one starts");
        assertEquals(
                0,
                BufferEntry.Appended.decode(new BufferCommands.BufferAppend(3, true, payloads(0, 1))
                                .apply(null, since(0))
                                .value())
                        .first(),
                "never destroyed: from 0");
    }

    @Test
    void theMeasuresOfABufferAreReadWithoutItsElements() {
        byte[] entry = new BufferCommands.BufferAppend(3, true, payloads(0, 5))
                .apply(null)
                .written();
        assertEquals(
                java.util.Map.of(
                        "elements", 3L, "capacity", 3L, "bytes", 6L, "oldest-sequence", 2L, "next-sequence", 5L),
                BufferEntry.measures(entry));
        assertEquals(0L, BufferEntry.measures(null).get("elements"));
    }
}
