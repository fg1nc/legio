package io.fginc.legio.collections;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.spi.EntryCommand;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Objects;

/**
 * One partition entry per small queue or topic ({@link BufferEntry}). CAS commits contents and
 * positions together, using the map primary's atomic operations and backup policy. Appends and
 * reads by sequence and taking a queue's first elements run on the primary
 * ({@link BufferCommands.BufferAppend}, {@link BufferCommands.BufferRead},
 * {@link BufferCommands.BufferPoll}, {@link BufferCommands.BufferDrain}): only the elements concerned
 * cross the network, not the whole entry. A topic subscriber's cursor is an entry of its own, in
 * the map {@code <reserved>.<kind>-cursors}: moving it writes 8 bytes, not the topic. The rarer
 * whole-entry changes (removing an element in the middle by the iterator) read the entry and write
 * it back by compare-and-set. Only payloads use the application serializer. Sequence numbers distinguish equal elements
 * and prevent ABA on emptying/refilling.
 * A handle writes nothing: an absent structure reads as empty, and the first write stores it with
 * its capacity, which later handles must then share.
 */
final class ReplicatedBuffer<E> {
    /** The entry as read, changed in place, then written back by {@link #commit}. */
    static final class State {
        private final byte[] original;
        private final BufferEntry entry;
        final long next;
        final Deque<BufferEntry.Item> items;

        State(byte[] original, BufferEntry entry) {
            this.original = original;
            this.entry = entry;
            this.next = entry.next();
            this.items = entry.items();
        }

        long oldest() {
            return entry.oldest();
        }
    }

    private final MemberContext node;
    private final ServiceMaps maps;
    private final String map;
    private final String cursors;
    private final byte[] key;
    final int capacity;

    ReplicatedBuffer(MemberContext node, String kind, String name, int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be positive");
        this.node = node;
        this.maps = node.maps(BufferCommands.SERVICE);
        this.map = kind;
        this.cursors = map + "-cursors";
        this.key = name.getBytes(StandardCharsets.UTF_8);
        this.capacity = capacity;
        slice(0, 0); // an existing structure must have this capacity; an absent one is created by its first write
    }

    boolean sameQueue(ReplicatedBuffer<?> other) {
        return node.clusterName().equals(other.node.clusterName()) && Arrays.equals(key, other.key);
    }

    State read() {
        byte[] raw = maps.readData(map, key);
        if (raw == null) return new State(null, BufferEntry.empty(capacity));
        BufferEntry entry = BufferEntry.decode(raw);
        checkCapacity(entry.capacity());
        return new State(raw, entry);
    }

    boolean commit(State state) {
        byte[] update = state.entry.encode();
        return maps.compareData(map, key, state.original, update);
    }

    long append(E value, boolean overwrite) {
        BufferEntry.Appended appended = appendAll(List.of(value), overwrite);
        return appended.count() == 0 ? -1 : appended.first();
    }

    /**
     * Appends {@code values} in order, in one operation on the primary; when full, drops the oldest
     * elements if {@code overwrite}, else stops.
     */
    BufferEntry.Appended appendAll(List<? extends E> values, boolean overwrite) {
        return append(encode(values), overwrite);
    }

    List<byte[]> encode(List<? extends E> values) {
        List<byte[]> payloads = new ArrayList<>(values.size());
        for (E value : values) {
            payloads.add(encode(value));
        }
        return payloads;
    }

    byte[] encode(E value) {
        return node.serializer().toBytes(Objects.requireNonNull(value));
    }

    /** {@link #appendAll} for elements already serialized. */
    BufferEntry.Appended append(List<byte[]> payloads, boolean overwrite) {
        EntryCommand.Reply result =
                maps.execute(map, key, new BufferCommands.BufferAppend(capacity, overwrite, payloads));
        if (!result.flag()) checkCapacity(ByteBuffer.wrap(result.value()).getInt());
        return BufferEntry.Appended.decode(result.value());
    }

    /** Takes the head of a queue on the primary; {@code null} when empty. */
    byte[] poll() {
        return poll(-1);
    }

    /**
     * Takes the head of a queue on the primary if its sequence is {@code expected} (-1: whatever it
     * is). {@code null} when empty, or when the head is another one: {@link #NOT_HEAD}.
     */
    byte[] poll(long expected) {
        EntryCommand.Reply result = maps.execute(map, key, new BufferCommands.BufferPoll(capacity, expected));
        if (!result.flag()) {
            if (result.value() == null) return NOT_HEAD;
            checkCapacity(ByteBuffer.wrap(result.value()).getInt());
        }
        return result.value();
    }

    /** What {@link #poll(long)} answers when the head is not the one expected. */
    static final byte[] NOT_HEAD = new byte[0];

    /** Most elements that one operation takes from a queue or adds to it: what a lost answer can lose. */
    static final int BATCH = 128;

    /** Most bytes of elements for one operation on a queue. A larger element goes alone. */
    static final int BATCH_BYTES = 1024 * 1024;

    /**
     * Takes the first elements of a queue on the primary, at most {@code max} and one batch.
     *
     * @param expected the sequence of the first one, -1 for any: see {@link BufferCommands.BufferDrain}
     */
    BufferEntry.Slice drain(long expected, int max) {
        return drain(expected, max, false);
    }

    /** What {@link #drain} would take, left in the queue. */
    BufferEntry.Slice peek(int max) {
        return drain(-1, max, true);
    }

    private BufferEntry.Slice drain(long expected, int max, boolean peek) {
        EntryCommand.Reply result = maps.execute(
                map, key, new BufferCommands.BufferDrain(capacity, expected, Math.min(max, BATCH), BATCH_BYTES, peek));
        if (!result.flag()) checkCapacity(ByteBuffer.wrap(result.value()).getInt());
        return BufferEntry.Slice.decode(result.value());
    }

    /** The key of {@code subscriber}'s cursor: this structure's name, then the subscriber's. */
    private byte[] cursorKey(String subscriber) {
        byte[] name = subscriber.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Integer.BYTES + key.length + name.length)
                .putInt(key.length)
                .put(key)
                .put(name)
                .array();
    }

    /** The sequence of the next element {@code subscriber} reads; -1 when it has no cursor. */
    long cursor(String subscriber) {
        byte[] raw = maps.readData(cursors, cursorKey(subscriber));
        return raw == null ? -1 : ByteBuffer.wrap(raw).getLong();
    }

    /**
     * Moves {@code subscriber}'s cursor from {@code expected} (-1: none yet) to {@code next}, if
     * nobody moved it meanwhile.
     */
    boolean moveCursor(String subscriber, long expected, long next) {
        byte[] update = ByteBuffer.allocate(Long.BYTES).putLong(next).array();
        byte[] previous = expected < 0
                ? null
                : ByteBuffer.allocate(Long.BYTES).putLong(expected).array();
        return maps.compareData(cursors, cursorKey(subscriber), previous, update);
    }

    /** The elements from sequence {@code from} on, at most {@code max}, read on the primary. */
    BufferEntry.Slice slice(long from, int max) {
        EntryCommand.Reply result = maps.execute(map, key, new BufferCommands.BufferRead(capacity, from, max));
        if (!result.flag()) checkCapacity(ByteBuffer.wrap(result.value()).getInt());
        return BufferEntry.Slice.decode(result.value());
    }

    private void checkCapacity(int stored) {
        if (stored != capacity) throw new IllegalArgumentException("Existing capacity is " + stored);
    }

    @SuppressWarnings("unchecked")
    E decode(BufferEntry.Item item) {
        return (E) node.serializer().fromBytes(item.payload());
    }

    @SuppressWarnings("unchecked")
    E decode(byte[] payload) {
        return (E) node.serializer().fromBytes(payload);
    }
}
