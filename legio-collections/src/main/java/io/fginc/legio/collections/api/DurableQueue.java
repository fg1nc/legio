package io.fginc.legio.collections.api;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.collections.BufferCommands;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/// Small replicated FIFO with explicit acknowledgement. A reservation keeps the head
/// in place. After a consumer stops, another may reserve the same message when the
/// lease expires. Make effects idempotent by message ID. A clock jump may advance
/// or delay redelivery. A stale receipt cannot remove a redelivered message.
///
/// Each operation reads the entire queue and writes use a conditional replacement
/// on one primary with [Consistency#ALL]. Requires a connected cluster and all
/// configured replicas. No consensus or exactly-once effect across network partitions.
/// A failed write may have taken effect. For recovery after a complete shutdown,
/// explicitly enable persistence of [#STORAGE] on every data member.
///
/// @param <E> payload type supported by each consumer's member serializer
public final class DurableQueue<E> {
    /// Reserved map holding messages and reservations. Patterns do not select it.
    public static final String STORAGE = BufferCommands.SERVICE.dataPrefix() + BufferCommands.DURABLE_QUEUES;

    private static final int ATTEMPTS = 100;

    /// A message and its current lease.
    /// @param id stable across all attempts to process this message
    /// @param receipt unique token for this reservation
    /// @param expiresAt time in epoch milliseconds when another consumer may reserve the head
    /// @param value decoded payload
    /// @param <E> payload type
    public record Delivery<E>(UUID id, UUID receipt, long expiresAt, E value) {}

    private record Message(UUID id, byte[] payload) {}

    private record State(int capacity, List<Message> items, UUID receipt, long expiresAt) {
        State {
            items = List.copyOf(items);
        }
    }

    private final String name;
    private final int capacity;
    private final MemberContext member;
    private final LegioMap<String, State> storage;

    private DurableQueue(LegioNode node, String name, int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("Expected a positive capacity");
        this.name = TextEntries.mapName(name);
        this.capacity = capacity;
        this.member = MemberContext.of(node);
        storage = member.maps(BufferCommands.SERVICE)
                .<String, State>dataMap(BufferCommands.DURABLE_QUEUES)
                .withConsistency(Consistency.ALL);
    }

    /// Opens a member handle. The first successful offer fixes the capacity.
    /// @param node connected member
    /// @param name shared queue name
    /// @param capacity maximum message count, including the reserved head
    /// @param <E> payload type
    /// @return handle for this queue
    public static <E> DurableQueue<E> on(LegioNode node, String name, int capacity) {
        return new DurableQueue<>(node, name, capacity);
    }

    /// Appends a message. Repeating an uncertain offer may append a duplicate.
    /// @param value non-null payload
    /// @return stable message ID, or null if full
    public UUID offer(E value) {
        var message = new Message(UUID.randomUUID(), member.serializer().toBytes(Objects.requireNonNull(value)));
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            State before = read();
            if (before == null) {
                if (storage.putIfAbsent(name, new State(capacity, List.of(message), null, 0)) == null)
                    return message.id();
            } else {
                if (before.items().size() >= capacity) return null;
                var items = new ArrayList<>(before.items());
                items.add(message);
                if (storage.replace(name, before, new State(capacity, items, before.receipt(), before.expiresAt())))
                    return message.id();
            }
        }
        throw contended();
    }

    /// Reserves only the head. No other item is delivered until it is acknowledged.
    /// @param lease duration of at least one millisecond
    /// @return reservation, or null when empty or already reserved
    @SuppressWarnings("unchecked")
    public Delivery<E> reserve(Duration lease) {
        long millis = lease.toMillis();
        if (millis < 1) throw new IllegalArgumentException("Expected a lease of at least one millisecond");
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            State before = read();
            if (before == null || before.items().isEmpty()) return null;
            long now = member.clock().millis();
            if (before.receipt() != null && now < before.expiresAt()) return null;
            var head = before.items().getFirst();
            E payload = (E) member.serializer().fromBytes(head.payload());
            var reserved = new State(capacity, before.items(), UUID.randomUUID(), Math.addExact(now, millis));
            if (storage.replace(name, before, reserved))
                return new Delivery<>(head.id(), reserved.receipt(), reserved.expiresAt(), payload);
        }
        throw contended();
    }

    /// Removes the head only if its receipt is still current. Expiration permits
    /// redelivery. The next reservation invalidates the previous receipt.
    /// @param receipt reservation token
    /// @return whether this call removed the item
    public boolean acknowledge(UUID receipt) {
        return complete(receipt, true);
    }

    /// Makes the head available immediately without removing it.
    /// @param receipt reservation token
    /// @return whether this call released the reservation
    public boolean release(UUID receipt) {
        return complete(receipt, false);
    }

    private boolean complete(UUID receipt, boolean remove) {
        Objects.requireNonNull(receipt);
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            State before = read();
            if (before == null || !receipt.equals(before.receipt())) return false;
            var items = before.items();
            var after = new State(capacity, remove ? items.subList(1, items.size()) : items, null, 0);
            if (storage.replace(name, before, after)) return true;
        }
        throw contended();
    }

    private State read() {
        var state = storage.get(name);
        if (state != null && state.capacity() != capacity)
            throw new IllegalArgumentException("Queue capacity mismatch");
        return state;
    }

    private static LegioException contended() {
        return new LegioException("Concurrent modifications prevented queue update");
    }
}
