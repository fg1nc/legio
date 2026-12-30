package io.fginc.legio.collections;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.protocol.RingBufferWire;
import io.fginc.legio.spi.EntryCommand;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * A ring buffer of texts: one partition entry ({@link RingCommands}). A handle writes nothing: an absent
 * buffer reads as empty, and the first addition stores it with its capacity.
 */
final class RingBuffer implements LegioRingBuffer<String> {
    /** Pauses between two reads of the primary while waiting: doubled from the first to the last. */
    private static final Duration FIRST_PAUSE = Duration.ofMillis(10);

    private static final Duration LAST_PAUSE = Duration.ofMillis(200);

    private final MemberContext node;
    private final ServiceMaps maps;
    private final String name;
    private final int capacity;

    RingBuffer(MemberContext node, String name, int capacity) {
        this.node = node;
        this.maps = node.maps(BufferCommands.SERVICE);
        this.name = name;
        this.capacity = RingBufferWire.capacity(capacity);
    }

    private EntryCommand.Reply execute(EntryCommand command) {
        var reply = maps.execute(RingCommands.RINGS, name.getBytes(UTF_8), command);
        if (!reply.flag() && reply.value().length == Integer.BYTES)
            throw new IllegalArgumentException(
                    "Existing capacity is " + ByteBuffer.wrap(reply.value()).getInt());
        return reply;
    }

    private RingCommands.Found find(long from, int max) {
        var reply = execute(new RingCommands.Read(capacity, from, max));
        if (reply.flag()) return RingCommands.Found.decode(reply.value());
        var gap = RingCommands.Gap.decode(reply.value());
        throw new SequenceGoneException(name, from, gap.oldest(), gap.resumeAt());
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public int capacity() {
        return capacity;
    }

    @Override
    public long add(String element, Overflow overflow) {
        boolean overwrite = Objects.requireNonNull(overflow) == Overflow.OVERWRITE_OLDEST;
        var reply = execute(new RingCommands.Add(capacity, overwrite, RingBufferWire.element(element)));
        return ByteBuffer.wrap(reply.value()).getLong();
    }

    @Override
    public Batch<String> read(long from, int max) {
        RingBufferWire.range(from, max);
        List<Element<String>> elements = find(from, max).items().stream()
                .map(item -> new Element<>(item.sequence(), new String(item.payload(), UTF_8)))
                .toList();
        return new Batch<>(
                elements,
                elements.isEmpty() ? Math.max(0, from) : elements.getLast().sequence() + 1);
    }

    @Override
    public Batch<String> read(long from, int max, Duration timeout) throws InterruptedException {
        RingBufferWire.range(from, max);
        Duration wait = Duration.ofMillis(Services.waitMillis(timeout));
        long start = node.clock().nanos();
        Duration pause = FIRST_PAUSE;
        while (true) {
            if (Thread.interrupted()) throw new InterruptedException();
            Batch<String> batch;
            try {
                batch = read(from, max);
            } catch (LegioException e) {
                if (Thread.interrupted()) throw new InterruptedException();
                throw e;
            }
            Duration left = wait.minusNanos(node.clock().nanos() - start);
            if (!batch.elements().isEmpty() || !left.isPositive()) return batch;
            node.scheduler().sleep(left.compareTo(pause) < 0 ? left : pause);
            pause = pause.multipliedBy(2);
            if (pause.compareTo(LAST_PAUSE) > 0) pause = LAST_PAUSE;
        }
    }

    @Override
    public Bounds bounds() {
        var found = find(OLDEST, 0);
        return new Bounds(found.oldest(), found.next() - 1, found.size());
    }
}
