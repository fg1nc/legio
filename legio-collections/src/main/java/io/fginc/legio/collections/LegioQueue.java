package io.fginc.legio.collections;

import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** A FIFO for small jobs. Blocking operations recheck the owner through the node scheduler. */
final class LegioQueue<E> extends AbstractQueue<E> implements BlockingQueue<E> {
    private final ReplicatedBuffer<E> buffer;
    private final MemberContext node;
    private final Class<E> elementType;

    LegioQueue(MemberContext node, String name, int capacity, Class<E> elementType) {
        this.elementType = elementType;
        this.node = node;
        buffer = new ReplicatedBuffer<>(node, BufferCommands.QUEUES, name, capacity);
    }

    private E checked(E value) {
        return elementType == null ? value : elementType.cast(value);
    }

    @Override
    public int size() {
        BufferEntry.Slice bounds = buffer.slice(0, 0);
        return (int) (bounds.next() - bounds.oldest());
    }

    @Override
    public int remainingCapacity() {
        return buffer.capacity - size();
    }

    @Override
    public boolean offer(E value) {
        return buffer.append(checked(value), false) >= 0;
    }

    /**
     * Adds the elements in their order, by batches. When the queue is full, those before the first one that does not
     * fit are in it.
     *
     * @throws IllegalStateException when the queue is full
     */
    @Override
    public boolean addAll(Collection<? extends E> values) {
        if (Objects.requireNonNull(values) == this) throw new IllegalArgumentException("cannot add to self");
        List<byte[]> batch = new ArrayList<>();
        long bytes = 0;
        for (E value : values) {
            byte[] payload = buffer.encode(checked(value));
            if (!batch.isEmpty()
                    && (batch.size() == ReplicatedBuffer.BATCH
                            || bytes + payload.length > ReplicatedBuffer.BATCH_BYTES)) {
                append(batch);
                batch.clear();
                bytes = 0;
            }
            batch.add(payload);
            bytes += payload.length;
        }
        if (batch.isEmpty()) return false;
        append(batch);
        return true;
    }

    private void append(List<byte[]> batch) {
        if (buffer.append(batch, false).count() < batch.size()) throw new IllegalStateException("Queue full");
    }

    @Override
    public E peek() {
        var head = buffer.slice(0, 1).payloads();
        return head.isEmpty() ? null : checked(buffer.decode(head.getFirst()));
    }

    @Override
    public E poll() {
        if (elementType == null) {
            byte[] head = buffer.poll();
            return head == null ? null : buffer.decode(head);
        }
        while (true) {
            // An element of another type stays at the head: check it before taking it.
            BufferEntry.Slice head = buffer.slice(0, 1);
            if (head.payloads().isEmpty()) return null;
            E value = checked(buffer.decode(head.payloads().getFirst()));
            byte[] taken = buffer.poll(head.first());
            if (taken == null) return null;
            if (taken != ReplicatedBuffer.NOT_HEAD) return value;
        }
    }

    private <T> T await(Supplier<T> attempt, long nanos) throws InterruptedException {
        long start = node.clock().nanos();
        while (true) {
            if (Thread.interrupted()) throw new InterruptedException();
            try {
                T result = attempt.get();
                if (result != null) return result;
            } catch (LegioException e) {
                if (Thread.interrupted()) throw new InterruptedException();
                throw e;
            }
            long elapsed = node.clock().nanos() - start;
            if (elapsed >= nanos) return null;
            node.scheduler().sleep(Duration.ofNanos(Math.min(nanos - elapsed, TimeUnit.MILLISECONDS.toNanos(10))));
            if (node.clock().nanos() - start >= nanos) return null;
        }
    }

    @Override
    public E take() throws InterruptedException {
        return await(this::poll, Long.MAX_VALUE);
    }

    @Override
    public E poll(long timeout, TimeUnit unit) throws InterruptedException {
        return await(this::poll, unit.toNanos(timeout));
    }

    @Override
    public void put(E value) throws InterruptedException {
        offer(value, Long.MAX_VALUE, TimeUnit.NANOSECONDS);
    }

    @Override
    public boolean offer(E value, long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(value);
        return await(() -> offer(value) ? Boolean.TRUE : null, unit.toNanos(timeout)) != null;
    }

    @Override
    public int drainTo(Collection<? super E> target) {
        return drainTo(target, Integer.MAX_VALUE);
    }

    @Override
    public int drainTo(Collection<? super E> target, int max) {
        Objects.requireNonNull(target);
        if (target == this || target instanceof LegioQueue<?> other && buffer.sameQueue(other.buffer))
            throw new IllegalArgumentException("cannot drain to self");
        return drain(target::add, max);
    }

    @Override
    public void clear() {
        drain(discarded -> {}, Integer.MAX_VALUE);
    }

    /** Takes the elements in batches, until {@code max} or until nothing is left. */
    private int drain(Consumer<? super E> target, int max) {
        int count = 0;
        while (count < max) {
            BufferEntry.Slice taken = elementType == null
                    ? hand(buffer.drain(-1, max - count), null, target)
                    : drainChecked(target, max - count);
            count += taken.payloads().size();
            if (taken.oldest() == taken.next()) break;
        }
        return count;
    }

    /** One batch of elements of the right type: one of another type stays at the head of the queue. */
    private BufferEntry.Slice drainChecked(Consumer<? super E> target, int max) {
        BufferEntry.Slice head = buffer.peek(max);
        List<E> values = new ArrayList<>();
        for (byte[] payload : head.payloads()) {
            try {
                values.add(checked(buffer.decode(payload)));
            } catch (RuntimeException | LinkageError e) {
                if (values.isEmpty()) throw e;
                break;
            }
        }
        return values.isEmpty() ? head : hand(buffer.drain(head.first(), values.size()), values, target);
    }

    /**
     * Gives the elements taken to {@code target}. One that cannot be decoded, or that {@code target} refuses, does
     * not hold back the following ones, which have left the queue too: its exception is thrown after them.
     *
     * @param values the elements already decoded, or null
     */
    private BufferEntry.Slice hand(BufferEntry.Slice taken, List<E> values, Consumer<? super E> target) {
        Throwable failure = null;
        for (int i = 0; i < taken.payloads().size(); i++) {
            try {
                target.accept(values == null ? buffer.decode(taken.payloads().get(i)) : values.get(i));
            } catch (RuntimeException | LinkageError e) {
                if (failure == null) failure = e;
            }
        }
        if (failure instanceof LinkageError error) throw error;
        if (failure != null) throw (RuntimeException) failure;
        return taken;
    }

    @Override
    public Iterator<E> iterator() {
        var items = buffer.read().items.iterator();
        return new Iterator<>() {
            private BufferEntry.Item last;

            @Override
            public boolean hasNext() {
                return items.hasNext();
            }

            @Override
            public E next() {
                var next = items.next();
                E value = checked(buffer.decode(next));
                last = next;
                return value;
            }

            @Override
            public void remove() {
                if (last == null) throw new IllegalStateException();
                while (true) {
                    var state = buffer.read();
                    if (!state.items.removeIf(i -> i.sequence() == last.sequence()) || buffer.commit(state)) break;
                }
                last = null;
            }
        };
    }
}
