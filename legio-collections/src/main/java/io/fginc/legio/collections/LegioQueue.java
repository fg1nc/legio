package io.fginc.legio.collections;

import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.AbstractQueue;
import java.util.Collection;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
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
        int count = 0;
        while (count < max) {
            E value = poll();
            if (value == null) break;
            target.add(value);
            count++;
        }
        return count;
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
