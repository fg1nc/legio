package io.fginc.legio.collections;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.Registration;
import io.fginc.legio.spi.Serializer;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Objects;

/** Observed-remove set. A concurrent addition wins over removal. Iteration takes a local snapshot. */
final class CrdtSet<E> extends AbstractSet<E> {
    static final String PREFIX = "set/";

    private final String name;
    private final Replicas replicas;
    private final Serializer serializer;

    CrdtSet(String name, Replicas replicas, Serializer serializer) {
        this.name = PREFIX + Objects.requireNonNull(name);
        this.replicas = replicas;
        this.serializer = serializer;
    }

    @Override
    public boolean add(E e) {
        return replicas.updateSet(name, serializer.toBytes(Objects.requireNonNull(e)), true);
    }

    @Override
    public boolean remove(Object e) {
        return replicas.updateSet(name, serializer.toBytes(Objects.requireNonNull(e)), false);
    }

    @SuppressWarnings("unchecked")
    Registration listen(ItemListener<E> listener, boolean includeValue) {
        Objects.requireNonNull(listener, "listener");
        return replicas.listen(name, null, false, new LocalListener.Sink() {
            @Override
            public void changed(LocalListener.Change change) {
                E element;
                try {
                    element = includeValue ? (E) serializer.fromBytes(change.key()) : null;
                } catch (RuntimeException | LinkageError unreadable) {
                    listener.onLost(1);
                    throw unreadable;
                }
                var type = change.type() == EntryEvent.Type.REMOVED ? ItemEvent.Type.REMOVED : ItemEvent.Type.ADDED;
                listener.onEvent(new ItemEvent<>(type, element));
            }

            @Override
            public void lost(long count) {
                listener.onLost(count);
            }
        });
    }

    @Override
    public boolean contains(Object element) {
        return replicas.contains(name, serializer.toBytes(Objects.requireNonNull(element)));
    }

    @Override
    public int size() {
        return replicas.size(name);
    }

    @Override
    public Iterator<E> iterator() {
        var keys = replicas.entries(name).keySet().iterator();
        return new Iterator<>() {
            private E last;

            @Override
            public boolean hasNext() {
                return keys.hasNext();
            }

            @Override
            @SuppressWarnings("unchecked")
            public E next() {
                last = (E) serializer.fromBytes(keys.next().array());
                return last;
            }

            @Override
            public void remove() {
                if (last == null) throw new IllegalStateException();
                CrdtSet.this.remove(last);
                last = null;
            }
        };
    }
}
