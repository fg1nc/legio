package io.fginc.legio;

import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.Registration;
import io.fginc.legio.engine.PeerReplication;
import io.fginc.legio.spi.ObjectFamily;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;

/// Per-member provider of optional distributed structures. Binding must not start any timers.
public interface MemberStructures {
    PeerReplication bind(MemberContext member, PeerReplication.Channel channel);

    /// The types of objects that this module keeps, once bound.
    default List<ObjectFamily> objects() {
        return List.of();
    }

    <K, V> ReplicatedMap<K, V> replicatedMap(String name);

    CrdtCounter counter(String name);

    <E> Set<E> set(String name);

    <E> BlockingQueue<E> queue(String name, int capacity, Class<E> elementType);

    <E> ReliableTopic<E> topic(String name, int capacity);

    io.fginc.legio.api.LegioMultiMap<String, String> multiMap(String name);

    io.fginc.legio.api.LegioRingBuffer<String> ringBuffer(String name, int capacity);

    io.fginc.legio.api.LegioList<String> list(String name);

    <E> Registration listenSet(String name, ItemListener<E> listener, boolean includeValue);

    <E> Registration listenQueue(String name, ItemListener<E> listener, boolean includeValue);
}
