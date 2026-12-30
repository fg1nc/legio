package io.fginc.legio.collections;

import io.fginc.legio.*;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.Registration;
import io.fginc.legio.engine.PeerReplication;
import java.util.Set;
import java.util.concurrent.BlockingQueue;

/// No periodic work until the first local replicated structure or an incoming change.
public final class Structures implements MemberStructures {
    private MemberContext member;
    private Replicas replicas;

    @Override
    public PeerReplication bind(MemberContext member, PeerReplication.Channel channel) {
        this.member = member;
        replicas = new Replicas(member, channel);
        return replicas;
    }

    @Override
    public <K, V> ReplicatedMap<K, V> replicatedMap(String name) {
        replicas.activate();
        return new LocalMap<>(name, replicas, member.serializer());
    }

    @Override
    public CrdtCounter counter(String name) {
        replicas.activate();
        return new Counter(name, replicas);
    }

    @Override
    public <E> Set<E> set(String name) {
        replicas.activate();
        return new CrdtSet<>(name, replicas, member.serializer());
    }

    @Override
    public <E> BlockingQueue<E> queue(String name, int capacity, Class<E> elementType) {
        return new LegioQueue<>(member, name, capacity, elementType);
    }

    @Override
    public <E> ReliableTopic<E> topic(String name, int capacity) {
        return new Topic<>(member, name, capacity);
    }

    @Override
    public io.fginc.legio.api.LegioMultiMap<String, String> multiMap(String name) {
        return new MultiMap(member, name);
    }

    @Override
    public io.fginc.legio.api.LegioRingBuffer<String> ringBuffer(String name, int capacity) {
        return new RingBuffer(member, name, capacity);
    }

    @Override
    public io.fginc.legio.api.LegioList<String> list(String name) {
        return new SharedList(member, name);
    }

    @Override
    public <E> Registration listenSet(String name, ItemListener<E> listener, boolean includeValue) {
        replicas.activate();
        return new CrdtSet<E>(name, replicas, member.serializer()).listen(listener, includeValue);
    }

    @Override
    public <E> Registration listenQueue(String name, ItemListener<E> listener, boolean includeValue) {
        return QueueEvents.listen(member, name, listener, includeValue);
    }
}
