package io.fginc.legio.collections;

import io.fginc.legio.api.CounterSession;
import java.util.Objects;

/** Signed, eventually consistent counter. Local reads include all changes seen so far. */
final class Counter implements io.fginc.legio.CrdtCounter {
    static final String PREFIX = "counter/";

    private final String name;
    private final Replicas replicas;

    Counter(String name, Replicas replicas) {
        this.name = PREFIX + Objects.requireNonNull(name);
        this.replicas = replicas;
    }

    @Override
    public long get() {
        return replicas.total(name);
    }

    @Override
    public long getAsLong() {
        return get();
    }

    @Override
    public long addAndGet(long delta) {
        return replicas.add(name, delta);
    }

    @Override
    public CounterSession.Reading read(String observation) {
        return replicas.read(name, Seen.parse(observation));
    }

    @Override
    public CounterSession.Reading add(long delta, String observation) {
        return replicas.add(name, delta, Seen.parse(observation));
    }

    @Override
    public long incrementAndGet() {
        return addAndGet(1);
    }

    @Override
    public long decrementAndGet() {
        return addAndGet(-1);
    }
}
