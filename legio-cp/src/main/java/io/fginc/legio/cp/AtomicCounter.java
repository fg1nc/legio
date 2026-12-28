package io.fginc.legio.cp;

import io.fginc.legio.CpAtomicLong;

final class AtomicCounter extends CpAtomicLong {
    private final CpStructures structures;

    AtomicCounter(String name, CpStructures structures) {
        super(name);
        this.structures = structures;
    }

    @Override
    public long get() {
        return structures.get(name());
    }

    @Override
    public void set(long value) {
        structures.set(name(), value);
    }

    @Override
    public long addAndGet(long delta) {
        return structures.addAndGet(name(), delta);
    }

    @Override
    public long getAndAdd(long delta) {
        return structures.addAndGet(name(), delta) - delta;
    }

    @Override
    public long incrementAndGet() {
        return addAndGet(1);
    }

    @Override
    public boolean compareAndSet(long expected, long update) {
        return structures.compareAndSet(name(), expected, update);
    }
}
