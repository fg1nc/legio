package io.fginc.legio.cp;

import io.fginc.legio.CpSemaphore;
import java.time.Duration;
import java.util.Objects;

final class SessionSemaphore extends CpSemaphore {
    private final CpStructures structures;

    SessionSemaphore(String name, CpStructures structures) {
        super(CpStructuresProtocol.checkedName(name));
        this.structures = structures;
    }

    @Override
    public boolean init(int permits) {
        return structures.initSemaphore(name(), notNegative(permits));
    }

    @Override
    public void acquire(int permits) {
        structures.acquire(name(), checked(permits), null);
    }

    @Override
    public boolean tryAcquire(int permits, Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        return structures.acquire(name(), checked(permits), timeout);
    }

    @Override
    public void release(int permits) {
        structures.release(name(), checked(permits));
    }

    @Override
    public int availablePermits() {
        return structures.availablePermits(name());
    }

    @Override
    public int drainPermits() {
        return structures.drainPermits(name());
    }

    @Override
    public void increasePermits(int permits) {
        structures.increasePermits(name(), notNegative(permits));
    }

    @Override
    public void reducePermits(int permits) {
        structures.reducePermits(name(), notNegative(permits));
    }

    private static int notNegative(int permits) {
        if (permits < 0) {
            throw new IllegalArgumentException("permits must not be negative: " + permits);
        }
        return permits;
    }

    private static int checked(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive: " + permits);
        }
        return permits;
    }
}
