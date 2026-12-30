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
        if (permits < 0) {
            throw new IllegalArgumentException("permits must not be negative: " + permits);
        }
        return structures.initSemaphore(name(), permits);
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

    private static int checked(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive: " + permits);
        }
        return permits;
    }
}
