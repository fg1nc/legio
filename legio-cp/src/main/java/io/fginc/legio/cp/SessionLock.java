package io.fginc.legio.cp;

import io.fginc.legio.FencedLock;
import java.time.Duration;
import java.util.Objects;

final class SessionLock extends FencedLock {
    private final CpStructures structures;

    SessionLock(String name, CpStructures structures) {
        super(CpStructuresProtocol.checkedName(name));
        this.structures = structures;
    }

    @Override
    public long lock() {
        return structures.lock(name(), Thread.currentThread().threadId(), null);
    }

    @Override
    public long tryLock(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        return structures.lock(name(), Thread.currentThread().threadId(), timeout);
    }

    @Override
    public void unlock() {
        structures.unlock(name(), Thread.currentThread().threadId());
    }

    @Override
    public boolean isLocked() {
        return structures.isLocked(name());
    }
}
