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
    public long lockInterruptibly() throws InterruptedException {
        return structures.lockInterruptibly(name(), Thread.currentThread().threadId());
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

    @Override
    public boolean isLockedByCurrentThread() {
        return getLockCount() > 0;
    }

    @Override
    public int getLockCount() {
        return structures.holdCount(name(), Thread.currentThread().threadId());
    }

    @Override
    public long getFence() {
        long fence = structures.fence(name(), Thread.currentThread().threadId());
        if (fence == INVALID_FENCE) {
            throw new IllegalMonitorStateException("The lock " + name() + " is not held by this thread");
        }
        return fence;
    }
}
