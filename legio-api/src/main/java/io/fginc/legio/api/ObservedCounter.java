package io.fginc.legio.api;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/** Keeps the last observation. One operation at a time: two answers of different copies cannot be merged here. */
final class ObservedCounter implements CounterSession {
    private final Copy copy;
    private final ReentrantLock turn = new ReentrantLock();
    private String seen = "";

    ObservedCounter(Copy copy) {
        this.copy = Objects.requireNonNull(copy);
    }

    @Override
    public long get() throws IOException, InterruptedException {
        turn.lockInterruptibly();
        try {
            return keep(copy.read(seen));
        } finally {
            turn.unlock();
        }
    }

    @Override
    public long addAndGet(long delta) throws IOException, InterruptedException {
        turn.lockInterruptibly();
        try {
            return keep(copy.add(delta, seen));
        } finally {
            turn.unlock();
        }
    }

    private long keep(Reading reading) {
        seen = reading.observation();
        return reading.total();
    }

    @Override
    public void restart() {
        turn.lock();
        try {
            seen = "";
        } finally {
            turn.unlock();
        }
    }

    @Override
    public CounterSession session() {
        return new ObservedCounter(copy);
    }
}
