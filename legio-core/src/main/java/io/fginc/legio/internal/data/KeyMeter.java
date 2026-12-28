package io.fginc.legio.internal.data;

import io.fginc.legio.KeyActivity;
import io.fginc.legio.spi.Clock;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

/// Only watched keys incur counter updates. The common path reads one empty snapshot,
/// without computing a hash, allocating, or locking the partition.
public final class KeyMeter {
    private static final long LEASE = 8_000_000_000L;
    private static final int LIMIT = 8;
    private final Clock clock;
    private volatile Counter[] active = {};
    private long sequence;

    KeyMeter(Clock clock) {
        this.clock = clock;
    }

    private static final class Counter {
        final String map;
        final byte[] key;
        final long series;
        final AtomicLong reads = new AtomicLong();
        final AtomicLong writes = new AtomicLong();
        final AtomicLong backups = new AtomicLong();
        long deadline;

        Counter(String map, byte[] key, long series) {
            this.map = map;
            this.key = key.clone();
            this.series = series;
        }
    }

    private Counter find(String map, byte[] key) {
        for (Counter c : active) {
            if (c.map.equals(map) && Arrays.equals(c.key, key)) return c;
        }
        return null;
    }

    void primary(String map, byte[] key, boolean write) {
        Counter c = find(map, key);
        if (c != null) (write ? c.writes : c.reads).incrementAndGet();
    }

    void backup(String map, byte[] key) {
        Counter c = find(map, key);
        if (c != null) c.backups.incrementAndGet();
    }

    synchronized void expire() {
        if (active.length == 0) return;
        long now = clock.nanos();
        for (Counter c : active) {
            if (now - c.deadline >= 0) {
                active = Arrays.stream(active)
                        .filter(entry -> now - entry.deadline < 0)
                        .toArray(Counter[]::new);
                return;
            }
        }
    }

    public synchronized KeyActivity.Sample sample(String uuid, long generation, String map, byte[] key) {
        expire();
        Counter c = find(map, key);
        if (c == null) {
            if (active.length >= LIMIT) return null;
            c = new Counter(map, key, ++sequence);
            Counter[] next = Arrays.copyOf(active, active.length + 1);
            next[active.length] = c;
            active = next;
        }
        c.deadline = clock.nanos() + LEASE;
        return new KeyActivity.Sample(uuid, generation, c.series, c.reads.get(), c.writes.get(), c.backups.get());
    }
}
