package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Writers and readers on the same partitions at once, beyond what Legio does (it serializes the
 * calls of a partition): every value read must be whole, and memory freed under readers (removals,
 * compaction, map removal, clear) must never be read.
 */
class OffHeapConcurrencyTest {

    private static final int PARTITIONS = 4;
    private static final int KEYS = 2000;

    /** A value that says which key and round it belongs to, repeated over its whole length. */
    private static byte[] value(int key, int round, int length) {
        ByteBuffer buffer = ByteBuffer.allocate(Math.max(8, length & ~7));
        while (buffer.remaining() >= 8) {
            buffer.putInt(key).putInt(round);
        }
        return buffer.array();
    }

    private static String check(int key, byte[] value) {
        ByteBuffer buffer = ByteBuffer.wrap(value);
        int round = buffer.getInt(4);
        while (buffer.remaining() >= 8) {
            if (buffer.getInt() != key || buffer.getInt() != round) {
                return "torn value for key " + key;
            }
        }
        return null;
    }

    private static byte[] key(int i) {
        return ByteBuffer.allocate(4).putInt(i).array();
    }

    @Test
    void readersNeverSeeATornOrFreedValue() throws Exception {
        try (OffHeapPartitionStore store = new OffHeapPartitionStore(PARTITIONS, 64L << 20)) {
            AtomicBoolean stop = new AtomicBoolean();
            ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
            AtomicLong reads = new AtomicLong();
            AtomicLong writes = new AtomicLong();
            List<Thread> threads = new ArrayList<>();
            CountDownLatch start = new CountDownLatch(1);
            for (int w = 0; w < 4; w++) {
                int writer = w;
                threads.add(Thread.ofPlatform()
                        .start(() -> run(start, errors, () -> {
                            SplittableRandom random = new SplittableRandom(writer);
                            int round = 0;
                            while (!stop.get()) {
                                int k = random.nextInt(KEYS);
                                int p = k % PARTITIONS;
                                int choice = random.nextInt(1000);
                                if (choice < 700) {
                                    store.put(
                                            p,
                                            "m",
                                            key(k),
                                            new Versioned(
                                                    value(k, ++round, random.nextInt(8, 2000)), round, "w" + writer));
                                } else if (choice < 950) {
                                    store.remove(p, "m", key(k));
                                } else if (choice < 998) {
                                    store.touch(p, "m", key(k), round);
                                } else if (choice < 999) {
                                    store.removeMap(p, "m");
                                } else {
                                    store.clear(p);
                                }
                                writes.incrementAndGet();
                            }
                        })));
            }
            for (int r = 0; r < 4; r++) {
                int reader = r;
                threads.add(Thread.ofPlatform()
                        .start(() -> run(start, errors, () -> {
                            SplittableRandom random = new SplittableRandom(100 + reader);
                            while (!stop.get()) {
                                int k = random.nextInt(KEYS);
                                int p = k % PARTITIONS;
                                int choice = random.nextInt(100);
                                if (choice < 90) {
                                    Versioned v = store.get(p, "m", key(k));
                                    if (v != null && !v.removed()) {
                                        record(errors, check(k, v.value()));
                                    }
                                } else if (choice < 95) {
                                    for (StoredEntry e : store.sample(p, "m", 10, random)) {
                                        record(
                                                errors,
                                                check(
                                                        ByteBuffer.wrap(e.key()).getInt(),
                                                        e.value().value()));
                                    }
                                } else {
                                    store.forEach(p, "m", e -> {
                                        if (!e.value().removed()) {
                                            record(
                                                    errors,
                                                    check(
                                                            ByteBuffer.wrap(e.key())
                                                                    .getInt(),
                                                            e.value().value()));
                                        }
                                    });
                                    store.liveCount(p, "m");
                                    store.estimatedBytes(p, "m");
                                }
                                reads.incrementAndGet();
                            }
                        })));
            }
            start.countDown();
            TimeUnit.SECONDS.sleep(3);
            stop.set(true);
            for (Thread t : threads) {
                t.join();
            }
            assertEquals(List.of(), List.copyOf(errors));
            assertTrue(reads.get() > 1000 && writes.get() > 1000, reads + " reads, " + writes + " writes");
            long live = 0;
            for (int p = 0; p < PARTITIONS; p++) {
                live += store.liveCount(p, "m");
                store.clear(p);
            }
            assertTrue(live <= KEYS);
            assertEquals(0, store.reservedBytes());
            assertEquals(0, store.usedBytes());
        }
    }

    private static void record(ConcurrentLinkedQueue<String> errors, String error) {
        if (error != null) {
            errors.add(error);
        }
    }

    private static void run(CountDownLatch start, ConcurrentLinkedQueue<String> errors, Runnable body) {
        try {
            start.await();
            body.run();
        } catch (Throwable e) {
            errors.add(e.toString());
        }
    }
}
