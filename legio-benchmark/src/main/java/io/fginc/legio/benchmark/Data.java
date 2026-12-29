package io.fginc.legio.benchmark;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

/** The keys and values both products receive, and the bulk writes outside JMH's own threads. */
final class Data {
    static final int CALLERS = 64;

    private Data() {}

    static String[] keys(int count) {
        String[] keys = new String[count];
        for (int i = 0; i < count; i++) {
            keys[i] = "customer-" + i;
        }
        return keys;
    }

    static String any(String[] keys) {
        return keys[ThreadLocalRandom.current().nextInt(keys.length)];
    }

    /** Random bytes behind a counter at zero. */
    static byte[] value(int bytes) {
        byte[] value = new byte[bytes];
        new SplittableRandom(42).nextBytes(value);
        return Counter.with(value, 0);
    }

    /** Runs {@code write} for 0 to {@code count - 1}, from {@link #CALLERS} threads. */
    static void forEach(int count, IntConsumer write) {
        AtomicInteger next = new AtomicInteger();
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < CALLERS; t++) {
            threads.add(Thread.ofPlatform().start(() -> {
                try {
                    for (int i = next.getAndIncrement(); i < count; i = next.getAndIncrement()) {
                        write.accept(i);
                    }
                } catch (Throwable e) {
                    failures.add(e);
                }
            }));
        }
        join(threads);
        if (!failures.isEmpty()) throw new IllegalStateException("write failed", failures.getFirst());
    }

    static void join(List<Thread> threads) {
        try {
            for (Thread thread : threads) {
                thread.join();
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
