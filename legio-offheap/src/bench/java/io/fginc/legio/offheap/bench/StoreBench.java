package io.fginc.legio.offheap.bench;

import com.sun.management.GarbageCollectionNotificationInfo;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.offheap.OffHeapPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import javax.management.NotificationEmitter;
import javax.management.openmbean.CompositeData;

/**
 * Loads a store with many entries, then reads and replaces them from several threads, and reports
 * the throughput, the memory per entry and the garbage collection pauses. Each thread owns its
 * partitions, as Legio's partition locks would.
 *
 * <p>{@code ./gradlew :legio-offheap:bench -Pstore=heap|offheap -Pentries=5000000 -PvalueBytes=128
 * -Pseconds=30 -Pthreads=4 -Pheap=6g}; the gc log goes to {@code build/bench-<store>-gc.log}.
 */
public final class StoreBench {

    private static final int PARTITIONS = 271;
    private static final int KEY_BYTES = 16;

    private StoreBench() {}

    public static void main(String[] args) throws Exception {
        String kind = args[0];
        int entries = Integer.parseInt(args[1]);
        int valueBytes = Integer.parseInt(args[2]);
        int seconds = Integer.parseInt(args[3]);
        int threads = Integer.parseInt(args[4]);
        List<Double> pauses = Collections.synchronizedList(new ArrayList<>());
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            ((NotificationEmitter) gc)
                    .addNotificationListener(
                            (notification, handback) -> {
                                var info = GarbageCollectionNotificationInfo.from(
                                        (CompositeData) notification.getUserData());
                                // Concurrent cycles run beside the application: only pauses count.
                                if (!info.getGcName().contains("Concurrent")) {
                                    pauses.add((double) info.getGcInfo().getDuration());
                                }
                            },
                            n -> n.getType().equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION),
                            null);
        }
        PartitionStore store =
                kind.equals("offheap") ? new OffHeapPartitionStore(PARTITIONS) : new InMemoryPartitionStore(PARTITIONS);

        long start = System.nanoTime();
        runThreads(threads, (thread, stop) -> {
            SplittableRandom random = new SplittableRandom(thread);
            byte[] value = new byte[valueBytes];
            for (int i = thread; i < entries; i += threads) {
                // Thread t writes the entries i = t (mod threads), into its own partitions.
                random.nextBytes(value);
                store.put(partition(i, threads, thread), "bench", key(i), new Versioned(value.clone(), i, "member-1"));
            }
            return 0;
        });
        double loadSeconds = (System.nanoTime() - start) / 1e9;
        int loadPauses = pauses.size();
        double loadPauseTotal = sum(pauses);
        double loadPauseMax = max(pauses);

        System.gc();
        Thread.sleep(500);
        System.gc();
        long heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
        long nativeBytes = store instanceof OffHeapPartitionStore o ? o.reservedBytes() : 0;
        pauses.clear();

        LongAdder reads = new LongAdder();
        LongAdder writes = new LongAdder();
        AtomicBoolean stop = new AtomicBoolean();
        Thread timer = Thread.ofPlatform().start(() -> {
            try {
                Thread.sleep(seconds * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            stop.set(true);
        });
        long mixedStart = System.nanoTime();
        runThreads(threads, (thread, unused) -> {
            SplittableRandom random = new SplittableRandom(100 + thread);
            byte[] value = new byte[valueBytes];
            int mine = (entries - thread + threads - 1) / threads;
            long checksum = 0;
            while (!stop.get()) {
                for (int n = 0; n < 1000; n++) {
                    int i = thread + threads * random.nextInt(mine);
                    int p = partition(i, threads, thread);
                    if (random.nextInt(5) == 0) {
                        random.nextBytes(value);
                        store.put(p, "bench", key(i), new Versioned(value.clone(), i, "member-1"));
                        writes.increment();
                    } else {
                        Versioned v = store.get(p, "bench", key(i));
                        checksum += v.value()[0];
                        reads.increment();
                    }
                }
            }
            return checksum;
        });
        double mixedSeconds = (System.nanoTime() - mixedStart) / 1e9;
        timer.join();
        List<Double> mixed = new ArrayList<>(pauses);
        Collections.sort(mixed);

        System.out.printf(
                Locale.ROOT,
                "store=%s entries=%d valueBytes=%d threads=%d maxHeap=%dMiB%n"
                        + "load: %.1f s, %.0f puts/s, %d gc pauses, total %.0f ms, max %.0f ms%n"
                        + "memory after load: heap %d MiB, native %d MiB, %.0f bytes/entry (key %d + value %d)%n"
                        + "mixed 80%% get / 20%% put: %.0f ops/s (%.0f gets/s, %.0f puts/s)%n"
                        + "mixed gc pauses: %d, total %.0f ms, max %.0f ms, p99 %.0f ms%n",
                kind,
                entries,
                valueBytes,
                threads,
                Runtime.getRuntime().maxMemory() >> 20,
                loadSeconds,
                entries / loadSeconds,
                loadPauses,
                loadPauseTotal,
                loadPauseMax,
                heap >> 20,
                nativeBytes >> 20,
                (double) (heap + nativeBytes) / entries,
                KEY_BYTES,
                valueBytes,
                (reads.sum() + writes.sum()) / mixedSeconds,
                reads.sum() / mixedSeconds,
                writes.sum() / mixedSeconds,
                mixed.size(),
                sum(mixed),
                max(mixed),
                mixed.isEmpty() ? 0 : mixed.get(Math.min(mixed.size() - 1, (int) Math.ceil(mixed.size() * 0.99) - 1)));
        if (store instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }

    /** A partition of the thread's own group: partitions p with p mod threads == thread. */
    private static int partition(int i, int threads, int thread) {
        int groups = (PARTITIONS - thread + threads - 1) / threads;
        return thread + threads * ((i / threads) % groups);
    }

    private static byte[] key(int i) {
        return ByteBuffer.allocate(KEY_BYTES)
                .putLong(i)
                .putLong(i * 0x9E3779B97F4A7C15L)
                .array();
    }

    private static double sum(List<Double> values) {
        synchronized (values) {
            return values.stream().mapToDouble(Double::doubleValue).sum();
        }
    }

    private static double max(List<Double> values) {
        synchronized (values) {
            return values.stream().mapToDouble(Double::doubleValue).max().orElse(0);
        }
    }

    private interface Work {
        long run(int thread, AtomicBoolean stop) throws Exception;
    }

    private static void runThreads(int threads, Work work) throws InterruptedException {
        CountDownLatch done = new CountDownLatch(threads);
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        long[] sink = new long[threads];
        for (int t = 0; t < threads; t++) {
            int thread = t;
            Thread.ofPlatform().start(() -> {
                try {
                    sink[thread] = work.run(thread, null);
                } catch (Throwable e) {
                    failures.add(e);
                } finally {
                    done.countDown();
                }
            });
        }
        done.await();
        if (!failures.isEmpty()) {
            throw new IllegalStateException(failures.get(0));
        }
    }
}
