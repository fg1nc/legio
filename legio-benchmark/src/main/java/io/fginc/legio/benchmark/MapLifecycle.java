package io.fginc.legio.benchmark;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.openjdk.jmh.annotations.*;

/**
 * What happens once per cluster: filling it, entries that expire, a full map that evicts, a member
 * that dies. Each run is a single shot on a new cluster; the counters next to its time hold the
 * results.
 */
@Fork(1)
@Warmup(iterations = 0)
@Measurement(iterations = 1)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.SECONDS)
@Timeout(time = 5, timeUnit = TimeUnit.MINUTES)
public class MapLifecycle {
    private static final int BYTES = 100;

    /** Seconds given to the members to release expired entries. */
    private static final int PATIENCE = 180;

    @State(Scope.Benchmark)
    public static class Running {
        @Param({"LEGIO", "HAZELCAST"})
        public Product product;

        Cluster cluster;

        @Setup(Level.Iteration)
        public void start() throws IOException {
            cluster = new Cluster(product);
            // Warms the write path, on a map no scenario looks at.
            Grid.Cache warm = cluster.grid.cache("warm");
            String[] keys = Data.keys(10_000);
            byte[] value = Data.value(BYTES);
            Data.forEach(500_000, i -> warm.set(keys[i % keys.length], value));
        }

        @TearDown(Level.Iteration)
        public void stop() {
            cluster.close();
        }
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Memory {
        /** Heap used on the three members for one entry, its backup included. */
        public double bytesPerEntry;
    }

    /** Writes a million entries. */
    @Benchmark
    public void million(Running r, Memory result) {
        int entries = 1_000_000;
        Grid.Cache cache = r.cluster.grid.cache("million");
        String[] keys = Data.keys(entries);
        byte[] value = Data.value(BYTES);
        long before = r.cluster.heap();
        Data.forEach(entries, i -> cache.set(keys[i], value));
        if (cache.size() != entries) throw new IllegalStateException("missing entries");
        result.bytesPerEntry = (r.cluster.heap() - before) / (double) entries;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Expiry {
        public double writesPerSecond;
        /**
         * From the last write until the members released every entry, at most {@link #PATIENCE}; the
         * entries live ten seconds. Neither product returns an expired entry in the meantime.
         */
        public double secondsToRelease;
        /** Expired entries still held after {@link #PATIENCE} seconds. */
        public double entriesLeft;
    }

    @Benchmark
    public void expiry(Running r, Expiry result) {
        int entries = 200_000;
        Grid.Cache cache = r.cluster.grid.cache("expiry");
        String[] keys = Data.keys(entries);
        byte[] value = Data.value(BYTES);
        long start = System.nanoTime();
        Data.forEach(entries, i -> cache.set(keys[i], value, Duration.ofSeconds(10)));
        long written = System.nanoTime();
        long limit = written + TimeUnit.SECONDS.toNanos(PATIENCE);
        while (cache.size() > 0 && System.nanoTime() < limit) {
            Cluster.sleep(50);
        }
        result.writesPerSecond = entries / seconds(written - start);
        result.secondsToRelease = seconds(System.nanoTime() - written);
        result.entriesLeft = cache.size();
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Eviction {
        public double writesPerSecond;
        /** Of the 60 000 the three members may keep. */
        public double entriesKept;
    }

    /** Writes several times more entries than the map may keep. */
    @Benchmark
    public void eviction(Running r, Eviction result) {
        int entries = 400_000;
        Grid.Cache cache = r.cluster.grid.cache(Grid.BOUNDED);
        String[] keys = Data.keys(entries);
        byte[] value = Data.value(BYTES);
        long start = System.nanoTime();
        Data.forEach(entries, i -> cache.set(keys[i], value));
        result.writesPerSecond = entries / seconds(System.nanoTime() - start);
        Cluster.sleep(3_000);
        result.entriesKept = cache.size();
    }

    @State(Scope.Benchmark)
    public static class Loss {
        @Param({"KILLED", "FROZEN"})
        public Cluster.Outage outage;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Failure {
        public double operationsPerSecondBefore;
        /** From the outage to the first full second at 80 % of the traffic before it; the whole time watched if never. */
        public double secondsToRecover;
        /** Time under 5 % of the traffic before the outage. */
        public double secondsStopped;

        public double longestOperationSeconds;
        public double failedOperations;
        public double confirmedWritesLost;
    }

    /**
     * Half reads, half writes, while a member goes away. Each caller writes its own keys, each time
     * with the next counter: a value older than the last confirmed write is a loss.
     */
    @Benchmark
    public void failure(Running r, Loss loss, Failure result) {
        int callers = 32;
        int before = 15;
        int after = loss.outage == Cluster.Outage.KILLED ? 30 : 100;
        int slot = 100; // ms
        Grid.Cache cache = r.cluster.grid.cache("failure");
        String[] keys = Data.keys(100_000);
        byte[] value = Data.value(BYTES);
        Data.forEach(keys.length, i -> cache.set(keys[i], value));

        AtomicLongArray confirmed = new AtomicLongArray(keys.length); // counters start at 1
        AtomicLongArray done = new AtomicLongArray((before + after) * 1000 / slot);
        AtomicLong longest = new AtomicLong();
        AtomicInteger errors = new AtomicInteger();
        long start = System.nanoTime();
        long end = start + TimeUnit.SECONDS.toNanos(before + after);
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < callers; t++) {
            int caller = t;
            threads.add(Thread.ofPlatform().start(() -> {
                var random = ThreadLocalRandom.current();
                long counter = 0;
                for (long now = System.nanoTime(); now < end; now = System.nanoTime()) {
                    int key = random.nextInt(keys.length / callers) * callers + caller;
                    try {
                        if (random.nextBoolean()) {
                            cache.get(keys[key]);
                        } else {
                            cache.set(keys[key], Counter.with(value, ++counter));
                            confirmed.set(key, counter);
                        }
                        long finished = System.nanoTime();
                        longest.accumulateAndGet(finished - now, Math::max);
                        int index = (int) ((finished - start) / 1_000_000 / slot);
                        if (index < done.length()) done.incrementAndGet(index);
                    } catch (RuntimeException e) {
                        if (errors.getAndIncrement() < 5) e.printStackTrace();
                    }
                }
            }));
        }
        Cluster.sleep(before * 1000L);
        long lostAt = (System.nanoTime() - start) / 1_000_000;
        r.cluster.lose(1, loss.outage);
        Data.join(threads);

        int outage = (int) (lostAt / slot);
        double usual = mean(done, outage - 50, 50);
        double recovered = -1;
        for (int i = outage + 1; i + 10 <= done.length() && recovered < 0; i++) {
            if (mean(done, i, 10) >= 0.8 * usual) recovered = (i * slot - lostAt) / 1000.0;
        }
        if (recovered < 0) recovered = (done.length() * slot - lostAt) / 1000.0;
        int stopped = 0;
        for (int i = outage + 1; i < done.length(); i++) {
            if (done.get(i) < 0.05 * usual) stopped++;
        }
        Cluster.await(120, () -> r.cluster.grid.ready(Grid.MEMBERS));
        int lost = 0;
        for (int i = 0; i < keys.length; i++) {
            byte[] kept = cache.get(keys[i]);
            if (kept == null || Counter.read(kept) < confirmed.get(i)) lost++;
        }
        result.operationsPerSecondBefore = usual * 1000 / slot;
        result.secondsToRecover = recovered;
        result.secondsStopped = stopped * slot / 1000.0;
        result.longestOperationSeconds = seconds(longest.get());
        result.failedOperations = errors.get();
        result.confirmedWritesLost = lost;
    }

    private static double mean(AtomicLongArray counts, int from, int length) {
        double sum = 0;
        for (int i = from; i < from + length; i++) {
            sum += counts.get(i);
        }
        return sum / length;
    }

    private static double seconds(long nanos) {
        return nanos / 1e9;
    }
}
