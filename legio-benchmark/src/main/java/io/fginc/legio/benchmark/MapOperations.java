package io.fginc.legio.benchmark;

import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;

/**
 * Reads, writes and changes on the server, from a member that holds no data: one caller at a time for
 * the latency, {@link Data#CALLERS} callers for the throughput.
 */
@Fork(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
public class MapOperations {
    @State(Scope.Benchmark)
    public static class Entries {
        @Param({"LEGIO", "HAZELCAST"})
        public Product product;

        @Param({"100", "10000"})
        public int bytes;

        /** Copies of each entry besides the owner's. With 0, a write costs what a read does. */
        @Param("1")
        public int backups;

        private Cluster cluster;
        Grid.Cache cache;
        String[] keys;
        byte[] value;

        @Setup
        public void start() throws IOException {
            cluster = new Cluster(product, false, backups);
            cache = cluster.grid.cache("entries");
            keys = Data.keys(bytes > 1_000 ? 10_000 : 100_000);
            value = Data.value(bytes);
            Data.forEach(keys.length, i -> cache.set(keys[i], value));
        }

        @TearDown
        public void stop() {
            cluster.close();
        }

        String key() {
            return Data.any(keys);
        }
    }

    @State(Scope.Benchmark)
    public static class Share {
        /** Reads, in percent; the rest are writes. */
        @Param({"95", "50"})
        public int reads;
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public byte[] get(Entries e) {
        return e.cache.get(e.key());
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void set(Entries e) {
        e.cache.set(e.key(), e.value);
    }

    /** A write that also returns the previous value. */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public byte[] put(Entries e) {
        return e.cache.put(e.key(), e.value);
    }

    /** A counter in the value, incremented by the member that owns it. */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public long increment(Entries e) {
        return e.cache.increment(e.key());
    }

    @Benchmark
    @BenchmarkMode({Mode.Throughput, Mode.SampleTime})
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Threads(Data.CALLERS)
    public byte[] mixed(Entries e, Share share) {
        if (ThreadLocalRandom.current().nextInt(100) < share.reads) return e.cache.get(e.key());
        e.cache.set(e.key(), e.value);
        return null;
    }

    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Threads(Data.CALLERS)
    public long concurrentIncrement(Entries e) {
        return e.cache.increment(e.key());
    }
}
