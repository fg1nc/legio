package io.fginc.legio.benchmark;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.openjdk.jmh.annotations.*;

/**
 * Replicated maps, sets and counters, from a member that holds data, one caller at a time. Legio keeps
 * a copy of all three on every member and sends the changes after the call returns. Hazelcast does so
 * for the replicated map; its set has one owner and one backup, and its counter answers from a replica.
 */
@Fork(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class CollectionCopies {
    @State(Scope.Benchmark)
    public static class Running {
        @Param({"LEGIO", "HAZELCAST"})
        public Product product;

        private Cluster cluster;
        final byte[] value = Data.value(100);
        final String[] keys = Data.keys(10_000);
        Map<String, byte[]> replicated;
        Set<String> set;
        LongSupplier counter;

        @Setup
        public void start() throws IOException {
            cluster = new Cluster(product, true, 1);
            replicated = cluster.grid.replicatedMap();
            set = cluster.grid.set();
            counter = cluster.grid.counter();
            for (String key : keys) {
                replicated.put(key, value);
                set.add(key);
            }
        }

        @TearDown
        public void stop() {
            cluster.close();
        }

        String key() {
            return Data.any(keys);
        }
    }

    @Benchmark
    public byte[] replicatedMapGet(Running r) {
        return r.replicated.get(r.key());
    }

    @Benchmark
    public byte[] replicatedMapPut(Running r) {
        return r.replicated.put(r.key(), r.value);
    }

    @Benchmark
    public boolean setContains(Running r) {
        return r.set.contains(r.key());
    }

    /** One element removed, then added back. */
    @Benchmark
    public boolean setRemoveAdd(Running r) {
        String key = r.key();
        return r.set.remove(key) & r.set.add(key);
    }

    @Benchmark
    public long counterIncrement(Running r) {
        return r.counter.getAsLong();
    }
}
