package io.fginc.legio.benchmark;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.spring.boot.cache.LegioCacheManager;
import io.fginc.legio.spring.boot.cache.LegioCacheProperties;
import io.fginc.legio.spring.boot.cache.LegioCacheSettings;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;
import org.springframework.cache.Cache;
import org.springframework.cache.caffeine.CaffeineCacheManager;

/**
 * A cache inside one JVM, through Spring's {@link Cache}: what {@code @Cacheable} calls. Legio runs as
 * a single member, without any other one to talk to. It stores the serialized value and returns a new
 * object at each read; Caffeine returns the object it was given.
 */
@Fork(1)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class LocalCache {
    private static final int ENTRIES = 100_000;
    private static final Duration LIFE = Duration.ofHours(1);

    /** A usual cached object. */
    public record Item(long id, String name, BigDecimal price, LocalDate since, List<String> tags) {
        static Item of(long id) {
            return new Item(
                    id,
                    "Item number " + id,
                    BigDecimal.valueOf(id, 2),
                    LocalDate.of(2026, 1, 1).plusDays(id % 365),
                    List.of("tag-" + id % 7, "tag-" + id % 11));
        }
    }

    @State(Scope.Benchmark)
    public static class Running {
        @Param({"LEGIO", "CAFFEINE"})
        public Product product;

        private LegioNode node;
        Cache cache;
        Long[] keys;
        Item[] items;

        @Setup
        public void start() {
            cache = open(ENTRIES * 2);
            keys = new Long[ENTRIES];
            items = new Item[ENTRIES];
            for (int i = 0; i < ENTRIES; i++) {
                keys[i] = (long) i;
                items[i] = Item.of(i);
                cache.put(keys[i], items[i]);
            }
        }

        /** The cache, bounded to {@code maxSize} entries that live an hour, as each product's documentation sets it. */
        Cache open(int maxSize) {
            stop();
            if (product == Product.CAFFEINE) {
                var manager = new CaffeineCacheManager();
                manager.registerCustomCache(
                        "items",
                        Caffeine.newBuilder()
                                .maximumSize(maxSize)
                                .expireAfterWrite(LIFE)
                                .build());
                return manager.getCache("items");
            }
            var properties =
                    LegioCacheProperties.standard().withCache("items", new LegioCacheSettings(LIFE, maxSize, null));
            var config = LegioConfig.builder()
                    .clusterName("local-" + ProcessHandle.current().pid())
                    .persistIdentity(false)
                    .banner(false)
                    .multicast(false)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(22_000);
            properties.mapConfigs().forEach(config::map);
            node = LegioNode.start(config.build());
            Cluster.await(30, node::isReady);
            return new LegioCacheManager(node, properties).getCache("items");
        }

        @TearDown
        public void stop() {
            if (node != null) node.close();
            node = null;
        }
    }

    @State(Scope.Thread)
    public static class Position {
        private final SplittableRandom random = new SplittableRandom();

        int next() {
            return random.nextInt(ENTRIES);
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public Object get(Running r, Position p) {
        return r.cache.get(r.keys[p.next()]).get();
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public void put(Running r, Position p) {
        int i = p.next();
        r.cache.put(r.keys[i], r.items[i]);
    }

    /** A value computed once and read by all: {@code @Cacheable(sync = true)}, here always present. */
    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    public Item getOrLoad(Running r, Position p) {
        int i = p.next();
        return r.cache.get(r.keys[i], () -> r.items[i]);
    }

    /** 95 % reads, 5 % writes, from as many threads as the JVM has processors. */
    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Threads(Jvm.LOAD_PROCESSORS)
    public Object concurrentMixed(Running r, Position p) {
        int i = p.next();
        if (p.random.nextInt(100) < 95) return r.cache.get(r.keys[i]).get();
        r.cache.put(r.keys[i], r.items[i]);
        return null;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Content {
        /** Reads that found their value, in a cache ten times smaller than the data. */
        public double hitPercent;
        /** Heap for one entry, key and value included. */
        public double bytesPerEntry;
    }

    /**
     * Two million reads where a few keys come back often and most do rarely (Zipf's law), each miss
     * followed by a write; then the memory of a hundred thousand entries.
     */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.SECONDS)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    public void content(Running r, Content result) {
        Cache small = r.open(ENTRIES / 10);
        double[] upTo = new double[ENTRIES];
        double sum = 0;
        for (int i = 0; i < ENTRIES; i++) {
            sum += 1 / Math.pow(i + 1, 0.9);
            upTo[i] = sum;
        }
        var random = new SplittableRandom(42);
        int reads = 2_000_000;
        int hits = 0;
        for (int i = 0; i < reads; i++) {
            int found = java.util.Arrays.binarySearch(upTo, random.nextDouble() * sum);
            int item = Math.min(ENTRIES - 1, found < 0 ? -found - 1 : found);
            if (small.get(r.keys[item]) != null) {
                hits++;
            } else {
                small.put(r.keys[item], r.items[item]);
            }
        }
        result.hitPercent = 100.0 * hits / reads;

        Cache full = r.open(ENTRIES * 2);
        long before = usedHeap();
        for (long i = 0; i < ENTRIES; i++) {
            full.put(ENTRIES + i, Item.of(ENTRIES + i));
        }
        result.bytesPerEntry = (usedHeap() - before) / (double) ENTRIES;
        if (full.get((long) ENTRIES) == null) throw new IllegalStateException("missing entry");
    }

    private static long usedHeap() {
        for (int i = 0; i < 3; i++) {
            System.gc();
        }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }
}
