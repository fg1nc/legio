package io.fginc.legio.jcache;

import java.util.concurrent.atomic.LongAdder;
import javax.cache.management.CacheStatisticsMXBean;

/**
 * The statistics of one {@link LegioCache} object: what went through it, in this JVM, since it was
 * created or cleared. Another member's cache object on the same map counts its own operations.
 */
final class Statistics implements CacheStatisticsMXBean {

    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder puts = new LongAdder();
    private final LongAdder removals = new LongAdder();
    private final LongAdder getNanos = new LongAdder();
    private final LongAdder putNanos = new LongAdder();
    private final LongAdder removeNanos = new LongAdder();
    private volatile boolean enabled;

    boolean enabled() {
        return enabled;
    }

    void enabled(boolean on) {
        enabled = on;
    }

    long start() {
        return enabled ? System.nanoTime() : 0;
    }

    void hits(long n) {
        if (enabled && n > 0) hits.add(n);
    }

    void misses(long n) {
        if (enabled && n > 0) misses.add(n);
    }

    void puts(long n) {
        if (enabled && n > 0) puts.add(n);
    }

    void removals(long n) {
        if (enabled && n > 0) removals.add(n);
    }

    void getTime(long start) {
        if (enabled) getNanos.add(System.nanoTime() - start);
    }

    void putTime(long start) {
        if (enabled) putNanos.add(System.nanoTime() - start);
    }

    void removeTime(long start) {
        if (enabled) removeNanos.add(System.nanoTime() - start);
    }

    @Override
    public void clear() {
        hits.reset();
        misses.reset();
        puts.reset();
        removals.reset();
        getNanos.reset();
        putNanos.reset();
        removeNanos.reset();
    }

    @Override
    public long getCacheHits() {
        return hits.sum();
    }

    @Override
    public float getCacheHitPercentage() {
        long gets = getCacheGets();
        return gets == 0 ? 0 : getCacheHits() * 100f / gets;
    }

    @Override
    public long getCacheMisses() {
        return misses.sum();
    }

    @Override
    public float getCacheMissPercentage() {
        long gets = getCacheGets();
        return gets == 0 ? 0 : getCacheMisses() * 100f / gets;
    }

    @Override
    public long getCacheGets() {
        return getCacheHits() + getCacheMisses();
    }

    @Override
    public long getCachePuts() {
        return puts.sum();
    }

    @Override
    public long getCacheRemovals() {
        return removals.sum();
    }

    /** Always 0: Legio's own evictions (a map's maximum size) are not seen per cache object. */
    @Override
    public long getCacheEvictions() {
        return 0;
    }

    /** In microseconds. */
    @Override
    public float getAverageGetTime() {
        return average(getNanos.sum(), getCacheGets());
    }

    /** In microseconds. */
    @Override
    public float getAveragePutTime() {
        return average(putNanos.sum(), getCachePuts());
    }

    /** In microseconds. */
    @Override
    public float getAverageRemoveTime() {
        return average(removeNanos.sum(), getCacheRemovals());
    }

    private static float average(long nanos, long count) {
        return count == 0 ? 0 : nanos / 1000f / count;
    }
}
