package io.fginc.legio.spring.boot.cache;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.binder.cache.CacheMeterBinder;
import org.springframework.boot.cache.metrics.CacheMeterBinderProvider;

/**
 * Meters of a {@link LegioCache}: {@code cache.gets} (hit, miss) and {@code cache.puts} counted by
 * this JVM, {@code cache.size} and {@code cache.evictions} of the entries this member holds (evicted
 * over the maximum size), {@code cache.removals} by {@code evict} and {@code cache.loads} of the
 * values computed here.
 */
final class LegioCacheMeterBinderProvider implements CacheMeterBinderProvider<LegioCache> {

    @Override
    public MeterBinder getMeterBinder(LegioCache cache, Iterable<Tag> tags) {
        return new Binder(cache, tags);
    }

    private static final class Binder extends CacheMeterBinder<LegioCache> {
        private final LegioCache cache;

        Binder(LegioCache cache, Iterable<Tag> tags) {
            super(cache, cache.getName(), tags);
            this.cache = cache;
        }

        @Override
        protected Long size() {
            return cache.getNativeCache().localStats().entries();
        }

        @Override
        protected long hitCount() {
            return cache.stats().hits();
        }

        @Override
        protected Long missCount() {
            return cache.stats().misses();
        }

        @Override
        protected Long evictionCount() {
            return cache.getNativeCache().localStats().evictions();
        }

        @Override
        protected long putCount() {
            return cache.stats().puts();
        }

        @Override
        protected void bindImplementationSpecificMetrics(MeterRegistry registry) {
            FunctionCounter.builder("cache.removals", cache, c -> c.stats().removals())
                    .tags(getTagsWithCacheName())
                    .description("Entries removed by evict")
                    .register(registry);
            FunctionCounter.builder("cache.loads", cache, c -> c.stats().loads())
                    .tags(getTagsWithCacheName())
                    .description("Values computed in this JVM for a missing key")
                    .register(registry);
        }
    }
}
