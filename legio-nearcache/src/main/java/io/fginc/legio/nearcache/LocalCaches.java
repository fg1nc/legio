package io.fginc.legio.nearcache;

import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.NearCacheProvider;

/// In-memory partitioned caches.
public final class LocalCaches implements NearCacheProvider {
    @Override
    public Settings defaults() {
        return new Settings(
                10_000,
                io.fginc.legio.spi.EvictionPolicy.LRU,
                java.time.Duration.ofMinutes(5),
                java.time.Duration.ZERO,
                false,
                true);
    }

    @Override
    public Cache create(String name, Settings settings, Source source, Clock clock) {
        return new NearCache(name, settings, source, clock);
    }
}
