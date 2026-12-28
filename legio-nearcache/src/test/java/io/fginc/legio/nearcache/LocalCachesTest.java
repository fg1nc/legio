package io.fginc.legio.nearcache;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EvictionPolicy;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.NearCacheProvider.Read;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class LocalCachesTest {
    @Test
    void defaultsComeFromTheProviderAndOverridesAreIndependent() {
        var settings = NearCacheProvider.load().defaults();
        assertEquals(
                new NearCacheProvider.Settings(
                        10_000, EvictionPolicy.LRU, Duration.ofMinutes(5), Duration.ZERO, false, true),
                settings);
        var original = io.fginc.legio.NearCacheConfig.DEFAULT;
        var copy = original.toBuilder().maxSize(12).cacheMisses(true).build();
        assertEquals(12, copy.maxSize());
        assertEquals(settings.timeToLive(), copy.timeToLive());
        assertEquals(settings.evictionPolicy(), copy.evictionPolicy());
        assertEquals(settings.maxSize(), original.maxSize());
        assertEquals(settings.cacheMisses(), original.cacheMisses());
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> copy.toBuilder()
                        .invalidateOnChange(false)
                        .timeToLive(Duration.ZERO)
                        .build());
    }

    @Test
    void anInvalidationDuringTheReadCancelsItsReservation() {
        var settings =
                new NearCacheProvider.Settings(10, EvictionPolicy.LRU, Duration.ZERO, Duration.ZERO, false, true);
        var events = new AtomicReference<NearCacheProvider.Invalidations>();
        var source = new NearCacheProvider.Source() {
            @Override
            public int partitionOf(byte[] key) {
                return 1;
            }

            @Override
            public AutoCloseable subscribe(NearCacheProvider.Invalidations sink) {
                events.set(sink);
                return () -> {};
            }
        };
        var clock = new Clock() {
            @Override
            public long millis() {
                return 100;
            }

            @Override
            public long nanos() {
                return 100_000_000L;
            }
        };
        byte[] key = {1};
        try (var cache = NearCacheProvider.load().create("m", settings, source, clock)) {
            cache.read(key, false, () -> {
                events.get().invalidate(key);
                return new Read(new byte[] {1}, true, 1, 1000);
            });
            assertEquals(0, cache.stats().entries());
            cache.read(key, false, () -> new Read(new byte[] {2}, true, 1, 1000));
            assertEquals(1, cache.stats().entries());
            events.get().reset(1, 2);
            assertEquals(0, cache.stats().entries());
        }
    }
}
