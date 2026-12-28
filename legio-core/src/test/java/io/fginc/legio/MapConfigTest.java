package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.EvictionPolicy;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class MapConfigTest {

    private final MapConfig all = MapConfig.builder().maxSize(10).build();
    private final MapConfig cache =
            MapConfig.builder().timeToLive(Duration.ofMinutes(1)).build();
    private final MapConfig hot =
            MapConfig.builder().evictionPolicy(EvictionPolicy.LFU).build();
    private final MapConfig exact =
            MapConfig.builder().maxIdle(Duration.ofSeconds(5)).build();

    @Test
    void exactNameThenLongestPatternThenDefault() {
        LegioConfig config = LegioConfig.builder()
                .map("*", all)
                .map("cache-*", cache)
                .map("cache-hot-*", hot)
                .map("cache-hot-1", exact)
                .build();
        assertSame(exact, config.mapConfig("cache-hot-1"));
        assertSame(hot, config.mapConfig("cache-hot-2"));
        assertSame(cache, config.mapConfig("cache-x"));
        assertSame(all, config.mapConfig("orders"));
        assertSame(MapConfig.DEFAULT, config.mapConfig("__legio.binary:files/docs/@blocks"));
        assertSame(exact, LegioConfig.builder().map("__legio.x", exact).build().mapConfig("__legio.x"));
        assertSame(
                MapConfig.DEFAULT,
                LegioConfig.builder().map("cache-*", cache).build().mapConfig("orders"));
    }

    @Test
    void refusesBadSettings() {
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().map("a*b", all));
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().map("", all));
        assertThrows(IllegalArgumentException.class, () -> MapConfig.builder().timeToLive(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> MapConfig.builder().maxSize(-1));
        assertThrows(IllegalArgumentException.class, () -> MapConfig.builder().minClusterSize(-1));
        assertThrows(NullPointerException.class, () -> MapConfig.builder().quorumOn(null));
    }

    @Test
    void protectsWritesByDefaultOnceAMinimumIsSet() {
        assertEquals(0, MapConfig.DEFAULT.minClusterSize());
        assertSame(MapConfig.QuorumOn.WRITES, MapConfig.DEFAULT.quorumOn());
        MapConfig both = MapConfig.builder()
                .minClusterSize(3)
                .quorumOn(MapConfig.QuorumOn.READS_AND_WRITES)
                .build();
        MapConfig variant = both.toBuilder().maxSize(5).build();
        assertEquals(3, variant.minClusterSize());
        assertSame(MapConfig.QuorumOn.READS_AND_WRITES, variant.quorumOn());
        assertEquals(
                "MapConfig[timeToLive=PT0S, maxIdle=PT0S, maxSize=5, minClusterSize=3 on READS_AND_WRITES]",
                variant.toString());
        assertTrue(MapConfig.QuorumOn.WRITES.writes());
        assertFalse(MapConfig.QuorumOn.WRITES.reads());
        assertTrue(MapConfig.QuorumOn.READS.reads());
        assertFalse(MapConfig.QuorumOn.READS.writes());
        assertTrue(MapConfig.QuorumOn.READS_AND_WRITES.reads());
        assertTrue(MapConfig.QuorumOn.READS_AND_WRITES.writes());
    }

    @Test
    void derivesAVariant() {
        MapConfig variant = cache.toBuilder().maxSize(5).build();
        assertEquals(Duration.ofMinutes(1), variant.timeToLive());
        assertEquals(5, variant.maxSize());
        assertSame(EvictionPolicy.LRU, variant.evictionPolicy());
        assertEquals(Duration.ZERO, MapConfig.DEFAULT.maxIdle());
    }

    @Test
    void aStoreIsWriteThroughByDefaultAndWriteBehindWithADelay() {
        io.fginc.legio.spi.MapLoader<String, String> loader = key -> null;
        io.fginc.legio.spi.MapStore<String, String> store = new io.fginc.legio.spi.MapStore<>() {
            @Override
            public String load(String key) {
                return null;
            }

            @Override
            public void store(String key, String value) {}

            @Override
            public void delete(String key) {}
        };
        MapStoreConfig readOnly = MapStoreConfig.builder(loader).build();
        assertEquals(false, readOnly.writes());
        assertEquals(false, readOnly.writeBehind());
        MapStoreConfig through = MapStoreConfig.builder(store).build();
        assertEquals(true, through.writes());
        assertEquals(false, through.writeBehind());
        MapStoreConfig behind = MapStoreConfig.builder(store)
                .writeDelay(Duration.ofSeconds(2))
                .writeBatchSize(7)
                .build();
        assertEquals(true, behind.writeBehind());
        assertEquals(7, behind.writeBatchSize());
        assertSame(
                behind,
                MapConfig.builder().store(behind).build().toBuilder().build().store());
        assertThrows(
                IllegalArgumentException.class,
                () -> MapStoreConfig.builder(store).writeDelay(Duration.ofSeconds(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> MapStoreConfig.builder(store).writeBatchSize(0));
        assertThrows(NullPointerException.class, () -> MapStoreConfig.builder(null));
    }

    @Test
    void conflictResolverDefaultsToLatestWinsAndIsRefusedOnEncryptedMaps() {
        assertTrue(ConflictResolver.isLatestWins(MapConfig.DEFAULT.conflictResolver()));
        ConflictResolver<String, Integer> highest = ConflictResolver.highest(Integer::compare);
        MapConfig config = MapConfig.builder().conflictResolver(highest).build();
        assertSame(highest, config.conflictResolver());
        assertSame(highest, config.toBuilder().build().conflictResolver());
        assertTrue(config.toString().contains("conflictResolver"), config.toString());
        assertFalse(MapConfig.DEFAULT.toString().contains("conflictResolver"));
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> MapConfig.builder()
                        .encrypted(true)
                        .conflictResolver(highest)
                        .build());
        assertTrue(refused.getMessage().contains("sealed"), refused.getMessage());
        MapConfig.builder()
                .encrypted(true)
                .conflictResolver(ConflictResolver.latestWins())
                .build();
        assertThrows(NullPointerException.class, () -> MapConfig.builder().conflictResolver(null));
    }

    @Test
    void builtInResolvers() {
        var older = new ConflictResolver.Version<>(5, 1L << 16, "a");
        var newer = new ConflictResolver.Version<>(3, 2L << 16, "b");
        assertEquals(1, newer.writeMillis() - older.writeMillis());
        assertEquals(
                5, ConflictResolver.<String, Integer>highest(Integer::compare).resolve("k", older, newer));
        var tie = new ConflictResolver.Version<>(5, 3L << 16, "c");
        assertSame(
                tie.value(),
                ConflictResolver.<String, Integer>highest(Integer::compare).resolve("k", older, tie));
        assertEquals(8, ConflictResolver.<String, Integer>merging(Integer::sum).resolve("k", older, newer));
        assertEquals(3, ConflictResolver.<String, Integer>latestWins().resolve("k", older, newer));
    }
}
