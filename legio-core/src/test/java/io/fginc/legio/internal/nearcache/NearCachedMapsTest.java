package io.fginc.legio.internal.nearcache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.QuorumException;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.EvictionPolicy;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The near cache logic against a scripted data layer: hits, invalidations, races, limits. */
class NearCachedMapsTest {

    private static final String MAP = "m";

    private final FakeMaps data = new FakeMaps();
    private final ManualClock clock = new ManualClock();

    private static final class ManualClock implements Clock {
        long millis = 1_000_000;

        @Override
        public long millis() {
            return millis;
        }

        @Override
        public long nanos() {
            return millis * 1_000_000;
        }
    }

    private NearCachedMaps maps(NearCacheConfig config) {
        return maps(MapConfig.builder().nearCache(config).build());
    }

    private NearCachedMaps maps(MapConfig settings) {
        return new NearCachedMaps(data, m -> m.equals(MAP) ? settings : null, clock);
    }

    private static byte[] key(int partition, int n) {
        return new byte[] {(byte) partition, (byte) n};
    }

    private static byte[] value(int v) {
        return new byte[] {(byte) v};
    }

    private static byte[] get(Maps maps, byte[] key) {
        return maps.invoke(MAP, key, new MapOperation.Get()).value();
    }

    @Test
    void unknownOrSpentLifetimesNeverFillAReservation() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(1, 1);
        data.putBehind(k, value(1));
        data.cacheMillis = 0;
        assertArrayEquals(value(1), get(maps, k));
        assertEquals(0, maps.nearCacheStats(MAP).entries());
        data.cacheMillis = 100;
        data.duringRead = () -> clock.millis += 100;
        assertArrayEquals(value(1), get(maps, k));
        assertEquals(0, maps.nearCacheStats(MAP).entries());
        data.putBehind(k, value(2));
        assertArrayEquals(value(2), get(maps, k));
        assertEquals(1, maps.nearCacheStats(MAP).entries());
    }

    @Test
    void aMapThatProtectsReadsServesNoHitWithoutQuorum() {
        NearCachedMaps maps = maps(MapConfig.builder()
                .nearCache(NearCacheConfig.DEFAULT)
                .minClusterSize(3)
                .quorumOn(MapConfig.QuorumOn.READS)
                .build());
        byte[] k = key(1, 1);
        data.putBehind(k, value(1));
        assertArrayEquals(value(1), get(maps, k));
        assertArrayEquals(value(1), get(maps, k));
        assertEquals(1, data.reads());

        data.quorum = false;
        assertThrows(QuorumException.class, () -> get(maps, k), "the cached copy is not served");
        assertThrows(QuorumException.class, () -> maps.invoke(MAP, k, new MapOperation.ContainsKey()));
        assertEquals(0, maps.nearCacheStats(MAP).entries(), "the cache of the map is dropped");

        data.quorum = true;
        data.putBehind(k, value(2));
        assertArrayEquals(value(2), get(maps, k), "read again from the members");
        assertArrayEquals(value(2), get(maps, k));
        assertEquals(2, data.reads());
    }

    @Test
    void aMapThatProtectsOnlyWritesKeepsServingHitsWithoutQuorum() {
        NearCachedMaps maps = maps(MapConfig.builder()
                .nearCache(NearCacheConfig.DEFAULT)
                .minClusterSize(3)
                .build());
        byte[] k = key(1, 1);
        data.putBehind(k, value(1));
        assertArrayEquals(value(1), get(maps, k));
        data.quorum = false;
        assertArrayEquals(value(1), get(maps, k), "reads are not protected: the hit is served");
        assertEquals(1, data.reads());
    }

    @Test
    void aSecondReadIsAHitAndAnInvalidationSendsTheNextOneToThePrimary() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(1, 1);
        data.putBehind(k, value(1));
        assertArrayEquals(value(1), get(maps, k));
        assertArrayEquals(value(1), get(maps, k));
        assertTrue(maps.invoke(MAP, k, new MapOperation.ContainsKey()).flag());
        assertEquals(1, data.reads(), "one read reached the primary");
        assertEquals(1, data.subscriptions);

        data.putBehind(k, value(2));
        assertArrayEquals(value(1), get(maps, k), "no invalidation yet: the cached value");
        data.sink.event(new Maps.Event(Maps.EventType.UPDATED, k, null, null));
        assertArrayEquals(value(2), get(maps, k));
        NearCacheStats stats = maps.nearCacheStats(MAP);
        assertEquals(new NearCacheStats(1, stats.bytes(), 3, 2, 1, 0, 0, 0), stats);
        assertTrue(stats.bytes() > 3);
    }

    @Test
    void aMapWithoutNearCacheGoesStraightThrough() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(0, 1);
        maps.invoke("other", k, new MapOperation.Put(value(1), MapOperation.DEFAULT_TTL));
        get(maps, k);
        maps.invoke("other", k, new MapOperation.Get());
        maps.invoke("other", k, new MapOperation.Get());
        assertEquals(3, data.reads(), "the fake holds one map for every name: 1 read cached, 2 passed through");
        assertEquals(NearCacheStats.EMPTY, maps.nearCacheStats("other"));
        assertEquals(1, data.subscriptions, "only the cached map subscribed");
    }

    @Test
    void anInvalidationThatOvertakesTheAnswerIsNotUndone() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(2, 1);
        get(maps, key(3, 9)); // subscribes
        data.putBehind(k, value(1));
        // The primary answers 1, then a write of 2 is announced before the answer is handled.
        data.duringRead = () -> {
            data.putBehind(k, value(2));
            data.sink.event(new Maps.Event(Maps.EventType.UPDATED, k, null, null));
        };
        assertArrayEquals(value(1), get(maps, k), "the answer itself is returned");
        assertArrayEquals(value(2), get(maps, k), "but not kept: the next read goes to the primary");
        assertEquals(3, data.reads());
    }

    @Test
    void aResetDuringAReadDropsItsAnswerAndOnlyItsPartition() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] a = key(1, 1);
        byte[] b = key(2, 1);
        byte[] c = key(1, 2);
        data.putBehind(a, value(1));
        data.putBehind(b, value(1));
        data.putBehind(c, value(1));
        get(maps, a);
        get(maps, b);
        data.duringRead = () -> data.sink.lost(1, -1);
        get(maps, c);
        long before = data.reads();
        get(maps, a);
        get(maps, c);
        get(maps, b);
        assertEquals(before + 2, data.reads(), "partition 1 dropped, partition 2 kept");
        data.sink.reset(2, 0);
        get(maps, b);
        assertEquals(before + 3, data.reads());
        assertEquals(2, maps.nearCacheStats(MAP).partitionResets());
    }

    @Test
    void anAnswerFromAPrimaryOlderThanTheStreamIsNotKept() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(1, 1);
        get(maps, key(0, 0)); // subscribes
        data.sink.reset(1, 5);
        data.putBehind(k, value(1));
        data.epoch = 4; // a former primary whose table lagged
        get(maps, k);
        get(maps, k);
        assertEquals(3, data.reads(), "not kept");
        data.epoch = 5;
        get(maps, k);
        get(maps, k);
        assertEquals(4, data.reads(), "kept: the current primary answered");
        data.epoch = 0; // a member of the previous generation: unknown, kept
        data.putBehind(key(1, 2), value(2));
        get(maps, key(1, 2));
        get(maps, key(1, 2));
        assertEquals(5, data.reads());
    }

    @Test
    void writesThroughThisJvmDropTheirKeyWhateverTheirOutcome() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        maps.invoke(MAP, k, new MapOperation.Put(value(2), MapOperation.DEFAULT_TTL));
        assertArrayEquals(value(2), get(maps, k), "read your writes");
        assertFalse(maps.invoke(MAP, k, new MapOperation.ReplaceIf(value(9), value(3)))
                .flag());
        assertArrayEquals(value(2), get(maps, k));
        maps.invokeAll(null, MAP, List.of(k), new MapOperation.Remove());
        assertNull(get(maps, k));
        data.putBehind(k, value(4));
        get(maps, k);
        maps.invokeOnEntries(null, MAP, new MapOperation.Get());
        maps.clear(MAP);
        assertNull(get(maps, k));
        assertEquals(6, data.reads() - 1, "every read after a write went to the primary");
    }

    @Test
    void aFailedBatchDropsRacingReadsOfAllAffectedKeys() {
        var maps = maps(NearCacheConfig.DEFAULT);
        byte[] first = key(1, 1);
        byte[] second = key(2, 1);
        byte[] untouched = key(1, 2);
        for (byte[] key : List.of(first, second, untouched)) {
            data.putBehind(key, value(1));
            get(maps, key);
        }
        data.duringWrite = () -> {
            assertEquals(1, maps.nearCacheStats(MAP).entries(), "both batch keys dropped before the first write");
            assertArrayEquals(value(2), get(maps, first));
            assertArrayEquals(value(1), get(maps, second));
            assertEquals(3, maps.nearCacheStats(MAP).entries(), "racing reads filled both keys");
            throw new IllegalStateException("lost acknowledgement");
        };
        assertThrows(
                IllegalStateException.class,
                () -> maps.setAll(
                        null, MAP, List.of(new Maps.KeyValue(first, value(2)), new Maps.KeyValue(second, value(2)))));
        assertEquals(1, maps.nearCacheStats(MAP).entries(), "only the unaffected key may remain");
        long reads = data.reads();
        assertArrayEquals(value(1), get(maps, untouched));
        assertEquals(reads, data.reads());
    }

    @Test
    void strongReadsBypassTheCache() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        maps.invoke(Consistency.ONE, MAP, k, new MapOperation.Get());
        maps.invoke(Consistency.QUORUM, MAP, k, new MapOperation.Get());
        maps.invoke(Consistency.ALL, MAP, k, new MapOperation.ContainsKey());
        assertEquals(3, data.reads());
        assertEquals(List.of(Consistency.QUORUM, Consistency.ALL), data.levels.subList(1, 3));
    }

    @Test
    void missesAreRememberedOnlyWhenAsked() {
        byte[] k = key(0, 1);
        NearCachedMaps plain = maps(NearCacheConfig.DEFAULT);
        get(plain, k);
        get(plain, k);
        assertEquals(2, data.reads());
        NearCachedMaps remembering =
                maps(NearCacheConfig.builder().cacheMisses(true).build());
        assertNull(get(remembering, k));
        assertNull(get(remembering, k));
        assertFalse(remembering.invoke(MAP, k, new MapOperation.ContainsKey()).flag());
        assertEquals(3, data.reads());
        data.putBehind(k, value(1));
        data.sink.event(new Maps.Event(Maps.EventType.ADDED, k, null, null));
        assertArrayEquals(value(1), get(remembering, k));
    }

    @Test
    void entriesExpireAfterTheirTimeToLiveAndMaxIdle() {
        NearCachedMaps maps = maps(NearCacheConfig.builder()
                .timeToLive(Duration.ofSeconds(10))
                .maxIdle(Duration.ofSeconds(3))
                .build());
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        for (int i = 0; i < 4; i++) {
            clock.millis += 2_000;
            get(maps, k); // read every 2 s: never idle 3 s
        }
        assertEquals(1, data.reads());
        clock.millis += 2_000; // 10 s after the read
        get(maps, k);
        assertEquals(2, data.reads(), "time to live");
        clock.millis += 3_000;
        get(maps, k);
        assertEquals(3, data.reads(), "max idle");
        assertEquals(2, maps.nearCacheStats(MAP).expirations());
    }

    @Test
    void lruEvictsTheLeastRecentlyReadAndLfuTheLeastRead() {
        NearCachedMaps lru = maps(NearCacheConfig.builder().maxSize(3).build());
        for (int i = 0; i < 3; i++) {
            data.putBehind(key(0, i), value(i));
            get(lru, key(0, i));
        }
        get(lru, key(0, 0)); // 1 is now the least recently read
        data.putBehind(key(0, 3), value(3));
        get(lru, key(0, 3));
        long reads = data.reads();
        get(lru, key(0, 0));
        get(lru, key(0, 2));
        get(lru, key(0, 3));
        assertEquals(reads, data.reads());
        get(lru, key(0, 1));
        assertEquals(reads + 1, data.reads(), "1 was evicted");
        assertEquals(3, lru.nearCacheStats(MAP).entries());
        assertEquals(2, lru.nearCacheStats(MAP).evictions());

        NearCachedMaps lfu = maps(NearCacheConfig.builder()
                .maxSize(2)
                .evictionPolicy(EvictionPolicy.LFU)
                .build());
        get(lfu, key(0, 0));
        get(lfu, key(0, 0));
        get(lfu, key(0, 1));
        get(lfu, key(0, 2)); // evicts 1: never hit, while 0 was
        reads = data.reads();
        get(lfu, key(0, 0));
        assertEquals(reads, data.reads());
        get(lfu, key(0, 1));
        assertEquals(reads + 1, data.reads());
    }

    @Test
    void theMaximumSizeCountsEveryPartitionAndAPartitionResetFreesOnlyItsOwn() {
        NearCachedMaps maps = maps(NearCacheConfig.builder().maxSize(3).build());
        for (int p = 0; p < 3; p++) {
            data.putBehind(key(p, 0), value(p));
            get(maps, key(p, 0));
        }
        data.putBehind(key(3, 0), value(3));
        get(maps, key(3, 0)); // alone in its partition: evicts from another one
        NearCacheStats stats = maps.nearCacheStats(MAP);
        assertEquals(3, stats.entries());
        assertEquals(1, stats.evictions());
        long reads = data.reads();
        get(maps, key(3, 0));
        assertEquals(reads, data.reads(), "the entry just read stays");

        data.putBehind(key(3, 1), value(4));
        get(maps, key(3, 1)); // its partition has an older entry: that one goes
        assertEquals(3, maps.nearCacheStats(MAP).entries());
        reads = data.reads();
        get(maps, key(3, 1));
        assertEquals(reads, data.reads());
        get(maps, key(3, 0));
        assertEquals(reads + 1, data.reads(), "the eldest of the partition was evicted");

        data.sink.reset(3, 0);
        stats = maps.nearCacheStats(MAP);
        assertEquals(2, stats.entries(), "the other partitions keep theirs");
        assertEquals(2 * (3 + 96), stats.bytes(), "key, value and overhead of each entry left");
    }

    @Test
    void withoutSubscriptionNothingIsCachedUntilARetrySucceeds() {
        data.refuseSubscriptions = true;
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        get(maps, k);
        assertEquals(2, data.reads());
        data.refuseSubscriptions = false;
        get(maps, k);
        assertEquals(0, data.subscriptions, "not retried before the delay");
        clock.millis += Duration.ofSeconds(10).toMillis();
        get(maps, k);
        get(maps, k);
        assertEquals(1, data.subscriptions);
        assertEquals(4, data.reads());
    }

    @Test
    void withoutInvalidationOnlyTheTimeToLiveRefreshes() {
        NearCachedMaps maps = maps(NearCacheConfig.builder()
                .invalidateOnChange(false)
                .timeToLive(Duration.ofSeconds(5))
                .build());
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        data.putBehind(k, value(2));
        assertArrayEquals(value(1), get(maps, k));
        clock.millis += 5_000;
        assertArrayEquals(value(2), get(maps, k));
        assertEquals(0, data.subscriptions);
        assertThrows(
                IllegalArgumentException.class,
                () -> NearCacheConfig.builder()
                        .invalidateOnChange(false)
                        .timeToLive(Duration.ZERO)
                        .build());
    }

    @Test
    void aClosedNodeCachesNothing() {
        NearCachedMaps maps = maps(NearCacheConfig.DEFAULT);
        byte[] k = key(0, 1);
        data.putBehind(k, value(1));
        get(maps, k);
        maps.close();
        get(maps, k);
        assertEquals(2, data.reads());
    }

    @Test
    void theMapConfigCarriesTheNearCache() {
        NearCacheConfig near =
                NearCacheConfig.builder().maxSize(5).cacheMisses(true).build();
        MapConfig config = MapConfig.builder().nearCache(near).build();
        assertEquals(near, config.nearCache());
        assertEquals(near, config.toBuilder().build().nearCache());
        assertNull(MapConfig.DEFAULT.nearCache());
        assertTrue(config.toString().contains("nearCache=NearCacheConfig[maxSize=5"));
    }
}
