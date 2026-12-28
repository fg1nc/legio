package io.fginc.legio.spring.boot.cache;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.Crashes;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.springframework.cache.Cache;
import org.springframework.cache.interceptor.SimpleKey;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 2, unit = TimeUnit.MINUTES)
class LegioCacheTest {

    private final LegioCacheProperties properties = LegioCacheProperties.standard()
            .withCache("short", new LegioCacheSettings(Duration.ofMillis(300), null, null))
            .withCache("near", new LegioCacheSettings(null, null, new LegioCacheSettings.NearCache(true, 1_000, null)));

    private TestCluster cluster;
    private LegioCacheManager managerA;
    private LegioCacheManager managerB;

    @BeforeAll
    void start() {
        cluster = new TestCluster(2, properties.mapConfigs());
        managerA = new LegioCacheManager(cluster.node(0), properties);
        managerB = new LegioCacheManager(cluster.node(1), properties);
    }

    @AfterAll
    void stop() {
        cluster.close();
    }

    @Test
    void sharesHitsMissesAndEvictionsBetweenTwoNodes() {
        LegioCache a = managerA.getCache("basic");
        LegioCache b = managerB.getCache("basic");
        assertNull(a.get("k"));
        a.put("k", "v");
        assertEquals("v", b.get("k").get());
        assertEquals("v", b.get("k", String.class));
        assertTrue(b.evictIfPresent("k"));
        assertFalse(b.evictIfPresent("k"));
        assertNull(a.get("k"));
        assertEquals(new LegioCache.Stats(0, 2, 1, 0, 0), a.stats());
        assertEquals(new LegioCache.Stats(2, 0, 0, 1, 0), b.stats());
        assertEquals("cache.basic", a.getNativeCache().name());
        assertTrue(managerA.getCacheNames().contains("basic"));
        assertSame(a, managerA.getCache("basic"));
    }

    @Test
    void cachesNullOnlyWhenAllowed() {
        LegioCache a = managerA.getCache("nulls");
        a.put("absent", null);
        Cache.ValueWrapper cached = managerB.getCache("nulls").get("absent");
        assertNotNull(cached);
        assertNull(cached.get());
        assertNull(a.get("absent", String.class));
        assertNull(a.get("absent", () -> "computed"), "a cached null is not computed again");

        var strict = new LegioCacheManager(
                cluster.node(0),
                new LegioCacheProperties(true, "strict.", false, true, List.of(), Duration.ofMinutes(1), null, null));
        assertThrows(
                IllegalArgumentException.class, () -> strict.getCache("nulls").put("absent", null));
    }

    @Test
    void entriesExpireAfterTheirTimeToLive() {
        LegioCache a = managerA.getCache("short");
        assertEquals(Duration.ofMillis(300), a.timeToLive());
        a.put("k", "v");
        assertEquals("v", managerB.getCache("short").get("k", String.class));
        TestCluster.await("expiry", () -> managerB.getCache("short").get("k") == null);
    }

    @Test
    void clearEmptiesTheCacheOnEveryMember() {
        LegioCache a = managerA.getCache("cleared");
        for (int i = 0; i < 50; i++) a.put(i, "v" + i);
        assertEquals(50, a.getNativeCache().size());
        managerB.getCache("cleared").clear();
        assertEquals(0, a.getNativeCache().size());
        assertNull(a.get(7));
    }

    @Test
    void simpleKeysOfEqualParametersAreOneEntry() {
        managerA.getCache("keys").put(new SimpleKey("Paris", 75), "France");
        LegioCache b = managerB.getCache("keys");
        assertEquals("France", b.get(new SimpleKey("Paris", 75), String.class));
        assertNull(b.get(new SimpleKey("Paris", 76)));
        assertNull(b.get(new SimpleKey(75, "Paris")));
        assertTrue(b.evictIfPresent(new SimpleKey("Paris", 75)));
    }

    @Test
    void putIfAbsentKeepsTheFirstValue() {
        LegioCache a = managerA.getCache("first");
        assertNull(a.putIfAbsent("k", "one"));
        assertEquals("one", managerB.getCache("first").putIfAbsent("k", "two").get());
        assertEquals("one", a.get("k", String.class));
    }

    @Test
    void aFailedComputationIsReportedAndNotCached() {
        LegioCache a = managerA.getCache("failing");
        var failure = assertThrows(
                Cache.ValueRetrievalException.class,
                () -> a.get("k", () -> {
                    throw new IllegalStateException("database down");
                }));
        assertEquals("database down", failure.getCause().getMessage());
        assertEquals("ok", a.get("k", () -> "ok"));
        assertEquals("ok", managerB.getCache("failing").get("k", () -> "again"));
    }

    @Test
    void retrievesAsynchronously() throws Exception {
        LegioCache a = managerA.getCache("async");
        assertNull(a.retrieve("k").get(10, TimeUnit.SECONDS));
        var calls = new AtomicInteger();
        assertEquals(
                "v",
                a.retrieve(
                                "k",
                                () -> CompletableFuture.supplyAsync(() -> {
                                    calls.incrementAndGet();
                                    return "v";
                                }))
                        .get(10, TimeUnit.SECONDS));
        assertEquals(
                "v",
                ((Cache.ValueWrapper) managerB.getCache("async").retrieve("k").get(10, TimeUnit.SECONDS)).get());
        assertEquals(
                "v",
                a.retrieve("k", () -> CompletableFuture.completedFuture("w")).get(10, TimeUnit.SECONDS));
        assertEquals(1, calls.get());
        var failed = a.retrieve("bad", () -> CompletableFuture.failedFuture(new IllegalStateException("no")));
        var thrown = assertThrows(ExecutionException.class, () -> failed.get(10, TimeUnit.SECONDS));
        assertEquals("no", thrown.getCause().getMessage());
    }

    @Test
    void concurrentCallersOnTwoNodesComputeOnce() throws Exception {
        var computations = new AtomicInteger();
        var start = new CountDownLatch(1);
        List<Future<String>> calls = new ArrayList<>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10; i++) {
                LegioCache cache = (i % 2 == 0 ? managerA : managerB).getCache("sync");
                calls.add(executor.submit(() -> {
                    start.await();
                    return cache.get("report", () -> {
                        computations.incrementAndGet();
                        Thread.sleep(300);
                        return "computed";
                    });
                }));
            }
            start.countDown();
            for (Future<String> call : calls) assertEquals("computed", call.get(30, TimeUnit.SECONDS));
        }
        assertEquals(1, computations.get());
        assertEquals(
                1,
                managerA.getCache("sync").stats().loads()
                        + managerB.getCache("sync").stats().loads());
    }

    @Test
    void readsServedByTheNearCacheAreInvalidatedByAnEviction() {
        LegioCache a = managerA.getCache("near");
        LegioCache b = managerB.getCache("near");
        a.put("k", "v");
        // The near cache keeps what it reads once it receives the invalidations of the map.
        TestCluster.await(
                "a read from the near cache",
                () -> "v".equals(b.get("k", String.class))
                        && b.getNativeCache().nearCacheStats().hits() >= 1);
        a.evict("k");
        TestCluster.await("invalidation", () -> b.get("k") == null);
    }

    @Test
    void mapSettingsFollowTheCacheSettings() {
        var props = LegioCacheProperties.standard()
                .withCache("products", new LegioCacheSettings(Duration.ofMinutes(10), 500, null))
                .withCache(
                        "prices",
                        new LegioCacheSettings(null, null, new LegioCacheSettings.NearCache(true, 100, null)));
        Map<String, MapConfig> configs = props.mapConfigs();
        assertEquals(List.of("cache.*", "cache.products", "cache.prices"), List.copyOf(configs.keySet()));
        assertEquals(Duration.ofMinutes(10), configs.get("cache.products").timeToLive());
        assertEquals(500, configs.get("cache.products").maxSize());
        assertNull(configs.get("cache.products").nearCache());
        assertEquals(100, configs.get("cache.prices").nearCache().maxSize());
        assertEquals(MapConfig.DEFAULT.maxSize(), configs.get("cache.*").maxSize());
    }

    @Test
    void aFixedListRefusesOtherCaches() {
        var fixed = new LegioCacheManager(
                cluster.node(0),
                new LegioCacheProperties(
                        true, "fixed.", true, false, List.of("one", "two"), Duration.ofMinutes(1), null, null));
        assertEquals(
                List.of("one", "two"), fixed.getCacheNames().stream().sorted().toList());
        assertNotNull(fixed.getCache("one"));
        assertNull(fixed.getCache("three"));
    }

    @Test
    void anotherMemberTakesOverWhenTheComputingMemberCrashes() throws Exception {
        try (var crashing = new TestCluster(2, Map.of())) {
            LegioNode doomed = crashing.node(0);
            LegioNode survivor = crashing.node(1);
            var settings =
                    new LegioCacheProperties(true, "cache.", true, true, List.of(), Duration.ofMinutes(1), null, null);
            LegioCache onDoomed = new LegioCacheManager(doomed, settings).getCache("crash");
            LegioCache onSurvivor = new LegioCacheManager(survivor, settings).getCache("crash");
            var computing = new CountDownLatch(1);
            var never = new CountDownLatch(1);
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<String> first = executor.submit(() -> onDoomed.get("report", () -> {
                    computing.countDown();
                    never.await();
                    return "from the crashed member";
                }));
                assertTrue(computing.await(30, TimeUnit.SECONDS));
                long waitStart = System.nanoTime();
                Future<String> second = executor.submit(() -> onSurvivor.get("report", () -> "from the survivor"));
                Thread.sleep(300);
                assertFalse(second.isDone(), "the survivor waits for the computing member");
                Crashes.crash(doomed);
                assertEquals("from the survivor", second.get(30, TimeUnit.SECONDS));
                long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waitStart);
                assertTrue(
                        waited < 20_000,
                        "taken over once the crash is detected, not after the sync timeout: " + waited);
                never.countDown();
                try {
                    first.get(60, TimeUnit.SECONDS);
                } catch (ExecutionException expected) {
                    // the crashed member cannot write what it computed
                }
            }
            assertEquals("from the survivor", onSurvivor.get("report", String.class));
            assertEquals(1, onSurvivor.stats().loads());
        }
    }
}
