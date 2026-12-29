package io.fginc.legio.jcache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.Crash;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.io.Serializable;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.cache.Cache;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.Caching;
import javax.cache.configuration.FactoryBuilder;
import javax.cache.configuration.MutableCacheEntryListenerConfiguration;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.event.CacheEntryCreatedListener;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryExpiredListener;
import javax.cache.event.CacheEntryListenerException;
import javax.cache.event.CacheEntryRemovedListener;
import javax.cache.event.CacheEntryUpdatedListener;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.ExpiryPolicy;
import javax.cache.integration.CacheLoader;
import javax.cache.integration.CacheWriter;
import javax.cache.integration.CompletionListenerFuture;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.EntryProcessorException;
import javax.cache.processor.MutableEntry;
import javax.cache.spi.CachingProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The provider on a real cluster: several Legio nodes in this JVM, a cache manager on each, the same
 * cache seen from every member.
 */
class LegioCacheClusterTest {

    private final String cluster = "jcache-" + UUID.randomUUID();
    private final List<LegioNode> nodes = new CopyOnWriteArrayList<>();
    private final List<CacheManager> managers = new CopyOnWriteArrayList<>();
    private final CachingProvider provider = new LegioCachingProvider();

    @AfterEach
    void stop() {
        managers.forEach(CacheManager::close);
        nodes.forEach(LegioNode::shutdown);
    }

    @Test
    void theProviderIsFoundByTheServiceLoader() {
        CachingProvider found = Caching.getCachingProvider();
        assertInstanceOf(LegioCachingProvider.class, found);
        assertEquals(URI.create("legio:default"), found.getDefaultURI());
    }

    @Test
    void twoMembersShareACacheAndTheSecondDoesNotLoadAgain() {
        List<LegioNode> members = start(2);
        AtomicInteger loads = new AtomicInteger();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setReadThrough(true)
                .setCacheLoaderFactory(FactoryBuilder.factoryOf(new CountingLoader(loads)))
                .setStatisticsEnabled(true);
        Cache<String, String> onA = manager(members.get(0), "a").createCache("prices", config);
        Cache<String, String> onB = manager(members.get(1), "b").createCache("prices", config);

        assertEquals("price of EUR", onA.get("EUR"));
        assertEquals("price of EUR", onB.get("EUR"));
        assertEquals(1, loads.get(), "the second member read what the first loaded");
        onB.put("USD", "1.08");
        assertEquals("1.08", onA.get("USD"));
        assertTrue(onA.containsKey("USD"));
        assertTrue(onA.replace("USD", "1.08", "1.09"));
        assertEquals("1.09", onB.getAndRemove("USD"));
        assertFalse(onA.containsKey("USD"));

        LegioCacheManager manager = (LegioCacheManager) onA.getCacheManager();
        assertSame(members.get(0), manager.unwrap(LegioNode.class));
        LegioMap<?, ?> map = onA.unwrap(LegioMap.class);
        assertEquals("jcache:prices", map.name());
        assertEquals(1, onA.unwrap(LegioCache.class).statistics().getCacheMisses());
        // each cache object counts its own operations: b read EUR and removed USD
        assertEquals(2, onB.unwrap(LegioCache.class).statistics().getCacheHits());
    }

    @Test
    void entriesExpireOnEveryMemberAndTheListenersHearIt() {
        List<LegioNode> members = start(2);
        List<String> heard = new CopyOnWriteArrayList<>();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(
                        new javax.cache.expiry.Duration(java.util.concurrent.TimeUnit.MILLISECONDS, 400)));
        Cache<String, String> onA = manager(members.get(0), "a").createCache("sessions", config);
        Cache<String, String> onB = manager(members.get(1), "b").createCache("sessions", config);
        onB.registerCacheEntryListener(new MutableCacheEntryListenerConfiguration<>(
                FactoryBuilder.factoryOf(new Recorder(heard)), null, true, false));

        onA.put("alice", "token");
        assertEquals("token", onB.get("alice"));
        await("the entry expired", () -> !onB.containsKey("alice"));
        assertNull(onA.get("alice"));
        await("the expiry heard on b", () -> heard.contains("EXPIRED alice token"));
        assertEquals("CREATED alice token", heard.getFirst());
    }

    @Test
    void aSynchronousListenerHearsTheChangesOfEveryMember() {
        List<LegioNode> members = start(2);
        List<String> heard = new CopyOnWriteArrayList<>();
        MutableConfiguration<String, String> config =
                new MutableConfiguration<String, String>().setTypes(String.class, String.class);
        Cache<String, String> onA = manager(members.get(0), "a").createCache("orders", config);
        Cache<String, String> onB = manager(members.get(1), "b")
                .createCache(
                        "orders",
                        new MutableConfiguration<>(config)
                                .addCacheEntryListenerConfiguration(new MutableCacheEntryListenerConfiguration<>(
                                        FactoryBuilder.factoryOf(new Recorder(heard)), null, true, true)));

        onB.put("1", "new");
        assertEquals(List.of("CREATED 1 new"), heard, "a synchronous listener ran before put returned");
        onA.put("1", "paid");
        onA.put("2", "new");
        onA.remove("1");
        await(
                "the changes of a",
                () -> heard.equals(
                                List.of("CREATED 1 new", "UPDATED 1 paid (was new)", "CREATED 2 new", "REMOVED 1 paid"))
                        || heard.size() == 4
                                && heard.containsAll(List.of("UPDATED 1 paid (was new)", "REMOVED 1 paid")));
        assertTrue(heard.indexOf("UPDATED 1 paid (was new)") < heard.indexOf("REMOVED 1 paid"), "in order per key");
    }

    @Test
    void aListenerThatThrowsFailsTheOperationOfItsCacheObject() {
        List<LegioNode> members = start(1);
        Cache<String, String> cache = manager(members.getFirst(), "a")
                .createCache(
                        "strict",
                        new MutableConfiguration<String, String>()
                                .addCacheEntryListenerConfiguration(new MutableCacheEntryListenerConfiguration<>(
                                        FactoryBuilder.factoryOf(new Refusing()), null, false, true)));
        CacheEntryListenerException e = assertThrows(CacheEntryListenerException.class, () -> cache.put("k", "v"));
        assertEquals("refused", e.getCause().getMessage());
        assertEquals("v", cache.get("k"), "the write itself was done");
    }

    @Test
    void anEntryProcessorRunsOnThePrimaryAndCountsExactlyUnderConcurrency() throws Exception {
        List<LegioNode> members = start(2);
        MutableConfiguration<String, Integer> config =
                new MutableConfiguration<String, Integer>().setTypes(String.class, Integer.class);
        List<Cache<String, Integer>> caches = List.of(
                manager(members.get(0), "a").createCache("counters", config),
                manager(members.get(1), "b").createCache("counters", config));
        int threads = 8;
        int increments = 100;
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<CompletableFuture<Void>> runs = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Cache<String, Integer> cache = caches.get(t % 2);
                runs.add(CompletableFuture.runAsync(
                        () -> {
                            for (int i = 0; i < increments; i++) cache.invoke("hits", new Increment(), 1);
                        },
                        pool));
            }
            CompletableFuture.allOf(runs.toArray(CompletableFuture[]::new)).join();
        }
        assertEquals(threads * increments, caches.get(1).get("hits"));
        LegioMap<?, ?> map = caches.getFirst().unwrap(LegioMap.class);
        assertEquals(threads * increments, map.stats().processorRuns(), "each increment ran once, on the primary");

        EntryProcessorException failed = assertThrows(
                EntryProcessorException.class, () -> caches.getFirst().invoke("hits", new Increment(), "not a number"));
        assertInstanceOf(ClassCastException.class, failed.getCause());
        assertEquals(threads * increments, caches.getFirst().get("hits"), "a failed processor writes nothing");
    }

    @Test
    void withACacheWriterTheProcessorRunsHereAndStillCountsExactly() throws Exception {
        List<LegioNode> members = start(2);
        AtomicInteger writes = new AtomicInteger();
        MutableConfiguration<String, Integer> config = new MutableConfiguration<String, Integer>()
                .setTypes(String.class, Integer.class)
                .setWriteThrough(true)
                .setCacheWriterFactory(FactoryBuilder.factoryOf(new CountingWriter(writes)));
        List<Cache<String, Integer>> caches = List.of(
                manager(members.get(0), "a").createCache("written", config),
                manager(members.get(1), "b").createCache("written", config));
        try (ExecutorService pool = Executors.newFixedThreadPool(4)) {
            List<CompletableFuture<Void>> runs = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                Cache<String, Integer> cache = caches.get(t % 2);
                runs.add(CompletableFuture.runAsync(
                        () -> {
                            for (int i = 0; i < 50; i++) cache.invoke("total", new Increment(), 1);
                        },
                        pool));
            }
            CompletableFuture.allOf(runs.toArray(CompletableFuture[]::new)).join();
        }
        assertEquals(200, caches.getFirst().get("total"));
        assertTrue(writes.get() >= 200, "the writer saw every increment: " + writes.get());
        assertEquals(0, caches.getFirst().unwrap(LegioMap.class).stats().processorRuns());
    }

    @Test
    void aLoadedValueDoesNotOverwriteAWriteMadeWhileTheLoaderRan() throws Exception {
        List<LegioNode> members = start(1);
        java.util.concurrent.CountDownLatch loading = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch written = new java.util.concurrent.CountDownLatch(1);
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setReadThrough(true)
                .setCacheLoaderFactory(FactoryBuilder.factoryOf(new SlowLoader(loading, written)));
        Cache<String, String> cache = manager(members.getFirst(), "a").createCache("loaded", config);
        CompletableFuture<String> read = CompletableFuture.supplyAsync(() -> cache.get("k"));
        assertTrue(loading.await(10, java.util.concurrent.TimeUnit.SECONDS));
        cache.put("k", "newer");
        written.countDown();
        assertEquals("newer", read.get(10, java.util.concurrent.TimeUnit.SECONDS), "the read answers the newer value");
        assertEquals("newer", cache.get("k"), "the loaded value did not overwrite it");
    }

    @Test
    void closingACacheWaitsForTheLoaderCallOfARunningLoadAll() throws Exception {
        List<LegioNode> members = start(1);
        List<String> steps = new CopyOnWriteArrayList<>();
        java.util.concurrent.CountDownLatch loading = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch answer = new java.util.concurrent.CountDownLatch(1);
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setCacheLoaderFactory(FactoryBuilder.factoryOf(new ClosingLoader(steps, loading, answer)));
        Cache<String, String> cache = manager(members.getFirst(), "a").createCache("closing", config);

        cache.loadAll(java.util.Set.of("k"), true, null);
        assertTrue(loading.await(10, java.util.concurrent.TimeUnit.SECONDS));
        CompletableFuture<Void> closing = CompletableFuture.runAsync(cache::close);
        await("the cache to refuse calls", cache::isClosed);
        assertThrows(
                java.util.concurrent.TimeoutException.class,
                () -> closing.get(300, java.util.concurrent.TimeUnit.MILLISECONDS),
                "close waits while the loader answers");
        assertEquals(List.of("load starts"), steps, "the loader is still open while it answers");

        answer.countDown();
        closing.get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(List.of("load starts", "load ends", "closed"), steps);
    }

    @Test
    void destroyingReservesTheNameUntilTheOldCacheIsCleared() throws Exception {
        CacheManager manager = manager(start(1).getFirst(), "a");
        var loading = new CountDownLatch(1);
        var answer = new CountDownLatch(1);
        var config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setCacheLoaderFactory(() -> new ClosingLoader(new CopyOnWriteArrayList<>(), loading, answer));
        var old = manager.createCache("orders", config);
        old.put("old", "old value");
        old.loadAll(Set.of("k"), true, null);
        assertTrue(loading.await(5, TimeUnit.SECONDS));
        var destroy = CompletableFuture.runAsync(() -> manager.destroyCache("orders"));
        try {
            await("the old cache to be released", () -> manager.getCache("orders") == null);
            assertThrows(CacheException.class, () -> manager.createCache("orders", config));
            assertThrows(CacheException.class, () -> manager.destroyCache("orders"));
            // Closing a cache does not hold the registry lock across the loader call.
            manager.createCache("other", config).close();
        } finally {
            answer.countDown();
        }
        destroy.get(5, TimeUnit.SECONDS);
        var fresh = manager.createCache("orders", config);
        assertNull(fresh.get("old"));
        fresh.put("k", "new value");
        assertEquals("new value", fresh.get("k"));
    }

    @Test
    void expiryReturningAfterTheCloseTimeoutCannotWriteIntoTheRecreatedCache() throws Exception {
        CacheManager manager = manager(start(1).getFirst(), "a");
        var deciding = new CountDownLatch(1);
        var answer = new CompletableFuture<Void>();
        var config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setCacheLoaderFactory(() -> new CountingLoader(new AtomicInteger()))
                .setExpiryPolicyFactory(() -> new OnCreation(() -> {
                    deciding.countDown();
                    answer.join();
                }));
        var old = manager.createCache("orders", config);
        var load = new CompletionListenerFuture();
        old.loadAll(Set.of("k"), true, load);
        Cache<String, String> fresh;
        try {
            assertTrue(deciding.await(5, TimeUnit.SECONDS));
            // The expiry policy is still blocked when the ten-second wait runs out.
            var destroy = CompletableFuture.runAsync(() -> manager.destroyCache("orders"));
            destroy.get(15, TimeUnit.SECONDS);
            assertFalse(load.isDone());
            fresh = manager.createCache("orders", new MutableConfiguration<String, String>());
        } finally {
            answer.complete(null);
        }
        var failure = assertThrows(ExecutionException.class, () -> load.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertNull(fresh.get("k"));
    }

    @Test
    void aLoadCanDestroyItsOwnCacheWithoutWaitingForItselfOrWritingAfterTheClear() throws Exception {
        CacheManager manager = manager(start(1).getFirst(), "a");
        var config = new MutableConfiguration<String, String>()
                .setCacheLoaderFactory(() -> new CountingLoader(new AtomicInteger()))
                .setExpiryPolicyFactory(() -> new OnCreation(() -> manager.destroyCache("orders")));
        var old = manager.createCache("orders", config);
        var load = new CompletionListenerFuture();
        old.loadAll(Set.of("k"), true, load);
        var failure = assertThrows(ExecutionException.class, () -> load.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(old.isClosed());
        assertNull(manager.createCache("orders", config).get("k"));
    }

    @Test
    void destructionDuringAnAdmittedLoadWriteLeavesTheMapIntactForARetry() {
        var node = start(1).getFirst();
        var manager = manager(node, "a").unwrap(LegioCacheManager.class);
        var config = new MutableConfiguration<String, String>();
        var old = manager.createCache("orders", config);
        old.put("k", "old value");
        LegioCache<?, ?> cache = old.unwrap(LegioCache.class);
        // Simulate destruction inside the operation, after admission but before the map has replied.
        manager.commitLoad(cache, () -> {
            assertThrows(CacheException.class, () -> manager.destroyCache("orders"));
            assertThrows(CacheException.class, () -> manager.createCache("orders", config));
            assertEquals(1, node.memberMap("jcache:orders").size());
            return true;
        });
        manager.destroyCache("orders");
        assertNull(manager.createCache("orders", config).get("k"));
    }

    @Test
    void aLoadAllStillReadingWhenTheCacheIsDestroyedNeverCallsTheClosedLoader() throws Exception {
        List<LegioNode> members = start(1);
        List<String> steps = new CopyOnWriteArrayList<>();
        java.util.concurrent.CountDownLatch answer = new java.util.concurrent.CountDownLatch(0);
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setCacheLoaderFactory(FactoryBuilder.factoryOf(
                        new ClosingLoader(steps, new java.util.concurrent.CountDownLatch(1), answer)));
        CacheManager manager = manager(members.getFirst(), "a");
        Cache<String, String> cache = manager.createCache("destroyed", config);
        // the load first reads every key, which leaves the time to destroy the cache under it
        java.util.Set<String> keys = new java.util.HashSet<>();
        for (int i = 0; i < 50_000; i++) keys.add("k" + i);
        CompletableFuture<Void> load = new CompletableFuture<>();
        cache.loadAll(keys, false, new javax.cache.integration.CompletionListener() {
            @Override
            public void onCompletion() {
                load.complete(null);
            }

            @Override
            public void onException(Exception e) {
                load.completeExceptionally(e);
            }
        });

        manager.destroyCache("destroyed");

        assertTrue(load.isDone(), "destroyCache returns once the load has stopped");
        assertEquals(List.of("closed"), steps, "the loader is closed and was not called");
        assertInstanceOf(IllegalStateException.class, load.exceptionNow(), "the load says the cache is closed");
        assertEquals(0, members.getFirst().memberMap("jcache:destroyed").size(), "nothing is left in the cluster");
    }

    @Test
    void aPutIfAbsentThatLosesWritesNothingToTheStore() {
        List<LegioNode> members = start(1);
        List<String> stored = new CopyOnWriteArrayList<>();
        List<Cache<String, String>> caches = new CopyOnWriteArrayList<>();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setWriteThrough(true)
                .setCacheWriterFactory(FactoryBuilder.factoryOf(new RacingWriter(stored, caches)));
        Cache<String, String> cache = manager(members.getFirst(), "a").createCache("racing", config);
        caches.add(cache);
        assertTrue(cache.putIfAbsent("k", "first"));
        assertEquals(List.of("first"), stored, "the writer saw the winner only");
        assertEquals("first", cache.get("k"));
    }

    @Test
    void getAllAndRemoveAllGoByMember() {
        List<LegioNode> members = start(2);
        List<String> heard = new CopyOnWriteArrayList<>();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setStatisticsEnabled(true);
        Cache<String, String> cache = manager(members.get(0), "a").createCache("batched", config);
        cache.registerCacheEntryListener(new MutableCacheEntryListenerConfiguration<>(
                FactoryBuilder.factoryOf(new Recorder(heard)), null, true, true));
        Map<String, String> entries = new java.util.HashMap<>();
        for (int i = 0; i < 200; i++) entries.put("k" + i, "v" + i);
        cache.putAll(entries);
        java.util.Set<String> wanted = new java.util.HashSet<>(entries.keySet());
        wanted.add("absent");
        assertEquals(entries, cache.getAll(wanted));
        LegioCache<?, ?> legio = cache.unwrap(LegioCache.class);
        assertEquals(200, legio.statistics().getCacheHits());
        assertEquals(1, legio.statistics().getCacheMisses());
        cache.removeAll(wanted);
        assertEquals(200, legio.statistics().getCacheRemovals());
        assertEquals(Map.of(), cache.getAll(wanted));
        assertEquals(200, heard.stream().filter(h -> h.startsWith("REMOVED")).count());
    }

    @Test
    void noEntryIsLostWhenAMemberCrashes() {
        List<LegioNode> members = start(3);
        MutableConfiguration<Integer, String> config =
                new MutableConfiguration<Integer, String>().setTypes(Integer.class, String.class);
        Cache<Integer, String> onA = manager(members.get(0), "a").createCache("catalog", config);
        Cache<Integer, String> onC = manager(members.get(2), "c").createCache("catalog", config);
        for (int i = 0; i < 300; i++) onA.put(i, "item " + i);

        Crash.crash(members.get(1));
        nodes.remove(members.get(1));
        await("two members left", () -> members.get(0).members().size() == 2);
        for (int i = 0; i < 300; i++) {
            assertEquals("item " + i, onC.get(i), "entry " + i);
        }
        onC.put(300, "after the crash");
        assertEquals("after the crash", onA.get(300));
    }

    @Test
    void theManagerRefusesStoreByReferenceAndDestroyEmptiesTheCacheForEveryMember() {
        List<LegioNode> members = start(2);
        CacheManager a = manager(members.get(0), "a");
        CacheManager b = manager(members.get(1), "b");
        assertThrows(
                UnsupportedOperationException.class,
                () -> a.createCache("refs", new MutableConfiguration<>().setStoreByValue(false)));
        Cache<String, String> onA = a.createCache("temp", new MutableConfiguration<>());
        Cache<String, String> onB = b.createCache("temp", new MutableConfiguration<>());
        onA.put("k", "v");
        assertThrows(CacheException.class, () -> a.createCache("temp", new MutableConfiguration<>()));
        a.destroyCache("temp");
        assertTrue(onA.isClosed());
        assertFalse(onB.isClosed());
        assertNull(onB.get("k"));
        assertFalse(a.getCacheNames().iterator().hasNext());
    }

    // ---- helpers

    private List<LegioNode> start(int count) {
        int[] ports = TestPorts.free(count);
        List<LegioNode> started = new ArrayList<>();
        for (int port : ports) {
            LegioConfig.Builder builder = LegioConfig.builder()
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .persistIdentity(false)
                    .port(port)
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .probeInterval(Duration.ofMillis(100))
                    .probeTimeout(Duration.ofMillis(50))
                    .suspicionTimeout(Duration.ofMillis(1000))
                    .syncInterval(Duration.ofMillis(300))
                    .callTimeout(Duration.ofMillis(1500))
                    .operationTimeout(Duration.ofSeconds(10));
            for (int seed : ports) builder.seeds("127.0.0.1:" + seed);
            LegioNode node = LegioNode.start(builder.build());
            nodes.add(node);
            started.add(node);
        }
        await(
                count + " members",
                () -> started.stream().allMatch(n -> n.isReady() && n.members().size() == count));
        return started;
    }

    private CacheManager manager(LegioNode node, String name) {
        Properties properties = new Properties();
        properties.put(LegioCachingProvider.LEGIO_INSTANCE, node);
        CacheManager manager =
                provider.getCacheManager(URI.create("legio:" + name), getClass().getClassLoader(), properties);
        managers.add(manager);
        return manager;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("timed out waiting for " + what);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
    }

    // ---- what the caches run; serializable for the factories

    record OnCreation(Runnable action) implements ExpiryPolicy {
        @Override
        public javax.cache.expiry.Duration getExpiryForCreation() {
            action.run();
            return javax.cache.expiry.Duration.ETERNAL;
        }

        @Override
        public javax.cache.expiry.Duration getExpiryForAccess() {
            return null;
        }

        @Override
        public javax.cache.expiry.Duration getExpiryForUpdate() {
            return null;
        }
    }

    record CountingLoader(AtomicInteger loads) implements CacheLoader<String, String>, Serializable {
        @Override
        public String load(String key) {
            loads.incrementAndGet();
            return "price of " + key;
        }

        @Override
        public Map<String, String> loadAll(Iterable<? extends String> keys) {
            Map<String, String> loaded = new java.util.HashMap<>();
            keys.forEach(k -> loaded.put(k, load(k)));
            return loaded;
        }
    }

    record CountingWriter(AtomicInteger writes) implements CacheWriter<String, Integer>, Serializable {
        @Override
        public void write(Cache.Entry<? extends String, ? extends Integer> entry) {
            writes.incrementAndGet();
        }

        @Override
        public void writeAll(Collection<Cache.Entry<? extends String, ? extends Integer>> entries) {
            entries.forEach(this::write);
            entries.clear();
        }

        @Override
        public void delete(Object key) {}

        @Override
        public void deleteAll(Collection<?> keys) {
            keys.clear();
        }
    }

    /** Records its calls and its close; a load says it started, then waits before answering. */
    record ClosingLoader(
            List<String> steps, java.util.concurrent.CountDownLatch loading, java.util.concurrent.CountDownLatch answer)
            implements CacheLoader<String, String>, java.io.Closeable, Serializable {
        @Override
        public String load(String key) {
            return "loaded " + key;
        }

        @Override
        public Map<String, String> loadAll(Iterable<? extends String> keys) {
            steps.add("load starts");
            loading.countDown();
            try {
                answer.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            Map<String, String> loaded = new java.util.HashMap<>();
            keys.forEach(k -> loaded.put(k, load(k)));
            steps.add("load ends");
            return loaded;
        }

        @Override
        public void close() {
            steps.add("closed");
        }
    }

    /** Says it started, then waits before answering. */
    record SlowLoader(java.util.concurrent.CountDownLatch loading, java.util.concurrent.CountDownLatch written)
            implements CacheLoader<String, String>, Serializable {
        @Override
        public String load(String key) {
            if (!key.equals("k")) return "loaded " + key;
            loading.countDown();
            try {
                written.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "loaded";
        }

        @Override
        public Map<String, String> loadAll(Iterable<? extends String> keys) {
            Map<String, String> loaded = new java.util.HashMap<>();
            keys.forEach(k -> loaded.put(k, load(k)));
            return loaded;
        }
    }

    /** Records what it stores; the first time, another caller races a putIfAbsent of the same key. */
    record RacingWriter(List<String> stored, List<Cache<String, String>> caches)
            implements CacheWriter<String, String>, Serializable {
        @Override
        public void write(Cache.Entry<? extends String, ? extends String> entry) {
            stored.add(entry.getValue());
            if (stored.size() == 1) {
                CompletableFuture.supplyAsync(() -> caches.getFirst().putIfAbsent(entry.getKey(), "second"))
                        .join();
            }
        }

        @Override
        public void writeAll(Collection<Cache.Entry<? extends String, ? extends String>> entries) {
            entries.forEach(this::write);
            entries.clear();
        }

        @Override
        public void delete(Object key) {}

        @Override
        public void deleteAll(Collection<?> keys) {
            keys.clear();
        }
    }

    /** Adds its argument to the counter. */
    static final class Increment implements EntryProcessor<String, Integer, Integer>, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public Integer process(MutableEntry<String, Integer> entry, Object... arguments) {
            int next = (entry.exists() ? entry.getValue() : 0) + (Integer) arguments[0];
            entry.setValue(next);
            return next;
        }
    }

    record Recorder(List<String> heard)
            implements CacheEntryCreatedListener<String, String>,
                    CacheEntryUpdatedListener<String, String>,
                    CacheEntryRemovedListener<String, String>,
                    CacheEntryExpiredListener<String, String>,
                    Serializable {

        private void record(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            for (CacheEntryEvent<? extends String, ? extends String> e : events) {
                heard.add(e.getEventType() + " " + e.getKey() + " " + e.getValue()
                        + (e.getEventType() == javax.cache.event.EventType.UPDATED
                                ? " (was " + e.getOldValue() + ")"
                                : ""));
            }
        }

        @Override
        public void onCreated(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            record(events);
        }

        @Override
        public void onUpdated(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            record(events);
        }

        @Override
        public void onRemoved(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            record(events);
        }

        @Override
        public void onExpired(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            record(events);
        }
    }

    record Refusing() implements CacheEntryCreatedListener<String, String>, Serializable {
        @Override
        public void onCreated(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            throw new IllegalStateException("refused");
        }
    }
}
