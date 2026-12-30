package io.fginc.legio.internal.crypto;

import static io.fginc.legio.internal.crypto.MapCipherTest.contains;
import static io.fginc.legio.internal.crypto.MapCipherTest.utf8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.files.InMemoryMaps;
import io.fginc.legio.internal.nearcache.NearCachedMaps;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.spi.NearCacheProvider;
import io.fginc.legio.spi.NearCacheProvider.Read;
import io.fginc.legio.spi.ValueCipherProvider.Codec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Every map operation through {@link EncryptedMaps}, on {@link InMemoryMaps} standing for the cluster. */
class EncryptedMapsTest {

    private final InMemoryMaps stored = new InMemoryMaps();
    private final Codec cipher =
            MapCipher.create(MapCipherTest.keys("k1", MapCipherTest.random(32)), new SecureRandom()::nextBytes);
    private final EncryptedMaps maps = new EncryptedMaps(stored, EncryptedMapsTest::protection, cipher);

    private static Protection protection(String map) {
        return switch (map) {
            case "secret" -> Protection.KEYS_AND_VALUES;
            case "values" -> Protection.VALUES;
            default -> Protection.NONE;
        };
    }

    @Test
    void nearCacheReceivesOnlyStoredKeysAndSealedValues() {
        var settings = io.fginc.legio.MapConfig.builder()
                .nearCache(io.fginc.legio.NearCacheConfig.builder()
                        .invalidateOnChange(false)
                        .build())
                .build();
        var provider = NearCacheProvider.load();
        for (String map : List.of("secret", "values")) {
            var keys = new ArrayList<byte[]>();
            var values = new ArrayList<byte[]>();
            NearCacheProvider observing = new NearCacheProvider() {
                @Override
                public Settings defaults() {
                    return provider.defaults();
                }

                @Override
                public Cache create(String name, Settings options, Source source, io.fginc.legio.spi.Clock clock) {
                    return new NearCacheProvider.Cache() {
                        final NearCacheProvider.Cache cache = provider.create(name, options, source, clock);

                        @Override
                        public Read read(byte[] key, boolean contains, Supplier<Read> load) {
                            keys.add(key.clone());
                            return cache.read(key, contains, () -> {
                                Read loaded = load.get();
                                values.add(loaded.value().clone());
                                // InMemoryMaps has no TTL metadata. Supply a lifetime so the real cache can retain the
                                // bytes.
                                return new Read(loaded.value(), loaded.present(), loaded.epoch(), Long.MAX_VALUE);
                            });
                        }

                        @Override
                        public NearCacheProvider.Write writing(NearCacheProvider.Keys affected) {
                            return cache.writing(visit -> affected.forEach(key -> {
                                keys.add(key.clone());
                                visit.accept(key);
                            }));
                        }

                        @Override
                        public NearCacheProvider.Write writingAll() {
                            return cache.writingAll();
                        }

                        @Override
                        public void resetAll() {
                            cache.resetAll();
                        }

                        @Override
                        public NearCacheProvider.Stats stats() {
                            return cache.stats();
                        }

                        @Override
                        public void close() {
                            cache.close();
                        }
                    };
                }
            };
            var near = new NearCachedMaps(stored, name -> settings, SystemClock.INSTANCE, observing);
            var cached = new EncryptedMaps(near, EncryptedMapsTest::protection, cipher);
            byte[] key = utf8("customer identifier");
            byte[] value = utf8("private customer data");
            cached.invoke(map, key, new MapOperation.Put(value));
            assertArrayEquals(
                    value, cached.invoke(map, key, new MapOperation.Get()).value());
            assertArrayEquals(
                    value, cached.invoke(map, key, new MapOperation.Get()).value());

            var raw = stored.entries(map).getFirst();
            assertArrayEquals(map.equals("secret") ? cipher.protectKey(map, key) : key, raw.key());
            assertFalse(contains(raw.value(), value));
            assertFalse(contains(raw.value(), key));
            assertEquals(4, keys.size(), "two invalidations and two reads");
            keys.forEach(seen -> assertArrayEquals(raw.key(), seen));
            assertEquals(1, values.size(), "second read hits the cache");
            assertArrayEquals(raw.value(), values.getFirst());
            near.close();
        }
    }

    @Test
    void everyOperationWorksAndTheStoreHoldsNoPlainKeyNorValue() {
        for (String map : List.of("secret", "values", "plain")) {
            assertNull(put(map, "k", "v1").value());
            assertEquals("v1", str(get(map, "k")));
            assertTrue(
                    maps.invoke(map, utf8("k"), new MapOperation.ContainsKey()).flag());
            assertEquals("v1", str(put(map, "k", "v2").value()));
            assertEquals(
                    "v2",
                    str(maps.invoke(map, utf8("k"), new MapOperation.PutIfAbsent(utf8("no")))
                            .value()));
            assertTrue(maps.invoke(map, utf8("k2"), new MapOperation.PutIfAbsent(utf8("v")))
                    .flag());
            maps.invoke(map, utf8("k3"), new MapOperation.Set(utf8("set"), MapOperation.DEFAULT_TTL));
            assertEquals("set", str(get(map, "k3")));
            assertTrue(maps.invoke(map, utf8("k3"), new MapOperation.SetTtl(60_000))
                    .flag());
            assertEquals("set", str(get(map, "k3")));
            assertFalse(maps.invoke(map, utf8("missing"), new MapOperation.SetTtl(1))
                    .flag());
            assertEquals(
                    "v2",
                    str(maps.invoke(map, utf8("k"), new MapOperation.Replace(utf8("v3")))
                            .value()));
            assertFalse(replaceIf(map, "k", "v2", "v4"));
            assertTrue(replaceIf(map, "k", "v3", "v4"));
            assertEquals("v4", str(get(map, "k")));
            assertFalse(replaceIf(map, "missing", "v", "w"));
            assertFalse(removeIf(map, "k", "v3"));
            assertTrue(removeIf(map, "k", "v4"));
            assertNull(get(map, "k"));
            assertEquals(
                    "v",
                    str(maps.invoke(map, utf8("k2"), new MapOperation.Remove()).value()));
            assertTrue(maps.invoke(map, utf8("k3"), new MapOperation.Delete()).flag());
            for (int i = 0; i < 20; i++) {
                put(map, "key-" + i, "value-" + i);
            }
            assertEquals(20, maps.size(map));
            Map<String, String> entries = maps.entries(map).stream()
                    .collect(Collectors.toMap(kv -> new String(kv.key()), kv -> new String(kv.value())));
            assertEquals(20, entries.size());
            assertEquals("value-7", entries.get("key-7"));
        }
        for (Maps.KeyValue kv : stored.entries("secret")) {
            assertEquals(32, kv.key().length, "an HMAC");
            assertFalse(contains(kv.value(), utf8("key-")) || contains(kv.value(), utf8("value-")));
        }
        for (Maps.KeyValue kv : stored.entries("values")) {
            assertTrue(new String(kv.key()).startsWith("key-"), "keys in clear");
            assertFalse(contains(kv.value(), utf8("value-")));
        }
        assertTrue(new String(stored.entries("plain").getFirst().value()).startsWith("value-"));
    }

    @Test
    void localKeysAreRefusedOnlyWhenKeysAreEncrypted() {
        put("secret", "a", "1");
        put("values", "a", "1");
        LegioException e = assertThrows(LegioException.class, () -> maps.localKeys("secret"));
        assertTrue(e.getMessage().contains("'secret'"), e.getMessage());
        assertArrayEquals(utf8("a"), maps.localKeys("values").getFirst());
        MapStats stats = maps.localStats("secret");
        assertEquals(1, stats.entries());
    }

    @Test
    void entryProcessorsAreRefusedBeforeAnythingIsSent() {
        put("secret", "k", "v");
        MapOperation process = new MapOperation.Process(new byte[] {1});
        for (String map : List.of("secret", "values")) {
            LegioException e = assertThrows(LegioException.class, () -> maps.invoke(map, utf8("k"), process));
            assertTrue(e.getMessage().contains("encrypted"), e.getMessage());
            assertThrows(LegioException.class, () -> maps.invokeAll(null, map, List.of(utf8("k")), process));
            assertThrows(LegioException.class, () -> maps.invokeOnEntries(null, map, process));
        }
    }

    @Test
    void aConditionalWriteRetriesWhenTheSameValueWasRewrittenMeanwhile() {
        put("secret", "k", "same");
        AtomicBoolean interfered = new AtomicBoolean();
        // Between the read and the swap, another JVM writes the same plain value: other bytes.
        Maps racing = new Maps() {
            @Override
            public Result invoke(io.fginc.legio.api.Consistency level, String map, byte[] key, MapOperation operation) {
                if (operation instanceof MapOperation.ReplaceIf && interfered.compareAndSet(false, true)) {
                    put(map, "k", "same");
                }
                return stored.invoke(map, key, operation);
            }

            @Override
            public CompletableFuture<Result> invokeAsync(
                    io.fginc.legio.api.Consistency level, String map, byte[] key, MapOperation operation) {
                return CompletableFuture.completedFuture(invoke(level, map, key, operation));
            }

            @Override
            public CompletableFuture<Void> setAllAsync(
                    io.fginc.legio.api.Consistency level, String map, List<KeyValue> entries) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Subscription subscribe(String map, boolean local, boolean includeValues, EventSink sink) {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<KeyResult> invokeAll(
                    io.fginc.legio.api.Consistency level, String map, List<byte[]> keys, MapOperation operation) {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<KeyResult> invokeOnEntries(
                    io.fginc.legio.api.Consistency level, String map, MapOperation operation) {
                throw new UnsupportedOperationException();
            }

            @Override
            public QueryResult query(String map, byte[] query) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long size(String map) {
                return stored.size(map);
            }

            @Override
            public List<KeyValue> entries(String map) {
                return stored.entries(map);
            }

            @Override
            public void clear(String map) {
                stored.clear(map);
            }

            @Override
            public MapStats localStats(String map) {
                return stored.localStats(map);
            }

            @Override
            public MapStats stats(String map) {
                return stored.stats(map);
            }

            @Override
            public List<byte[]> localKeys(String map) {
                return stored.localKeys(map);
            }

            @Override
            public long loadAll(String map) {
                return stored.loadAll(map);
            }

            @Override
            public int partitionOf(String map, byte[] key) {
                return stored.partitionOf(map, key);
            }

            @Override
            public io.fginc.legio.Member primary(int partition) {
                return stored.primary(partition);
            }

            @Override
            public boolean hasQuorum(String map) {
                return stored.hasQuorum(map);
            }
        };
        EncryptedMaps onRacing = new EncryptedMaps(racing, EncryptedMapsTest::protection, cipher);

        assertTrue(onRacing.invoke("secret", utf8("k"), new MapOperation.ReplaceIf(utf8("same"), utf8("next")))
                .flag());
        assertTrue(interfered.get());
        assertEquals("next", str(get("secret", "k")));

        put("secret", "k", "same");
        interfered.set(false);
        assertTrue(
                onRacing.invokeAsync(null, "secret", utf8("k"), new MapOperation.ReplaceIf(utf8("same"), utf8("async")))
                        .join()
                        .flag());
        assertTrue(interfered.get());
        assertEquals("async", str(get("secret", "k")));
    }

    @Test
    void asynchronousOperationsSealAndOpenLikeTheOthers() {
        for (String map : List.of("secret", "values", "plain")) {
            maps.setAllAsync(null, map, List.of(new Maps.KeyValue(utf8("a"), utf8("1"))))
                    .join();
            assertEquals("1", str(get(map, "a")));
            assertEquals(
                    "1",
                    str(maps.invokeAsync(null, map, utf8("a"), new MapOperation.Put(utf8("2"), 0))
                            .join()
                            .value()));
            assertEquals(
                    "2", str(maps.readPrimaryAsync(null, map, utf8("a")).join().value()));
            assertFalse(maps.invokeAsync(null, map, utf8("a"), new MapOperation.RemoveIf(utf8("1")))
                    .join()
                    .flag());
            assertTrue(maps.invokeAsync(null, map, utf8("a"), new MapOperation.RemoveIf(utf8("2")))
                    .join()
                    .flag());
            assertNull(maps.readPrimaryAsync(null, map, utf8("a")).join().value());
        }
    }

    /** A write kept out of the store stays so once sealed, whether the caller waits or not. */
    @Test
    void aTransientWriteReachesTheMembersAsOne() {
        var writes = new ArrayList<MapOperation>();
        var recording = new InMemoryMaps() {
            @Override
            public synchronized Result invoke(Consistency level, String map, byte[] key, MapOperation operation) {
                if (!operation.isRead()) writes.add(operation);
                return super.invoke(level, map, key, operation);
            }
        };
        var sealing = new EncryptedMaps(recording, EncryptedMapsTest::protection, cipher);
        for (String map : List.of("secret", "values")) {
            for (boolean async : List.of(false, true)) {
                byte[] key = utf8("k" + async);
                for (var write : List.of(
                        new MapOperation.PutIfAbsent(utf8("1"), 0),
                        new MapOperation.ReplaceIf(utf8("1"), utf8("2"), 0),
                        new MapOperation.Set(utf8("3"), 0))) {
                    var operation = new MapOperation.Transient(write);
                    if (async) sealing.invokeAsync(null, map, key, operation).join();
                    else sealing.invoke(map, key, operation);
                    var sent = assertInstanceOf(MapOperation.Transient.class, writes.getLast());
                    assertEquals(write.getClass(), sent.write().getClass());
                }
                assertEquals("3", str(sealing.readPrimary(null, map, key).value()));
                sealing.invoke(map, key, new MapOperation.Evict());
                assertInstanceOf(MapOperation.Evict.class, writes.getLast());
                assertNull(sealing.readPrimary(null, map, key).value());
            }
        }
        assertEquals(16, writes.size());
    }

    @Test
    void concurrentCompareAndSetIncrementsLoseNoUpdate() throws Exception {
        int threads = 8;
        int increments = 300;
        for (String map : List.of("secret", "values")) {
            put(map, "counter", "0");
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            List<Future<?>> done = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                done.add(pool.submit(() -> {
                    for (int i = 0; i < increments; i++) {
                        while (true) {
                            String current = str(get(map, "counter"));
                            String next = Integer.toString(Integer.parseInt(current) + 1);
                            if (replaceIf(map, "counter", current, next)) {
                                break;
                            }
                        }
                    }
                }));
            }
            for (Future<?> f : done) {
                f.get();
            }
            pool.shutdown();
            assertEquals(Integer.toString(threads * increments), str(get(map, "counter")), map);
        }
    }

    @Test
    void readingAPlainEntryOfAMapNowEncryptedSaysSo() {
        stored.invoke("secret", cipher.protectKey("secret", utf8("k")), new MapOperation.Put(utf8("plain")));
        LegioException e = assertThrows(LegioException.class, () -> get("secret", "k"));
        assertTrue(e.getMessage().contains("not encrypted"), e.getMessage());
    }

    /** The comparison reads the primary: a miss or a value this JVM's near cache still holds decides nothing. */
    @Test
    void compareAndSetReadsThePrimaryNotTheNearCache() {
        var settings = io.fginc.legio.MapConfig.builder()
                .nearCache(io.fginc.legio.NearCacheConfig.builder()
                        .cacheMisses(true)
                        .invalidateOnChange(false)
                        .build())
                .build();
        var cached = new EncryptedMaps(
                new io.fginc.legio.internal.nearcache.NearCachedMaps(
                        stored, name -> settings, io.fginc.legio.internal.time.SystemClock.INSTANCE),
                EncryptedMapsTest::protection,
                cipher);
        for (String map : List.of("secret", "values")) {
            assertNull(cached.invoke(map, utf8("k"), new MapOperation.Get()).value());
            put(map, "k", "elsewhere"); // another JVM: no invalidation reaches the cache
            assertNull(cached.invoke(map, utf8("k"), new MapOperation.Get()).value(), "the miss is cached");
            assertEquals(
                    "elsewhere", str(cached.readPrimary(null, map, utf8("k")).value()));
            assertTrue(cached.invoke(map, utf8("k"), new MapOperation.ReplaceIf(utf8("elsewhere"), utf8("next")))
                    .flag());
            assertTrue(cached.invoke(map, utf8("k"), new MapOperation.RemoveIf(utf8("next")))
                    .flag());
            assertNull(get(map, "k"));
        }
    }

    private Maps.Result put(String map, String key, String value) {
        return maps.invoke(map, utf8(key), new MapOperation.Put(utf8(value)));
    }

    private byte[] get(String map, String key) {
        return maps.invoke(map, utf8(key), new MapOperation.Get()).value();
    }

    private boolean replaceIf(String map, String key, String expected, String next) {
        return maps.invoke(map, utf8(key), new MapOperation.ReplaceIf(utf8(expected), utf8(next)))
                .flag();
    }

    private boolean removeIf(String map, String key, String expected) {
        return maps.invoke(map, utf8(key), new MapOperation.RemoveIf(utf8(expected)))
                .flag();
    }

    private static String str(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }
}
