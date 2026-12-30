package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Time to live, max idle, eviction and statistics on real nodes. Every node of a test reads the
 * same {@link ManualClock}: the test moves physical time forward instead of sleeping.
 */
class MapExpiryTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "expiry-" + UUID.randomUUID();
    private final ManualClock clock = new ManualClock();

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void aClearThatWaitedForThePartitionAcrossAPauseCannotEraseItsEntries() {
        int[] ports = TestPorts.free(2);
        var owner = start(baseConfig(ports[0]).partitionCount(1), ports);
        var observer = start(baseConfig(ports[1]).partitionCount(1).liteMember(true), ports);
        awaitMembers(2, owner, observer);
        var map = owner.<String, String>memberMap("orders");
        map.put("key", "value");
        var clear = new FutureTask<Void>(map::clear, null);
        owner.node().partitions().withLock(0, () -> {
            Thread thread = Thread.ofPlatform().start(clear);
            await("clear waiting for the partition", () -> thread.getState() == Thread.State.BLOCKED);
            // The caller passed the initial pause check. Simulate waking before the next timer tick.
            clock.monotonicOffset.addAndGet(Duration.ofSeconds(2).toNanos());
        });
        var failed = assertThrows(ExecutionException.class, () -> clear.get(5, TimeUnit.SECONDS));
        assertTrue(assertInstanceOf(LegioException.class, failed.getCause())
                .getMessage()
                .contains("callTimeout"));
        assertEquals("value", map.get("key"));
    }

    @Test
    void compareWithoutReadingEntriesReportsOnlyTheRequestingNodesCache() {
        int[] ports = TestPorts.free(2);
        var cached = MapConfig.builder()
                .timeToLive(Duration.ofMinutes(5))
                .nearCache(NearCacheConfig.DEFAULT)
                .build();
        LegioNode a = start(baseConfig(ports[0]).map("cache-*", cached).map("empty", MapConfig.DEFAULT), ports);
        LegioNode b = start(baseConfig(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, String> map = a.memberMap("cache-1");
        map.put("k", "v");
        for (int i = 0; i < 4; i++) assertEquals("v", map.get("k"));
        MapStats before = map.stats();
        assertTrue(a.localMapNames().containsAll(List.of("cache-1", "empty")));
        assertFalse(a.localMapNames().contains("cache-*"));
        var rows = a.compareMaps(List.of("cache-1", "empty"));
        assertEquals(before, rows.getFirst().stats());
        assertEquals(Duration.ofMinutes(5), rows.getFirst().timeToLive());
        assertTrue(rows.getFirst().nearCache().hits() > 0);
        assertEquals(0, rows.getLast().stats().entries());
        assertEquals("empty", rows.getLast().name());
        var other = b.compareMaps(List.of("cache-1")).getFirst();
        assertNull(other.nearCache());
        assertEquals(before, other.stats());
        assertEquals(before, map.stats());
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> b.compareMaps(java.util.Collections.nCopies(MapSummary.LIMIT + 1, "map")));
    }

    @Test
    void entriesExpireAfterTheirTimeToLiveOnEveryCopy() {
        int[] ports = TestPorts.free(2);
        UnaryOperator<LegioConfig.Builder> maps = b -> b.map(
                "cache-*",
                MapConfig.builder().timeToLive(Duration.ofSeconds(10)).build());
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        awaitMembers(2, a, b);
        LegioMap<String, String> onA = a.memberMap("cache-1");
        LegioMap<String, String> onB = b.memberMap("cache-1");
        for (int i = 0; i < 50; i++) {
            onA.put("default" + i, "v"); // map default: 10 s
            onA.put("long" + i, "v", Duration.ofSeconds(60));
            onA.put("forever" + i, "v", Duration.ZERO); // overrides the default
            onA.set("short" + i, "v", Duration.ofSeconds(5));
        }
        assertEquals(200, onB.size());

        clock.advance(Duration.ofSeconds(6));
        assertNull(onB.get("short7"));
        assertEquals("v", onB.get("default7"));
        assertEquals(150, onB.size());

        clock.advance(Duration.ofSeconds(5));
        assertNull(onA.get("default7"));
        assertFalse(onA.containsKey("default8"));
        assertEquals(100, onA.size());
        // An expired key is absent for conditional writes too.
        assertNull(onA.putIfAbsent("default9", "again", Duration.ofSeconds(60)));
        assertEquals("again", onB.get("default9"));
        // Delete finds nothing to remove in an expired entry; the expiry is counted once.
        assertFalse(delete(a, "cache-1", "default10").flag());

        clock.advance(Duration.ofSeconds(50));
        assertNull(onB.get("long3"));
        assertEquals(51, onB.size());
        assertEquals("v", onA.get("forever49"));

        // The background purge empties primaries and backups alike.
        await("expired entries purged", () -> {
            MapStats s = onA.stats();
            return s.entries() == 51 && s.backupEntries() == 51;
        });
        // Each entry expired once, wherever the expiry was noticed (read or purge).
        assertEquals(150, onA.stats().expirations());
    }

    @Test
    void extremeLifetimesWorkForExplicitWritesAndMapDefaults() {
        int[] ports = TestPorts.free(1);
        Duration huge = Duration.ofSeconds(Long.MAX_VALUE);
        LegioNode member = start(
                baseConfig(ports[0])
                        .map(
                                "long",
                                MapConfig.builder()
                                        .timeToLive(huge)
                                        .maxIdle(huge)
                                        .build()),
                ports);
        LegioMap<String, String> map = member.memberMap("long");
        map.put("default", "A");
        map.set("explicit", "B", Duration.ofMillis(Long.MAX_VALUE));
        map.putIfAbsent("conditional", "C", huge);
        map.putChecked("explicit", "D", String.class, huge);
        map.set("short", "E", Duration.ofNanos(1));
        clock.advance(Duration.ofSeconds(1));
        assertEquals("A", map.get("default"));
        assertEquals("D", map.get("explicit"));
        assertEquals("C", map.get("conditional"));
        assertNull(map.get("short"));
    }

    @Test
    void anEntryProcessorAndACompareAndSetChooseTheTimeToLiveOfWhatTheyWrite() {
        int[] ports = TestPorts.free(2);
        UnaryOperator<LegioConfig.Builder> maps = b -> b.map(
                "ttl", MapConfig.builder().timeToLive(Duration.ofSeconds(10)).build());
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        awaitMembers(2, a, b);
        LegioMap<String, Integer> onA = a.memberMap("ttl");
        LegioMap<String, Integer> onB = b.memberMap("ttl");
        for (int i = 0; i < 20; i++) {
            onA.executeOnKey("short" + i, e -> {
                e.setValue(1, Duration.ofSeconds(5));
                return null;
            });
            onA.executeOnKey("forever" + i, e -> {
                e.setValue(1, Duration.ZERO); // never, whatever the map's default
                return null;
            });
            onA.executeOnKey("default" + i, e -> {
                e.setValue(1, Duration.ofSeconds(5));
                e.setValue(2); // the last call wins, with the map's default
                return null;
            });
            onA.put("swapped" + i, 1);
            assertTrue(onA.replace("swapped" + i, 1, 2, Duration.ofSeconds(30)));
            assertFalse(onA.replace("swapped" + i, 1, 3, Duration.ofSeconds(1)));
        }
        try {
            onA.executeOnKey("negative", e -> {
                e.setValue(1, Duration.ofSeconds(-1));
                return null;
            });
            fail("a negative time to live is refused");
        } catch (IllegalArgumentException expected) {
            assertNull(onB.get("negative"));
        }

        clock.advance(Duration.ofSeconds(6));
        assertNull(onB.get("short3"));
        assertEquals(2, onB.get("default3"));
        clock.advance(Duration.ofSeconds(5));
        assertNull(onB.get("default3"));
        assertEquals(1, onB.get("forever3"));
        assertEquals(2, onB.get("swapped3"));
        clock.advance(Duration.ofSeconds(20));
        assertNull(onB.get("swapped3"));
        assertEquals(1, onA.get("forever19"));
        assertEquals(20, onA.size());
    }

    /** Two members, and a third that holds no data: every call from it goes over the network. */
    private LegioNode[] cluster(UnaryOperator<LegioConfig.Builder> maps) {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        LegioNode lite = start(maps.apply(baseConfig(ports[2]).liteMember(true)), ports);
        awaitMembers(3, a, b, lite);
        return new LegioNode[] {a, b, lite};
    }

    @Test
    void anEntryExpiresAtTheFirstOfItsOwnTwoLimits() {
        LegioNode[] nodes = cluster(b -> b.map(
                "sessions",
                MapConfig.builder()
                        .timeToLive(Duration.ofSeconds(100))
                        .maxIdle(Duration.ofSeconds(10))
                        .build()));
        for (LegioNode node : nodes) {
            LegioMap<String, String> map = node.memberMap("sessions");
            map.clear();
            Duration ttl = Duration.ofSeconds(20), idle = Duration.ofSeconds(6);
            assertNull(map.put("read", "v", ttl, idle));
            map.set("unread", "v", ttl, idle);
            assertNull(map.putIfAbsent("longer than the map's", "v", Duration.ofSeconds(200), Duration.ofSeconds(50)));
            assertNull(map.put("never", "v", Duration.ZERO, Duration.ZERO));
            map.put("the map's", "v");
            assertEquals("v", map.putChecked("never", "w", String.class, Duration.ZERO, Duration.ZERO));
            for (int i = 0; i < 3; i++) {
                clock.advance(Duration.ofSeconds(5));
                assertEquals("v", map.get("read"), "read every 5 s");
            }
            assertNull(map.get("unread"), "idle for 15 s");
            assertNull(map.get("the map's"), "idle for 15 s");
            clock.advance(Duration.ofSeconds(4));
            assertEquals("v", map.get("read"));
            clock.advance(Duration.ofSeconds(2));
            assertNull(map.get("read"), "21 s old, whatever its reads");
            clock.advance(Duration.ofSeconds(25));
            assertEquals("v", map.get("longer than the map's"));
            // A write without limits goes back to the map's.
            map.put("longer than the map's", "again");
            clock.advance(Duration.ofSeconds(11));
            assertNull(map.get("longer than the map's"));
            clock.advance(Duration.ofDays(365));
            assertEquals("w", map.get("never"));
        }
    }

    @Test
    void aNewLifetimeLeavesTheValueInPlaceAndTellsNoListener() {
        LegioNode[] nodes = cluster(b -> b.map(
                "sessions",
                MapConfig.builder().timeToLive(Duration.ofSeconds(30)).build()));
        var events = new CopyOnWriteArrayList<String>();
        LegioMap<String, String> observed = nodes[0].memberMap("sessions");
        observed.addEntryListener(
                (EntryListener<String, String>) e -> events.add(e.type() + " " + e.key() + " " + e.oldValue()), true);
        for (LegioNode node : nodes) {
            events.clear();
            LegioMap<String, String> map = node.memberMap("sessions");
            for (String key : List.of("longer", "shorter", "forever", "removed", "expired")) map.set(key, "v");
            map.set("expired", "v", Duration.ofSeconds(1));
            map.remove("removed");
            clock.advance(Duration.ofSeconds(2));
            long puts = map.stats().puts();
            assertTrue(map.setTtl("longer", Duration.ofSeconds(60)));
            assertTrue(map.setTtl("shorter", Duration.ofSeconds(5)));
            assertTrue(map.setTtl("forever", Duration.ZERO), "no lifetime, not the map's");
            for (String absent : List.of("absent", "removed", "expired")) {
                assertFalse(map.setTtl(absent, Duration.ofSeconds(60)), absent);
                assertNull(map.get(absent), absent);
            }
            assertThrows(IllegalArgumentException.class, () -> map.setTtl("longer", Duration.ofMillis(-1)));
            assertThrows(NullPointerException.class, () -> map.setTtl("longer", null));
            assertEquals(puts, map.stats().puts(), "a new lifetime is not a put");

            clock.advance(Duration.ofSeconds(4));
            assertEquals("v", map.get("shorter"));
            clock.advance(Duration.ofSeconds(2));
            assertNull(map.get("shorter"));
            clock.advance(Duration.ofSeconds(50));
            assertEquals("v", map.get("longer"));
            clock.advance(Duration.ofSeconds(5));
            assertNull(map.get("longer"));
            assertEquals("v", map.get("forever"));
            await("both expiries told", () -> events.containsAll(List.of("EXPIRED shorter v", "EXPIRED longer v")));
            assertTrue(
                    events.stream().noneMatch(e -> e.startsWith("UPDATED") && !e.contains("expired")),
                    events::toString);
            map.remove("forever");
        }
    }

    @Test
    void onlyReadsOfTheKeyItselfKeepAnIdleEntryAlive() {
        LegioNode[] nodes = cluster(b -> b);
        LegioMap<String, Integer> map = nodes[2].memberMap("sessions");
        Duration idle = Duration.ofSeconds(10);
        List<String> kept = List.of("get", "getAll", "containsKey", "quorum", "setTtl");
        List<String> lost = List.of("scanned", "refused");
        for (int round = 0; round < 2; round++) {
            for (String key : kept) map.set(key, 1, Duration.ZERO, idle);
            for (String key : lost) map.set(key, 1, Duration.ZERO, idle);
            clock.advance(Duration.ofSeconds(6));
            map.get("get");
            map.getAll(java.util.Set.of("getAll"));
            map.containsKey("containsKey");
            map.withConsistency(io.fginc.legio.api.Consistency.QUORUM).get("quorum");
            assertTrue(map.setTtl("setTtl", Duration.ofHours(1)));
            assertEquals(7, map.size());
            assertEquals(7, map.entrySet().size());
            assertEquals(7, map.values(io.fginc.legio.query.Predicates.all()).size());
            map.executeOnKey("scanned", e -> e.value());
            assertFalse(map.replace("refused", 2, 3));
            assertFalse(map.remove("refused", 2));
            assertEquals(1, map.putIfAbsent("refused", 2, Duration.ZERO, idle));
            clock.advance(Duration.ofSeconds(6));
            for (String key : kept) assertEquals(1, map.get(key), key);
            for (String key : lost) assertNull(map.get(key), key);
        }
    }

    @Test
    void bothLimitsHoldOnTheBackupThatTakesOver() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(baseConfig(ports[0]), ports);
        LegioNode b = start(baseConfig(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<Integer, String> map = a.memberMap("sessions");
        Duration hour = Duration.ofHours(1);
        for (int i = 0; i < 100; i++) {
            map.set(i, "idle", hour, Duration.ofSeconds(20));
            map.set(100 + i, "ttl", Duration.ofSeconds(30), hour);
            map.set(200 + i, "shortened", hour, Duration.ZERO);
            map.set(300 + i, "lengthened", Duration.ofSeconds(5), Duration.ZERO);
            assertTrue(map.setTtl(200 + i, Duration.ofSeconds(5)));
            assertTrue(map.setTtl(300 + i, hour));
        }
        clock.advance(Duration.ofSeconds(15));
        a.node().crash();
        awaitMembers(1, b);
        LegioMap<Integer, String> survivor = b.memberMap("sessions");
        for (int i = 0; i < 100; i++) {
            assertEquals("idle", survivor.get(i));
            assertEquals("ttl", survivor.get(100 + i));
            assertNull(survivor.get(200 + i), "expired before the crash");
            assertEquals("lengthened", survivor.get(300 + i));
        }
        clock.advance(Duration.ofSeconds(16));
        for (int i = 0; i < 100; i++) assertNull(survivor.get(100 + i), "31 s old");
        clock.advance(Duration.ofSeconds(5));
        for (int i = 0; i < 100; i++) assertNull(survivor.get(i), "idle for 21 s since the read after the takeover");
        assertEquals(100, survivor.size());
    }

    @Test
    void anEntryReadWithinMaxIdleSurvivesAndAnUntouchedOneExpires() {
        int[] ports = TestPorts.free(2);
        UnaryOperator<LegioConfig.Builder> maps = b -> b.map(
                "sessions", MapConfig.builder().maxIdle(Duration.ofSeconds(10)).build());
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        awaitMembers(2, a, b);
        LegioMap<Integer, String> onA = a.memberMap("sessions");
        LegioMap<Integer, String> onB = b.memberMap("sessions");
        IntStream.range(0, 100).forEach(i -> onA.put(i, "s" + i));

        clock.advance(Duration.ofSeconds(6));
        IntStream.range(0, 50).forEach(i -> assertEquals("s" + i, onB.get(i))); // read
        IntStream.range(50, 75).forEach(i -> onB.replace(i, "w" + i)); // written

        clock.advance(Duration.ofSeconds(6));
        IntStream.range(0, 50).forEach(i -> assertEquals("s" + i, onA.get(i), "read " + i));
        IntStream.range(50, 75).forEach(i -> assertEquals("w" + i, onA.get(i), "written " + i));
        IntStream.range(75, 100).forEach(i -> assertNull(onA.get(i), "untouched " + i));

        clock.advance(Duration.ofSeconds(11));
        assertTrue(onA.isEmpty());
        await("purged", () -> onA.stats().backupEntries() == 0);
    }

    @Test
    void expiryStaysConsistentWhenABackupTakesOverFromACrashedPrimary() {
        int[] ports = TestPorts.free(2);
        UnaryOperator<LegioConfig.Builder> maps = b -> b.map(
                        "ttl",
                        MapConfig.builder().timeToLive(Duration.ofSeconds(30)).build())
                .map("idle", MapConfig.builder().maxIdle(Duration.ofSeconds(20)).build());
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        awaitMembers(2, a, b);
        LegioMap<Integer, String> ttl = a.memberMap("ttl");
        LegioMap<Integer, String> idle = a.memberMap("idle");
        IntStream.range(0, 200).forEach(i -> {
            ttl.put(i, "t" + i);
            ttl.put(1000 + i, "short" + i, Duration.ofSeconds(5));
            idle.put(i, "i" + i);
        });

        clock.advance(Duration.ofSeconds(15));
        // Read on their primaries, about half of them on a.
        IntStream.range(0, 200).forEach(i -> assertEquals("i" + i, idle.get(i)));
        a.node().crash();
        awaitMembers(1, b);
        LegioMap<Integer, String> ttlOnB = b.memberMap("ttl");
        LegioMap<Integer, String> idleOnB = b.memberMap("idle");

        // Expired before the crash: still expired on the backup that took over.
        IntStream.range(0, 200).forEach(i -> assertNull(ttlOnB.get(1000 + i), "short " + i));
        clock.advance(Duration.ofSeconds(10));
        // 25 s after the writes: the time to live (30 s) is not over, and b does not know of the
        // reads a served, but counts idleness from its takeover: nothing expires early.
        IntStream.range(0, 200).forEach(i -> assertEquals("t" + i, ttlOnB.get(i), "ttl " + i));
        assertEquals(200, idleOnB.size());

        clock.advance(Duration.ofSeconds(10));
        assertEquals(0, ttlOnB.size());
        clock.advance(Duration.ofSeconds(21));
        IntStream.range(0, 200).forEach(i -> assertNull(idleOnB.get(i), "idle " + i));
    }

    @Test
    void evictionKeepsEveryMemberWithinTheMaximumSize() {
        int[] ports = TestPorts.free(2);
        int maxSize = 2_710;
        UnaryOperator<LegioConfig.Builder> maps =
                b -> b.map("bounded", MapConfig.builder().maxSize(maxSize).build());
        LegioNode a = start(maps.apply(baseConfig(ports[0])), ports);
        LegioNode b = start(maps.apply(baseConfig(ports[1])), ports);
        awaitMembers(2, a, b);
        LegioMap<Integer, Integer> onA = a.memberMap("bounded");
        IntStream.range(0, 20_000).forEach(i -> onA.set(i, i));

        MapStats sa = a.<Integer, Integer>memberMap("bounded").localStats();
        MapStats sb = b.<Integer, Integer>memberMap("bounded").localStats();
        assertTrue(sa.entries() <= maxSize && sb.entries() <= maxSize, sa + " / " + sb);
        // The bound is kept per partition: each member fills most of its share.
        assertTrue(sa.entries() > maxSize * 0.8 && sb.entries() > maxSize * 0.8, sa + " / " + sb);
        MapStats total = onA.stats();
        assertEquals(20_000, total.puts());
        assertEquals(20_000 - total.entries(), total.evictions());
        assertEquals(total.entries(), onA.size());
        // The backups forgot the evicted entries too.
        await(
                "backups evicted",
                () -> onA.stats().backupEntries() == onA.stats().entries());
    }

    @Test
    void lruEvictionKeepsTheEntriesReadRecently() {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(
                baseConfig(ports[0])
                        .partitionCount(1)
                        .map("lru", MapConfig.builder().maxSize(100).build()),
                ports);
        LegioMap<Integer, Integer> m = a.memberMap("lru");
        IntStream.range(0, 100).forEach(i -> m.set(i, i));
        clock.advance(Duration.ofSeconds(1));
        IntStream.range(0, 50).forEach(m::get);
        clock.advance(Duration.ofSeconds(1));
        IntStream.range(100, 125).forEach(i -> m.set(i, i));

        assertEquals(100, m.size());
        assertEquals(25, m.stats().evictions());
        long readKept = IntStream.range(0, 50).filter(m::containsKey).count();
        long newKept = IntStream.range(100, 125).filter(m::containsKey).count();
        // Sampling makes it approximate; a sample of 15 nearly always holds an unread entry.
        assertTrue(readKept >= 45, readKept + " of the 50 read entries kept");
        assertTrue(newKept >= 23, newKept + " of the 25 new entries kept");
    }

    @Test
    void statisticsCountEachOperationOnceAcrossTheCluster() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(baseConfig(ports[0]), ports);
        LegioNode b = start(baseConfig(ports[1]), ports);
        awaitMembers(2, a, b);
        LegioMap<String, String> onA = a.memberMap("stats");
        LegioMap<String, String> onB = b.memberMap("stats");
        IntStream.range(0, 100).forEach(i -> onA.put("k" + i, "value-" + i));
        IntStream.range(0, 100).forEach(i -> assertEquals("value-" + i, onB.get("k" + i)));
        IntStream.range(0, 20).forEach(i -> assertNull(onB.get("missing" + i)));
        IntStream.range(0, 10).forEach(i -> onA.remove("k" + i));
        assertNull(onA.remove("missing"));
        // Delete removes without sending the value back, and counts as a removal.
        for (int i = 10; i < 15; i++) {
            Maps.Result deleted = delete(b, "stats", "k" + i);
            assertTrue(deleted.flag());
            assertNull(deleted.value());
        }
        assertFalse(delete(b, "stats", "k10").flag());
        assertFalse(onA.replace("k50", "nope", "x"));

        MapStats total = onB.stats();
        assertEquals(new MapStats(85, 85, total.memoryBytes(), 100, 20, 100, 15, 0, 0, 0, 0, 0, 0), total);
        assertEquals(total, onA.localStats().plus(onB.localStats()));
        assertTrue(total.memoryBytes() > 180 * ("k10".length() + "value-10".length()), "memory " + total.memoryBytes());
        assertEquals(100.0 / 120, total.hitRatio(), 1e-9);
        assertTrue(onA.localStats().entries() > 0 && onB.localStats().entries() > 0);
    }

    // --- helpers ------------------------------------------------------------------------------

    /** Runs the internal {@code Delete} operation, as the file store does. */
    private static Maps.Result delete(LegioNode node, String map, String key) {
        return node.node().maps().invoke(map, node.node().serializer().toBytes(key), new MapOperation.Delete());
    }

    /** Wall time and monotonic time can advance independently. */
    private static final class ManualClock implements Clock {
        private final AtomicLong offset = new AtomicLong();
        private final AtomicLong monotonicOffset = new AtomicLong();

        void advance(Duration d) {
            offset.addAndGet(d.toMillis());
        }

        @Override
        public long millis() {
            return System.currentTimeMillis() + offset.get();
        }

        @Override
        public long nanos() {
            return System.nanoTime() + monotonicOffset.get();
        }
    }

    private LegioConfig.Builder baseConfig(int port) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .clock(clock)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
    }

    private LegioNode start(LegioConfig.Builder builder, int... seedPorts) {
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
