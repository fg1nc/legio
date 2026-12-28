package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.internal.data.DataMessages.BatchRequest;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.PageResponse;
import io.fginc.legio.internal.data.DataMessages.ScanResult;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A map is read page by page, never whole, and {@code putAll} sends its entries grouped by member,
 * each key like a {@code set}: sent again after a lost answer, it writes nothing twice.
 */
class MapPagingSimulationTest {

    private static Map<String, String> entries(int count, String value) {
        Map<String, String> all = new HashMap<>();
        for (int i = 0; i < count; i++) {
            all.put("k" + i, value);
        }
        return all;
    }

    private static short type(byte[] payload) {
        return ByteBuffer.wrap(payload).getShort();
    }

    /** One batch per member, no request per key; every key is set. */
    @Test
    void putAllSendsOneBatchPerMember() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            AtomicLong single = new AtomicLong();
            AtomicLong batches = new AtomicLong();
            sim.network().observeRequests(bytes -> {
                if (type(bytes) == MapRequest.TYPE.id()) single.incrementAndGet();
                if (type(bytes) == BatchRequest.TYPE.id()) batches.incrementAndGet();
            });
            map.putAll(entries(2_000, "v"));
            sim.network().observeRequests(bytes -> {});
            assertEquals(0, single.get(), "requests for a single key");
            assertTrue(batches.get() <= 2, "batches sent to the two other members: " + batches.get());
            assertEquals(2_000, map.size());
            assertEquals(entries(2_000, "v"), new HashMap<>(map));
        });
    }

    private static final UnaryOperator<Simulation.Builder> SHORT_CALLS =
            b -> b.nodes(n -> n.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(100)));

    /**
     * The batch of putAll is applied but its answer comes after the call timeout: it is sent again
     * (each key is a set), finds the values it would write and writes nothing, so a listener gets
     * one event per key, and putAll returns normally instead of an unknown outcome.
     */
    @Test
    void putAllSentAgainAfterALostAnswerGivesOneEventPerKey() {
        Seeds.check(SHORT_CALLS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode client = a.member()
                            .uuid()
                            .equals(a.node().partitions().table().primary(0).uuid())
                    ? b
                    : a;
            LegioMap<String, String> map = client.map("m");
            var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
            map.addEntryListener(recorder, true);
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(60), Duration.ofMillis(60));
            client.run("writer", () -> {
                map.putAll(entries(3, "A")); // applied at 60 ms, answered at 120 ms: after the 100 ms timeout
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(70));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("putAll returned", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(entries(3, "A"), new HashMap<>(map));
            long events = recorder.events().stream()
                    .filter(e -> "A".equals(e.newValue()))
                    .count();
            assertEquals(3, events, "events setting A: " + recorder.events());
        });
    }

    /**
     * The batch of putAll is held 500 ms on the network, past the call timeout; the batch sent
     * again succeeds, then set(k0, B) is acknowledged. The held batch then reaches the primary: it
     * is late and a newer version is there, so it writes nothing.
     */
    @Test
    void aLatePutAllAttemptDoesNotOverwriteALaterWrite() {
        Seeds.check(SHORT_CALLS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode client = a.member()
                            .uuid()
                            .equals(a.node().partitions().table().primary(0).uuid())
                    ? b
                    : a;
            LegioMap<String, String> map = client.map("m");
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(500), Duration.ofMillis(500));
            client.run("writer", () -> {
                map.putAll(entries(1, "A"));
                map.set("k0", "B");
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(10));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("putAll and set acknowledged", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals("B", map.get("k0"), "the last acknowledged write stays");
        });
    }

    @Test
    void cursorsFollowTheMapAcrossMembersButNeverSwitchMaps() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            // Equal hash codes are not enough to identify a map.
            LegioMap<String, String> source = a.map("été-Aa");
            LegioMap<String, String> same = b.map("été-Aa");
            LegioMap<String, String> other = b.map("été-BB");
            source.putAll(entries(100, "v"));
            other.putAll(entries(100, "v"));
            String cursor = source.page(null, 25).next();
            assertEquals(75, same.page(cursor, 100).items().size());
            assertEquals(
                    75, same.describePage(cursor, 100, entry -> true).items().size());
            assertThrows(IllegalArgumentException.class, () -> other.page(cursor, 100));
            assertThrows(IllegalArgumentException.class, () -> other.describePage(cursor, 100, entry -> true));
            String described = source.describePage(null, 25, entry -> true).next();
            assertEquals(cursor, described);
            assertThrows(IllegalArgumentException.class, () -> same.page("AAAAAAA", 100));
        });
    }

    /** Pages of 23 entries while a third member joins and partitions move: every entry once. */
    @Test
    void pagesReadEveryEntryOnceWhilePartitionsMove() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            map.putAll(entries(1_000, "v"));
            Set<String> seen = new HashSet<>();
            String cursor = null;
            int pages = 0;
            do {
                MapPage<Map.Entry<String, String>> page = map.page(cursor, 23);
                assertTrue(page.items().size() <= 23, "page of " + page.items().size());
                for (Map.Entry<String, String> e : page.items()) {
                    assertTrue(seen.add(e.getKey()), "read twice: " + e.getKey());
                }
                cursor = page.next();
                if (++pages == 5) {
                    sim.start(); // partitions move to it while the reading goes on
                }
            } while (cursor != null);
            assertEquals(entries(1_000, "v").keySet(), seen);
            assertThrows(IllegalArgumentException.class, () -> map.page("not a cursor", 10));
            assertThrows(IllegalArgumentException.class, () -> map.page(null, LegioMap.MAX_PAGE + 1));
        });
    }

    /**
     * Reading the first 50 entries of a map of 8 000 moves at most one page per member, not the
     * whole map from every member.
     */
    @Test
    void theFirstEntriesOfALargeMapMoveOnePagePerMember() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            String value = "x".repeat(100);
            int count = 8_000;
            map.putAll(entries(count, value));
            AtomicLong answered = new AtomicLong();
            sim.network().observeAnswers(bytes -> {
                if (type(bytes) == PageResponse.TYPE.id() || type(bytes) == ScanResult.TYPE.id()) {
                    answered.addAndGet(bytes.length);
                }
            });
            Iterator<Map.Entry<String, String>> it = map.entrySet().iterator();
            for (int i = 0; i < 50; i++) {
                assertEquals(value, it.next().getValue());
            }
            sim.network().observeAnswers(bytes -> {});
            long whole = (long) count * (value.length() + 8);
            assertTrue(
                    answered.get() < whole / 2,
                    "bytes sent by the members: " + answered.get() + ", the whole map is about " + whole);
        });
    }
}
