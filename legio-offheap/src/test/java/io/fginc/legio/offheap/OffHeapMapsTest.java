package io.fginc.legio.offheap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Maps kept off-heap in a real two-member cluster: placement, limit, eviction, refusal. */
class OffHeapMapsTest {

    private static final long LIMIT = 4L << 20;

    private final List<LegioNode> nodes = new ArrayList<>();

    @AfterEach
    void stop() {
        nodes.forEach(LegioNode::close);
    }

    @Test
    void offHeapMapsLiveInNativeMemoryAndTheOthersOnTheHeap() {
        LegioNode a = start(2);
        LegioNode b = nodes.get(1);
        LegioMap<String, String> cache = a.memberMap("cache");
        LegioMap<String, String> orders = a.memberMap("orders");
        for (int i = 0; i < 1000; i++) {
            cache.put("k" + i, "v" + i);
            orders.put("o" + i, "x" + i);
        }
        assertEquals(1000, b.<String, String>memberMap("cache").size());
        assertEquals("v7", b.<String, String>memberMap("cache").get("k7"));
        assertEquals(1000, b.<String, String>memberMap("orders").size());

        MemberInfo.OffHeap native1 = offHeap(a);
        assertTrue(native1.present());
        assertEquals(LIMIT, native1.maxBytes());
        assertTrue(native1.usedBytes() > 1000 * 10, () -> "used " + native1.usedBytes());

        cache.clear();
        await(
                "the native memory goes back once the map is cleared",
                () -> offHeap(a).reservedBytes() == 0 && offHeap(b).reservedBytes() == 0);
        assertEquals(1000, orders.size(), "the heap map is untouched");
    }

    @Test
    void aFullMemberEvictsFromAMapWithAMaximumSize() {
        LegioNode a = start(2);
        LegioMap<Integer, byte[]> cache = a.memberMap("cache");
        int writes = 20_000; // 1 KiB each, about 40 MiB with the backups: ten times the two limits
        for (int i = 0; i < writes; i++) {
            cache.put(i, new byte[1024]);
        }
        int kept = cache.size();
        assertTrue(kept > 0 && kept < writes, () -> kept + " entries kept of " + writes);
        assertTrue(cache.containsKey(writes - 1), "the entry just written is never the one evicted");
        for (LegioNode node : nodes) {
            MemberInfo.OffHeap o = offHeap(node);
            // Compaction may go over the limit by a block while it moves entries.
            assertTrue(o.reservedBytes() <= LIMIT + (1L << 20), () -> "reserved " + o.reservedBytes());
        }
        assertTrue(cache.stats().evictions() > 0);
    }

    @Test
    void aFullMemberRefusesWritesToAMapWithoutMaximumSizeButNotRemovals() {
        LegioNode a = start(1);
        LegioMap<Integer, byte[]> strict = a.memberMap("strict");
        LegioException refused = null;
        int i = 0;
        for (; i < 10_000 && refused == null; i++) {
            try {
                strict.put(i, new byte[1024]);
            } catch (LegioException e) {
                refused = e;
            }
        }
        assertTrue(refused != null, "a write beyond the limit is refused");
        assertTrue(refused.getMessage().contains("maxSize"), refused.getMessage());
        int last = i - 1;
        assertNull(strict.get(last), "the refused write left nothing");
        assertTrue(strict.size() > 1000, "the store filled up first: " + strict.size());

        strict.remove(0);
        strict.remove(1);
        assertNull(strict.get(0));
        a.<String, String>memberMap("orders").put("heap", "still writable");
        assertEquals("still writable", a.<String, String>memberMap("orders").get("heap"));
    }

    private static MemberInfo.OffHeap offHeap(LegioNode node) {
        return node.info().members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow()
                .storage()
                .orElseThrow()
                .offHeap();
    }

    /** {@code size} members; "cache" and "strict" off-heap, "cache" with a maximum size. */
    private LegioNode start(int size) {
        int[] ports = TestPorts.free(size);
        for (int i = 0; i < size; i++) {
            LegioConfig.Builder config = LegioConfig.builder()
                    .clusterName("offheap-maps-" + ports[0])
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(ports[i])
                    .portAutoIncrement(false)
                    .multicast(false)
                    .banner(false)
                    .persistIdentity(false)
                    .probeInterval(Duration.ofMillis(100))
                    .probeTimeout(Duration.ofMillis(50))
                    .suspicionTimeout(Duration.ofMillis(1000))
                    .map(
                            "cache",
                            MapConfig.builder()
                                    .storage(MapConfig.Storage.OFF_HEAP)
                                    .maxSize(1_000_000)
                                    .build())
                    .offHeapMaps("strict")
                    .offHeapMaxBytes(LIMIT);
            if (i > 0) {
                config.seeds("127.0.0.1:" + ports[0]);
            }
            nodes.add(LegioNode.start(config.build()));
        }
        await(
                size + " members",
                () -> nodes.stream().allMatch(n -> n.isReady() && n.members().size() == size));
        return nodes.getFirst();
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
