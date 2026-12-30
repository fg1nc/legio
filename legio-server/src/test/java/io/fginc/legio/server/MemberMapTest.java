package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberMap;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Legio;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** What a member adds to the common map contract: its own keys, their placement and their changes. */
class MemberMapTest {
    private static LegioNode start(String cluster, int port, int seed) throws Exception {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(port)
                .seeds("127.0.0.1:" + seed)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    @Test
    void localOperationsUseTheCodecsOfTheMap() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var a = start(cluster, ports[0], ports[0]);
                var b = start(cluster, ports[1], ports[0])) {
            await(() -> a.members().size() == 2 && b.members().size() == 2 && a.isReady() && b.isReady());
            MemberMap<Integer, Long> onA = a.map("stock", Codec.INTEGER, Codec.LONG);
            MemberMap<Integer, Long> onB = b.map("stock", Codec.INTEGER, Codec.LONG);
            MemberMap<String, String> text = a.map("stock");
            var changes = new CopyOnWriteArrayList<EntryEvent<Integer, Long>>();
            try (var _ = onA.addLocalEntryListener(changes::add, true)) {
                for (int i = 0; i < 100; i++) onB.put(i, (long) i);
                await(() -> onA.localKeySet().size() + onB.localKeySet().size() == 100
                        && changes.size() >= onA.localKeySet().size());
            }
            var all = new HashSet<>(onA.localKeySet());
            assertFalse(all.isEmpty() || all.size() == 100, "both members hold primaries");
            for (Integer key : onA.localKeySet()) {
                assertEquals(a.localMember(), onA.ownerOf(key).orElseThrow());
                assertEquals(onB.partitionOf(key), onA.partitionOf(key));
                assertEquals(text.partitionOf(key.toString()), onA.partitionOf(key));
                assertTrue(text.localKeySet().contains(key.toString()));
            }
            assertEquals(all.size(), onA.localStats().entries());
            all.addAll(onB.localKeySet());
            assertEquals(100, all.size());
            for (var change : changes) {
                assertEquals(EntryEvent.Type.ADDED, change.type());
                assertNull(change.oldValue());
                assertEquals(change.key().longValue(), change.newValue());
            }
        }
    }

    @Test
    void theCommonContractStaysTheOneBusinessCodeSees() throws Exception {
        int port = TestPorts.one();
        try (var node = start(UUID.randomUUID().toString(), port, port)) {
            Legio common = node;
            common.map("cities").put("FR", "Paris");
            assertEquals(List.of("FR"), List.copyOf(node.map("cities").localKeySet()));
            node.memberMap("mixed").put(42, "not a text key");
            assertThrows(ClassCastException.class, () -> node.map("mixed").localKeySet());
        }
    }
}
