package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class PortableMapTest {
    private static LegioConfig.Builder member(String cluster, int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .port(port)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .map(
                        "expiring",
                        MapConfig.builder().timeToLive(Duration.ofMillis(150)).build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out waiting for the cluster");
            Thread.sleep(10);
        }
    }

    private static void contract(Legio source, Legio observer) throws InterruptedException {
        String name = "été + /?%~*";
        String key = "a +/%2F?";
        var map = source.map(name);
        assertEquals(name, map.name());
        assertFalse(map.containsKey(key));
        assertNull(map.get(key));
        assertNull(map.remove(key));
        assertNull(map.put(key, ""));
        assertTrue(map.containsKey(key));
        assertEquals("", map.put(key, "\uFEFF東京\r\n", Duration.ZERO));
        assertEquals("\uFEFF東京\r\n", observer.map(name).get(key));
        assertThrows(IllegalArgumentException.class, () -> map.put(key, "lost", Duration.ofMillis(-1)));
        assertEquals("\uFEFF東京\r\n", map.remove(key));
        assertThrows(IllegalArgumentException.class, () -> source.map("__legio.files"));
        assertThrows(IllegalArgumentException.class, () -> map.get(".."));
        var expiring = source.map("expiring");
        expiring.put("forever", "v", Duration.ZERO);
        expiring.put("default", "v");
        map.put(key, "v", Duration.ofMillis(100));
        await(() -> expiring.get("default") == null && !map.containsKey(key));
        assertEquals("v", expiring.remove("forever"));
    }

    @Test
    void fullLiteAndRemoteUseTheSameContract() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var node = LegioNode.start(member(cluster, ports[0]).build());
                var lite = LegioNode.start(member(cluster, ports[1])
                        .liteMember(true)
                        .seeds("127.0.0.1:" + ports[0])
                        .build());
                var api = HttpApi.local(node)) {
            await(() -> node.members().size() == 2 && lite.members().size() == 2 && lite.isReady());
            var uri = URI.create("http://127.0.0.1:" + api.port());
            try (Legio first = Nuntius.connect(uri);
                    Legio second = Nuntius.connect(uri)) {
                contract(node, first);
                contract(lite, node);
                contract(first, lite);
                assertEquals(2, node.members().size());
                node.memberMap("cities").put("other", 42);
                for (Legio client : new Legio[] {node, lite, first}) {
                    var map = client.map("cities");
                    assertThrows(ClassCastException.class, () -> map.get("other"));
                    assertThrows(ClassCastException.class, () -> map.put("other", "x"));
                    assertThrows(ClassCastException.class, () -> map.remove("other"));
                    assertEquals(42, node.memberMap("cities").get("other"));
                }
                race(first, second, node);
                typed(node, lite, first, second);
            }
            assertTrue(node.isReady());
            assertEquals(2, node.members().size());
        }
    }

    private static void typed(LegioNode node, Legio lite, Legio first, Legio second) throws Exception {
        var local = node.map("ids", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        var thin = first.map("ids", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        var peer = lite.map("ids", Codec.INTEGER, Codec.LONG, Consistency.AVAILABLE);
        var values = new LinkedHashMap<Integer, Long>();
        for (int i = 0; i < LegioMap.MAX_ENTRIES; i++) values.put(-i, Long.MIN_VALUE + i);
        thin.putAll(values);
        assertEquals(values, peer.getAll(values.keySet()));
        assertEquals(Long.toString(Long.MIN_VALUE + 1), node.map("ids").get("-1"));
        assertEquals(values.size(), thin.size());
        var scanned = new LinkedHashMap<Integer, Long>();
        String cursor = null;
        int n = 0;
        do {
            var page = (n++ % 2 == 0 ? thin : peer).page(cursor, 7);
            assertTrue(page.items().size() <= 7);
            for (var item : page.items()) assertNull(scanned.put(item.getKey(), item.getValue()));
            cursor = page.next();
            if (n == 1) {
                String wrong = cursor;
                assertNotNull(wrong);
                assertThrows(
                        IllegalArgumentException.class, () -> first.map("other").page(wrong, 2));
            }
            assertTrue(n <= values.size() + 1);
        } while (cursor != null);
        assertEquals(values, scanned);
        values.put(100, 0L);
        for (var view : java.util.List.of(local, thin, peer)) {
            assertThrows(IllegalArgumentException.class, () -> view.page(null, 0));
            assertThrows(IllegalArgumentException.class, () -> view.page(null, LegioMap.MAX_ENTRIES + 1));
            assertThrows(IllegalArgumentException.class, () -> view.putAll(values));
            assertThrows(IllegalArgumentException.class, () -> view.removeAll(values.keySet()));
            assertFalse(view.containsKey(100));
            assertFalse(view.putIfAbsent(0, 42L));
            assertFalse(view.remove(0, 42L));
            assertFalse(view.replace(0, 42L, 1L));
            assertTrue(view.replace(0, Long.MIN_VALUE, 1L));
            assertTrue(view.replace(0, Long.MIN_VALUE));
        }
        values.remove(100);
        assertEquals(values, thin.removeAll(values.keySet()));
        assertEquals(0, local.size());

        var collision = Codec.<Integer>of(k -> "same", Integer::valueOf);
        assertThrows(
                IllegalArgumentException.class,
                () -> first.map("ids", collision, Codec.LONG).putAll(Map.of(1, 1L, 2, 2L)));
        assertEquals(0, local.size());
        var text = first.map("wire");
        var samples = Map.of("é+/?:", "", "東京", "a\n:b\r\n", "空", "\u0000");
        text.putAll(samples);
        assertEquals(samples, text.getAll(samples.keySet()));
        assertTrue(text.replace("é+/?:", "", "\n"));
        assertTrue(text.remove("é+/?:", "\n"));
        text.clear();
        assertEquals(0, text.size());
        node.memberMap("wire").put("mixed", 42);
        assertThrows(ClassCastException.class, () -> text.putAll(Map.of("mixed", "changed")));
        assertThrows(ClassCastException.class, () -> text.removeAll(Set.of("mixed")));
        assertEquals(42, node.memberMap("wire").get("mixed"));

        var gate = new CyclicBarrier(2);
        var other = second.map("ids", Codec.INTEGER, Codec.LONG);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10; i++) {
                local.put(1, 0L);
                var a = workers.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return thin.replace(1, 0L, 1L);
                });
                var b = workers.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return other.replace(1, 0L, 2L);
                });
                assertNotEquals(a.get(), b.get());
                assertEquals(a.get() ? 1L : 2L, peer.get(1));
            }
        }
        var remote = first.replicatedMap("prices", Codec.INTEGER, Codec.LONG);
        var copy = lite.replicatedMap("prices", Codec.INTEGER, Codec.LONG);
        assertNull(remote.put(1, 17L));
        assertEquals("17", node.replicatedMap("prices").get("1"));
        await(() -> Long.valueOf(17).equals(copy.get(1)));
        assertEquals(17L, copy.remove(1));
        await(() -> !remote.containsKey(1));
    }

    private static void race(Legio first, Legio second, Legio observer) throws Exception {
        var gate = new CyclicBarrier(2);
        var map = observer.map("cities");
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10; i++) {
                map.put("key", "X");
                var a = workers.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return first.map("cities").put("key", "A");
                });
                var b = workers.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return second.map("cities").put("key", "B");
                });
                String history = a.get() + ":" + b.get() + ":" + map.get("key");
                assertTrue(history.equals("X:A:B") || history.equals("B:X:A"), history);
            }
        }
    }

    @Test
    void readerCannotMutate() throws Exception {
        String token = "reader-test-0123456789";
        try (var node = LegioNode.start(
                        member(UUID.randomUUID().toString(), TestPorts.one()).build());
                var api = HttpApi.local(node, "reader:" + token + ":read=cities");
                Legio reader = Nuntius.connect(URI.create("http://127.0.0.1:" + api.port()), token)) {
            node.map("cities").put("FR", "Paris");
            var map = reader.map("cities");
            var failure = assertThrows(LegioException.class, () -> map.put("FR", "Lyon"));
            assertEquals(
                    403,
                    assertInstanceOf(HttpStatusException.class, failure.getCause())
                            .statusCode());
            assertThrows(LegioException.class, () -> map.remove("FR"));
            assertEquals(Map.of("FR", "Paris"), map.getAll(Set.of("FR")));
            assertEquals("Paris", map.page(null, 1).items().getFirst().getValue());
            assertThrows(LegioException.class, () -> map.remove("FR", "Paris"));
            assertThrows(LegioException.class, () -> map.replace("FR", "Paris", "Lyon"));
            assertThrows(LegioException.class, () -> map.putAll(Map.of("FR", "Lyon")));
            assertThrows(LegioException.class, () -> map.removeAll(Set.of("FR")));
            assertThrows(LegioException.class, map::clear);
            assertEquals("Paris", map.get("FR"));
        }
    }
}
