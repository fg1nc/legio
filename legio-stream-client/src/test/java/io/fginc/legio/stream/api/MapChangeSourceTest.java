package io.fginc.legio.stream.api;

import static io.fginc.legio.stream.api.MapChangeSource.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.stream.api.MapChangeSource.Change;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class MapChangeSourceTest {
    private static LegioNode member(String name, int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(name)
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .seeds("127.0.0.1:" + seed)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .partitionCount(7)
                .build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > until) fail("Condition timed out");
            Thread.sleep(25);
        }
    }

    private record Context(LegioNode legio) implements TaskContext {
        @Override
        public Member member() {
            return legio.localMember();
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            return legio.memberMap(name);
        }
    }

    private record Output(List<Change<Integer, Integer>> values)
            implements StreamSource.Emitter<Change<Integer, Integer>> {
        @Override
        public void emit(Change<Integer, Integer> change) {
            values.add(change);
        }

        @Override
        public void emit(Change<Integer, Integer> change, long time) {
            emit(change);
        }
    }

    @Test
    void groupedPollSharesCursorsAndAcknowledgesOnlyCompletedPartitions() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var reader = source.subscriber(a, "reader");
            assertThrows(IllegalArgumentException.class, () -> reader.poll(0, e -> fail()));
            assertThrows(IllegalStateException.class, () -> reader.poll(1, e -> fail()));
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertThrows(
                        IllegalArgumentException.class,
                        () -> reader.poll(2, e -> {
                            if (e.partition() == 1 && e.kind() == READY) throw new IllegalArgumentException("replay");
                        }));
                assertEquals(0, source.consume(a, "reader", 0, 2, e -> fail()));
                assertEquals(2, source.consume(a, "reader", 1, 2, e -> {}));
                assertEquals(5, reader.poll(1, e -> assertEquals(BEGIN, e.kind())));
                assertEquals(5, reader.poll(1, e -> assertEquals(READY, e.kind())));
                assertEquals(0, reader.poll(8, e -> fail()));
                assertTrue(source.forget(a, "reader", 2));
                assertEquals(2, reader.poll(8, e -> assertEquals(2, e.partition())));
            }
            try (var next = source.capture(a)) {
                next.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(7, reader.poll(1, e -> assertEquals(RESET, e.kind())));
                assertEquals(7, reader.poll(1, e -> assertEquals(READY, e.kind())));
            }
        }
    }

    @Test
    void concurrentSnapshotResumesFromCheckpointAndNamedCursor() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var data = a.<Integer, Integer>memberMap("orders");
            for (int i = 0; i < 100; i++) data.put(i, i);
            var source = new MapChangeSource<Integer, Integer>("orders", 256);
            try (var capture = source.capture(a)) {
                assertThrows(IllegalStateException.class, () -> source.capture(a));
                for (int i = 0; i < 100; i++) {
                    if (i % 2 == 0) data.put(i, -i);
                    else data.remove(i);
                }
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                var state = new HashMap<Integer, Integer>();
                for (int p = 0; p < 7; p++) {
                    int number = p;
                    int marker = 1000;
                    while (data.partitionOf(marker) != p) marker++;
                    data.put(marker, 100);
                    var events = new ArrayList<Change<Integer, Integer>>();
                    int end = marker;
                    await(() -> {
                        source.consume(a, "test", number, 10, events::add);
                        return events.stream()
                                .anyMatch(e -> Integer.valueOf(end).equals(e.key()));
                    });
                    assertEquals(BEGIN, events.getFirst().kind());
                    assertTrue(events.stream().anyMatch(e -> e.kind() == READY));
                    for (var change : events) {
                        if (change.kind() == UPSERT) state.put(change.key(), change.value());
                        if (change.kind() == DELETE) state.remove(change.key());
                    }
                    assertEquals(0, source.consume(a, "test", p, 10, events::add));
                }
                assertEquals(data.size(), state.size());
                data.entrySet().forEach(e -> assertEquals(e.getValue(), state.get(e.getKey())));
                int partition = data.partitionOf(10);
                var task = new Context(a);
                var split = source.splits(task).get(partition);
                var out = new Output(new ArrayList<>());
                byte[] saved;
                try (var reader = source.open(split, null, task)) {
                    reader.poll(Duration.ZERO, out);
                    saved = reader.position();
                }
                out.values.clear();
                data.put(10, 777);
                try (var reader = source.open(split, saved, task)) {
                    reader.poll(Duration.ofSeconds(10), out);
                    assertEquals(List.of(new Change<>(partition, UPSERT, 10, 777)), out.values);
                }
                assertThrows(IllegalArgumentException.class, () -> source.open(split, new byte[24], task));
                assertThrows(
                        IllegalStateException.class,
                        () -> source.consume(a, "test", partition, 1, e -> {
                            throw new IllegalStateException();
                        }));
                assertEquals(1, source.consume(a, "test", partition, 1, e -> assertEquals(777, e.value())));
            }
        }
    }

    @Test
    void migrationRetainsCursorAndRestartSignalsReset() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var a = member(cluster, ports[0], ports[0])) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 128);
            var data = a.<Integer, Integer>memberMap("orders");
            var seen = new ArrayList<Change<Integer, Integer>>();
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int p = 0; p < 7; p++) assertEquals(2, source.consume(a, "consumer", p, 10, seen::add));
                seen.clear();
                try (var b = member(cluster, ports[1], ports[0])) {
                    await(() -> b.isReady() && a.isReady() && a.members().size() == 2);
                    int k = 0;
                    while (!data.ownerOf(k).orElseThrow().equals(b.localMember())) {
                        if (++k > 1000) fail("Expected migrated partition");
                    }
                    int p = data.partitionOf(k);
                    data.put(k, 42);
                    await(() -> {
                        source.consume(b, "consumer", p, 10, seen::add);
                        return seen.stream().anyMatch(c -> Integer.valueOf(42).equals(c.value()));
                    });
                    assertFalse(seen.stream().anyMatch(c -> c.kind() == BEGIN));
                }
            }
            await(() -> a.isReady() && a.members().size() == 1);
            try (var next = source.capture(a)) {
                next.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                seen.clear();
                source.consume(a, "consumer", 0, 128, seen::add);
                assertTrue(seen.stream().anyMatch(c -> c.kind() == RESET));
                assertEquals(READY, seen.getLast().kind());
            }
        }
    }

    @Test
    void retentionNeverSkipsSilently() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 3);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                source.consume(a, "slow", p, 2, e -> {});
                for (int i = 0; i < 10; i++) data.put(1, i);
                await(() -> source.progress(a, "slow", p).end() >= 12);
                assertFalse(source.progress(a, "slow", p).available());
                for (String name : List.of("slow", "late")) {
                    var failure =
                            assertThrows(IllegalStateException.class, () -> source.consume(a, name, p, 2, e -> fail()));
                    assertTrue(failure.getMessage().contains("Expired"));
                }
            }
            try (var resumed = source.capture(a)) {
                resumed.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertTrue(source.forget(a, "slow", p));
                assertFalse(source.forget(a, "slow", p));
                var events = new ArrayList<Change<Integer, Integer>>();
                assertEquals(3, source.consume(a, "slow", p, 3, events::add));
                assertEquals(RESET, events.getFirst().kind());
                assertEquals(9, events.get(1).value());
                assertEquals(READY, events.getLast().kind());
            }
        }
    }
}
