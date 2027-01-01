package io.fginc.legio;

import static io.fginc.legio.stream.api.MapChangeSource.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.stream.api.MapChangeSource;
import io.fginc.legio.stream.api.MapChangeSource.Change;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
class MapChangeFailoverTest {
    private final String cluster = UUID.randomUUID().toString();
    private final MapChangeSource<Integer, Integer> source = new MapChangeSource<>("orders", 256);

    private LegioNode member(int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .seeds("127.0.0.1:" + seed)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(300))
                .probeTimeout(Duration.ofMillis(200))
                .suspicionTimeout(Duration.ofSeconds(2))
                .partitionCount(7)
                .backupCount(1)
                .build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > until) fail("Condition timed out");
            Thread.sleep(25);
        }
    }

    private static boolean joined(LegioNode node, int size) {
        return node.isReady() && node.members().size() == size;
    }

    private static boolean settled(LegioNode node) {
        return MemberContext.of(node).side().settled();
    }

    @Test
    void afterOwnerCrashExactlyOneStandbyRebuildsTheImageAndPreservesTheCursor() throws Exception {
        int[] ports = TestPorts.free(3);
        try (var a = member(ports[0], ports[0]);
                var b = member(ports[1], ports[0]);
                var c = member(ports[2], ports[0])) {
            await(() -> joined(a, 3) && joined(b, 3) && joined(c, 3));
            try (var first = source.autoCapture(a)) {
                first.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                try (var left = source.autoCapture(b);
                        var right = source.autoCapture(c)) {
                    await(() -> settled(a) && settled(b) && settled(c));
                    assertTrue(first.active());
                    assertFalse(left.active());
                    assertFalse(right.active());
                    assertThrows(IllegalStateException.class, () -> source.capture(b));
                    var data = b.<Integer, Integer>memberMap("orders");
                    int p = data.partitionOf(7);
                    var events = new ArrayList<Change<Integer, Integer>>();
                    data.put(7, 1);
                    await(() -> {
                        source.consume(a, "warehouse", p, 256, events::add);
                        return events.contains(new Change<>(p, UPSERT, 7, 1));
                    });
                    var offset = source.progress(a, "warehouse", p).next();
                    events.clear();

                    // No graceful departure, release of the token, or transfer of partitions.
                    a.node().crash();
                    await(() -> joined(b, 2) && joined(c, 2) && (left.active() ^ right.active()));
                    var successor = left.active() ? left : right;
                    successor.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                    await(() -> settled(b) && settled(c));
                    assertTrue(left.active() ^ right.active());
                    assertEquals(offset, source.progress(c, "warehouse", p).next());
                    await(() -> {
                        source.consume(c, "warehouse", p, 256, events::add);
                        return !events.isEmpty() && events.getLast().kind() == READY;
                    });
                    // The partitions still move after the crash: an entry, or the image, can be stated twice.
                    assertEquals(
                            List.of(
                                    new Change<>(p, RESET, null, null),
                                    new Change<>(p, UPSERT, 7, 1),
                                    new Change<>(p, READY, null, null)),
                            events.stream().distinct().toList());
                    events.clear();

                    data.put(7, 2);
                    data.remove(7);
                    await(() -> {
                        source.consume(b, "warehouse", p, 256, events::add);
                        return events.contains(new Change<>(p, DELETE, 7, null));
                    });
                    assertEquals(List.of(new Change<>(p, UPSERT, 7, 2), new Change<>(p, DELETE, 7, null)), events);
                }
            }
        }
    }

    /** A map partition that moves gives a RESET of its own, in the log as it goes on. */
    @Test
    void theLossOfOneCopyOfTheLogsKeepsEveryPosition() throws Exception {
        int[] ports = TestPorts.free(3);
        try (var a = member(ports[0], ports[0]);
                var b = member(ports[1], ports[0]);
                var c = member(ports[2], ports[0])) {
            await(() -> joined(a, 3) && joined(b, 3) && joined(c, 3));
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                var data = a.<Integer, Integer>memberMap("orders");
                int keys = 50;
                for (int k = 0; k < keys; k++) data.put(k, 1);
                var reader = source.subscriber(a, "warehouse");
                var events = new ArrayList<Change<Integer, Integer>>();
                await(() -> {
                    reader.poll(256, events::add);
                    return IntStream.range(0, keys)
                            .allMatch(k -> events.contains(new Change<>(data.partitionOf(k), UPSERT, k, 1)));
                });
                var before = positions(a);
                events.clear();

                c.node().crash();
                await(() -> joined(a, 2) && joined(b, 2));
                for (int k = 0; k < keys; k++) data.put(k, 2);
                await(() -> {
                    reader.poll(256, events::add);
                    return IntStream.range(0, keys)
                            .allMatch(k -> events.contains(new Change<>(data.partitionOf(k), UPSERT, k, 2)));
                });
                var after = positions(a);
                for (int p = 0; p < 7; p++) {
                    int partition = p;
                    long read = events.stream()
                            .filter(e -> e.partition() == partition)
                            .count();
                    assertEquals(after.get(p) - before.get(p), read);
                }
                assertFalse(capture.completion().toCompletableFuture().isDone());
            }
        }
    }

    private List<Long> positions(LegioNode node) {
        return IntStream.range(0, 7)
                .mapToObj(p -> source.progress(node, "warehouse", p).next())
                .toList();
    }

    @Test
    void aMinorityStopsPublishingAndRecoversAfterReplacementOfTheLostProcess() throws Exception {
        int[] ports = TestPorts.free(2);
        try (var a = member(ports[0], ports[0]);
                var b = member(ports[1], ports[0])) {
            await(() -> joined(a, 2) && joined(b, 2));
            try (var active = source.autoCapture(a)) {
                active.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                try (var waiting = source.autoCapture(b)) {
                    await(() -> settled(a) && settled(b));
                    assertFalse(waiting.active());
                    b.node().crash();
                    await(() -> joined(a, 1) && MemberContext.of(a).side().suspended() != null && !active.active());
                    var data = a.<Integer, Integer>memberMap("orders");
                    int p = data.partitionOf(7);
                    var events = new ArrayList<Change<Integer, Integer>>();
                    source.consume(a, "warehouse", p, 256, events::add);
                    events.clear();
                    data.put(7, 42);
                    try (var replacement = member(ports[1], ports[0])) {
                        await(() -> joined(a, 2) && joined(replacement, 2));
                        try (var other = source.autoCapture(replacement)) {
                            await(() -> settled(a) && settled(replacement) && active.active());
                            assertFalse(other.active());
                            await(() -> {
                                source.consume(a, "warehouse", p, 256, events::add);
                                return !events.isEmpty() && events.getLast().kind() == READY;
                            });
                            assertEquals(RESET, events.getFirst().kind());
                            assertTrue(events.contains(new Change<>(p, UPSERT, 7, 42)));
                        }
                    }
                }
            }
        }
    }

    @Test
    void standbyRespectsAManualRegistrationAndReleasesOnClose() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var node = member(port, port)) {
            await(node::isReady);
            MapChangeSource.Candidate standby;
            try (var manual = source.capture(node)) {
                manual.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                standby = source.autoCapture(node);
                await(() -> settled(node));
                assertFalse(standby.active());
            }
            try (standby) {
                standby.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertTrue(standby.active());
                assertThrows(IllegalStateException.class, () -> source.capture(node));
            }
            standby.completion().toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertFalse(standby.active());
            try (var manual = source.capture(node)) {
                manual.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
            }
        }
    }
}
