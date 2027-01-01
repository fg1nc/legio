package io.fginc.legio.stream.api;

import static io.fginc.legio.stream.api.MapChangeSource.Kind.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.MapChangeSource.Change;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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

    /** Reads what the subscriber has not seen of a partition, up to the end of an image. */
    private static List<Change<Integer, Integer>> image(
            MapChangeSource<Integer, Integer> source, LegioNode node, String name, int p) throws InterruptedException {
        var events = new ArrayList<Change<Integer, Integer>>();
        await(() -> {
            source.consume(node, name, p, 10, events::add);
            return !events.isEmpty() && events.getLast().kind() == READY;
        });
        return events;
    }

    @Test
    void aLiveCaptureRepublishesAReadableImageWhenItsBoundaryOrItsLogIsLost() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var other = new MapChangeSource<Integer, Integer>("other", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            var images = a.<String, Object>memberMap("__legio.cdc.images");
            int p = data.partitionOf(1);
            var reset = new Change<Integer, Integer>(p, RESET, null, null);
            var ready = new Change<Integer, Integer>(p, READY, null, null);
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                data.put(1, 1);
                await(() -> source.progress(a, "live", p).end() == 3);
                assertEquals(3, source.consume(a, "live", p, 10, e -> {}));

                // The boundary is lost: the log goes on, for its subscribers and for new ones.
                images.remove(p + "/orders");
                data.clear();
                await(() -> images.containsKey(p + "/orders"));
                assertEquals(List.of(reset, ready), image(source, a, "live", p));
                assertEquals(List.of(reset, ready), image(source, a, "new", p));

                // Another collector's boundary won: the image goes where subscribers look for it.
                try (var elsewhere = other.capture(a)) {
                    elsewhere.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                }
                var foreign = images.get(p + "/other");
                images.put(p + "/orders", foreign);
                data.clear();
                await(() -> !foreign.equals(images.get(p + "/orders")));
                assertEquals(List.of(reset, ready), image(source, a, "newer", p));
                assertEquals(List.of(reset, ready), image(source, a, "live", p));

                // The records are lost: a cursor on them must not end up among the new ones.
                loseLogs(a);
                data.clear();
                await(() -> source.progress(a, "newer", p).end() >= 2);
                for (String name : List.of("newer", "live", "newest"))
                    assertEquals(List.of(reset, ready), image(source, a, name, p));
                assertFalse(capture.completion().toCompletableFuture().isDone());
            }
        }
    }

    /** Every copy of the records is lost. The boundaries and the cursors are not. */
    private static void loseLogs(LegioNode node) {
        MemberContext.of(node)
                .maps(new Capability("collections", 1))
                .dataMap("topics")
                .clear();
    }

    private static List<Integer> keys(LegioMap<Integer, Integer> data, int p, int count) {
        return IntStream.iterate(0, k -> k + 1)
                .filter(k -> data.partitionOf(k) == p)
                .limit(count)
                .boxed()
                .toList();
    }

    /** What a subscriber that only starts again on RESET holds of the partition. */
    private static Map<Integer, Integer> apply(
            Map<Integer, Integer> state, List<Change<Integer, Integer>> events, int p) {
        for (var event : events) {
            if (event.partition() != p) continue;
            switch (event.kind()) {
                case RESET -> state.clear();
                case UPSERT -> state.put(event.key(), event.value());
                case DELETE -> state.remove(event.key());
                case BEGIN, READY -> {}
            }
        }
        return state;
    }

    /** The three ways to read a partition, each after the first 5 records of its log. */
    private static final class Readers {
        final MapChangeSource<Integer, Integer> source;
        final LegioNode node;
        final int p;
        final MapChangeSource<Integer, Integer>.Subscriber grouped;
        final MapChangeSource.Partition split;
        final byte[] saved;
        final Map<Integer, Integer> before;

        Readers(MapChangeSource<Integer, Integer> source, LegioNode node, int p) throws Exception {
            this.source = source;
            this.node = node;
            this.p = p;
            await(() -> source.progress(node, "named", p).end() == 5);
            var events = new ArrayList<Change<Integer, Integer>>();
            assertEquals(5, source.consume(node, "named", p, 10, events::add));
            grouped = source.subscriber(node, "grouped");
            grouped.poll(10, e -> {});
            split = source.splits(new Context(node)).get(p);
            try (var reader = source.open(split, null, new Context(node))) {
                reader.poll(Duration.ZERO, new Output(new ArrayList<>()));
                saved = reader.position();
            }
            before = apply(new HashMap<>(), events, p);
        }

        /** What each of them receives from there. */
        List<List<Change<Integer, Integer>>> read() throws Exception {
            var named = new ArrayList<Change<Integer, Integer>>();
            assertTrue(source.progress(node, "named", p).available());
            source.consume(node, "named", p, 20, named::add);
            var together = new ArrayList<Change<Integer, Integer>>();
            grouped.poll(20, e -> {
                if (e.partition() == p) together.add(e);
            });
            var restored = new Output(new ArrayList<>());
            try (var reader = source.openFromSavepoint(split, saved, new Context(node))) {
                reader.poll(Duration.ZERO, restored);
            }
            return List.of(named, together, restored.values);
        }

        /** Each gets a RESET, then the map as it is, then nothing until the next change. */
        void assertRebuilt(LegioMap<Integer, Integer> data) throws Exception {
            var expected = new HashMap<Integer, Integer>();
            data.entrySet().forEach(e -> {
                if (data.partitionOf(e.getKey()) == p) expected.put(e.getKey(), e.getValue());
            });
            for (var events : read()) {
                assertFalse(events.isEmpty());
                assertEquals(RESET, events.getFirst().kind());
                assertEquals(1, events.stream().filter(e -> e.kind() == RESET).count());
                assertTrue(events.stream().anyMatch(e -> e.kind() == READY));
                assertEquals(expected, apply(new HashMap<>(before), events, p));
            }
            assertEquals(0, source.consume(node, "named", p, 20, e -> fail()));
        }
    }

    /** The log that starts again holds 3 records, plus {@code more}, against a position of 5. */
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 6})
    void aLogLostWithoutCaptureResetsItsReadersWhateverItsNewLength(int more) throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            var keys = keys(data, p, 9);
            Readers readers;
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int i = 0; i < 3; i++) data.put(keys.get(i), 1);
                readers = new Readers(source, a, p);
            }
            loseLogs(a);
            data.remove(keys.get(0));
            data.remove(keys.get(1));
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int i = 0; i < more; i++) data.put(keys.get(3 + i), 2);
                await(() -> source.progress(a, "named", p).end() == 3 + more);
                readers.assertRebuilt(data);
            }
        }
    }

    /** The log that starts again holds 4 records, one before the image, plus {@code more}. */
    @ParameterizedTest
    @CsvSource({"0, false", "1, false", "4, false", "0, true", "1, true", "4, true"})
    void aLogLostUnderItsCaptureResetsItsReadersWhateverItsNewLength(int more, boolean auto) throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            var keys = keys(data, p, 9);
            try (var capture = auto ? source.autoCapture(a) : source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                data.put(keys.get(0), 1);
                data.put(keys.get(1), 1);
                data.put(keys.get(1), 2);
                var readers = new Readers(source, a, p);
                loseLogs(a);
                data.remove(keys.get(0));
                await(() -> source.progress(a, "named", p).end() == 4);
                for (int i = 0; i < more; i++) data.put(keys.get(3 + i), 2);
                await(() -> source.progress(a, "named", p).end() == 4 + more);
                readers.assertRebuilt(data);
                assertFalse(capture.completion().toCompletableFuture().isDone());
            }
        }
    }

    /** A late copy of the log takes over: it lacks the last records, and those that follow replace them. */
    @Test
    void aLogBackToAnEarlierStateResetsTheReadersOfTheLostRecords() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            var keys = keys(data, p, 3);
            var topics = MemberContext.of(a).maps(new Capability("collections", 1));
            Readers readers;
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                byte[] log =
                        ("__legio.cdc." + source.splits(new Context(a)).get(p).log()).getBytes(StandardCharsets.UTF_8);
                data.put(keys.get(0), 1);
                await(() -> source.progress(a, "named", p).end() == 3);
                byte[] late = topics.readData("topics", log);
                data.put(keys.get(1), 1);
                data.put(keys.get(2), 1);
                readers = new Readers(source, a, p);
                assertTrue(topics.compareData("topics", log, topics.readData("topics", log), late));
            }
            data.remove(keys.get(0));
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(7, source.progress(a, "named", p).end());
                readers.assertRebuilt(data);
            }
        }
    }

    /** Two lives of the log of a partition, with the boundary of each: 5 records, then more. */
    private static final class Lives {
        final LegioMap<String, Object> images;
        final ServiceMaps topics;
        final String partition;
        final byte[] log;
        final byte[][] records = new byte[2][];
        final Object[] boundaries = new Object[2];

        Lives(MapChangeSource<Integer, Integer> source, LegioNode node, int p) throws Exception {
            images = node.memberMap("__legio.cdc.images");
            topics = MemberContext.of(node).maps(new Capability("collections", 1));
            partition = p + "/orders";
            log = ("__legio.cdc." + source.splits(new Context(node)).get(p).log()).getBytes(StandardCharsets.UTF_8);
        }

        void keep(int life) {
            records[life] = topics.readData("topics", log);
            boundaries[life] = images.get(partition);
        }

        void show(int life) {
            images.put(partition, boundaries[life]);
            assertTrue(topics.compareData("topics", log, topics.readData("topics", log), records[life]));
        }
    }

    /** The log is lost and grows past the readers after they looked up the boundary, and before they read. */
    @Test
    void aLogLostDuringAReadResetsItsReader() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = MemberContext.of(a).partitionCount() - 1;
            var keys = keys(data, p, 9);
            Readers readers;
            Lives lives;
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int i = 0; i < 3; i++) data.put(keys.get(i), 1);
                readers = new Readers(source, a, p);
                lives = new Lives(source, a, p);
                lives.keep(0);
            }
            loseLogs(a);
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int i = 3; i < 9; i++) data.put(keys.get(i), 2);
                await(() -> source.progress(a, "named", p).end() == 11);
                lives.keep(1);
            }

            // A subscriber busy with another partition.
            lives.show(0);
            var grouped = new ArrayList<Change<Integer, Integer>>();
            var shown = new boolean[1];
            readers.grouped.poll(20, e -> {
                if (!shown[0]) lives.show(1);
                shown[0] = true;
                if (e.partition() == p) grouped.add(e);
            });
            assertTrue(shown[0]);
            readers.grouped.poll(20, e -> {
                if (e.partition() == p) grouped.add(e);
            });
            assertEquals(RESET, grouped.getFirst().kind());
            assertEquals(11, grouped.size());

            // A stream that waits for the next record.
            lives.show(0);
            var out = new Output(new ArrayList<>());
            try (var reader = source.openFromSavepoint(readers.split, readers.saved, new Context(a))) {
                var waiting = Thread.ofVirtual().start(() -> {
                    try {
                        reader.poll(Duration.ofSeconds(30), out);
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                });
                Thread.sleep(200);
                assertTrue(waiting.isAlive());
                lives.show(1);
                waiting.join();
                if (out.values.isEmpty()) reader.poll(Duration.ZERO, out);
            }
            assertEquals(RESET, out.values.getFirst().kind());
            assertEquals(11, out.values.size());
        }
    }

    @Test
    void anotherCaptureOnTheSameLogAddsASingleResetAfterTheUnreadRecords() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var source = new MapChangeSource<Integer, Integer>("orders", 32);
            var data = a.<Integer, Integer>memberMap("orders");
            int p = data.partitionOf(1);
            var keys = keys(data, p, 2);
            Readers readers;
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                for (int i = 1; i <= 3; i++) data.put(keys.get(0), i);
                readers = new Readers(source, a, p);
                data.put(keys.get(1), 1);
                data.remove(keys.get(0));
                await(() -> source.progress(a, "named", p).end() == 7);
            }
            try (var capture = source.capture(a)) {
                capture.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(5, source.progress(a, "named", p).next());
                var expected = List.of(
                        new Change<>(p, UPSERT, keys.get(1), 1),
                        new Change<Integer, Integer>(p, DELETE, keys.get(0), null),
                        new Change<Integer, Integer>(p, RESET, null, null),
                        new Change<>(p, UPSERT, keys.get(1), 1),
                        new Change<Integer, Integer>(p, READY, null, null));
                for (var events : readers.read()) assertEquals(expected, events);
            }
        }
    }

    /** A value that a member can read but not send, while {@code refused} is set. */
    private static final class Fragile implements Serializable {
        static volatile boolean refused;

        private void writeObject(ObjectOutputStream out) throws IOException {
            if (refused) throw new IOException("refused");
            out.defaultWriteObject();
        }
    }

    @Test
    void aFailingCandidateWaitsLongerAndLongerBeforeAnotherImage() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var a = member(UUID.randomUUID().toString(), port, port)) {
            await(a::isReady);
            var data = a.<Integer, Fragile>memberMap("orders");
            data.put(1, new Fragile());
            int refusing = data.partitionOf(1);
            Fragile.refused = true;
            var source = new MapChangeSource<Integer, Fragile>("orders", 1024);
            try (var candidate = source.autoCapture(a)) {
                Thread.sleep(6000);
                // Tries at 0, 250 ms, 750 ms, 1.75 s, 3.75 s: about twenty without the pause.
                long images = source.progress(a, "reader", refusing).end();
                assertTrue(images >= 2 && images <= 6, images + " images");
                assertFalse(candidate.active());
                assertFalse(candidate.completion().toCompletableFuture().isDone());
                Fragile.refused = false;
                candidate.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertTrue(candidate.active());
            } finally {
                Fragile.refused = false;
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
                // An expired cursor goes to the new image by itself.
                assertEquals(events, image(source, a, "late", p));
            }
        }
    }
}
