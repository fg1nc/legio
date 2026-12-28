package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.StreamFixtures.ListSource;
import io.fginc.legio.stream.CheckpointService;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Stream jobs with checkpoints on three real nodes in this JVM. */
class StreamCheckpointTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "stream-cp-" + UUID.randomUUID();
    private final String sink = "sink-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory().targets(Streams.SERVICE).size() == 3));
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
        StreamFixtures.forget(sink);
    }

    @Test
    void checkpointsCompleteAndTheirStatesGoWithTheJob() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(3, 200, 1, 4, true), WatermarkStrategy.<Long>none())
                .keyBy(n -> n % 5)
                .process((Long key, Long n, KeyedProcessFunction.Context<Long, Long> ctx) -> ctx.emit(n))
                .to(new CollectSink<>(sink))
                .start("checkpointed");
        assertTrue(job.awaitCheckpoint(3, Duration.ofSeconds(30)), "checkpoint 3");
        assertTrue(Streams.on(b).job(job.id()).awaitCheckpoint(3, Duration.ofSeconds(1)), "seen from another member");
        await("every number committed", () -> StreamFixtures.committed(sink).size() >= 600);
        assertEquals(numbers(600), sorted(StreamFixtures.committed(sink)));

        job.cancel();
        await(
                "checkpoints dropped",
                () -> a.node().maps().size(CheckpointService.JOBS) == 0
                        && a.node().maps().size(CheckpointService.STATES) == 0);
    }

    @Test
    void aMemberDyingMidStreamLeavesEveryElementWrittenOnce() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(4, 3000, 1, 2, true), WatermarkStrategy.<Long>none())
                .map(n -> n)
                .keyBy(n -> n % 7)
                .process((Long key, Long n, KeyedProcessFunction.Context<Long, Long> ctx) -> ctx.emit(n))
                .to(new CollectSink<>(sink))
                .start("survives", 3);
        assertTrue(job.awaitCheckpoint(2, Duration.ofSeconds(30)), "checkpoint 2");

        c.node().crash();
        await(
                "the job restarted",
                () -> MemberContext.of(a)
                                .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                .job(job.id())
                                .generation()
                        > 1);

        await("every number committed", () -> StreamFixtures.committed(sink).size() >= 12_000);
        sleep(Duration.ofSeconds(1));
        List<Long> committed = sorted(StreamFixtures.committed(sink));
        Map<Long, Integer> repeated = new HashMap<>();
        for (int i = 1; i < committed.size(); i++) {
            if (committed.get(i).equals(committed.get(i - 1))) {
                repeated.merge(committed.get(i), 1, Integer::sum);
            }
        }
        assertTrue(repeated.isEmpty(), "written more than once: " + repeated.keySet());
        assertEquals(numbers(12_000), committed);
    }

    @Test
    void aSplitThatEndsEarlyHoldsNoCheckpointBack() {
        List<List<StreamFixtures.Timed<Long>>> splits = new ArrayList<>();
        long next = 0;
        for (int size : new int[] {20, 20_000, 20_000}) {
            List<StreamFixtures.Timed<Long>> part = new ArrayList<>();
            for (int k = 0; k < size; k++) {
                part.add(new StreamFixtures.Timed<>(next++, k));
            }
            splits.add(part);
        }
        // The long splits wait before their last element until checkpoint 4, however fast the machine:
        // otherwise the job could finish first, and then no checkpoint would ever come.
        String gate = "early-end-" + UUID.randomUUID();
        StreamJob job = Streams.on(a)
                .from(new ListSource<>(splits, 1, false).holding(gate, Set.of(1, 2)), WatermarkStrategy.<Long>none())
                .keyBy(n -> n % 3)
                .process((Long key, Long n, KeyedProcessFunction.Context<Long, Long> ctx) -> ctx.emit(n))
                .to(new CollectSink<>(sink))
                .start("bounded", 3);
        try {
            assertTrue(job.awaitCheckpoint(4, Duration.ofSeconds(30)), "checkpoints after a split ended");
        } finally {
            StreamFixtures.release(gate);
        }
        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(60)));
        assertEquals(numbers(40_020), sorted(StreamFixtures.committed(sink)));
    }

    @Test
    void checkpointMapsAreReserved() {
        assertThrows(IllegalArgumentException.class, () -> a.memberMap(CheckpointService.JOBS));
        assertThrows(IllegalArgumentException.class, () -> a.memberMap(CheckpointService.STATES));
    }

    @Test
    void checkpointsAreSetByEnvironment() {
        LegioConfig none = LegioConfig.builder().build();
        assertEquals(Duration.ZERO, none.options().get(StreamOptions.CHECKPOINT_INTERVAL));
        LegioConfig set = LegioConfig.builder()
                .environment(Map.of(
                        "LEGIO_STREAM_CHECKPOINT_INTERVAL_MS", "250", "LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS", "9000"))
                .build();
        assertEquals(Duration.ofMillis(250), set.options().get(StreamOptions.CHECKPOINT_INTERVAL));
        assertEquals(Duration.ofSeconds(9), set.options().get(StreamOptions.CHECKPOINT_TIMEOUT));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ZERO));
        assertFalse(none.options().get(StreamOptions.CHECKPOINT_TIMEOUT).isZero());
    }

    private static List<Long> numbers(int count) {
        List<Long> all = new ArrayList<>();
        for (long n = 0; n < count; n++) {
            all.add(n);
        }
        return all;
    }

    private static List<Long> sorted(List<Object> elements) {
        return elements.stream().map(o -> (Long) o).sorted().toList();
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(Streams.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10))
                .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(200));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(Duration.ofMillis(20));
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
