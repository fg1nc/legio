package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.StreamFixtures.CollectSink;
import io.fginc.legio.StreamFixtures.ListSource;
import io.fginc.legio.StreamFixtures.Timed;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.StreamAggregator;
import io.fginc.legio.stream.api.StreamEngine;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import io.fginc.legio.stream.api.WindowResult;
import io.fginc.legio.stream.api.Windows;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Stream jobs on three real nodes in this JVM. */
class StreamTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "stream-" + UUID.randomUUID();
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
        StreamFixtures.forget(sink + "-late");
    }

    @Test
    void aStatelessStreamWritesEveryElementAndFinishes() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(4, 500, 1, 64, false), WatermarkStrategy.<Long>none())
                .filter(n -> n % 2 == 0)
                .map(n -> n * 10)
                .to(new CollectSink<>(sink))
                .start("evens");

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        List<Long> expected = new ArrayList<>();
        for (long n = 0; n < 2000; n++) {
            if (n % 2 == 0) {
                expected.add(n * 10);
            }
        }
        // No checkpoints: a job deployed again reads its sources anew, so every element is written
        // at least once. Under heavy load a member of its subtasks can be considered gone,
        // which deploys the job again. The job's generation counts its deployments: exactly once
        // without another one, at least once with one, and nothing missing or unexpected either way.
        List<Long> written = sorted(StreamFixtures.committed(sink));
        if (generation(job) > 1) {
            assertEquals(
                    expected,
                    written.stream().distinct().toList(),
                    "deployed again: every element at least once, none unexpected");
        } else {
            assertEquals(expected, written, "never deployed again: every element exactly once");
        }
    }

    /** How many times the cluster deployed the job's subtasks; 1 for the first and only time. */
    private long generation(StreamJob job) {
        StreamEngine.JobInfo info =
                MemberContext.of(a).engine(StreamEngine.class).job(job.id());
        assertNotNull(info, "the cluster keeps a finished job a few minutes");
        return info.generation();
    }

    @Test
    void tumblingEventTimeWindowsCountEachKeyOncePerWindow() {
        // 3 splits of 300 numbers, one every 10 ms of event time: windows of 1 s hold 100 per split.
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(3, 300, 10, 32, false), WatermarkStrategy.<Long>eventTime(Duration.ZERO))
                .keyBy(n -> n % 2 == 0 ? "even" : "odd")
                .window(Windows.tumbling(Duration.ofSeconds(1)))
                .aggregate(StreamAggregator.count())
                .to(new CollectSink<>(sink))
                .start("counts", 2);

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        Map<String, Long> totals = new TreeMap<>();
        Map<Long, Long> perWindow = new TreeMap<>();
        for (Object o : StreamFixtures.committed(sink)) {
            WindowResult<?, ?> r = (WindowResult<?, ?>) o;
            totals.merge((String) r.key(), (Long) r.value(), Long::sum);
            perWindow.merge(r.start(), (Long) r.value(), Long::sum);
            assertEquals(1000, r.end() - r.start());
        }
        assertEquals(Map.of("even", 450L, "odd", 450L), totals);
        assertEquals(Map.of(0L, 300L, 1000L, 300L, 2000L, 300L), perWindow);
        assertEquals(6, StreamFixtures.committed(sink).size(), "one result per key and window");
    }

    @Test
    void lateElementsGoToTheirSinkOrAreCounted() {
        // One split: times 0..1990, then 3 elements back at time 100, far behind the watermark.
        List<Timed<Long>> part = new ArrayList<>();
        for (int k = 0; k < 200; k++) {
            part.add(new Timed<>((long) k, k * 10L));
        }
        for (int k = 0; k < 3; k++) {
            part.add(new Timed<>(1000L + k, 100L));
        }
        StreamJob job = Streams.on(a)
                .from(new ListSource<>(List.of(part), 10, false), WatermarkStrategy.<Long>eventTime(Duration.ZERO))
                .keyBy(n -> "k")
                .window(Windows.tumbling(Duration.ofMillis(500)))
                .lateTo(new CollectSink<>(sink + "-late"))
                .reduce(Long::sum)
                .to(new CollectSink<>(sink))
                .start("late");

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        assertEquals(List.of(1000L, 1001L, 1002L), sorted(StreamFixtures.committed(sink + "-late")));
        assertEquals(4, StreamFixtures.committed(sink).size());
        long late = List.of(a, b, c).stream()
                .mapToLong(n -> Streams.on(n).localStats().lateElements())
                .sum();
        assertEquals(3, late);
    }

    @Test
    void aKeyedProcessFunctionKeepsStatePerKey() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(1, 200, 1, 16, false), WatermarkStrategy.<Long>none())
                .keyBy(n -> n % 3)
                .process((Long key, Long n, KeyedProcessFunction.Context<Long, String> ctx) -> {
                    KeyedProcessFunction.ValueState<Long> sum = ctx.state("sum");
                    long total = (sum.value() == null ? 0 : sum.value()) + n;
                    sum.update(total);
                    if (n >= 197) {
                        ctx.emit(key + "=" + total);
                    }
                })
                .to(new CollectSink<>(sink))
                .start("sums");

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        Map<Long, Long> sums = new HashMap<>();
        for (long n = 0; n < 200; n++) {
            sums.merge(n % 3, n, Long::sum);
        }
        String last = StreamFixtures.committed(sink).stream()
                .map(Object::toString)
                .sorted()
                .collect(Collectors.joining(","));
        assertEquals("0=" + sums.get(0L) + ",1=" + sums.get(1L) + ",2=" + sums.get(2L), last);
    }

    @Test
    void aCancelledJobStopsOnEveryMember() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(3, 10, 1, 4, true), WatermarkStrategy.<Long>none())
                .to(new CollectSink<>(sink))
                .start("endless");
        await("running", () -> job.status() == StreamJob.Status.RUNNING);
        await(
                "subtasks",
                () -> List.of(a, b, c).stream()
                                .mapToInt(n -> Streams.on(n).localStats().subtasks())
                                .sum()
                        == 3);
        await("written", () -> StreamFixtures.committed(sink).size() == 30);
        assertTrue(Streams.on(b).jobs().contains(job));

        Streams.on(b).job(job.id()).cancel();

        assertEquals(StreamJob.Status.CANCELLED, job.awaitTermination(Duration.ofSeconds(10)));
        await(
                "no subtask",
                () -> List.of(a, b, c).stream()
                                .mapToInt(n -> Streams.on(n).localStats().subtasks())
                                .sum()
                        == 0);
    }

    @Test
    void aStreamGoesOnWhenTheMemberThatStartedItLeaves() {
        StreamJob job = Streams.on(b)
                .from(ListSource.numbers(3, 10, 1, 4, true), WatermarkStrategy.<Long>none())
                .to(new CollectSink<>(sink))
                .start("survivor");
        await("running", () -> job.status() == StreamJob.Status.RUNNING);

        b.node().crash();

        await("taken over and running again", () -> {
            StreamJob seen = Streams.on(a).job(job.id());
            return seen != null
                    && seen.status() == StreamJob.Status.RUNNING
                    && MemberContext.of(a)
                                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                    .job(job.id())
                                    .generation()
                            > 1;
        });
        // Without checkpoints, the restarted job reads its sources anew: every number at least once.
        await("rewritten", () -> new java.util.HashSet<>(StreamFixtures.committed(sink)).size() == 30);
        Streams.on(a).job(job.id()).cancel();
        assertEquals(StreamJob.Status.CANCELLED, Streams.on(a).job(job.id()).awaitTermination(Duration.ofSeconds(10)));
    }

    @Test
    void anIdleSplitDoesNotHoldTheWindowsBack() {
        List<Timed<Long>> busy = new ArrayList<>();
        for (int k = 0; k < 100; k++) {
            busy.add(new Timed<>((long) k, k * 10L));
        }
        StreamJob job = Streams.on(a)
                .from(
                        new ListSource<>(List.of(busy, List.of()), 10, true),
                        WatermarkStrategy.<Long>eventTime(Duration.ZERO).withIdleTimeout(Duration.ofMillis(300)))
                .keyBy(n -> "all")
                .window(Windows.tumbling(Duration.ofMillis(200)))
                .aggregate(StreamAggregator.count())
                .to(new CollectSink<>(sink))
                .start("idle");

        // Split 1 never emits: without the idle timeout no window would ever fire.
        await("windows fired", () -> StreamFixtures.committed(sink).size() >= 4);
        assertEquals(StreamJob.Status.RUNNING, job.status());
        for (Object o : StreamFixtures.committed(sink)) {
            assertEquals(20L, ((WindowResult<?, ?>) o).value());
        }
        job.cancel();
    }

    @Test
    void aSplitBusyLongerThanTheIdleTimeoutIsNotIdle() {
        // Split 0 stalls 500 ms after the last element of a poll, longer than the 300 ms idle timeout,
        // while split 1 runs ahead in event time. A split that emitted is not idle: none of split 0's
        // later elements may come behind the watermark.
        List<Timed<Long>> stalling = new ArrayList<>();
        for (int k = 0; k < 100; k++) {
            stalling.add(new Timed<>((long) k, k * 10L));
        }
        List<Timed<Long>> ahead = new ArrayList<>();
        for (int k = 0; k < 300; k++) {
            ahead.add(new Timed<>(1000L + k, k * 10L));
        }
        StreamJob job = Streams.on(a)
                .from(
                        new ListSource<>(List.of(stalling, ahead), 10, false).paced(1),
                        WatermarkStrategy.<Long>eventTime(Duration.ZERO).withIdleTimeout(Duration.ofMillis(300)))
                .map(StreamTest::stallAt59)
                .keyBy(n -> "all")
                .window(Windows.tumbling(Duration.ofMillis(200)))
                .aggregate(StreamAggregator.count())
                .to(new CollectSink<>(sink))
                .start("stalling", 2);

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        long late = List.of(a, b, c).stream()
                .mapToLong(n -> Streams.on(n).localStats().lateElements())
                .sum();
        assertEquals(0, late, "elements of the stalled split behind the watermark");
        long counted = StreamFixtures.committed(sink).stream()
                .mapToLong(o -> (Long) ((WindowResult<?, ?>) o).value())
                .sum();
        assertEquals(400, counted);
    }

    private static Long stallAt59(Long n) {
        if (n == 59) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return n;
    }

    @Test
    void aSlowSubtaskSlowsItsSourceDown() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(1, 400, 1, 4, false), WatermarkStrategy.<Long>none())
                .keyBy(n -> "one key")
                .process((String key, Long n, KeyedProcessFunction.Context<String, Long> ctx) -> {
                    Thread.sleep(5);
                    ctx.emit(n);
                })
                .to(new CollectSink<>(sink))
                .start("slow", 1);

        assertEquals(StreamJob.Status.FINISHED, job.awaitTermination(Duration.ofSeconds(30)));
        assertEquals(400, StreamFixtures.committed(sink).size());
        long waited = List.of(a, b, c).stream()
                .mapToLong(n -> Streams.on(n).localStats().backpressureMs())
                .sum();
        assertTrue(waited > 0, "the source waited for credit");
    }

    @Test
    void awaitCheckpointNeedsCheckpoints() {
        StreamJob job = Streams.on(a)
                .from(ListSource.numbers(1, 10, 1, 4, true), WatermarkStrategy.<Long>none())
                .to(new CollectSink<>(sink))
                .start("no-checkpoints");
        assertThrows(IllegalStateException.class, () -> job.awaitCheckpoint(1, Duration.ofMillis(100)));
        job.cancel();
    }

    @Test
    void streamMapsAreReserved() {
        assertThrows(IllegalArgumentException.class, () -> a.memberMap("__legio.service:stream/jobs"));
    }

    @Test
    void explainShowsTheOperators() {
        String plan = Streams.on(a)
                .from(ListSource.numbers(1, 1, 1, 1, false), WatermarkStrategy.<Long>eventTime(Duration.ofSeconds(1)))
                .map(n -> n + 1)
                .keyBy(n -> n % 2)
                .window(Windows.sliding(Duration.ofSeconds(10), Duration.ofSeconds(5)))
                .allowedLateness(Duration.ofSeconds(2))
                .reduce(Long::sum)
                .to(new CollectSink<>(sink))
                .explain();
        assertTrue(plan.contains("keyBy"), plan);
        assertTrue(plan.contains("sliding PT10S every PT5S on event time, lateness 2000 ms"), plan);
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
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
