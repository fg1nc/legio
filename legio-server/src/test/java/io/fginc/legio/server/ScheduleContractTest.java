package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Compute.Job;
import io.fginc.legio.api.Compute.Kind;
import io.fginc.legio.api.Compute.ScheduledRun;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Delayed and recurring tasks, the same way on a data member, a lite member and the client. The members share a
 * wall clock that only {@link #advance} moves: a due time never comes by itself. Losses and cuts are simulated in
 * legio-core.
 */
@Timeout(120)
class ScheduleContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-schedule-123456", READER = "reader-schedule-123456";
    private static final Task WHO = new Task("schedules", "example.MemberName");
    private static final Task FAILING = new Task("schedules", "example.FailingTask");
    private static final Task WAITING = new Task("schedules", "example.WaitingTask");
    private static final long SECOND = 1_000, MINUTE = 60 * SECOND, HOUR = 60 * MINUTE;

    /** 2027-01-01T00:00:00Z. */
    private static final AtomicLong NOW = new AtomicLong(1_798_761_600_000L);

    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    private record Manual() implements Clock {
        @Override
        public long millis() {
            return NOW.get();
        }

        @Override
        public long nanos() {
            return System.nanoTime();
        }
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean liteMember) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .liteMember(liteMember)
                .computeWorker(!liteMember)
                .service(new Capability("compute", 1))
                .clock(new Manual())
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        first = start(cluster, ports, 0, false);
        second = start(cluster, ports, 1, false);
        lite = start(cluster, ports, 2, true);
        await(() -> List.of(first, second, lite).stream()
                .allMatch(node -> node.members().size() == 3 && node.isReady()));
        for (Task task : List.of(WHO, FAILING, WAITING)) {
            String path = task.className().replace('.', '/') + ".class";
            try (var bytes = ScheduleContractTest.class.getResourceAsStream("/" + path)) {
                first.applications()
                        .deploy(task.application() + task.className(), Map.of(task.className(), bytes.readAllBytes()));
            }
        }
        var security = HttpSecurity.fromEnvironment(
                Map.of("LEGIO_HTTP_TOKEN", OPERATOR, "LEGIO_HTTP_CLIENTS", "reader:" + READER + ":read=cities"));
        firstApi = HttpApi.local(first, security, false);
        secondApi = HttpApi.local(second, security, false);
        client = Nuntius.connect(uri(firstApi), OPERATOR);
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), OPERATOR);
    }

    @AfterAll
    static void close() {
        for (AutoCloseable open : new AutoCloseable[] {failover, client, secondApi, firstApi, lite, second, first}) {
            try {
                if (open != null) open.close();
            } catch (Exception ignored) {
                // the others still have to be closed
            }
        }
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
    }

    private static Task deployed(Task task) {
        return new Task(task.application() + task.className(), task.className());
    }

    private static Compute compute(Mode mode) {
        return (switch (mode) {
                    case MEMBER -> first;
                    case LITE -> lite;
                    case CLIENT -> client;
                    case CLIENT_WITH_FAILOVER -> failover;
                })
                .compute();
    }

    private static void advance(long millis) {
        NOW.addAndGet(millis);
    }

    @FunctionalInterface
    interface Probe {
        boolean done() throws Exception;
    }

    private static void await(Probe probe) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!probe.done()) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    private static String id() {
        return "schedule-" + UUID.randomUUID();
    }

    /** The runs of {@code id} once none is due any more. */
    private static List<ScheduledRun> settled(Compute compute, String id) throws Exception {
        await(() -> {
            Job job = compute.job(id);
            return job.state().equals("WAITING") && job.dueMillis() > NOW.get();
        });
        return compute.runs(id);
    }

    /** The registration with its kind and its times, which {@code job(id)} leaves out. */
    private static Job listed(Compute compute, String id) throws Exception {
        return compute.jobs().stream()
                .filter(job -> job.id().equals(id))
                .findFirst()
                .orElseThrow();
    }

    private static List<Long> due(List<ScheduledRun> runs) {
        return runs.stream().map(ScheduledRun::dueMillis).toList();
    }

    /** Five fields and six, by the call that takes the expression and by the one that takes a {@link Schedule}. */
    @ParameterizedTest
    @CsvSource({
        "MEMBER, false", "MEMBER, true",
        "LITE, false", "LITE, true",
        "CLIENT, false", "CLIENT, true",
        "CLIENT_WITH_FAILOVER, false", "CLIENT_WITH_FAILOVER, true"
    })
    void aCronCatchesUpInOrder(Mode mode, boolean expressionOnly) throws Exception {
        var compute = compute(mode);
        for (var period :
                Map.of("*/5 * * * *", 5 * MINUTE, "*/20 * * * * *", 20 * SECOND).entrySet()) {
            String id = id(), cron = period.getKey();
            long length = period.getValue(), registered = NOW.get();
            if (expressionOnly) {
                assertTrue(compute.schedule(id, cron, deployed(WHO)));
                assertFalse(compute.schedule(id, cron, deployed(WHO)));
            } else assertTrue(compute.schedule(id, Schedule.cron(cron), deployed(WHO)));
            assertFalse(compute.schedule(id, Schedule.cron(cron), deployed(WHO)));
            assertFalse(compute.schedule(id, Schedule.fixedRate(Duration.ofSeconds(1)), deployed(WHO)));
            long next = (registered / length + 1) * length;
            Job waiting = listed(compute, id);
            assertEquals(compute.job(id).dueMillis(), waiting.dueMillis());
            assertEquals(Kind.CRON, waiting.kind());
            assertEquals(cron, waiting.cron());
            assertEquals(next, waiting.dueMillis());
            assertEquals(List.of(), compute.runs(id));
            // The members were stopped, or late, for four periods.
            advance(next - registered + 3 * length);
            List<ScheduledRun> runs = settled(compute, id);
            assertEquals(List.of(next, next + length, next + 2 * length, next + 3 * length), due(runs));
            assertEquals(
                    List.of(1L, 2L, 3L, 4L),
                    runs.stream().map(ScheduledRun::attempt).toList());
            for (ScheduledRun run : runs) {
                assertEquals(run.member(), run.result());
                assertEquals(NOW.get(), run.startedMillis());
                assertEquals(NOW.get(), run.endedMillis());
                assertNull(run.error());
                assertFalse(run.resultOmitted());
            }
            assertEquals(runs, second.compute().runs(id));
            assertTrue(compute.removeJob(id));
            assertNull(compute.job(id));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aFixedRateCatchesUpAndAFixedDelayStartsAgainFromTheEnd(Mode mode) throws Exception {
        var compute = compute(mode);
        String rate = id(), delay = id();
        long start = NOW.get();
        var minute = Duration.ofMinutes(1);
        assertTrue(compute.schedule(rate, Schedule.fixedRate(minute, minute), deployed(WHO)));
        assertTrue(compute.schedule(delay, Schedule.fixedDelay(minute, minute), deployed(WHO)));
        assertEquals("@rate PT1M PT1M", listed(compute, rate).cron());
        assertEquals(
                Schedule.fixedDelay(minute, minute),
                Schedule.parse(listed(compute, delay).cron()));
        advance(3 * MINUTE + 1);
        assertEquals(List.of(start + MINUTE, start + 2 * MINUTE, start + 3 * MINUTE), due(settled(compute, rate)));
        assertEquals(List.of(start + MINUTE), due(settled(compute, delay)));
        assertEquals(start + 4 * MINUTE, compute.job(rate).dueMillis());
        assertEquals(NOW.get() + MINUTE, compute.job(delay).dueMillis());
        assertTrue(compute.removeJob(rate));
        assertTrue(compute.removeJob(delay));
    }

    @ParameterizedTest
    @EnumSource
    void aDelayedTaskHasAStateAResultAndACancellation(Mode mode) throws Exception {
        var compute = compute(mode);
        String id = id(), cancelled = id();
        long due = NOW.get() + HOUR;
        for (String each : List.of(id, cancelled))
            assertTrue(compute.schedule(each, Schedule.after(Duration.ofHours(1)), deployed(WHO)));
        assertFalse(compute.submit(id, deployed(WHO)), "jobs and schedules share their names");
        Job waiting = listed(compute, id);
        assertEquals(List.of(Kind.JOB, "WAITING", due), List.of(waiting.kind(), waiting.state(), waiting.dueMillis()));
        assertTrue(compute.cancel(cancelled));
        advance(HOUR);
        await(() -> compute.job(id).state().equals("SUCCEEDED"));
        assertNotNull(compute.result(id).value());
        assertEquals("CANCELLED", compute.job(cancelled).state());
        assertEquals(0, compute.job(cancelled).attempts());
        assertTrue(compute.removeJob(id));
        assertTrue(compute.removeJob(cancelled));
    }

    @ParameterizedTest
    @EnumSource
    void aFailureIsRecordedAndTheScheduleGoesOn(Mode mode) throws Exception {
        var compute = compute(mode);
        String id = id();
        assertTrue(compute.schedule(id, Schedule.fixedRate(Duration.ofMinutes(1)), deployed(FAILING)));
        advance(2 * MINUTE);
        List<ScheduledRun> runs = settled(compute, id);
        assertEquals(3, runs.size());
        for (ScheduledRun run : runs) {
            assertTrue(run.error().contains("boom"), run::error);
            assertNull(run.result());
        }
        assertTrue(compute.job(id).error().contains("boom"));
        assertTrue(compute.removeJob(id));
    }

    @ParameterizedTest
    @EnumSource
    void aCancelledScheduleKeepsItsNameAndItsRuns(Mode mode) throws Exception {
        var compute = compute(mode);
        String id = id();
        first.map("signals").clear();
        assertTrue(compute.schedule(id, Schedule.fixedDelay(Duration.ofSeconds(1)), deployed(WAITING)));
        await(() -> "started".equals(first.map("signals").get("state")));
        assertEquals("RUNNING", compute.job(id).state());
        ScheduledRun current = compute.runs(id).getFirst();
        assertEquals(0, current.endedMillis());
        assertTrue(compute.cancel(id));
        assertTrue(compute.cancel(id));
        await(() -> "stopped".equals(first.map("signals").get("state")));
        advance(HOUR);
        assertEquals("CANCELLED", compute.job(id).state());
        List<ScheduledRun> runs = compute.runs(id);
        assertEquals(1, runs.size());
        assertEquals("Cancelled", runs.getFirst().error());
        assertFalse(compute.schedule(id, Schedule.after(Duration.ZERO), deployed(WHO)));
        assertTrue(compute.removeJob(id));
        assertFalse(compute.cancel(id));
    }

    @ParameterizedTest
    @EnumSource
    void aWrongScheduleIsRefused(Mode mode) throws Exception {
        var compute = compute(mode);
        String id = id(), job = id();
        assertTrue(compute.submit(job, deployed(WHO)));
        refused(mode, () -> compute.schedule(id, Schedule.cron("61 * * * *"), deployed(WHO)));
        refused(mode, () -> compute.runs(id));
        refused(mode, () -> compute.runs(job));
        assertNull(compute.job(id));
        assertTrue(compute.removeJob(job));
    }

    private static void refused(Mode mode, org.junit.jupiter.api.function.Executable call) {
        if (mode == Mode.MEMBER || mode == Mode.LITE) assertThrows(IllegalArgumentException.class, call);
        else assertEquals(400, assertThrows(HttpStatusException.class, call).statusCode());
    }

    @Test
    void aReaderNeitherSchedulesNorReadsRuns() throws Exception {
        String id = id();
        try (var reader = Nuntius.connect(uri(firstApi), READER)) {
            var compute = reader.compute();
            for (org.junit.jupiter.api.function.Executable call : List.<org.junit.jupiter.api.function.Executable>of(
                    () -> compute.schedule(id, Schedule.after(Duration.ZERO), deployed(WHO)), () -> compute.runs(id)))
                assertEquals(403, assertThrows(HttpStatusException.class, call).statusCode());
        }
        assertNull(first.compute().job(id));
    }
}
