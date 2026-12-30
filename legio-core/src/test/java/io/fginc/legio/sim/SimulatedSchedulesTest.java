package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterJobs.Kind;
import io.fginc.legio.ClusterJobs.ScheduledRun;
import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.Mandatum;
import io.fginc.legio.MemberContext;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Schedule;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Delayed and recurring tasks: due times, failures, departures, cuts. Over many seeds ({@link Seeds}). */
class SimulatedSchedulesTest {
    private static final Duration LIMIT = Duration.ofMinutes(5);
    private static final long MINUTE = 60_000;
    private static final String CALENDAR = "calendar", RATE = "rate", DELAY = "delay", ONCE = "once";
    private static final List<String> RECURRING = List.of(CALENDAR, RATE, DELAY);

    /** The four modes, one minute apart. */
    private static final Map<String, Schedule> MODES = Map.of(
            CALENDAR, Schedule.cron("* * * * *"),
            RATE, Schedule.fixedRate(Duration.ofMinutes(1), Duration.ofMinutes(1)),
            DELAY, Schedule.fixedDelay(Duration.ofMinutes(1), Duration.ofMinutes(1)),
            ONCE, Schedule.after(Duration.ofMinutes(1)));

    /** What the tasks tell their test, by seed: they run in this JVM. */
    private static final Map<Long, Trace> TRACES = new ConcurrentHashMap<>();

    private record Start(String id, long due, long at, String member) {}

    private static final class Trace {
        volatile Map<String, SimNode> nodes;
        final ConcurrentLinkedQueue<Start> starts = new ConcurrentLinkedQueue<>();
        final Map<String, AtomicInteger> working = new ConcurrentHashMap<>();
        /** Two runs of a registration at once. */
        final ConcurrentLinkedQueue<Start> overlaps = new ConcurrentLinkedQueue<>();

        List<Start> of(String id) {
            return starts.stream().filter(start -> start.id().equals(id)).toList();
        }

        List<Long> due(String id) {
            return of(id).stream().map(Start::due).toList();
        }

        /** No due time was run twice, by two schedulers or by one. */
        void assertOnce(String id) {
            assertEquals(new HashSet<>(due(id)).size(), due(id).size(), () -> "repeated " + of(id));
        }
    }

    // --- due times ----------------------------------------------------------------------------

    /** The first run lasts two and a half periods: the three recurring modes then differ. */
    @Test
    void aLongRunDelaysEachModeInItsOwnWay() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            for (String id : RECURRING)
                assertTrue(n[0].jobs()
                        .schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(run == 1 ? 150 : 1))));
            long registered = now(n[0]);
            sim.runFor(Duration.ofMinutes(9));
            for (String id : RECURRING) {
                List<ScheduledRun> runs = n[1].jobs().runs(id);
                assertTrue(runs.size() >= 4, () -> id + " " + runs);
                TRACES.get(sim.seed()).assertOnce(id);
                for (int i = 0; i < runs.size(); i++) {
                    ScheduledRun run = runs.get(i);
                    assertEquals(i + 1, run.attempt());
                    assertTrue(run.startedMillis() >= run.dueMillis());
                    if (run.endedMillis() > 0) assertEquals(i + 1, run.result());
                    if (i == 0) continue;
                    ScheduledRun before = runs.get(i - 1);
                    assertTrue(run.startedMillis() >= before.endedMillis(), () -> "overlap " + runs);
                    // A pause after the end, or the times fixed from the start, whatever the runs last.
                    long expected = id.equals(DELAY) ? before.endedMillis() : before.dueMillis();
                    assertEquals(expected + MINUTE, run.dueMillis(), () -> id + " " + runs);
                }
                // The second run of the calendar and of the rate were due during the first one.
                assertEquals(
                        !id.equals(DELAY), runs.get(1).dueMillis() < runs.get(0).endedMillis());
                // Three minutes later, they are on time again.
                assertTrue(runs.get(3).startedMillis() - runs.get(3).dueMillis() < 3_000, () -> id + " " + runs);
            }
            assertEquals(0, n[0].jobs().runs(CALENDAR).getFirst().dueMillis() % MINUTE);
            long first = n[0].jobs().runs(RATE).getFirst().dueMillis();
            assertTrue(Math.abs(first - registered - MINUTE) < 1_000);
            assertEquals(List.of(), List.copyOf(TRACES.get(sim.seed()).overlaps));
        });
    }

    @Test
    void aDelayedTaskRunsOnceWhenItIsDue() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            var jobs = n[0].jobs();
            Schedule when = Schedule.after(Duration.ofMinutes(10));
            assertTrue(jobs.schedule(ONCE, when, work(sim, ONCE, run -> Duration.ofSeconds(5))));
            assertFalse(jobs.schedule(ONCE, when, work(sim, ONCE, run -> Duration.ZERO)));
            long due = jobs.status(ONCE).dueMillis();
            assertEquals(State.WAITING, jobs.status(ONCE).state());
            assertTrue(jobs.executionId(ONCE).isPresent());
            assertThrows(IllegalStateException.class, () -> jobs.result(ONCE));
            sim.runFor(Duration.ofMillis(due - now(n[0]) - 1));
            assertEquals(List.of(), TRACES.get(sim.seed()).of(ONCE));
            sim.await("done", () -> n[2].jobs().status(ONCE).state() == State.SUCCEEDED, LIMIT);
            assertTrue(TRACES.get(sim.seed()).of(ONCE).getFirst().at() >= due);
            assertEquals(1, n[1].jobs().result(ONCE));
            sim.runFor(LIMIT);
            assertEquals(1, TRACES.get(sim.seed()).of(ONCE).size());
            assertFalse(jobs.cancel(ONCE));
            assertThrows(IllegalArgumentException.class, () -> jobs.runs(ONCE));
            assertTrue(jobs.remove(ONCE));
            assertNull(jobs.status(ONCE));
        });
    }

    @Test
    void theLastRunsAreKeptWithinLimits() {
        Seeds.runOne(1, setup -> setup, sim -> {
            SimNode[] n = start(sim, 2);
            var jobs = n[0].jobs();
            Schedule often = Schedule.fixedRate(Duration.ofSeconds(1));
            jobs.schedule("large", often, ctx -> "x".repeat(5_000));
            jobs.schedule("wordy", often, ctx -> {
                throw new IllegalStateException("x".repeat(5_000));
            });
            jobs.schedule("stubborn", often, ctx -> {
                ctx.legio().jobs().cancel("stubborn");
                return 1;
            });
            jobs.schedule("huge", Schedule.after(Duration.ZERO), ctx -> new byte[300 * 1024]);
            assertEquals(List.of(), jobs.runs("large"));
            sim.runFor(Duration.ofSeconds(30));
            for (String id : List.of("large", "wordy")) {
                List<Long> kept =
                        jobs.runs(id).stream().map(ScheduledRun::attempt).toList();
                assertEquals(10, kept.size());
                long last = jobs.status(id).attempts();
                assertEquals(LongStream.rangeClosed(last - 9, last).boxed().toList(), kept, "the last ones, in order");
            }
            ScheduledRun large = jobs.runs("large").getFirst();
            assertTrue(large.resultOmitted());
            assertNull(large.result());
            assertNull(large.error());
            ScheduledRun wordy = jobs.runs("wordy").getFirst();
            assertEquals(1_000, wordy.error().length());
            assertFalse(wordy.resultOmitted());
            assertEquals(State.CANCELLED, jobs.status("stubborn").state(), "a task can stop its schedule");
            assertEquals(1, jobs.runs("stubborn").size());
            assertEquals(State.FAILED, jobs.status("huge").state());
            assertTrue(jobs.status("huge").error().contains("256 KiB"));
        });
    }

    // --- failures of the task -----------------------------------------------------------------

    @Test
    void aFailedRunDoesNotStopTheSchedule() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            for (String id : RECURRING)
                n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> {
                    if (run % 2 == 1) throw new IllegalStateException("odd " + run);
                    return Duration.ofSeconds(1);
                }));
            sim.runFor(Duration.ofMinutes(6));
            for (String id : RECURRING) {
                List<ScheduledRun> runs = n[1].jobs().runs(id);
                assertTrue(runs.size() >= 4, () -> id + " " + runs);
                for (ScheduledRun run : runs) {
                    if (run.endedMillis() == 0) continue;
                    if (run.attempt() % 2 == 0) {
                        assertNull(run.error());
                        assertEquals((int) run.attempt(), run.result());
                    } else assertTrue(run.error().contains("odd " + run.attempt()), run::error);
                }
                TRACES.get(sim.seed()).assertOnce(id);
            }
        });
    }

    // --- interruptions ------------------------------------------------------------------------

    /** Every member freezes for five minutes, then the runs missed on the calendar and at a fixed rate follow. */
    @Test
    void missedDueTimesRunInOrder() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, sim.seed() % 2 == 0 ? 1 : 3);
            for (String id : RECURRING)
                n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(1)));
            Trace trace = TRACES.get(sim.seed());
            sim.await(
                    "running",
                    () -> RECURRING.stream().allMatch(id -> trace.of(id).size() >= 2),
                    LIMIT);
            sim.runFor(Duration.ofSeconds(5));
            for (SimNode node : n) node.pause();
            sim.runFor(Duration.ofMinutes(5));
            int before = trace.of(CALENDAR).size();
            for (SimNode node : n) node.resume();
            sim.runFor(Duration.ofMinutes(2));
            assertTrue(trace.of(CALENDAR).size() >= before + 6);
            for (String id : List.of(CALENDAR, RATE)) {
                List<Long> due = trace.due(id);
                for (int i = 1; i < due.size(); i++)
                    assertEquals(due.get(i - 1) + MINUTE, due.get(i), () -> id + " " + due);
            }
            // One run after the pause, not one per missed minute.
            assertTrue(trace.of(DELAY).size() <= 5, () -> "" + trace.of(DELAY));
            RECURRING.forEach(trace::assertOnce);
            assertEquals(List.of(), List.copyOf(trace.overlaps));
        });
    }

    // --- departure of the member in charge ----------------------------------------------------

    @Test
    void theOthersTakeOverFromACrashedMember() {
        departure(SimNode::crash);
    }

    @Test
    void theOthersTakeOverFromAMemberThatLeaves() {
        departure(SimNode::shutdown);
    }

    private static void departure(java.util.function.Consumer<SimNode> leave) {
        Seeds.check(sim -> {
            String id = mode(sim);
            SimNode[] n = start(sim, 4);
            Trace trace = TRACES.get(sim.seed());
            n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(20)));
            sim.await("running", () -> !trace.of(id).isEmpty(), LIMIT);
            sim.runFor(Duration.ofSeconds(3));
            SimNode owner = trace.nodes.get(trace.of(id).getFirst().member());
            leave.accept(owner);
            SimNode left = Stream.of(n).filter(x -> x != owner).findFirst().orElseThrow();
            sim.runFor(Duration.ofMinutes(4));
            List<Start> starts = trace.of(id);
            assertTrue(starts.stream()
                    .skip(1)
                    .noneMatch(run -> run.member().equals(owner.member().uuid())));
            if (id.equals(ONCE)) {
                // Its first run may have had side effects: this is the repetition the contract speaks of.
                assertEquals(2, starts.size());
                assertEquals(State.SUCCEEDED, left.jobs().status(id).state());
                assertEquals(2, left.jobs().result(id));
                return;
            }
            trace.assertOnce(id);
            List<ScheduledRun> runs = left.jobs().runs(id);
            assertTrue(runs.size() >= 3, () -> "" + runs);
            assertEquals(owner.member().uuid(), runs.getFirst().member());
            assertEquals("Runner lost after claim", runs.getFirst().error());
            assertTrue(runs.getFirst().endedMillis() > runs.getFirst().startedMillis());
            if (!id.equals(DELAY)) {
                for (int i = 1; i < runs.size(); i++)
                    assertEquals(
                            runs.get(i - 1).dueMillis() + MINUTE, runs.get(i).dueMillis(), () -> "" + runs);
            }
        });
    }

    // --- cancellation -------------------------------------------------------------------------

    @Test
    void cancellationStopsTheRunInProgressAndTheNextOnes() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            Trace trace = TRACES.get(sim.seed());
            for (String id : MODES.keySet()) {
                n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(30)));
                n[0].jobs().schedule("early-" + id, MODES.get(id), work(sim, "early-" + id, run -> Duration.ZERO));
                assertTrue(n[1].jobs().cancel("early-" + id));
            }
            sim.await(
                    "running",
                    () -> MODES.keySet().stream().allMatch(id -> !trace.of(id).isEmpty()),
                    LIMIT);
            for (String id : MODES.keySet()) {
                assertTrue(n[1].jobs().cancel(id));
                assertTrue(n[2].jobs().cancel(id), "again, after a lost answer");
            }
            sim.runFor(LIMIT);
            for (String id : MODES.keySet()) {
                assertEquals(1, trace.of(id).size());
                assertEquals(0, trace.of("early-" + id).size());
                assertEquals(State.CANCELLED, n[2].jobs().status(id).state());
                assertFalse(n[2].jobs().schedule(id, MODES.get(id), ctx -> 1), "the ID stays taken");
                if (id.equals(ONCE)) continue;
                assertEquals(List.of(), n[2].jobs().runs("early-" + id));
                ScheduledRun run = n[2].jobs().runs(id).getFirst();
                assertEquals("Cancelled", run.error());
                assertTrue(run.endedMillis() > 0);
                assertTrue(n[2].jobs().remove(id));
                assertTrue(n[2].jobs().schedule(id, MODES.get(id), ctx -> 1), "removal frees it");
            }
        });
    }

    /** The cancellation falls anywhere between the crash of the member in charge and the runs of its successor. */
    @Test
    void aCancellationDuringAResumeIsFinal() {
        Seeds.check(sim -> {
            String id = mode(sim);
            SimNode[] n = start(sim, 4);
            Trace trace = TRACES.get(sim.seed());
            Random random = new Random(sim.seed() * 31 + id.hashCode());
            n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(50)));
            sim.await("running", () -> !trace.of(id).isEmpty(), LIMIT);
            SimNode owner = trace.nodes.get(trace.of(id).getFirst().member());
            owner.crash();
            List<SimNode> left = new ArrayList<>(List.of(n));
            left.remove(owner);
            if (random.nextBoolean()) sim.await("resumed", () -> trace.of(id).size() == 2, LIMIT);
            else sim.runFor(Duration.ofMillis(random.nextInt(20_000)));
            assertTrue(left.get(random.nextInt(3)).jobs().cancel(id));
            int runs = trace.of(id).size();
            left.add(sim.start(owner.host())); // partitions move back
            trace.nodes = byUuid(left);
            sim.runFor(LIMIT);
            assertEquals(runs, trace.of(id).size(), () -> "ran after its cancellation " + trace.of(id));
            for (SimNode node : left)
                assertEquals(State.CANCELLED, node.jobs().status(id).state());
            if (!id.equals(ONCE)) {
                List<ScheduledRun> kept = left.getFirst().jobs().runs(id);
                assertEquals(runs, kept.size());
                assertTrue(kept.stream().allMatch(run -> run.error() != null && run.endedMillis() > 0));
            }
        });
    }

    /** Each side of the cut runs its own copy; the side that did not see the cancellation gives up when they meet. */
    @Test
    void aCancellationOnOneSideOfACutWins() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(3)), sim -> {
            String id = RECURRING.get((int) (sim.seed() % 3));
            SimNode[] n = start(sim, 4);
            Trace trace = TRACES.get(sim.seed());
            n[0].jobs().schedule(id, MODES.get(id), work(sim, id, run -> Duration.ofSeconds(1)));
            sim.await("running", () -> trace.of(id).size() == 1, LIMIT);
            sim.runFor(Duration.ofSeconds(5));
            sim.partition(List.of(n[0], n[1]), List.of(n[2], n[3]));
            sim.runFor(Duration.ofSeconds(30));
            assertTrue(n[0].jobs().cancel(id));
            sim.runFor(Duration.ofMinutes(3));
            assertEquals(State.WAITING, n[2].jobs().status(id).state());
            sim.heal();
            sim.awaitMembers(4, n);
            sim.await(
                    "cancelled",
                    () -> Stream.of(n).allMatch(node -> node.jobs().status(id).state() == State.CANCELLED),
                    LIMIT);
            int runs = trace.of(id).size();
            sim.runFor(LIMIT);
            assertEquals(runs, trace.of(id).size());
        });
    }

    // --- registrations of 0.9.0 ---------------------------------------------------------------

    @Test
    void aWaitingCronOf090FiresOnceAtEachDueTime() {
        upgraded("five", FIVE_WAITING, "0 * * * *", HOUR, 1, null);
        upgraded("six", SIX_WAITING, "30 0 * * * *", 30_000, 1, null);
    }

    /** The member that ran it is gone with the former version: its due time is consumed, the next one fires. */
    @Test
    void aRunningCronOf090GoesOnWithItsNextDueTime() {
        upgraded("five", FIVE_RUNNING, "0 * * * *", 2 * HOUR, 2, HOUR);
        upgraded("six", SIX_RUNNING, "30 0 * * * *", HOUR + 30_000, 2, 30_000L);
    }

    private static void upgraded(String id, String record, String cron, long first, long attempt, Long lost) {
        Seeds.runOne(1, setup -> setup, sim -> {
            SimNode[] n = start(sim, 3);
            byte[] bytes = Base64.getMimeDecoder().decode(record);
            var format = MemberContext.systemFormat();
            Object legacy = format.fromBytes(bytes);
            assertArrayEquals(bytes, format.toBytes(legacy), "a claim compares these bytes");
            MemberContext.of(n[0].memberApi())
                    .maps(ClusterExecutor.SERVICE)
                    .<String, Object>systemMap(ClusterExecutor.SERVICE.controlPrefix() + "jobs")
                    .put(id, legacy);
            // The application of the new version registers it again when it starts, and so does another one.
            assertFalse(n[1].jobs().schedule(id, cron, ctx -> null));
            assertFalse(n[2].jobs().schedule(id, Schedule.fixedRate(Duration.ofHours(1)), ctx -> null));
            assertEquals(Kind.CRON, n[1].jobs().registrations().getFirst().kind());
            assertEquals(cron, n[1].jobs().registrations().getFirst().cron());
            assertEquals(List.of(), n[1].jobs().runs(id));
            while (now(n[0]) < ORIGIN + 2 * HOUR + MINUTE) sim.runFor(Duration.ofMinutes(5));
            var expected = new java.util.TreeMap<Long, Integer>();
            for (long due = ORIGIN + first; due <= ORIGIN + 2 * HOUR + 30_000; due += HOUR) expected.put(due, 1);
            var ticks = new java.util.TreeMap<Long, Integer>();
            n[0].<Long, Integer>map("ticks").forEach(ticks::put);
            assertEquals(expected, ticks);
            List<ScheduledRun> runs = new ArrayList<>(n[2].jobs().runs(id));
            if (lost != null) {
                ScheduledRun former = runs.removeFirst();
                assertEquals(ORIGIN + lost, former.dueMillis());
                assertEquals(0, former.startedMillis(), "not recorded by 0.9.0");
                assertEquals("Runner lost after claim", former.error());
            }
            assertEquals(
                    List.copyOf(expected.keySet()),
                    runs.stream().map(ScheduledRun::dueMillis).toList());
            assertEquals(attempt, runs.getFirst().attempt());
            assertTrue(runs.stream()
                    .allMatch(run -> run.error() == null && run.result().equals(1)));
        });
    }

    // --- the scenario -------------------------------------------------------------------------

    @FunctionalInterface
    private interface Length extends Serializable {
        /** How long the {@code run}-th run of the seed lasts, from 1, or its failure. */
        Duration of(int run);
    }

    /** Notes each start, lasts {@code length} and returns its number. */
    private static Mandatum<Integer> work(Simulation sim, String id, Length length) {
        long seed = sim.seed();
        return ctx -> {
            Trace trace = TRACES.get(seed);
            SimNode here = trace.nodes.get(ctx.member().uuid());
            var start = new Start(
                    id,
                    here.jobs().status(id).dueMillis(),
                    now(here),
                    ctx.member().uuid());
            trace.starts.add(start);
            int run = trace.of(id).size();
            String place = id + "@" + ctx.member().uuid();
            AtomicInteger working = trace.working.computeIfAbsent(place, key -> new AtomicInteger());
            if (working.incrementAndGet() > 1) trace.overlaps.add(start);
            try {
                here.sleep(length.of(run));
                return run;
            } finally {
                working.decrementAndGet();
            }
        };
    }

    /** One of the four modes, a different one for each of four seeds in a row. */
    private static String mode(Simulation sim) {
        return List.of(CALENDAR, RATE, DELAY, ONCE).get((int) (sim.seed() % 4));
    }

    private static SimNode[] start(Simulation sim, int count) {
        SimNode[] n = Stream.generate(sim::start).limit(count).toArray(SimNode[]::new);
        sim.awaitMembers(count, n);
        if (count > 1) SimulatedClusterTest.awaitRedundancy(sim, n[0], Redundancy.SAFE);
        Trace trace = new Trace();
        trace.nodes = byUuid(List.of(n));
        TRACES.clear(); // a trace keeps its whole simulation reachable
        TRACES.put(sim.seed(), trace);
        return n;
    }

    private static long now(SimNode node) {
        return node.node().clock().millis();
    }

    private static Map<String, SimNode> byUuid(List<SimNode> nodes) {
        return nodes.stream().collect(Collectors.toMap(node -> node.member().uuid(), node -> node));
    }

    // Records written by Legio 0.9.0 with MemberContext.systemFormat(), on 2027-01-01 at 00:00 UTC. "five" is
    // scheduled with "0 * * * *", "six" with "30 0 * * * *"; the running ones belong to a member that is gone.

    private static final long ORIGIN = 1_798_761_600_000L;
    private static final long HOUR = 3_600_000;

    private static final String FIVE_WAITING = """
            KSFpby5mZ2luYy5sZWdpby5jb21wdXRlLkpvYnMkRW50cnkICmdlbmVyYXRpb24mASRmNWU4MzQ4ZC1iYjg0LTQyMzItODk5Ny04
            YzVlODE0MzljMDYEa2luZCYoH2lvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJEtpbmQEQ1JPTgR0YXNrjgEpIGlvLmZnaW5jLmxl
            Z2lvLmNvbXB1dGUuSm9icyRXb3JrAgdjdXJyZW50VQRTrO0ABXNyAB1pby5mZ2luYy5sZWdpby5zaW0uTGVnYWN5VGljawAAAAAA
            AAAAAgABTAACaWR0ABJMamF2YS9sYW5nL1N0cmluZzt4cHQABGZpdmUJcmVtYWluaW5nAh4ABGNyb24LAQkwICogKiAqICoGc3Rh
            dHVzngEpIWlvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJFN0YXR1cwcFc3RhdGUqKCBpby5mZ2luYy5sZWdpby5DbHVzdGVySm9i
            cyRTdGF0ZQdXQUlUSU5HBW93bmVyAQAIYXR0ZW1wdHMCAwAOY29tcGxldGVkU3RlcHMCAgAFc3RlcHMCAgIJZHVlTWlsbGlzBwOA
            ipbs2WgFZXJyb3IBAAdwcm9jZXNzAgMABnJlc3VsdAEACmRldGFjaG1lbnQBAA==
            """;

    private static final String FIVE_RUNNING = """
            KSFpby5mZ2luYy5sZWdpby5jb21wdXRlLkpvYnMkRW50cnkICmdlbmVyYXRpb24mASRmNWU4MzQ4ZC1iYjg0LTQyMzItODk5Ny04
            YzVlODE0MzljMDYEa2luZCYoH2lvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJEtpbmQEQ1JPTgR0YXNrjgEpIGlvLmZnaW5jLmxl
            Z2lvLmNvbXB1dGUuSm9icyRXb3JrAgdjdXJyZW50VQRTrO0ABXNyAB1pby5mZ2luYy5sZWdpby5zaW0uTGVnYWN5VGljawAAAAAA
            AAAAAgABTAACaWR0ABJMamF2YS9sYW5nL1N0cmluZzt4cHQABGZpdmUJcmVtYWluaW5nAh4ABGNyb24LAQkwICogKiAqICoGc3Rh
            dHVzwwEpIWlvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJFN0YXR1cwcFc3RhdGUqKCBpby5mZ2luYy5sZWdpby5DbHVzdGVySm9i
            cyRTdGF0ZQdSVU5OSU5HBW93bmVyJgEkNzFiYjU0ZDgtZDEwMS00NWI5LTgzNGQtMGJmZjkwMTUwMjgwCGF0dGVtcHRzAgMCDmNv
            bXBsZXRlZFN0ZXBzAgIABXN0ZXBzAgICCWR1ZU1pbGxpcwcDgIqW7NloBWVycm9yAQAHcHJvY2VzcwcDgNDe6NloBnJlc3VsdAEA
            CmRldGFjaG1lbnQBAA==
            """;

    private static final String SIX_WAITING = """
            KSFpby5mZ2luYy5sZWdpby5jb21wdXRlLkpvYnMkRW50cnkICmdlbmVyYXRpb24mASQ5ZDdhYmQ5OC05ZWM1LTRmOTAtYWQyNy02
            NDFmOWRkNjM0ZTIEa2luZCYoH2lvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJEtpbmQEQ1JPTgR0YXNrjQEpIGlvLmZnaW5jLmxl
            Z2lvLmNvbXB1dGUuSm9icyRXb3JrAgdjdXJyZW50VARSrO0ABXNyAB1pby5mZ2luYy5sZWdpby5zaW0uTGVnYWN5VGljawAAAAAA
            AAAAAgABTAACaWR0ABJMamF2YS9sYW5nL1N0cmluZzt4cHQAA3NpeAlyZW1haW5pbmcCHgAEY3Jvbg4BDDMwIDAgKiAqICogKgZz
            dGF0dXOeASkhaW8uZmdpbmMubGVnaW8uQ2x1c3RlckpvYnMkU3RhdHVzBwVzdGF0ZSooIGlvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJK
            b2JzJFN0YXRlB1dBSVRJTkcFb3duZXIBAAhhdHRlbXB0cwIDAA5jb21wbGV0ZWRTdGVwcwICAAVzdGVwcwICAglkdWVNaWxsaXMH
            A+Ck4ujZaAVlcnJvcgEAB3Byb2Nlc3MCAwAGcmVzdWx0AQAKZGV0YWNobWVudAEA
            """;

    private static final String SIX_RUNNING = """
            KSFpby5mZ2luYy5sZWdpby5jb21wdXRlLkpvYnMkRW50cnkICmdlbmVyYXRpb24mASQ5ZDdhYmQ5OC05ZWM1LTRmOTAtYWQyNy02
            NDFmOWRkNjM0ZTIEa2luZCYoH2lvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJKb2JzJEtpbmQEQ1JPTgR0YXNrjQEpIGlvLmZnaW5jLmxl
            Z2lvLmNvbXB1dGUuSm9icyRXb3JrAgdjdXJyZW50VARSrO0ABXNyAB1pby5mZ2luYy5sZWdpby5zaW0uTGVnYWN5VGljawAAAAAA
            AAAAAgABTAACaWR0ABJMamF2YS9sYW5nL1N0cmluZzt4cHQAA3NpeAlyZW1haW5pbmcCHgAEY3Jvbg4BDDMwIDAgKiAqICogKgZz
            dGF0dXPDASkhaW8uZmdpbmMubGVnaW8uQ2x1c3RlckpvYnMkU3RhdHVzBwVzdGF0ZSooIGlvLmZnaW5jLmxlZ2lvLkNsdXN0ZXJK
            b2JzJFN0YXRlB1JVTk5JTkcFb3duZXImASQ3MWJiNTRkOC1kMTAxLTQ1YjktODM0ZC0wYmZmOTAxNTAyODAIYXR0ZW1wdHMCAwIO
            Y29tcGxldGVkU3RlcHMCAgAFc3RlcHMCAgIJZHVlTWlsbGlzBwPgpOLo2WgFZXJyb3IBAAdwcm9jZXNzBwOA0N7o2WgGcmVzdWx0
            AQAKZGV0YWNobWVudAEA
            """;
}
