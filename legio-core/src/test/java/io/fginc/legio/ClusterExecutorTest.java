package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.compute.ComputeAccess;
import io.fginc.legio.compute.protocol.SubmissionQueue;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.internal.partition.PartitionTable;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The cluster executor on real nodes in this JVM. Tasks report to the static registries below:
 * every node runs in the same JVM, so a task sees them wherever it runs. Each test uses its own
 * run id as key.
 */
class ClusterExecutorTest {

    /** Executing member uuids, in order, per run id. */
    private static final Map<String, List<String>> EXECUTIONS = new ConcurrentHashMap<>();
    /** Run ids whose task was interrupted. */
    private static final Set<String> INTERRUPTED = ConcurrentHashMap.newKeySet();
    /** Partitions of the watched member computed so far, per run id. */
    private static final Map<String, AtomicInteger> PROGRESS = new ConcurrentHashMap<>();
    /** Keys whose partition the watched member is primary for, per run id. */
    private static final Map<String, Set<Integer>> WATCHED_KEYS = new ConcurrentHashMap<>();

    /** What holds the tasks of a run back, per run id. */
    private static final Map<String, CountDownLatch> GATES = new ConcurrentHashMap<>();

    private static final Map<String, CompletableFuture<Void>> PAUSES = new ConcurrentHashMap<>();

    private static final Map<String, AtomicInteger> RUNNING = new ConcurrentHashMap<>();
    private static final Map<String, AtomicInteger> MAX_RUNNING = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "compute-" + UUID.randomUUID();
    private final String run = UUID.randomUUID().toString();

    record Where(String member, String value, boolean virtualThread) implements Serializable {}

    record Stats(long count, long sum) implements Serializable {
        Stats plus(Stats other) {
            return new Stats(count + other.count, sum + other.sum);
        }
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void observesConcurrentExecutionsOnTheirActualWorkerWithoutLeakingValues() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        String previous = System.setProperty("legio.compute.profile", "true");
        LegioNode b;
        try {
            b = start(baseConfig(ports[1]).taskConcurrency(2), ports);
        } finally {
            if (previous == null) System.clearProperty("legio.compute.profile");
            else System.setProperty("legio.compute.profile", previous);
        }
        LegioNode lite = start(baseConfig(ports[2]).liteMember(true), ports);
        awaitMembers(3, a, b, lite);
        ClusterExecutor executor = lite.executor();
        var broadcast = executor.broadcast(ctx -> new byte[65536]);
        for (var future : broadcast.values()) assertEquals(65536, future.get(10, TimeUnit.SECONDS).length);
        var virtual =
                executor.activity(a.localMember()).get(5, TimeUnit.SECONDS).getFirst();
        var measured =
                executor.activity(b.localMember()).get(5, TimeUnit.SECONDS).getFirst();
        assertEquals(virtual.job(), measured.job());
        assertEquals("BROADCAST", measured.kind());
        assertNotEquals(virtual.task(), measured.task());
        assertEquals(-1, virtual.cpuNanos());
        assertEquals(-1, virtual.allocatedBytes());
        assertTrue(measured.cpuNanos() >= 0);
        assertTrue(measured.allocatedBytes() >= 65536);
        assertTrue(measured.resultBytes() >= 65536);
        assertEquals(lite.localMember().uuid(), measured.caller());
        assertEquals(
                "BROADCAST",
                executor.activity(lite.localMember()).join().getFirst().kind());

        var slow = executor.submitToMember(b.localMember(), ctx -> {
            Thread.sleep(30_000);
            return "private result";
        });
        try {
            await(
                    "running worker",
                    () -> executor.activity(b.localMember()).join().stream()
                            .anyMatch(t -> t.state().equals("RUNNING")));
            var failure = executor.submitToMember(b.localMember(), ctx -> {
                throw new IllegalStateException("private message");
            });
            assertThrows(ExecutionException.class, () -> failure.get(10, TimeUnit.SECONDS));
            var tasks = executor.activity(b.localMember()).get(5, TimeUnit.SECONDS);
            var failed = tasks.stream()
                    .filter(t -> t.state().equals("FAILED"))
                    .findFirst()
                    .orElseThrow();
            var active = tasks.stream()
                    .filter(t -> t.state().equals("RUNNING"))
                    .findFirst()
                    .orElseThrow();
            assertNotEquals(failed.job(), active.job());
            assertEquals(IllegalStateException.class.getName(), failed.error());
            assertFalse(tasks.toString().contains("private"));
            assertEquals(-1, failed.resultBytes());
        } finally {
            slow.cancel(true);
        }
        await(
                "cancelled task",
                () -> executor.activity(b.localMember()).join().stream()
                        .anyMatch(t -> t.state().equals("CANCELLED")));
        assertThrows(
                ExecutionException.class,
                () -> executor.activity(new Member("unknown", "127.0.0.1", ports[1], false))
                        .get());
    }

    @Test
    void tasksRunOnTheChosenMemberTheKeyOwnerOrEveryMember() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        ClusterExecutor executor = a.executor();

        Where onB = executor.submitToMember(
                        b.localMember(),
                        ctx -> new Where(
                                ctx.member().uuid(),
                                null,
                                Thread.currentThread().isVirtual()))
                .get(10, TimeUnit.SECONDS);
        assertEquals(b.localMember().uuid(), onB.member());
        assertTrue(onB.virtualThread(), "tasks run on virtual threads");

        Set<Member> spread = new HashSet<>();
        for (int i = 0; i < 6; i++) {
            spread.add(executor.submit(TaskContext::member).get(10, TimeUnit.SECONDS));
        }
        assertEquals(Set.of(a.localMember(), b.localMember(), c.localMember()), spread);

        Map<Member, CompletableFuture<Member>> everywhere = executor.broadcast(TaskContext::member);
        assertEquals(Set.of(a.localMember(), b.localMember(), c.localMember()), everywhere.keySet());
        for (Map.Entry<Member, CompletableFuture<Member>> e : everywhere.entrySet()) {
            assertEquals(e.getKey(), e.getValue().get(10, TimeUnit.SECONDS));
        }

        Map<String, String> m = a.memberMap("m");
        PartitionTable table = a.node().partitions().table();
        for (int i = 0; i < 60; i++) {
            String key = "k" + i;
            m.put(key, "v" + i);
            Where where = executor.submitToKeyOwner(
                            "m",
                            key,
                            ctx -> new Where(
                                    ctx.member().uuid(),
                                    ctx.<String, String>map("m").get(key),
                                    true))
                    .get(10, TimeUnit.SECONDS);
            Member primary = table.primary(
                    a.node().partitions().partitionOf(a.node().serializer().toBytes(key)));
            assertEquals(primary.uuid(), where.member(), "owner of " + key);
            assertEquals("v" + i, where.value());
        }
        assertNull(executor.submit(ctx -> null).get(10, TimeUnit.SECONDS));
    }

    @Test
    void aggregateSumsTenThousandEntriesWhereTheyLive() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        fill(a.memberMap("numbers"), 10_000);

        String id = run;
        PartitionMapper<Integer, Integer, Stats> stats = entries -> {
            EXECUTIONS.computeIfAbsent(id, k -> new CopyOnWriteArrayList<>()).add("x");
            return entries.map(e -> new Stats(1, e.getValue())).reduce(new Stats(0, 0), Stats::plus);
        };
        Stats total = b.executor().aggregate("numbers", stats, Stats::plus).get(30, TimeUnit.SECONDS);
        assertEquals(new Stats(10_000, 49_995_000L), total);
        assertEquals(a.node().partitions().partitionCount(), EXECUTIONS.get(id).size(), "one call per partition");

        assertEquals(
                new Stats(0, 0),
                a.executor().aggregate("empty", stats, Stats::plus).get(30, TimeUnit.SECONDS));
        PartitionMapper<Integer, Integer, Long> nothing = entries -> null;
        assertNull(a.executor().aggregate("numbers", nothing, Long::sum).get(30, TimeUnit.SECONDS));
    }

    @Test
    void detachedReductionPublishesInPartitionOrderAndNeverPublishesAFailure() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(baseConfig(ports[0]).taskConcurrency(1), ports);
        LegioNode client = start(baseConfig(ports[1]).liteMember(true), ports);
        awaitMembers(2, a, client);
        var map = a.<Integer, String>memberMap("letters");
        var expected = new TreeMap<Integer, String>();
        for (int k = 0; expected.size() < 12; k++) {
            String letter = Character.toString('a' + expected.size());
            if (expected.putIfAbsent(map.partitionOf(k), letter) == null) map.put(k, letter);
        }

        List<String> published = new CopyOnWriteArrayList<>();
        ComputeAccess.storeResultsWith(a.jobs(), new ComputeAccess.Results() {
            @Override
            public byte[] publish(String id, String generation, byte[] result) {
                published.add(id);
                return result;
            }

            @Override
            public byte[] read(String id, String generation, byte[] kept) {
                return kept;
            }
        });
        String reader = a.localMember().uuid();
        PartitionMapper<Integer, String, String> letter =
                entries -> entries.map(Map.Entry::getValue).findFirst().orElse(null);
        var joined = Mandatum.aggregate("letters", letter, String::concat);
        var empty = Mandatum.aggregate("empty", letter, String::concat);
        var broken = Mandatum.aggregate("letters", letter, (x, y) -> {
            throw new IllegalStateException("broken reducer");
        });
        client.jobs().submitDetached("ordered", JobDefinition.of(joined).readableBy(reader));
        client.jobs().submitDetached("empty", JobDefinition.of(empty).readableBy(reader));
        client.jobs().submitDetached("broken", JobDefinition.of(broken).readableBy(reader));

        await("published", () -> a.jobs().status("ordered").state().terminal());
        assertEquals(
                ClusterJobs.State.SUCCEEDED,
                a.jobs().status("ordered").state(),
                a.jobs().status("ordered").error());
        await("empty", () -> a.jobs().status("empty").state() == ClusterJobs.State.SUCCEEDED);
        await("failed", () -> a.jobs().status("broken").state() == ClusterJobs.State.FAILED);
        assertEquals(String.join("", expected.values()), a.jobs().result("ordered"));
        assertNull(a.jobs().result("empty"));
        assertTrue(a.jobs().status("broken").error().contains("broken reducer"));
        assertThrows(LegioException.class, () -> a.jobs().result("broken"));
        assertEquals(2, published.size());
        assertEquals(Set.of("ordered", "empty"), Set.copyOf(published));
    }

    @Test
    void onlyADetachedReducerMustTravel() throws Exception {
        LegioNode a = start(TestPorts.free(1)[0]);
        PartitionMapper<String, Long, Long> count = entries -> entries.count();
        Object local = new Object();
        Mandatum.Reducer<Long> reducer = (x, y) -> {
            local.hashCode();
            return x + y;
        };
        assertEquals(0L, a.executor().aggregate("empty", count, reducer).get(10, TimeUnit.SECONDS));
        var definition = JobDefinition.of(Mandatum.aggregate("empty", count, reducer));
        var refusal = assertThrows(LegioException.class, () -> a.jobs().submitDetached(run, definition));
        assertTrue(refusal.getMessage().contains("Serializable"));
        assertNull(a.jobs().status(run));
    }

    @Test
    void cancellingAnAggregationStopsTheMapperAndReturnsTheOnlySlot() throws Exception {
        LegioNode a = start(baseConfig(TestPorts.free(1)[0]).taskConcurrency(1));
        String id = run;
        PartitionMapper<Integer, Integer, Long> blocked = entries -> {
            PROGRESS.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException stopped) {
                INTERRUPTED.add(id);
                throw stopped;
            }
            return entries.count();
        };
        var task = a.executor().submit(Mandatum.aggregate("numbers", blocked, Long::sum));
        await("local mapper running", () -> progress(id) > 0 || task.isDone());
        if (task.isDone()) fail("Premature completion: " + task.join());
        assertTrue(task.cancel(true));
        await("mapper stopped", () -> INTERRUPTED.contains(id));
        assertEquals(42, a.executor().submit(ctx -> 42).get(5, TimeUnit.SECONDS));
    }

    @Test
    void aTaskThatWaitsForASubTaskOfASubmissionQueueGivesItsOnlySlotBack() throws Exception {
        LegioNode a = start(baseConfig(TestPorts.free(1)[0]).taskConcurrency(1));
        awaitMembers(1, a);
        int value = a.executor()
                .submit(task -> {
                    try (var queue = new SubmissionQueue(task.legio().executor(), 10, 10, Duration.ofSeconds(1))) {
                        return queue.submit(sub -> 42, 0, Duration.ZERO).get(15, TimeUnit.SECONDS);
                    }
                })
                .get(30, TimeUnit.SECONDS);
        assertEquals(42, value);
    }

    @Test
    void plainCallsShareOneTurnAgainstAJobQueuedBeforeThem() throws Exception {
        LegioNode a = start(baseConfig(TestPorts.free(1)[0]).taskConcurrency(1));
        awaitMembers(1, a);
        var compute = MemberContext.of(a).engine(Compute.class);
        String id = run;
        GATES.put(id, new CountDownLatch(1));
        var first = a.executor().submit(ctx -> {
            PROGRESS.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
            return GATES.get(id).await(30, TimeUnit.SECONDS);
        });
        await("the only slot is taken", () -> progress(id) > 0);

        var tasks = new ArrayList<CompletableFuture<?>>();
        var context = new Compute.Context("job-" + id, "DATASET", 0, 1);
        for (int i = 0; i < 3; i++) tasks.add(compute.submit(a.localMember(), traced(id, "job"), context));
        await("the job waits", () -> ComputeAccess.waitingTasks(compute) == 3);
        for (int i = 0; i < 20; i++) tasks.add(a.executor().submit(ctx -> trace(id, "call")));
        await("the calls wait", () -> ComputeAccess.waitingTasks(compute) == 23);
        GATES.get(id).countDown();

        assertTrue(first.get(30, TimeUnit.SECONDS));
        for (var task : tasks) task.get(30, TimeUnit.SECONDS);
        assertEquals(
                List.of("job", "call", "job", "call", "job", "call", "call"),
                EXECUTIONS.get(id).subList(0, 7));
    }

    @Test
    void resumedTasksTakeTheTurnOfTheirOwnJob() throws Exception {
        LegioNode a = start(baseConfig(TestPorts.free(1)[0]).taskConcurrency(1));
        awaitMembers(1, a);
        var compute = MemberContext.of(a).engine(Compute.class);
        String id = run;
        var pause = new CompletableFuture<Void>();
        PAUSES.put(id, pause);
        GATES.put(id, new CountDownLatch(1));
        var tasks = new ArrayList<CompletableFuture<?>>();
        for (String job : List.of("first", "second", "third")) {
            MemberContext.BinaryTask task = member -> {
                PROGRESS.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
                MemberContext.of(member).engine(Compute.class).await(PAUSES.get(id));
                trace(id, job);
                return new byte[0];
            };
            var context = new Compute.Context(job + id, "BATCH", -1, 1);
            tasks.add(compute.submit(a.localMember(), MemberContext.encodeTask(task), context));
        }
        await("three tasks gave their slot back", () -> progress(id) == 3);
        tasks.add(a.executor().submit(ctx -> {
            PROGRESS.get(id).incrementAndGet();
            return GATES.get(id).await(30, TimeUnit.SECONDS);
        }));
        await("the only slot is taken", () -> progress(id) == 4);
        for (int i = 0; i < 20; i++) tasks.add(a.executor().submit(ctx -> trace(id, "call")));
        await("the calls wait", () -> ComputeAccess.waitingTasks(compute) == 20);
        pause.complete(null);
        // Each resumed task asks for its slot on its own thread.
        await("everything waits", () -> ComputeAccess.waitingTasks(compute) == 23);
        GATES.get(id).countDown();

        for (var task : tasks) task.get(30, TimeUnit.SECONDS);
        assertEquals(
                Set.of("first", "second", "third"),
                Set.copyOf(EXECUTIONS.get(id).subList(1, 4)),
                EXECUTIONS.get(id)::toString);
    }

    private static byte[] traced(String id, String name) {
        MemberContext.BinaryTask task = member -> {
            trace(id, name);
            return new byte[0];
        };
        return MemberContext.encodeTask(task);
    }

    private static boolean trace(String id, String name) {
        return EXECUTIONS.computeIfAbsent(id, k -> new CopyOnWriteArrayList<>()).add(name);
    }

    @Test
    void aggregateCountsEveryPartitionOnceWhenANodeCrashesMidRun() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        fill(a.memberMap("numbers"), 10_000);

        String id = run;
        // The mapper sees no member: it recognizes the victim's partitions by their keys.
        PartitionTable table = a.node().partitions().table();
        int victimPartitions = (int) IntStream.range(0, table.partitionCount())
                .filter(p -> table.primary(p).equals(c.localMember()))
                .count();
        WATCHED_KEYS.put(
                id,
                IntStream.range(0, 10_000)
                        .filter(k -> table.primary(a.node()
                                        .partitions()
                                        .partitionOf(a.node().serializer().toBytes(k)))
                                .equals(c.localMember()))
                        .boxed()
                        .collect(Collectors.toSet()));
        // About 90 partitions per member, 15 ms each: the run lasts over 1 s on every member.
        PartitionMapper<Integer, Integer, Stats> slowStats = entries -> {
            busy(Duration.ofMillis(15));
            List<Map.Entry<Integer, Integer>> list = entries.toList();
            if (!list.isEmpty() && WATCHED_KEYS.get(id).contains(list.getFirst().getKey())) {
                PROGRESS.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
            }
            return list.stream().map(e -> new Stats(1, e.getValue())).reduce(new Stats(0, 0), Stats::plus);
        };
        CompletableFuture<Stats> total = a.executor().aggregate("numbers", slowStats, Stats::plus);
        await("the victim computed some partitions", () -> progress(id) >= 10);
        int done = progress(id);
        c.node().crash();
        assertFalse(total.isDone());
        assertTrue(
                done < victimPartitions,
                "the victim crashes mid-run: " + done + " of its " + victimPartitions + " partitions done");

        assertEquals(new Stats(10_000, 49_995_000L), total.get(60, TimeUnit.SECONDS));
    }

    @Test
    void aTaskWhoseMemberCrashesRunsAgainElsewhere() throws Exception {
        int[] ports = TestPorts.free(4);
        // AnyMember starts with the first worker in address order. Keep the submitter alive.
        java.util.Arrays.sort(ports);
        LegioNode lite = start(baseConfig(ports[3]).liteMember(true), ports);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(4, lite, a, b, c);
        List<LegioNode> data = List.of(a, b, c);

        // submit: the first attempt hangs until its member is crashed.
        String id = run;
        CompletableFuture<Member> any = lite.executor().submit(ctx -> hangOnFirstAttempt(id, ctx));
        String first = awaitFirstExecution(id);
        crash(data, first);
        Member second = any.get(30, TimeUnit.SECONDS);
        assertNotEquals(first, second.uuid());
        assertEquals(List.of(first, second.uuid()), EXECUTIONS.get(id));

        // submitToKeyOwner: runs again on the key's new primary. Every member declares the crashed
        // one dead on its own suspicion timer: until all have, a write may still pick it as backup.
        List<LegioNode> survivors =
                data.stream().filter(l -> !l.localMember().uuid().equals(first)).toList();
        awaitMembers(3, lite, survivors.get(0), survivors.get(1));
        LegioNode caller = data.stream()
                .filter(l -> !l.localMember().uuid().equals(first))
                .findFirst()
                .orElseThrow();
        String keyId = id + "-key";
        String key = keyOwnedBy(
                caller,
                data.stream()
                        .filter(l -> l != caller && l.isReady())
                        .findFirst()
                        .orElseThrow());
        caller.<String, String>memberMap("m").put(key, "value");
        CompletableFuture<Member> owner =
                caller.executor().submitToKeyOwner("m", key, ctx -> hangOnFirstAttempt(keyId, ctx));
        String firstOwner = awaitFirstExecution(keyId);
        crash(data, firstOwner);
        Member secondOwner = owner.get(30, TimeUnit.SECONDS);
        assertEquals(caller.localMember(), secondOwner, "the only data member left owns every key");
        assertEquals("value", caller.<String, String>memberMap("m").get(key));
    }

    @Test
    void aTaskPinnedToAMemberFailsWhenItCrashes() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        String id = run;
        CompletableFuture<Member> pinned =
                a.executor().submitToMember(b.localMember(), ctx -> hangOnFirstAttempt(id, ctx));
        awaitFirstExecution(id);
        b.node().crash();
        ExecutionException e = assertThrows(ExecutionException.class, () -> pinned.get(30, TimeUnit.SECONDS));
        assertInstanceOf(LegioException.class, e.getCause());
        assertEquals(1, EXECUTIONS.get(id).size());
    }

    @Test
    void exceptionsReachTheCallersFuture() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);

        CompletableFuture<String> failing = a.executor().submitToMember(b.localMember(), ctx -> {
            throw new IllegalStateException("boom on " + ctx.member().uuid());
        });
        ExecutionException e = assertThrows(ExecutionException.class, () -> failing.get(10, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, e.getCause());
        assertEquals("boom on " + b.localMember().uuid(), e.getCause().getMessage());

        fill(a.memberMap("numbers"), 100);
        PartitionMapper<Integer, Integer, Long> broken = entries -> {
            throw new ArithmeticException("bad partition");
        };
        ExecutionException agg = assertThrows(
                ExecutionException.class,
                () -> a.executor().aggregate("numbers", broken, Long::sum).get(10, TimeUnit.SECONDS));
        assertInstanceOf(ArithmeticException.class, agg.getCause());

        // Not serializable: refused on the caller, before anything is sent.
        Object notSerializable = new Object();
        assertThrows(LegioException.class, () -> a.executor().submit(ctx -> notSerializable.hashCode()));
    }

    @Test
    void cancellingOrTimingOutAFutureInterruptsTheTask() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);

        String id = run;
        CompletableFuture<Member> cancelled =
                a.executor().submitToMember(b.localMember(), ctx -> hangOnFirstAttempt(id, ctx));
        awaitFirstExecution(id);
        assertTrue(cancelled.cancel(true));
        await("task interrupted", () -> INTERRUPTED.contains(id));
        assertThrows(CancellationException.class, cancelled::join);

        String timedId = id + "-timeout";
        CompletableFuture<Member> timed = a.executor()
                .submitToMember(b.localMember(), ctx -> hangOnFirstAttempt(timedId, ctx))
                .orTimeout(500, TimeUnit.MILLISECONDS);
        ExecutionException e = assertThrows(ExecutionException.class, timed::get);
        assertInstanceOf(TimeoutException.class, e.getCause());
        await("timed out task interrupted", () -> INTERRUPTED.contains(timedId));
    }

    @Test
    void aSelectorChoosesTheWorkersOfAGroupByAttributeOrRole() throws Exception {
        int[] ports = TestPorts.free(4);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode lite = start(baseConfig(ports[2]).liteMember(true), ports);
        LegioNode storage = start(baseConfig(ports[3]).computeWorker(false), ports);
        for (LegioNode n : List.of(b, lite, storage)) n.setMemberAttribute("role", "pricing");
        await(
                "three workers and three roles",
                () -> a.serviceDirectory().targets(ClusterExecutor.SERVICE).size() == 3
                        && a.info().members().stream()
                                        .filter(ClusterExecutorTest::pricing)
                                        .count()
                                == 3);

        String id = run;
        List<Member> offered = new ArrayList<>();
        var group = a.executor()
                .submitToMembers(
                        info -> {
                            offered.add(info.member());
                            return pricing(info);
                        },
                        ctx -> {
                            trace(id, ctx.member().uuid());
                            return ctx.member();
                        });
        assertEquals(Set.of(b.localMember(), lite.localMember()), group.keySet());
        assertEquals(3, offered.size(), "each worker is offered once, the member without compute never");
        assertFalse(offered.contains(storage.localMember()));
        for (var answer : group.entrySet())
            assertEquals(answer.getKey(), answer.getValue().get(10, TimeUnit.SECONDS));
        assertEquals(2, EXECUTIONS.get(id).size());

        assertEquals(
                Set.of(a.localMember(), b.localMember()),
                a.executor()
                        .submitToMembers(info -> !info.member().lite(), TaskContext::member)
                        .keySet());
        assertTrue(
                a.executor().submitToMembers(info -> false, TaskContext::member).isEmpty());
        var refusal = assertThrows(
                IllegalStateException.class,
                () -> a.executor()
                        .submitToMembers(
                                info -> {
                                    throw new IllegalStateException("broken selector");
                                },
                                ctx -> trace(id, "never")));
        assertEquals("broken selector", refusal.getMessage());
        assertEquals(2, EXECUTIONS.get(id).size());
    }

    private static boolean pricing(MemberInfo info) {
        return "pricing".equals(info.attributes().get("role"));
    }

    @Test
    void aGroupRunsTheTaskOncePerDistinctMemberGivenAtTheCall() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        String id = run;
        List<Member> members = new ArrayList<>(List.of(c.localMember(), b.localMember(), c.localMember()));
        var group = a.executor()
                .submitToMembers(members, ctx -> trace(id, ctx.member().uuid()));
        members.add(a.localMember());
        assertEquals(List.of(c.localMember(), b.localMember()), List.copyOf(group.keySet()));
        for (var answer : group.values()) assertTrue(answer.get(10, TimeUnit.SECONDS));
        assertEquals(
                List.of(b.localMember().uuid(), c.localMember().uuid()).stream()
                        .sorted()
                        .toList(),
                EXECUTIONS.get(id).stream().sorted().toList());

        assertTrue(a.executor()
                .submitToMembers(List.of(), ctx -> trace(id, "never"))
                .isEmpty());
        List<Member> withNull = new ArrayList<>();
        withNull.add(b.localMember());
        withNull.add(null);
        assertThrows(
                NullPointerException.class, () -> a.executor().submitToMembers(withNull, ctx -> trace(id, "never")));
        Object notSerializable = new Object();
        assertThrows(
                LegioException.class,
                () -> a.executor().submitToMembers(List.of(b.localMember()), ctx -> notSerializable.hashCode()));
        assertEquals(2, EXECUTIONS.get(id).size());
    }

    @Test
    void eachMemberOfAGroupAnswersForItself() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode storage = start(baseConfig(ports[2]).computeWorker(false), ports);
        await(
                "two workers among three members",
                () -> a.members().size() == 3
                        && a.serviceDirectory().targets(ClusterExecutor.SERVICE).size() == 2);
        Member unknown = new Member(UUID.randomUUID().toString(), "127.0.0.1", ports[2], false);
        String failing = b.localMember().uuid();
        var group = a.executor()
                .submitToMembers(List.of(unknown, storage.localMember(), b.localMember(), a.localMember()), ctx -> {
                    if (ctx.member().uuid().equals(failing)) throw new IllegalStateException("broken here");
                    return ctx.member();
                });
        assertEquals(4, group.size());
        assertEquals(a.localMember(), group.get(a.localMember()).get(10, TimeUnit.SECONDS));
        Throwable thrown = failure(group.get(b.localMember()));
        assertInstanceOf(IllegalStateException.class, thrown);
        assertEquals("broken here", thrown.getMessage());
        for (Member neverStarted : List.of(unknown, storage.localMember())) {
            Throwable refused = failure(group.get(neverStarted));
            assertEquals(LegioException.class, refused.getClass(), refused.toString());
        }
    }

    @Test
    void oneMemberOfAGroupIsCancelledOrTimedOutAlone() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        String id = run;
        GATES.put(id, new CountDownLatch(1));
        var group = a.executor().submitToMembers(info -> true, ctx -> waitAtGate(id, ctx));
        await("three tasks running", () -> executions(id) == 3);

        assertTrue(group.get(b.localMember()).cancel(true));
        await(
                "cancelled task interrupted",
                () -> INTERRUPTED.contains(id + b.localMember().uuid()));
        assertInstanceOf(
                TimeoutException.class, failure(group.get(c.localMember()).orTimeout(100, TimeUnit.MILLISECONDS)));
        await(
                "timed out task interrupted",
                () -> INTERRUPTED.contains(id + c.localMember().uuid()));

        assertFalse(group.get(a.localMember()).isDone());
        GATES.get(id).countDown();
        assertEquals(a.localMember(), group.get(a.localMember()).get(10, TimeUnit.SECONDS));
        assertFalse(INTERRUPTED.contains(id + a.localMember().uuid()));
        assertThrows(CancellationException.class, group.get(b.localMember())::join);
    }

    @Test
    void aMemberThatLeavesItsGroupMidTaskMayHaveRunIt() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(baseConfig(ports[1]).taskConcurrency(2), ports);
        LegioNode c = start(baseConfig(ports[2]).taskConcurrency(2), ports);
        awaitMembers(3, a, b, c);
        String id = run;
        GATES.put(id, new CountDownLatch(1));
        List<Member> members = List.of(b.localMember(), c.localMember());
        var group = a.executor().submitToMembers(members, ctx -> waitAtGate(id, ctx));
        var everywhere = a.executor().broadcast(ctx -> waitAtGate(id, ctx));
        await("five tasks running", () -> executions(id) == 5);
        c.node().crash();

        Throwable uncertain = failure(group.get(c.localMember()));
        assertInstanceOf(UnknownOutcomeException.class, uncertain);
        assertTrue(uncertain.getMessage().contains("may have run"), uncertain.getMessage());
        assertEquals(
                LegioException.class, failure(everywhere.get(c.localMember())).getClass());
        GATES.get(id).countDown();
        assertEquals(b.localMember(), group.get(b.localMember()).get(10, TimeUnit.SECONDS));
        assertEquals(5, executions(id), "the task of the member that left runs nowhere else");

        // Gone before the call: it never started.
        await("the member is gone", () -> !a.members().contains(c.localMember()));
        Throwable gone = failure(
                a.executor().submitToMembers(members, TaskContext::member).get(c.localMember()));
        assertEquals(LegioException.class, gone.getClass(), gone.toString());
    }

    /** Records the executing member, then waits until the gate of {@code id} opens. */
    private static Member waitAtGate(String id, TaskContext ctx) throws InterruptedException {
        trace(id, ctx.member().uuid());
        try {
            GATES.get(id).await(2, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            INTERRUPTED.add(id + ctx.member().uuid());
            throw e;
        }
        return ctx.member();
    }

    private static int executions(String id) {
        return EXECUTIONS.getOrDefault(id, List.of()).size();
    }

    private static Throwable failure(CompletableFuture<?> task) {
        return assertThrows(ExecutionException.class, () -> task.get(30, TimeUnit.SECONDS))
                .getCause();
    }

    @Test
    void submitterWithoutWorkersNeverFallsBackToLocalExecution() throws Exception {
        var node = start(baseConfig(TestPorts.free(1)[0]).computeWorker(false).operationTimeout(Duration.ofSeconds(2)));
        var executor = node.executor();
        assertTrue(executor.broadcast(TaskContext::member).isEmpty());
        var task = executor.submit(TaskContext::member);
        var failure = assertThrows(ExecutionException.class, () -> task.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("No compute worker"));
        var datasets = io.fginc.legio.dataset.api.Datasets.on(node);
        datasets.requireLocal(Set.of());
        assertThrows(LegioException.class, () -> datasets.range(0, 10, 2).count());
    }

    @Test
    void anExplicitExecutorCanRunWithoutStoringPartitions() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode lite = start(baseConfig(ports[0]).liteMember(true), ports);
        LegioNode a = start(ports[1], ports);
        LegioNode b = start(ports[2], ports);
        awaitMembers(3, lite, a, b);
        ClusterExecutor executor = lite.executor();

        Set<Member> ran = new HashSet<>();
        for (int i = 0; i < 6; i++) {
            ran.add(executor.submit(TaskContext::member).get(10, TimeUnit.SECONDS));
        }
        assertEquals(Set.of(a.localMember(), b.localMember(), lite.localMember()), ran);
        assertEquals(ran, executor.broadcast(TaskContext::member).keySet());
        assertEquals(
                lite.localMember(),
                a.executor()
                        .submitToMember(lite.localMember(), TaskContext::member)
                        .get(10, TimeUnit.SECONDS));

        fill(lite.memberMap("numbers"), 500);
        PartitionMapper<Integer, Integer, Long> count = entries -> entries.count();
        assertEquals(500L, executor.aggregate("numbers", count, Long::sum).get(30, TimeUnit.SECONDS));
    }

    @Test
    void aNodeRunsAtMostTaskConcurrencyTasksAtOnce() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(baseConfig(ports[0]).taskConcurrency(2), ports);
        String id = run;
        List<CompletableFuture<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            futures.add(a.executor().submit(ctx -> {
                AtomicInteger running = RUNNING.computeIfAbsent(id, k -> new AtomicInteger());
                MAX_RUNNING
                        .computeIfAbsent(id, k -> new AtomicInteger())
                        .accumulateAndGet(running.incrementAndGet(), Math::max);
                Thread.sleep(200);
                running.decrementAndGet();
                return 1;
            }));
        }
        for (CompletableFuture<Integer> f : futures) {
            assertEquals(1, f.get(10, TimeUnit.SECONDS));
        }
        assertEquals(2, MAX_RUNNING.get(id).get());
    }

    // --- tasks --------------------------------------------------------------------------------

    /** Records the executing member; the first attempt of {@code id} then waits until interrupted. */
    private static Member hangOnFirstAttempt(String id, TaskContext ctx) throws InterruptedException {
        List<String> executions = EXECUTIONS.computeIfAbsent(id, k -> new CopyOnWriteArrayList<>());
        executions.add(ctx.member().uuid());
        if (executions.size() == 1) {
            try {
                Thread.sleep(Duration.ofMinutes(2));
            } catch (InterruptedException e) {
                INTERRUPTED.add(id);
                throw e;
            }
        }
        return ctx.member();
    }

    /**
     * Works for {@code time}, stopping when interrupted. Spins rather than sleeps: on a loaded
     * machine a virtual thread's short sleep can last several times longer than asked.
     */
    private static void busy(Duration time) throws InterruptedException {
        long end = System.nanoTime() + time.toNanos();
        while (System.nanoTime() < end) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            Thread.onSpinWait();
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static int progress(String id) {
        AtomicInteger n = PROGRESS.get(id);
        return n == null ? 0 : n.get();
    }

    private static String awaitFirstExecution(String id) {
        await(
                "first execution of " + id,
                () -> EXECUTIONS.containsKey(id) && !EXECUTIONS.get(id).isEmpty());
        return EXECUTIONS.get(id).getFirst();
    }

    private static void crash(List<LegioNode> nodes, String uuid) {
        nodes.stream()
                .filter(l -> l.localMember().uuid().equals(uuid))
                .findFirst()
                .orElseThrow()
                .node()
                .crash();
    }

    /** A key whose primary, as {@code viewer} computes it, is {@code owner}. */
    private static String keyOwnedBy(LegioNode viewer, LegioNode owner) {
        PartitionTable table = viewer.node().partitions().table();
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            int p = viewer.node()
                    .partitions()
                    .partitionOf(viewer.node().serializer().toBytes(key));
            if (table.primary(p).equals(owner.localMember())) {
                return key;
            }
        }
    }

    private static void fill(Map<Integer, Integer> map, int count) {
        try (ExecutorService pool =
                Executors.newFixedThreadPool(16, Thread.ofVirtual().factory())) {
            List<CompletableFuture<Void>> puts = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int key = i;
                puts.add(CompletableFuture.runAsync(() -> map.put(key, key), pool));
            }
            puts.forEach(CompletableFuture::join);
        }
        assertEquals(count, map.size());
    }

    private LegioConfig.Builder baseConfig(int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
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
    }

    private LegioNode start(int port, int... seedPorts) {
        return start(baseConfig(port), seedPorts);
    }

    private LegioNode start(LegioConfig.Builder builder, int... seedPorts) {
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady()
                        || n.members().size() != count
                        || n.serviceDirectory().targets(ClusterExecutor.SERVICE).size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }

    @Test
    void replicatedJobSurvivesSubmittingMemberAndThenRunnerCrash() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports[0]);
        LegioNode lite = start(baseConfig(ports[2]).liteMember(true), ports[0]);
        awaitMembers(3, a, b, lite);
        String id = UUID.randomUUID().toString();
        assertTrue(lite.jobs()
                .submitPlan(
                        id,
                        ctx -> ctx.<String, Integer>map("checkpoints").merge(id, 1, Integer::sum),
                        (ctx, previous) -> {
                            if (ctx.legio().jobs().status(id).attempts() == 2) Thread.sleep(60000);
                            return ctx.member().uuid() + ":" + previous;
                        }));
        assertFalse(a.jobs().submit(id, ctx -> "duplicate"));
        await("running", () -> {
            var status = a.jobs().status(id);
            return status.state() == ClusterJobs.State.RUNNING && status.completedSteps() == 1;
        });
        String owner = a.jobs().status(id).owner();
        lite.node().crash();
        crash(List.of(a, b), owner);
        LegioNode survivor = a.localMember().uuid().equals(owner) ? b : a;
        awaitMembers(1, survivor);
        await("recovered", () -> survivor.jobs().status(id).state() == ClusterJobs.State.SUCCEEDED);
        assertEquals(survivor.localMember().uuid() + ":1", survivor.jobs().result(id));
        assertEquals(1, survivor.memberMap("checkpoints").get(id));
        assertEquals(2, survivor.jobs().status(id).completedSteps());
        assertEquals(3, survivor.jobs().status(id).attempts());
        assertTrue(survivor.jobs().remove(id));
        assertNull(survivor.jobs().status(id));
    }

    @Test
    void jobFailureIsTerminal() {
        LegioNode node = start(TestPorts.free(1)[0]);
        node.jobs().submit("bad", ctx -> {
            throw new IllegalStateException("broken");
        });
        await("failure", () -> node.jobs().status("bad").state() == ClusterJobs.State.FAILED);
        assertTrue(assertThrows(LegioException.class, () -> node.jobs().result("bad"))
                .getMessage()
                .contains("broken"));
    }

    @Test
    void singletonLeavesTheOnlyTaskSlotFreeAndStopsOnRemoval() throws Exception {
        LegioNode node = start(baseConfig(TestPorts.free(1)[0]).taskConcurrency(1));
        String id = UUID.randomUUID().toString();
        node.jobs().service(id, ctx -> {
            ctx.map("services").put(id, "started");
            try {
                Thread.sleep(60000);
            } finally {
                INTERRUPTED.add(id);
            }
            return null;
        });
        await("service started", () -> node.memberMap("services").containsKey(id));
        assertEquals(42, node.executor().submit(ctx -> 42).get(5, TimeUnit.SECONDS));
        node.jobs().remove(id);
        await("service stopped", () -> INTERRUPTED.contains(id));
    }

    @Test
    void cronDoesNotReplayAClaimedTickAfterCrash() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports[0]);
        awaitMembers(2, a, b);
        String id = UUID.randomUUID().toString();
        a.jobs().schedule(id, "* * * * * *", ctx -> {
            var status = ctx.legio().jobs().status(id);
            ctx.<Long, Integer>map(id).merge(status.dueMillis(), 1, Integer::sum);
            if (status.attempts() == 1) Thread.sleep(60000);
            return null;
        });
        await("first tick", () -> a.memberMap(id).size() == 1);
        long first = a.<Long, Integer>memberMap(id).keySet().iterator().next();
        String owner = a.jobs().status(id).owner();
        crash(List.of(a, b), owner);
        LegioNode survivor = a.localMember().uuid().equals(owner) ? b : a;
        awaitMembers(1, survivor);
        await("next tick", () -> survivor.memberMap(id).containsKey(first + 1000));
        assertEquals(1, survivor.memberMap(id).get(first));
        survivor.jobs().remove(id);
    }
}
