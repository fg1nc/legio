package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.ComputeAccess;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Detached jobs on real nodes in this JVM. Tasks reach the static gates below wherever they run; every
 * test uses its own run id.
 */
class DetachedJobsTest {

    private static final Map<String, CountDownLatch> GATES = new ConcurrentHashMap<>();
    private static final Map<String, AtomicInteger> RUNS = new ConcurrentHashMap<>();
    private static final Set<String> INTERRUPTED = ConcurrentHashMap.newKeySet();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "detached-" + UUID.randomUUID();
    private final String run = UUID.randomUUID().toString();

    @AfterEach
    void stopAll() {
        GATES.values().forEach(CountDownLatch::countDown);
        started.forEach(l -> l.node().crash());
    }

    @Test
    void admittedJobPublishesDuringMaintenanceWithoutAdmittingNewWork(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) {
        int[] ports = TestPorts.free(4);
        var owner = start(null, ports, 0, config -> config.persistIdentity(true).dataDir(dir));
        String uuid = owner.localMember().uuid();
        var observer = start("b", ports, 1);
        var c = start("c", ports, 2);
        var d = start("d", ports, 3);
        awaitMembers(4, owner, observer, c, d);
        String id = idOwnedBy(owner);
        owner.jobs().submitDetached(id, gated(run).readableBy("b"));
        await(
                "owner executing last step",
                () -> RUNS.containsKey(run)
                        && uuid.equals(owner.jobs().status(id).owner()));
        owner.startMaintenance(uuid, owner.node().generation(uuid));
        assertTrue(owner.inMaintenance());
        assertEquals(Reason.UNAVAILABLE, refusal(owner, "new", JobDefinition.of(ctx -> 1)));
        assertThrows(LegioException.class, () -> owner.jobs().submit("new", ctx -> 1));
        assertThrows(LegioException.class, () -> owner.applications().deploy("v1", Map.of("demo.App", new byte[] {1})));
        GATES.get(run).countDown();
        await("result published", () -> observer.jobs().status(id).state() == State.SUCCEEDED);
        assertEquals(42, observer.jobs().result(id));
        assertEquals(1, RUNS.get(run).get());
    }

    @Test
    void jobFinishesAfterItsSubmitterDiesOnTheReceiptAndAnotherMemberFollowsIt() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        LegioNode c = start("c", ports, 2);
        awaitMembers(3, a, b, c);
        // The worst case: the submitter holds the primary copy, and would run the job itself.
        String id = idOwnedBy(a);
        JobReceipt receipt = a.jobs().submitDetached(id, gated(run).readableBy("b"));
        a.node().crash();

        assertTrue(receipt.created());
        assertEquals(id, receipt.id());
        awaitMembers(2, b, c);
        await("second step running", () -> {
            var status = b.jobs().status(id);
            return status.state() == State.RUNNING && status.completedSteps() == 1;
        });
        assertEquals(2, b.jobs().status(id).steps());
        var progress = b.compute().job(id);
        assertEquals(1, progress.completedSteps());
        assertEquals(2, progress.steps());
        assertThrows(IllegalStateException.class, () -> b.jobs().result(id));
        GATES.get(run).countDown();
        await("finished", () -> b.jobs().status(id).state() == State.SUCCEEDED);
        assertEquals(42, b.jobs().result(id));
    }

    @Test
    void reentrantCancellationDoesNotOvertakeSubmissionForOtherListeners() throws Exception {
        var node = start("a", TestPorts.free(1), 0);
        awaitMembers(1, node);
        var jobs = node.jobs();
        var events = new CopyOnWriteArrayList<ClusterJobs.ExecutionEvent>();
        var controller = jobs.onExecution((id, event) -> {
            if (event == ClusterJobs.ExecutionEvent.SUBMITTED) jobs.cancel(run);
        });
        var witness = jobs.onExecution((id, event) -> events.add(event));
        try (controller;
                witness) {
            assertTrue(jobs.submit(run, ctx -> {
                Thread.sleep(10000);
                return 1;
            }));
            assertEquals(State.CANCELLED, jobs.status(run).state());
            assertFalse(jobs.submit(run, ctx -> 2));
            assertTrue(jobs.remove(run));
        }
        assertTrue(jobs.submit(run, ctx -> 3));
        assertEquals(List.of(ClusterJobs.ExecutionEvent.SUBMITTED, ClusterJobs.ExecutionEvent.CANCELLED), events);
    }

    @Test
    void executionIdReadsTheOriginalGenerationOfA162Registration() {
        var node = start("a", TestPorts.free(1), 0);
        awaitMembers(1, node);
        // Serialized by Legio 1.6.2 with MemberContext.systemFormat(), before the executionId API.
        // A cancelled, single-step job has no work or result, and no separate executionId field.
        var bytes = java.util.Base64.getMimeDecoder().decode("""
                KSFpby5mZ2luYy5sZWdpby5jb21wdXRlLkpvYnMkRW50cnkICmdlbmVyYXRpb24mASRjMDg1
                MDg5My1mMTJjLTQyZDItYjliMi1iZDFmOTM4Yjk0ODgEa2luZCUoH2lvLmZnaW5jLmxlZ2lv
                LkNsdXN0ZXJKb2JzJEtpbmQDSk9CBHRhc2sBAARjcm9uAQAGc3RhdHVzmwEpIWlvLmZnaW5j
                LmxlZ2lvLkNsdXN0ZXJKb2JzJFN0YXR1cwcFc3RhdGUsKCBpby5mZ2luYy5sZWdpby5DbHVz
                dGVySm9icyRTdGF0ZQlDQU5DRUxMRUQFb3duZXIBAAhhdHRlbXB0cwIDAA5jb21wbGV0ZWRT
                dGVwcwICAAVzdGVwcwICAglkdWVNaWxsaXMCAwAFZXJyb3IBAAdwcm9jZXNzAgMABnJlc3Vs
                dAEACmRldGFjaG1lbnQBAA==
                """);
        var format = MemberContext.systemFormat();
        var legacy = format.fromBytes(bytes);
        org.junit.jupiter.api.Assertions.assertArrayEquals(bytes, format.toBytes(legacy));
        var queue = MemberContext.of(node)
                .maps(ClusterExecutor.SERVICE)
                .<String, Object>systemMap(ClusterExecutor.SERVICE.controlPrefix() + "jobs");
        queue.put(run, legacy);
        assertEquals(State.CANCELLED, node.jobs().status(run).state());
        assertEquals(
                UUID.fromString("c0850893-f12c-42d2-b9b2-bd1f938b9488"),
                node.jobs().executionId(run).orElseThrow());
    }

    @Test
    void executionIdBelongsToTheRegistrationAndNotItsBusinessName() {
        var node = start("a", TestPorts.free(1), 0);
        awaitMembers(1, node);
        var jobs = node.jobs();
        assertTrue(jobs.executionId(run).isEmpty());
        assertTrue(jobs.submit(run, ctx -> 1));
        var first = jobs.executionId(run).orElseThrow();
        assertEquals(4, first.version());
        assertNotEquals(run, first.toString());
        assertFalse(jobs.submit(run, ctx -> 2));
        await("first result", () -> jobs.status(run).state() == State.SUCCEEDED);
        assertEquals(first, jobs.executionId(run).orElseThrow());
        assertTrue(jobs.remove(run));
        assertTrue(jobs.executionId(run).isEmpty());
        assertTrue(jobs.submit(run, ctx -> 3));
        assertNotEquals(first, jobs.executionId(run).orElseThrow());
    }

    @Test
    void sameRequestFindsTheSameJobAndAnotherDefinitionConflicts() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        LegioNode lite = start("lite", ports, 2, config -> config.liteMember(true));
        awaitMembers(3, a, b, lite);
        JobReceipt first = lite.jobs().submitDetached(run, gated(run).readableBy("a", "b"));
        UUID execution = lite.jobs().executionId(run).orElseThrow();
        // The order members are named in does not matter, nor does the member that sends the request.
        for (LegioNode node : List.of(lite, a, b)) {
            JobReceipt again = node.jobs().submitDetached(run, gated(run).readableBy("b", "a"));
            assertEquals(new JobReceipt(run, first.definition(), first.acceptedAt(), false), again);
            assertEquals(execution, node.jobs().executionId(run).orElseThrow());
        }
        GATES.get(run).countDown();
        await("finished", () -> a.jobs().status(run).state() == State.SUCCEEDED);
        assertFalse(
                lite.jobs().submitDetached(run, gated(run).readableBy("a", "b")).created());
        assertEquals(State.SUCCEEDED, a.jobs().status(run).state());
        assertEquals(1, RUNS.get(run).get());

        // Another captured input, other steps, other rights.
        conflicts(lite, run, gated("other").readableBy("a", "b"));
        conflicts(lite, run, JobDefinition.of(ctx -> 1).readableBy("a", "b"));
        conflicts(lite, run, gated(run).readableBy("a"));
        assertEquals(42, a.jobs().result(run));

        // One name space with the other registrations.
        assertFalse(a.jobs().submit(run, ctx -> 1));
        assertTrue(a.jobs().submit(run + "-plain", ctx -> 1));
        conflicts(a, run + "-plain", JobDefinition.of(ctx -> 1));
    }

    @Test
    void refusesAJobThatWouldNotSurviveItsSubmitterThenAcceptsTheSameRequest() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start("a", ports, 0);
        JobDefinition definition = JobDefinition.of(ctx -> 42).readableBy("lite");
        assertEquals(Reason.UNAVAILABLE, refusal(a, run, definition));
        assertNull(a.jobs().status(run));

        // A lite member holds nothing: its departure takes no copy away.
        LegioNode lite = start("lite", ports, 1, config -> config.liteMember(true));
        awaitMembers(2, a, lite);
        assertTrue(lite.jobs().submitDetached(run + "-lite", definition).created());

        LegioNode b = start("b", ports, 2);
        awaitMembers(3, a, b, lite);
        assertTrue(a.jobs().submitDetached(run, definition).created());
        await("finished", () -> lite.jobs().status(run).state() == State.SUCCEEDED);
    }

    @Test
    void refusesWithoutBackupsAndWhatCannotBeSerialized() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0, config -> config.backupCount(0));
        LegioNode b = start("b", ports, 1, config -> config.backupCount(0));
        awaitMembers(2, a, b);
        assertEquals(Reason.UNAVAILABLE, refusal(a, run, JobDefinition.of(ctx -> 42)));
        Object local = new Object();
        assertThrows(
                LegioException.class, () -> a.jobs().submitDetached(run, JobDefinition.of(ctx -> local.hashCode())));
        assertThrows(IllegalArgumentException.class, () -> a.jobs().submitDetached(" ", JobDefinition.of(ctx -> 1)));
        assertNull(a.jobs().status(run));
    }

    @Test
    void onlyAControllerCancelsAndTheOutcomeStays() {
        int[] ports = TestPorts.free(4);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        LegioNode c = start("c", ports, 2);
        LegioNode lite = start("lite", ports, 3, config -> config.liteMember(true));
        awaitMembers(4, a, b, c, lite);
        JobDefinition definition = gated(run).readableBy("a").controlledBy("b");
        lite.jobs().submitDetached(run, definition);
        await("second step", () -> a.jobs().status(run).completedSteps() == 1);
        await("running", () -> a.jobs().status(run).state() == State.RUNNING);

        // Leaving cancels nothing.
        lite.shutdown();
        awaitMembers(3, a, b, c);
        assertEquals(State.RUNNING, a.jobs().status(run).state());

        assertThrows(SecurityException.class, () -> a.jobs().cancel(run));
        assertThrows(SecurityException.class, () -> a.jobs().remove(run));
        assertThrows(SecurityException.class, () -> c.jobs().status(run));
        assertThrows(SecurityException.class, () -> c.jobs().executionId(run));
        assertThrows(SecurityException.class, () -> c.jobs().result(run));
        assertTrue(c.jobs().registrations().isEmpty());
        assertEquals(1, a.jobs().registrations().size());

        assertTrue(b.jobs().cancel(run));
        assertTrue(b.jobs().cancel(run));
        await("interrupted", () -> INTERRUPTED.contains(run));
        assertEquals(State.CANCELLED, a.jobs().status(run).state());
        assertThrows(CancellationException.class, () -> a.jobs().result(run));
        // The same request finds the cancelled job and does not start it again.
        assertFalse(c.jobs().submitDetached(run, definition).created());
        assertEquals(State.CANCELLED, a.jobs().status(run).state());

        assertTrue(b.jobs().remove(run));
        assertNull(a.jobs().status(run));
        assertFalse(b.jobs().cancel(run));
    }

    @Test
    void failureIsTerminalAndCannotBeCancelled() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        awaitMembers(2, a, b);
        String key = run;
        JobDefinition definition = JobDefinition.of(ctx -> {
                    RUNS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
                    throw new IllegalStateException("broken input");
                })
                .readableBy("b");
        a.jobs().submitDetached(run, definition);
        await("failed", () -> b.jobs().status(key).state() == State.FAILED);
        assertTrue(b.jobs().status(run).error().contains("broken input"));
        assertTrue(assertThrows(LegioException.class, () -> b.jobs().result(key))
                .getMessage()
                .contains("broken input"));
        assertFalse(a.jobs().cancel(run));
        assertFalse(a.jobs().submitDetached(run, definition).created());
        assertEquals(State.FAILED, b.jobs().status(run).state());
        assertEquals(1, RUNS.get(run).get());
    }

    @Test
    void successWaitsForTheStorageOfItsResult() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        awaitMembers(2, a, b);
        CountDownLatch storing = new CountDownLatch(1);
        CountDownLatch stored = new CountDownLatch(1);
        Map<String, byte[]> storage = new ConcurrentHashMap<>();
        ComputeAccess.Results store = new ComputeAccess.Results() {
            @Override
            public byte[] publish(String id, String generation, byte[] result) throws Exception {
                if (id.endsWith("-full")) throw new IllegalStateException("no space");
                storing.countDown();
                stored.await();
                storage.put(generation, result);
                return new byte[] {1};
            }

            @Override
            public byte[] read(String id, String generation, byte[] kept) {
                return kept.length == 1 ? storage.get(generation) : null;
            }
        };
        ComputeAccess.storeResultsWith(a.jobs(), store);
        ComputeAccess.storeResultsWith(b.jobs(), store);
        a.jobs().submitDetached(run, JobDefinition.of(ctx -> 40, (ctx, n) -> (int) n + 2));
        storing.await();
        assertEquals(State.RUNNING, a.jobs().status(run).state());
        assertThrows(IllegalStateException.class, () -> a.jobs().result(run));
        stored.countDown();
        await("published", () -> a.jobs().status(run).state() == State.SUCCEEDED);
        assertEquals(42, a.jobs().result(run));
        assertEquals(1, storage.size());

        a.jobs().submitDetached(run + "-full", JobDefinition.of(ctx -> 42));
        await("refused by the storage", () -> a.jobs().status(run + "-full").state() == State.FAILED);
        assertTrue(a.jobs().status(run + "-full").error().contains("no space"));
    }

    @Test
    void theDefinitionNamesItsStepsAndItsMembers() {
        JobDefinition definition = JobDefinition.of(ctx -> 1, (ctx, n) -> n);
        String digest = ComputeAccess.digest(definition);
        assertEquals(64, digest.length());
        assertEquals(digest, ComputeAccess.digest(definition));
        assertNotEquals(digest, ComputeAccess.digest(definition.readableBy("a")));
        assertNotEquals(
                ComputeAccess.digest(definition.readableBy("a")), ComputeAccess.digest(definition.controlledBy("a")));
        assertThrows(IllegalArgumentException.class, () -> definition.readableBy("not a uuid"));
    }

    @Test
    void retentionIsPartOfTheRequestAndSurvivesRightsChanges() {
        JobDefinition base = JobDefinition.of(ctx -> 42);
        assertEquals(Duration.ofHours(24), base.resultRetention());
        Duration night = Duration.ofHours(16);
        JobDefinition configured =
                base.retainResultFor(night).readableBy("reader").controlledBy("ops");
        assertEquals(night, configured.resultRetention());
        assertNotEquals(
                ComputeAccess.digest(configured),
                ComputeAccess.digest(configured.retainResultFor(Duration.ofHours(12))));
        assertThrows(IllegalArgumentException.class, () -> base.retainResultFor(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> base.retainResultFor(Duration.ofNanos(1_000_001)));
        assertThrows(IllegalArgumentException.class, () -> base.retainResultFor(Duration.ofDays(31)));
        assertThrows(IllegalArgumentException.class, () -> new ClusterJobs.MapOutput("__legio.compute.jobs", 1));
        assertThrows(IllegalArgumentException.class, () -> new ClusterJobs.MapOutput("output", 0));
    }

    @Test
    void publicationChecksTheNamedMapAndEachReadChecksBothRightsAndCompleteness() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        LegioNode c = start("c", ports, 2);
        awaitMembers(3, a, b, c);
        JobDefinition report = JobDefinition.of(ctx -> {
                    ctx.map("output").put("a", new byte[150_000]);
                    ctx.map("output").put("b", new byte[150_000]);
                    return new ClusterJobs.MapOutput("output", 2);
                })
                .readableBy("b");
        a.jobs().submitDetached(run, report);
        await("published", () -> b.jobs().status(run).state() == State.SUCCEEDED);
        assertEquals(new ClusterJobs.MapOutput("output", 2), b.jobs().result(run));
        assertThrows(SecurityException.class, () -> c.jobs().result(run));
        a.memberMap("output").remove("b");
        assertThrows(LegioException.class, () -> b.jobs().result(run));
        assertThrows(SecurityException.class, () -> c.jobs().result(run));

        a.jobs().submitDetached("partial", JobDefinition.of(ctx -> new ClusterJobs.MapOutput("output", 2)));
        await("rejected partial output", () -> a.jobs().status("partial").state() == State.FAILED);
        assertTrue(a.jobs().status("partial").error().contains("Incomplete output map"));
        assertTrue(a.jobs().remove(run));
        assertEquals(1, a.memberMap("output").size());
        a.jobs().submitDetached(run, JobDefinition.of(ctx -> 123));
        await("reused id", () -> a.jobs().status(run).state() == State.SUCCEEDED);
        assertThrows(SecurityException.class, () -> b.jobs().result(run));
    }

    @Test
    void capsTheSerializedFinalValueAndDistinguishesNullFromStorageFailure() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        awaitMembers(2, a, b);
        a.jobs().submitDetached("oversized", JobDefinition.of(ctx -> new byte[ComputeAccess.Results.LIMIT]));
        a.jobs()
                .submitDetached(
                        "small",
                        JobDefinition.of(ctx -> new byte[ComputeAccess.Results.LIMIT - 4])
                                .readableBy("b"));
        a.jobs().submitDetached("null", JobDefinition.of(ctx -> null).readableBy("b"));
        await("too large", () -> a.jobs().status("oversized").state() == State.FAILED);
        assertTrue(a.jobs().status("oversized").error().contains("256 KiB"));
        await("inline", () -> b.jobs().status("small").state() == State.SUCCEEDED);
        assertEquals(ComputeAccess.Results.LIMIT - 4, ((byte[]) b.jobs().result("small")).length);
        await("null is valid", () -> b.jobs().status("null").state() == State.SUCCEEDED);
        assertNull(b.jobs().result("null"));
    }

    @Test
    void anUnreadableWriteFailsAndACancellationDuringPublicationCannotBeUndone() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        awaitMembers(2, a, b);
        CountDownLatch publishing = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        CountDownLatch verified = new CountDownLatch(1);
        ComputeAccess.Results store = new ComputeAccess.Results() {
            @Override
            public byte[] publish(String id, String generation, byte[] result) throws Exception {
                if (id.equals("race")) {
                    publishing.countDown();
                    proceed.await();
                }
                return result;
            }

            @Override
            public byte[] read(String id, String generation, byte[] kept) {
                if (id.equals("missing")) return null;
                verified.countDown();
                return kept;
            }
        };
        ComputeAccess.storeResultsWith(a.jobs(), store);
        ComputeAccess.storeResultsWith(b.jobs(), store);
        var definition = JobDefinition.of(ctx -> 42).controlledBy("b");
        a.jobs().submitDetached("missing", definition);
        await("lost write", () -> b.jobs().status("missing").state() == State.FAILED);
        assertTrue(b.jobs().status("missing").error().contains("Incomplete stored result"));

        a.jobs().submitDetached("race", definition);
        try {
            assertTrue(publishing.await(15, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(State.RUNNING, b.jobs().status("race").state());
            assertTrue(b.jobs().cancel("race"));
        } finally {
            proceed.countDown();
        }
        assertTrue(verified.await(15, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(State.CANCELLED, a.jobs().status("race").state());
        assertThrows(CancellationException.class, () -> b.jobs().result("race"));
    }

    @Test
    void theOrderlyStopOfOneOfTwoMembersNeverSuspendsTheOther() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start("a", ports, 0);
        LegioNode b = start("b", ports, 1);
        awaitMembers(2, a, b);
        String id = idOwnedBy(b);
        b.jobs().submitDetached(id, gated(run).readableBy("a"));
        UUID execution = b.jobs().executionId(id).orElseThrow();
        await("running on the member that stops", () -> {
            var status = a.jobs().status(id);
            return status.state() == State.RUNNING && status.completedSteps() == 1;
        });

        Set<State> seen = ConcurrentHashMap.newKeySet();
        Thread stop = Thread.ofVirtual().start(b::shutdown);
        // Past the suspicion timeout: a link the departure closed is not a lost member.
        long until = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        await("taken over", () -> {
            seen.add(a.jobs().status(id).state());
            return System.nanoTime() > until && !stop.isAlive() && RUNS.get(run).get() == 2;
        });
        GATES.get(run).countDown();
        await("finished alone", () -> {
            State state = a.jobs().status(id).state();
            seen.add(state);
            return state == State.SUCCEEDED;
        });
        assertEquals(42, a.jobs().result(id));
        assertFalse(seen.contains(State.SUSPENDED), seen.toString());
        assertEquals(execution, a.jobs().executionId(id).orElseThrow());
    }

    // --- helpers ------------------------------------------------------------------------------

    /** 40, then 42 once the gate {@code key} opens. */
    private static JobDefinition gated(String key) {
        GATES.computeIfAbsent(key, k -> new CountDownLatch(1));
        return JobDefinition.of(ctx -> 40, (ctx, previous) -> {
            RUNS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
            try {
                GATES.get(key).await();
            } catch (InterruptedException e) {
                INTERRUPTED.add(key);
                throw e;
            }
            return (int) previous + 2;
        });
    }

    private static void conflicts(LegioNode node, String id, JobDefinition definition) {
        assertEquals(Reason.CONFLICT, refusal(node, id, definition));
    }

    private static Reason refusal(LegioNode node, String id, JobDefinition definition) {
        return assertThrows(JobRefusedException.class, () -> node.jobs().submitDetached(id, definition))
                .reason();
    }

    /** An identifier whose job {@code owner} holds as primary. */
    private String idOwnedBy(LegioNode owner) {
        var partitions = owner.node().partitions();
        for (int i = 0; ; i++) {
            String id = run + "-" + i;
            int p = partitions.partitionOf(owner.node().serializer().toBytes(id));
            if (partitions.table().primary(p).equals(owner.localMember())) return id;
        }
    }

    private LegioNode start(String name, int[] ports, int index) {
        return start(name, ports, index, config -> config);
    }

    private LegioNode start(
            String name, int[] ports, int index, java.util.function.UnaryOperator<LegioConfig.Builder> settings) {
        LegioConfig.Builder config = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(ports[index])
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        if (name != null) config.nodeId(name);
        for (int port : ports) config.seeds("127.0.0.1:" + port);
        LegioNode legio = LegioNode.start(settings.apply(config).build());
        started.add(legio);
        return legio;
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) return false;
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
