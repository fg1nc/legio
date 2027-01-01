package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Above;
import app.flow.Amount;
import app.flow.Both;
import app.flow.Broken;
import app.flow.Converted;
import app.flow.Desk;
import app.flow.Joined;
import app.flow.Position;
import app.flow.Read;
import app.flow.Stamped;
import app.flow.Sum;
import app.flow.Tens;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestCrash;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/// Dataset steps on three members with their disks.
class DatasetStepsTest extends WorkflowCluster {
    private static final long SUM = 30 * 55_000L;

    private static Snapshot positions(LegioNode node) throws Exception {
        load(node);
        return DurableBatches.on(node, "objects").freeze("today", "positions");
    }

    /// One amount for each of the numbers from 0 to 99.
    private static Snapshot numbers(LegioNode node) throws Exception {
        node.<Long, Long>memberMap("numbers")
                .putAll(LongStream.range(0, 100).boxed().collect(Collectors.toMap(i -> i, i -> 10 * i)));
        return DurableBatches.on(node, "objects").freeze("numbers", "numbers");
    }

    private static <K, V> Map<K, V> output(LegioNode node, WorkflowStatus status, String step) {
        return new HashMap<>(node.<K, V>memberMap(status.step(step).output()));
    }

    /// What [Tens] gives for the amounts of 300 positions.
    private static Map<Long, Long> tens() {
        return LongStream.range(0, 10).boxed().collect(Collectors.toMap(i -> i, i -> 30_000 * (i + 1)));
    }

    private static ParentBatches parent(LegioNode node, String workflow) {
        return ParentBatches.on(node, "objects", workflow);
    }

    /// What the published output of a step is named after.
    private static String name(LegioNode node, Workflow workflow, String step) {
        return child(node, workflow, step).substring(workflow.id().length() + 1);
    }

    private static String child(LegioNode node, Workflow workflow, String step) {
        return BatchSteps.child(
                workflow.id(),
                step,
                workflow.definition().keys().get(step),
                parent(node, workflow.id()).registration().name());
    }

    private static int rows(LegioNode node, Workflow workflow, String step, long attempt) {
        String id = child(node, workflow, step);
        return node.memberMap(parent(node, workflow.id()).rows(id, attempt)).size();
    }

    private Workflow held(String id, FrozenCode code, Snapshot positions) {
        var workflow = Workflow.named(id, code);
        var input = workflow.input("positions", positions, String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var tens = workflow.dataset("tens", new Tens(calls, "tens", true, base));
        workflow.batch("join", 0, 10, new Joined(calls, "join", tens, tens), CREDITS);
        return workflow.build();
    }

    private void awaitHeld() throws Exception {
        await("the tasks of tens", () -> !calls("tens").isEmpty());
    }

    @Test
    void aStepReadsOutsideTheCluster() throws Exception {
        var node = startAll();
        var file = Files.writeString(tmp.resolve("numbers.txt"), "1 2 3\n40");
        var workflow = Workflow.named("close", code(node, "1"));
        workflow.dataset("read", new Read(file.toString()));
        workflows(node).submit(workflow.build());
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(Map.of(1L, -1L, 2L, -2L, 3L, -3L, 40L, -40L), output(node, status, "read"));
    }

    @Test
    void aStepUsesTheClassesTheResourcesAndTheServicesOfTheFrozenCode() throws Exception {
        var node = startAll();
        var workflow = Workflow.named("close", code(node, "1"));
        var input = workflow.input("positions", positions(node), String.class, Position.class);
        workflow.dataset("converted", new Converted(calls, input));
        workflows(node).submit(workflow.build());
        var status = awaitState(nodes.get(1), "close", State.SUCCEEDED);

        var step = status.step("converted");
        var ran = calls("converted");
        // More than one attempt: an event says why, unless only the number of the first one was lost.
        assertEquals(
                1,
                step.attempts(),
                () -> "calls " + ran + ", events "
                        + workflows(node).history(status.id()).events());
        assertNull(step.child());
        assertNull(step.error());
        // Keys and values have the bytes of the types the members register.
        for (var member : nodes) {
            var output = member.<Desk, Position>memberMap(step.output());
            assertEquals(new Position("book", 2.5 * 55_000), output.get(new Desk("book")));
            assertEquals(1, output.size());
        }
        assertEquals(1, ran.size());
    }

    @Test
    void stepsOfBothKindsReadEachOther() throws Exception {
        var node = startAll();
        var workflow = Workflow.named("close", code(node, "1"));
        var input = workflow.input("positions", positions(node), String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var left = workflow.batch("left", 0, 10, new Sum(calls, "left", NEVER, 0, base), CREDITS);
        var right = workflow.dataset("right", new Tens(calls, "right", false, base));
        workflow.batch("batch", 0, 10, new Joined(calls, "batch", left, right), CREDITS);
        var both = workflow.dataset("dataset", new Both(left, right));
        workflow.dataset("again", new Both(both, both));
        workflows(node).submit(workflow.build());
        var status = awaitState(nodes.get(2), "close", State.SUCCEEDED);

        assertEquals(tens(), output(node, status, "right"));
        for (long i = 0; i < 10; i++) {
            long expected = SUM + i + 30_000 * (i + 1);
            assertEquals(expected, value(node, status, "batch", i));
            assertEquals(expected, output(node, status, "dataset").get(i));
            assertEquals(2 * expected, output(node, status, "again").get(i));
        }
        assertCalledOnce("base", 300);
        assertCalledOnce("right", 10);
        for (var step : status.steps()) assertEquals(1, step.attempts(), step.name());
        assertEquals(0, rows(node, workflow.build(), "right", 1), "the rows of the attempt are removed");
    }

    @Test
    void anOutputCanBeEmpty() throws Exception {
        var node = startAll();
        var workflow = Workflow.named("close", code(node, "1"));
        var numbers = workflow.input("numbers", numbers(node), Long.class, Long.class);
        var none = workflow.dataset("none", new Above(5_000, numbers));
        workflow.dataset("after", new Above(0, none));
        workflow.batch("sum", 0, 2, new Sum(calls, "sum", NEVER, 0, none), CREDITS);
        workflows(node).submit(workflow.build());
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(Map.of(), output(node, status, "none"));
        assertEquals(Map.of(), output(node, status, "after"));
        assertEquals(1L, value(node, status, "sum", 1));
    }

    @Test
    void aStepThatCannotGiveAnOutputFails() throws Exception {
        var node = startAll();
        var workflow = Workflow.named("close", code(node, "1"));
        var numbers = workflow.input("numbers", numbers(node), Long.class, Long.class);
        for (String how : List.of("throws", "cluster", "twice", "null", "cache", "nothing")) {
            workflow.dataset(how, new Broken(calls, how, numbers));
        }
        var good = workflow.dataset("good", new Above(980, numbers));
        workflow.batch("sum", 0, 1, new Sum(calls, "sum", NEVER, 0, good), CREDITS);
        workflows(node).submit(workflow.build());
        var status = awaitState(node, "close", State.FAILED);
        var errors = new TreeMap<String, String>();
        for (var step : status.steps()) if (step.error() != null) errors.put(step.name(), step.error());
        assertEquals(
                Map.of(
                        "throws",
                        "java.lang.IllegalArgumentException: No price",
                        "cluster",
                        "The disk is full",
                        "twice",
                        "Its dataset gives 100 entries for 1 keys: reduce or group them, so that each key comes"
                                + " once",
                        "null",
                        "java.lang.IllegalArgumentException: The dataset gives a null key or value: leave these"
                                + " entries out, or give them a value",
                        "cache",
                        "java.lang.UnsupportedOperationException: cache() has no effect past this computation,"
                                + " and its copy would stay in memory: remove it",
                        "nothing",
                        "java.lang.IllegalArgumentException: Its plan gives no dataset"),
                errors);
        // Only what the cluster may be blamed for is tried again.
        for (var step : status.steps()) assertEquals(step.name().equals("cluster") ? 3 : 1, step.attempts());
        assertEquals(990L, value(node, status, "sum", 0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anotherMemberStartsTheStepAgainWhenTheConductorLeaves(boolean crash) throws Exception {
        var node = startAll();
        var workflow = held("close", code(node, "1"), positions(node));
        workflows(node).submit(workflow);
        awaitHeld();
        nodes.remove(node);
        if (crash) TestCrash.crash(node);
        else node.close();

        var next = nodes.getFirst();
        await("a second attempt", () -> status(next, "close").step("tens").attempts() == 2);
        open("tens");
        var status = awaitState(next, "close", State.SUCCEEDED);
        assertEquals(tens(), output(next, status, "tens"));
        assertEquals(60_000L, value(next, status, "join", 0));
        assertCalledOnce("base", 300);
        assertCalledOnce("join", 10);
    }

    @Test
    void aStepCutByTheStopOfEveryMemberStartsAgain() throws Exception {
        var node = startAll();
        var workflow = held("close", code(node, "1"), positions(node));
        workflows(node).submit(workflow);
        awaitHeld();
        // What a cut attempt had time to write.
        String id = child(node, workflow, "tens");
        node.<Long, Long>memberMap(parent(node, "close").rows(id, 1)).putAll(Map.of(3L, -1L, 77L, -1L));

        crashAll();
        startAll();
        node = nodes.get(1);
        var next = node;
        await("a second attempt", () -> status(next, "close").step("tens").attempts() == 2);
        assertEquals(2, rows(node, workflow, "tens", 1), "nobody removes them before the step ends");
        open("tens");
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(tens(), output(node, status, "tens"));
        assertEquals(600_000L, value(node, status, "join", 9));
        assertCalledOnce("base", 300);
        assertEquals(1, status.step("base").attempts());
        assertEquals(2, status.step("tens").attempts());
        assertEquals(0, rows(node, workflow, "tens", 1));
        assertEquals(0, rows(node, workflow, "tens", 2));

        // The end stays readable, and nothing runs again.
        int before = calls("tens").values().stream().mapToInt(Integer::intValue).sum();
        crashAll();
        startAll();
        assertEquals(status, status(nodes.getFirst(), "close"));
        assertEquals(tens(), output(nodes.getFirst(), status, "tens"));
        assertEquals(
                before,
                calls("tens").values().stream().mapToInt(Integer::intValue).sum());
    }

    /// The stop falls while the rows of the step are being kept, a message of many rows at a time. One
    /// partition waits, so that the step cannot end before.
    @Test
    void aStepCutWhileItKeepsItsRowsLeavesEachRowOnce() throws Exception {
        int lines = 5;
        int numbers = 5_000;
        var node = startAll();
        var file = Files.write(
                tmp.resolve("numbers.txt"),
                LongStream.range(0, lines)
                        .mapToObj(line -> (line == 0 ? Read.WAIT : "")
                                + LongStream.range(0, numbers / lines)
                                        .mapToObj(i -> Long.toString(line + lines * i))
                                        .collect(Collectors.joining(" ")))
                        .toList());
        var built = Workflow.named("close", code(node, "1"));
        built.dataset("read", new Read(file.toString()));
        var workflow = built.build();
        workflows(node).submit(workflow);
        var first = node;
        await("the first rows", () -> rows(first, workflow, "read", 1) > 0);
        assertEquals(StepState.RUNNING, status(node, "close").step("read").state());

        crashAll();
        Files.createFile(Path.of(file + ".go"));
        startAll();
        node = nodes.getFirst();
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(2, status.step("read").attempts());
        assertEquals(
                LongStream.range(0, numbers).boxed().collect(Collectors.toMap(i -> i, i -> -i)),
                output(node, status, "read"));
    }

    @Test
    void onlyAMemberWithDatasetsTakesTheWorkflowOver() throws Exception {
        var node = startAll();
        var workflow = held("close", code(node, "1"), positions(node));
        workflows(node).submit(workflow);
        awaitHeld();
        crashAll();

        var waiting = new CountDownLatch(1);
        var warnings = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage().equals("Workflow close waits for a member with Datasets.SERVICE")) {
                    waiting.countDown();
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        var log = Logger.getLogger(Workflows.class.getName());
        log.addHandler(warnings);
        try {
            for (String name : List.of("A", "B", "C")) start(name, Workflows.COORDINATION);
            awaitCopies();
            assertTrue(waiting.await(90, TimeUnit.SECONDS), "nobody waits");
        } finally {
            log.removeHandler(warnings);
        }
        TestCrash.crash(nodes.removeLast());
        start("C", Workflows.COORDINATION, Datasets.SERVICE);
        open("tens");
        var status = awaitState(nodes.getFirst(), "close", State.SUCCEEDED);
        assertEquals(tens(), output(nodes.getFirst(), status, "tens"));
        assertEquals(2, status.step("tens").attempts());
    }

    @Test
    void nothingIsComputedAgainAfterThePublication() throws Exception {
        slots = 16; // the publication needs one on each member, besides those of the tasks held
        var node = startAll();
        var workflow = held("close", code(node, "1"), positions(node));
        workflows(node).submit(workflow);
        awaitHeld();
        // As if the first attempt had stopped just after its publication, before anything else.
        String id = child(node, workflow, "tens");
        String rows = parent(node, "close").rows(id, 1);
        var published = Map.of(0L, 5L, 1L, 6L);
        node.<Long, Long>memberMap(rows).putAll(published);
        parent(node, "close").publish(name(nodes.getFirst(), workflow, "tens"), rows, 2);

        crashAll();
        startAll();
        node = nodes.getFirst();
        await("the step", () -> status(nodes.getFirst(), "close").step("tens").state() == StepState.SUCCEEDED);
        var status = status(node, "close");
        assertEquals(published, output(node, status, "tens"));
        assertEquals(1, status.step("tens").attempts());
        awaitState(node, "close", State.FAILED); // `join` misses eight indices
    }

    /// The step as another member would run it, without a conductor.
    static DatasetSteps steps(LegioNode node, Workflow workflow) {
        var definition = workflow.definition();
        var batches = ParentBatches.on(
                node, "objects", workflow.id(), "io.fginc.legio.workflow", "io.fginc.legio.dataset.api");
        return new DatasetSteps(
                node,
                new BatchSteps(
                        MemberContext.of(node),
                        batches,
                        definition,
                        batches.loader(new FrozenCode(definition.code())),
                        definition.keys(),
                        batches.registration().name(),
                        () -> true),
                "objects");
    }

    @Test
    void attemptsThatCompeteGiveOneCompleteOutput() throws Exception {
        slots = 16; // for the tasks held by three attempts at once
        var node = startAll();
        var builder = Workflow.named("close", code(node, "1"));
        var frozen = numbers(node);
        builder.dataset(
                "stamped",
                new Stamped(calls, "stamped", true, builder.input("numbers", frozen, Long.class, Long.class)));
        var workflow = builder.build();
        var step =
                (Definition.DatasetStep) Progress.tasks(workflow.definition()).getFirst();
        parent(node, "close").keep(List.of(new FrozenCode(workflow.definition().code())), List.of(frozen));

        var attempts = nodes.stream()
                .map(member -> CompletableFuture.supplyAsync(() -> run(steps(member, workflow), step)))
                .toList();
        await("three attempts", () -> parent(node, "close").attempts(child(node, workflow, "stamped")) == 3);
        awaitCall("stamped", 0);
        open("stamped");
        for (var attempt : attempts)
            assertEquals(StepState.SUCCEEDED, attempt.get().state());
        var output = Map.copyOf(
                node.<Long, String>memberMap(parent(node, "close").output(child(node, workflow, "stamped"))));
        assertEquals(100, output.size());
        assertEquals(1, Set.copyOf(output.values()).size(), "the entries of one attempt");
        var published = parent(node, "close").published(name(node, workflow, "stamped"));
        assertEquals(100, published.entries());

        // Someone who comes later computes nothing.
        int before =
                calls("stamped").values().stream().mapToInt(Integer::intValue).sum();
        assertEquals(
                StepState.SUCCEEDED, run(steps(nodes.get(2), workflow), step).state());
        assertEquals(
                before,
                calls("stamped").values().stream().mapToInt(Integer::intValue).sum());
        assertEquals(published, parent(node, "close").published(name(node, workflow, "stamped")));
        assertEquals(
                output,
                Map.copyOf(
                        node.<Long, String>memberMap(parent(node, "close").output(child(node, workflow, "stamped")))));
    }

    @Test
    void theRowsOfAnAttemptWaitForASecondCopy() throws Exception {
        var node = startAll();
        var parent =
                ParentBatches.on(node, "objects", "close", "io.fginc.legio.workflow", "io.fginc.legio.dataset.api");
        var code = code(node, "1");
        var classes = StepClasses.planning(
                MemberContext.of(node), parent, "close", "objects", code.digest(), parent.loader(code));
        parent.keep(List.of(code), List.of());
        String registration = parent.registration().name();
        TestCrash.crash(nodes.remove(2));
        TestCrash.crash(nodes.remove(1));
        await("one member left", () -> node.members().size() == 1);

        // The default consistency would accept these rows here, and lose them with this disk.
        node.<Long, Long>memberMap("objects/usual").put(1L, 1L);
        var context = new TaskContext() {
            @Override
            public LegioNode legio() {
                return node;
            }

            @Override
            public Member member() {
                throw new UnsupportedOperationException();
            }

            @Override
            public <K, V> LegioMap<K, V> map(String name) {
                throw new UnsupportedOperationException();
            }
        };
        var written = CompletableFuture.runAsync(() -> {
            try {
                classes.run(() -> {
                    var rows = List.of(Map.entry(1L, 10L), Map.entry(2L, 20L)).iterator();
                    new StepRows.Sink<Long, Long>("objects/rows", "close", "objects", registration)
                            .write("write", 0, rows, context);
                    return null;
                });
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        });
        assertThrows(TimeoutException.class, () -> written.get(3, TimeUnit.SECONDS));
        start("B", Workflows.COORDINATION, Datasets.SERVICE);
        written.get(90, TimeUnit.SECONDS);
        assertEquals(Map.of(1L, 10L, 2L, 20L), Map.copyOf(node.<Long, Long>memberMap("objects/rows")));
    }

    static Progress.Step run(DatasetSteps steps, Definition.DatasetStep step) {
        try {
            return steps.run(step, Conductor.Report.NONE);
        } catch (InterruptedException stopped) {
            throw new IllegalStateException(stopped);
        }
    }

    @Test
    void aCancellationStopsTheJobOfTheStep() throws Exception {
        var node = startAll();
        var workflow = held("close", code(node, "1"), positions(node));
        workflows(node).submit(workflow);
        awaitHeld();
        // From a member that does not conduct.
        assertTrue(workflows(nodes.get(1)).cancel("close"));
        var status = awaitState(nodes.get(2), "close", State.CANCELLED);
        assertEquals(new WorkflowStatus.Step("tens", StepState.CANCELLED, null, 1, null, null), status.step("tens"));
        assertEquals(StepState.CANCELLED, status.step("join").state());
        await(
                "the end of the job",
                () -> Datasets.on(node).jobs().stream().noneMatch(job -> job.status() == DatasetJob.Status.RUNNING));
        open("tens");
        crashAll();
        startAll();
        assertEquals(status, status(nodes.getFirst(), "close"));
        assertNull(parent(nodes.getFirst(), "close").published(name(nodes.getFirst(), workflow, "tens")));
    }
}
