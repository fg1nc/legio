package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Amount;
import app.flow.Converted;
import app.flow.Counted;
import app.flow.Gap;
import app.flow.Joined;
import app.flow.Position;
import app.flow.Sum;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestCrash;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/// Workflows on three members with their disks.
class WorkflowsTest extends WorkflowCluster {
    private static final long SUM = 30 * 55_000L;

    /// `base` gives 300 amounts, `left` and `right` add them up, `join` adds both.
    ///
    /// @param held whether `left` and `right` wait for [#open]
    /// @param failing indices of `left` that throw
    private Workflow diamond(String id, FrozenCode code, Snapshot positions, boolean held, long failing) {
        var workflow = Workflow.named(id, code);
        var input = workflow.input("positions", positions, String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        long blocked = held ? 0 : NEVER;
        var left = workflow.batch("left", 0, 10, new Sum(calls, "left", blocked, failing, base), CREDITS);
        var right = workflow.batch("right", 0, 10, new Sum(calls, "right", blocked, 0, base), CREDITS);
        workflow.batch("join", 0, 10, new Joined(calls, "join", left, right), CREDITS);
        return workflow.build();
    }

    private static Snapshot positions(LegioNode node, String name) throws Exception {
        return DurableBatches.on(node, "objects").freeze(name, "positions");
    }

    private static void refused(Reason reason, String part, Executable call) {
        var refusal = assertThrows(JobRefusedException.class, call);
        assertEquals(reason, refusal.reason(), refusal.getMessage());
        assertTrue(refusal.getMessage().contains(part), refusal.getMessage());
    }

    @Test
    void independentBranchesRunTogetherAndTheReceiptNeverChanges() throws Exception {
        var node = startAll();
        load(node);
        var other = nodes.get(1);
        var code = code(node, "1");
        var positions = positions(node, "today");
        node.<String, Position>memberMap("positions").put("p0", new Position("book", 7));
        var changed = positions(node, "tomorrow");
        var workflow = diamond("close", code, positions, true, 0);
        var workflows = workflows(node);
        assertNull(workflows.status("close"));
        assertFalse(workflows.cancel("close"));
        var receipt = workflows.submit(workflow);
        assertTrue(receipt.created());

        // Both wait at the same time.
        awaitCall("left", 0);
        awaitCall("right", 0);
        var status = status(other, "close");
        assertEquals(State.RUNNING, status.state());
        assertEquals(receipt.definition(), status.definition());
        assertEquals(receipt.acceptedAt(), status.acceptedAt());
        assertEquals(StepState.SUCCEEDED, status.step("base").state());
        assertEquals(StepState.RUNNING, status.step("left").state());
        assertEquals(1, status.step("left").attempts());
        assertTrue(status.step("left").child().startsWith("close.left."));
        assertNull(status.step("left").output());
        assertEquals(StepState.RUNNING, status.step("right").state());
        assertEquals(new WorkflowStatus.Step("join", StepState.PENDING, null, 0, null, null), status.step("join"));

        // The same request, from a member that does not conduct.
        var again = workflows(other).submit(diamond("close", code, positions, true, 0));
        assertEquals(new WorkflowReceipt("close", receipt.definition(), receipt.acceptedAt(), false), again);
        for (var different : List.of(
                diamond("close", code(node, "2"), positions, true, 0),
                diamond("close", code, changed, true, 0),
                diamond("close", code, positions, true, 1))) {
            refused(Reason.CONFLICT, "another", () -> workflows(other).submit(different));
        }

        open("left");
        open("right");
        status = awaitState(other, "close", State.SUCCEEDED);
        for (long i = 0; i < 10; i++) assertEquals(2 * SUM + 2 * i, value(node, status, "join", i));
        assertCalledOnce("base", 300);
        for (String step : List.of("left", "right", "join")) assertCalledOnce(step, 10);
        for (var step : status.steps()) {
            assertEquals(StepState.SUCCEEDED, step.state());
            assertEquals(1, step.attempts());
            assertNull(step.error());
        }
        assertFalse(workflows.cancel("close"), "it succeeded first");
        assertEquals(again, workflows.submit(workflow));
        refused(Reason.CONFLICT, "another", () -> workflows.submit(diamond("close", code, positions, true, 1)));
    }

    @Test
    void aFailedBranchBlocksOnlyWhatReadsIt() throws Exception {
        var node = startAll();
        load(node);
        var code = code(node, "1");
        var positions = positions(node, "today");
        var workflow = Workflow.named("close", code);
        var input = workflow.input("positions", positions, String.class, Position.class);
        var base = workflow.batch("base", 0, 20, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        // Three indices fail in the first segment, and the second one never ends.
        var bad = workflow.batch("bad", 0, 300, new Sum(calls, "bad", 256, 3, base), CREDITS, 2);
        var good = workflow.batch("good", 0, 10, new Sum(calls, "good", NEVER, 3, base), CREDITS, 3);
        var blocked = workflow.batch("blocked", 0, 10, new Joined(calls, "blocked", good, bad), CREDITS);
        workflow.batch("after", 0, 1, new Sum(calls, "after", NEVER, 0, blocked), CREDITS);
        workflow.batch("total", 0, 1, new Sum(calls, "total", NEVER, 0, good), CREDITS);
        workflows(node).submit(workflow.build());

        var status = awaitState(nodes.get(2), "close", State.FAILED);
        var failed = status.step("bad");
        assertEquals(StepState.FAILED, failed.state());
        assertTrue(
                failed.error().startsWith("3 of the 256 indices computed failed, 2 tolerated. Index "), failed.error());
        assertTrue(failed.error().contains("java.lang.IllegalArgumentException: No price for "), failed.error());
        assertNull(failed.output());
        for (String step : List.of("blocked", "after")) {
            assertEquals(
                    new WorkflowStatus.Step(step, StepState.BLOCKED, null, 0, "Step 'bad' failed", null),
                    status.step(step));
            assertEquals(0, calls(step).size());
        }
        // The seven others: three failures were tolerated, and have no entry.
        assertEquals(StepState.SUCCEEDED, status.step("good").state());
        assertEquals(7 * 2 * 55_000L + 3 + 4 + 5 + 6 + 7 + 8 + 9, value(node, status, "total", 0));
        assertFalse(workflows(node).cancel("close"), "it failed first");

        // Members go through the workflows by name: once one of them conducts the witness, "close" has been looked at.
        var witness = Workflow.named("witness", code);
        var seen = witness.input("positions", positions, String.class, Position.class);
        witness.batch("witness", 0, 1, new Amount(calls, "witness", 0, 0, seen), CREDITS);
        workflows(node).submit(witness.build());
        awaitCall("witness", 0);

        // Nothing starts again, neither with the members nor when asked again.
        var history = workflows(node).history("close");
        int before = calls("bad").values().stream().mapToInt(Integer::intValue).sum();
        crashAll();
        node = startAll();
        assertFalse(workflows(node).submit(workflow.build()).created());
        open("witness");
        awaitState(node, "witness", State.SUCCEEDED);
        assertEquals(status, status(node, "close"));
        assertEquals(history, workflows(node).history("close"));
        assertEquals(
                before,
                calls("bad").values().stream().mapToInt(Integer::intValue).sum());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anotherMemberConductsWhenTheFirstOneLeaves(boolean crash) throws Exception {
        var node = startAll();
        load(node);
        workflows(node).submit(diamond("close", code(node, "1"), positions(node, "today"), true, 0));
        awaitCall("left", 0);
        awaitCall("right", 0);
        nodes.remove(node);
        if (crash) TestCrash.crash(node);
        else node.close();

        open("left");
        open("right");
        var status = awaitState(nodes.getFirst(), "close", State.SUCCEEDED);
        assertEquals(2 * SUM, value(nodes.getFirst(), status, "join", 0));
        assertCalledOnce("base", 300);
        assertCalledOnce("join", 10);
        assertTrue(status.step("left").attempts() <= 2, status.toString());
    }

    @Test
    void aMemberThatConductsNoMoreIsReplacedWhileItStays() throws Exception {
        var node = startAll();
        load(node);
        workflows(node).submit(diamond("close", code(node, "1"), positions(node, "today"), true, 0));
        awaitCall("left", 0);
        awaitCall("right", 0);
        MemberContext.of(node).engine(WorkflowProvider.class).conducting().close();
        open("left");
        open("right");
        var status = awaitState(node, "close", State.SUCCEEDED);
        for (String step : List.of("left", "right", "join")) {
            assertCalledOnce(step, 10);
            assertEquals(1, status.step(step).attempts());
        }
        var registry = MemberContext.of(node).engine(WorkflowProvider.class).mandates();
        assertNotEquals("A", registry.read("close").owner());
        assertEquals(2, registry.read("close").mandate(), "one takeover for two candidates");
    }

    @Test
    void afterTheStopOfEveryMemberOnlyTheUnfinishedStepsGoOn() throws Exception {
        var node = startAll();
        load(node);
        var workflow = Workflow.named("close", code(node, "1"));
        var input = workflow.input("positions", positions(node, "today"), String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var held = workflow.batch("held", 0, 300, new Sum(calls, "held", 256, 0, base), CREDITS);
        var done = workflow.batch("done", 0, 10, new Sum(calls, "done", NEVER, 0, base), CREDITS);
        workflow.batch("join", 0, 10, new Joined(calls, "join", held, done), CREDITS);
        workflows(node).submit(workflow.build());
        awaitCall("held", 256);
        awaitStep(node, "close", "done", StepState.SUCCEEDED);

        for (int stop = 0; stop < 2; stop++) {
            crashAll();
            startAll();
            long attempts = stop + 2;
            await(
                    "attempt " + attempts,
                    () -> status(nodes.get(1), "close").step("held").attempts() == attempts);
        }
        node = nodes.get(1);
        assertEquals(StepState.RUNNING, status(node, "close").step("held").state());
        assertEquals(0, calls("join").size());
        open("held");
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(2 * SUM + 18, value(node, status, "join", 9));

        assertCalledOnce("base", 300);
        assertCalledOnce("done", 10);
        assertCalledOnce("join", 10);
        assertEquals(1, status.step("base").attempts());
        assertEquals(3, status.step("held").attempts());
        var counts = calls("held");
        assertEquals(300, counts.size());
        // The first segment was committed. The others were in progress.
        for (long i = 0; i < 256; i++) assertEquals(1, counts.get(i), "index " + i);
    }

    @Test
    void aCancellationDuringATakeoverHoldsAfterTheStopOfEveryMember() throws Exception {
        var node = startAll();
        load(node);
        var code = code(node, "1");
        var positions = positions(node, "today");
        workflows(node).submit(diamond("close", code, positions, true, 0));
        workflows(node).submit(diamond("other", code, positions, true, 0));
        awaitStep(node, "close", "left", StepState.RUNNING);
        awaitCall("left", 0);
        awaitCall("right", 0);

        nodes.remove(node);
        TestCrash.crash(node);
        // Nobody conducts yet, or the next conductor has just started.
        var next = nodes.get(1);
        await("the voters", () -> {
            try {
                return workflows(next).cancel("close");
            } catch (io.fginc.legio.api.LegioException notYet) {
                return false;
            }
        });
        // The record is enough: the members stop before the steps do, or just after.
        crashAll();
        startAll();
        for (var member : nodes)
            assertNotEquals(State.RUNNING, status(member, "close").state());
        var status = awaitState(nodes.getFirst(), "close", State.CANCELLED);
        assertEquals(StepState.SUCCEEDED, status.step("base").state());
        for (String step : List.of("left", "right", "join")) {
            assertEquals(StepState.CANCELLED, status.step(step).state(), step);
        }
        assertNull(status.step("join").child());
        assertTrue(workflows(nodes.get(2)).cancel("close"), "asked again");
        assertFalse(workflows(nodes.get(2))
                .submit(diamond("close", code, positions, true, 0))
                .created());

        // The other workflow is not concerned, and what it computes shows when the cancelled one would have run.
        open("left");
        open("right");
        awaitState(nodes.getFirst(), "other", State.SUCCEEDED);
        assertEquals(10, calls("join").size());
        assertCalledOnce("join", 10);
        assertEquals(status, status(nodes.getFirst(), "close"));
    }

    @Test
    void aCancellationStopsTheStepsInProgress() throws Exception {
        var node = startAll();
        load(node);
        workflows(node).submit(diamond("close", code(node, "1"), positions(node, "today"), true, 0));
        awaitCall("left", 0);
        // From a member that does not conduct.
        assertTrue(workflows(nodes.get(1)).cancel("close"));
        var status = awaitState(nodes.get(2), "close", State.CANCELLED);
        assertEquals(StepState.CANCELLED, status.step("left").state());
        assertEquals(StepState.CANCELLED, status.step("join").state());
        var left = ParentBatches.on(node, "objects", "close")
                .child(status.step("left").child());
        assertEquals(io.fginc.legio.ClusterJobs.State.CANCELLED, left.state());
    }

    private static <T> T unchecked(java.util.concurrent.Callable<T> action) {
        try {
            return action.call();
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @Test
    void twoMembersThatSubmitAtOnceGetOneWorkflow() throws Exception {
        var node = startAll();
        load(node);
        var code = code(node, "1");
        var positions = positions(node, "today");
        var ids = new HashSet<String>();
        for (int round = 0; round < 6; round++) {
            String id = "close-" + round;
            // Every other round, the two requests differ.
            long failing = round % 2;
            var workflow = Workflow.named(id, code);
            var input = workflow.input("positions", positions, String.class, Position.class);
            workflow.batch("one", 0, 5, new Amount(calls, id, NEVER, 0, input), CREDITS);
            var same = workflow.build();
            var second = Workflow.named(id, code);
            var again = second.input("positions", positions, String.class, Position.class);
            second.batch("one", 0, 5, new Amount(calls, id, NEVER, 0, again), CREDITS, failing);
            var barrier = new CyclicBarrier(2);
            var first = CompletableFuture.supplyAsync(() -> attempt(barrier, nodes.get(0), same));
            var other = CompletableFuture.supplyAsync(() -> attempt(barrier, nodes.get(1), second.build()));
            var receipts = List.of(first.join(), other.join());
            assertEquals(
                    1,
                    receipts.stream()
                            .filter(answer -> answer instanceof WorkflowReceipt receipt && receipt.created())
                            .count(),
                    receipts.toString());
            var loser = receipts.stream()
                    .filter(answer -> !(answer instanceof WorkflowReceipt receipt && receipt.created()))
                    .findFirst()
                    .orElseThrow();
            if (failing == 0) assertInstanceOf(WorkflowReceipt.class, loser);
            else
                assertEquals(
                        Reason.CONFLICT,
                        assertInstanceOf(JobRefusedException.class, loser).reason());
            ids.add(id);
        }
        for (String id : ids) {
            awaitState(nodes.get(2), id, State.SUCCEEDED);
            assertCalledOnce(id, 5);
        }
    }

    private static Object attempt(CyclicBarrier barrier, LegioNode node, Workflow workflow) {
        return unchecked(() -> {
            var workflows = workflows(node);
            barrier.await();
            try {
                return workflows.submit(workflow);
            } catch (JobRefusedException refused) {
                return refused;
            }
        });
    }

    @Test
    void whatTheClusterCannotRunIsRefusedAtSubmission() throws Exception {
        start("A", Workflows.COORDINATION);
        start("B", Workflows.COORDINATION);
        start("C", Batch.COORDINATION);
        awaitCopies();
        var node = nodes.getFirst();
        load(node);
        var code = code(node, "1");
        var today = positions(node, "today");
        assertThrows(IllegalStateException.class, () -> workflows(nodes.get(2)));
        refused(
                Reason.UNAVAILABLE,
                "[C] lack it",
                () -> workflows(node).submit(diamond("close", code, today, false, 0)));

        TestCrash.crash(nodes.removeLast());
        start("C", Workflows.COORDINATION);
        awaitCopies();
        var datasets = Workflow.named("close", code);
        datasets.dataset("converted", new Converted(calls, datasets.input("in", today, String.class, Position.class)));
        refused(
                Reason.UNAVAILABLE,
                "enable Datasets.SERVICE on every member that computes: [A, B, C] lack it",
                () -> workflows(node).submit(datasets.build()));
        // An input nobody froze, then a class missing from the JARs.
        var absent = new Snapshot("absent", "positions", 10, today.digest());
        assertThrows(
                MissingArtifactException.class, () -> workflows(node).submit(diamond("close", code, absent, false, 0)));
        var workflow = Workflow.named("close", code);
        workflow.batch("counted", 0, 5, new Counted(1), CREDITS);
        var refusal = assertThrows(
                IllegalArgumentException.class, () -> workflows(node).submit(workflow.build()));
        assertTrue(refusal.getMessage().contains("app.flow.Counted"), refusal.getMessage());
        assertNull(workflows(node).status("close"));
        workflows(node).submit(diamond("close", code, today, false, 0));
        awaitState(node, "close", State.SUCCEEDED);
    }

    @Test
    void moreBranchesThanTheClusterHasSlotsAllEnd() throws Exception {
        slots = 1;
        var node = startAll();
        load(node);
        var workflow = Workflow.named("wide", code(node, "1"));
        var input = workflow.input("positions", positions(node, "today"), String.class, Position.class);
        int branches = Progress.MAX_RUNNING + 8;
        for (int i = 0; i < branches; i++) {
            workflow.batch("branch-" + i, 0, 2, new Amount(calls, "branch-" + i, NEVER, 0, input), CREDITS);
        }
        workflows(node).submit(workflow.build());
        var status = status(node, "wide");
        assertTrue(status.steps().stream()
                        .filter(step -> step.state() == StepState.RUNNING)
                        .count()
                <= Progress.MAX_RUNNING);
        awaitState(node, "wide", State.SUCCEEDED);
        for (int i = 0; i < branches; i++) assertCalledOnce("branch-" + i, 2);
    }

    @Test
    void aStepReadsTwoDatesOfOneMapAndAnOutputWithoutEntries() throws Exception {
        var node = startAll();
        load(node);
        var today = positions(node, "today");
        node.<String, Position>memberMap("positions").put("p0", new Position("book", 1_500));
        var tomorrow = positions(node, "tomorrow");
        var parent = ParentBatches.on(node, "objects", "before");
        parent.keep(List.of(), List.of());
        var nothing = parent.publish("nothing", "absent", 0);
        assertEquals(0, nothing.entries());

        var workflow = Workflow.named("close", code(node, "1"));
        var before = workflow.input("before", today, String.class, Position.class);
        var after = workflow.input("after", tomorrow, String.class, Position.class);
        var empty = workflow.input("empty", nothing, String.class, Position.class);
        workflow.batch("dates", 0, 1, new Gap(before, after), CREDITS);
        workflow.batch("same", 0, 1, new Gap(before, before), CREDITS);
        workflow.batch("from-nothing", 0, 1, new Gap(empty, after), CREDITS);
        workflows(node).submit(workflow.build());
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals("10 10 500.0", value(node, status, "dates", 0));
        assertEquals("10 10 0.0", value(node, status, "same", 0));
        assertEquals("0 10 55500.0", value(node, status, "from-nothing", 0));
    }
}
