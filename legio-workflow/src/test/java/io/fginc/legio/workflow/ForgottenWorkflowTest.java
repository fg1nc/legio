package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Amount;
import app.flow.Sum;
import app.flow.Tens;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/// What forgetting a workflow deletes, whatever stops or comes late meanwhile. Then what a backup gives back.
class ForgottenWorkflowTest extends ExportCluster {
    /// One step of each kind, the last one read by nobody.
    private Workflow mixed(LegioNode node, String id, long indices) throws Exception {
        var workflow = named(node, id);
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        var sum = workflow.batch("sum", 0, indices, new Sum(calls, "sum", NEVER, 0, input), CREDITS);
        var tens = workflow.dataset("tens", new Tens(calls, "tens", false, sum));
        workflow.export("base", lines("base", tens), "reporting", "daily_amounts");
        return workflow.build();
    }

    /// What the steps left, apart from the code, the inputs and the plans that a cleaning deletes.
    ///
    /// @param cut whether a member stopped while it deleted: a cleaning also deletes the rest of that object
    private static List<String> left(LegioNode node, boolean cut) throws Exception {
        var left = new ArrayList<String>();
        var objects = List.copyOf(node.<String, byte[]>memberMap("objects").keySet());
        for (String key : objects) {
            if (key.matches("(code|plan)/.*|snapshot/(numbers|positions)")) continue;
            boolean piece = key.startsWith("copy/")
                    || key.matches("definition/[^/]+/.*")
                            && !objects.contains(key.substring(0, key.indexOf('/', "definition/".length())));
            if (!cut || !piece) left.add(key);
        }
        int copies = 0;
        for (var map : node.clusterInfo().join().maps()) {
            if (!map.name().startsWith("objects/")) continue;
            int rows = node.memberMap(map.name()).size();
            if (rows == 0) continue;
            if (map.name().startsWith("objects/rows/")) copies++;
            else left.add(map.name() + " " + rows);
        }
        if (!cut && copies > 1) left.add(copies + " copies");
        left.addAll(registry(node).ids(false));
        return left;
    }

    private static List<String> left(LegioNode node) throws Exception {
        return left(node, false);
    }

    private static io.fginc.legio.coordination.Mandates registry(LegioNode node) {
        return MemberContext.of(node).engine(WorkflowProvider.class).mandates();
    }

    private static void assertNothingLeft(LegioNode node) throws Exception {
        assertEquals(List.of(), left(node));
    }

    @Test
    void aForgottenWorkflowLeavesNothingAndItsIdentifierServesAgain() throws Exception {
        var node = startAll();
        var workflow = mixed(node, "close", 3);
        workflows(node).submit(workflow);
        var first = awaitState(node, "close", State.SUCCEEDED);
        var amounts = List.of("0,49500", "1,49501", "2,49502");
        assertEquals(amounts, inserted());

        assertFalse(Workflows.on(node, "objects2").forget("close"), "of other objects");
        assertEquals(first, status(node, "close"));
        assertTrue(workflows(nodes.get(1)).forget("close"));
        assertNothingLeft(node);
        assertNull(status(node, "close"));
        assertNull(node.jobs().status(first.step("sum").child()));
        assertFalse(workflows(node).cancel("close"));
        assertFalse(workflows(node).forget("close"));

        // The same workflow computes everything again, and its destination recognizes the export.
        assertTrue(workflows(nodes.get(2)).submit(workflow).created());
        var second = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(Map.of(0L, 2, 1L, 2, 2L, 2), calls("sum"));
        assertEquals(Map.of(0L, 2, 1L, 2, 2L, 2), calls("tens"));
        assertEquals(amounts, inserted());
        assertEquals(first.step("base").child(), second.step("base").child());
        assertNotEquals(first.step("sum").child(), second.step("sum").child());
        assertTrue(workflows(node).forget("close"));

        // Another definition is another export.
        assertTrue(workflows(node).submit(mixed(node, "close", 4)).created());
        awaitState(node, "close", State.SUCCEEDED);
        assertEquals(7, inserted().size());
        assertTrue(workflows(node).forget("close"));
        assertNothingLeft(node);
    }

    @ParameterizedTest
    @EnumSource(
            value = State.class,
            names = {"FAILED", "CANCELLED"})
    void onlyAWorkflowThatIsOverCanBeForgotten(State end) throws Exception {
        var node = startAll();
        load(node);
        var workflow = named(node, "close");
        var positions = DurableBatches.on(node, "objects").freeze("positions", "positions");
        var input = workflow.input("positions", positions, String.class, app.flow.Position.class);
        var held = workflow.batch("held", 0, 300, new Amount(calls, "held", 256, 0, input), CREDITS);
        var wrong = workflow.batch("wrong", 0, 10, new Amount(calls, "wrong", NEVER, 5, input), CREDITS);
        workflow.dataset("tens", new Tens(calls, "tens", false, held));
        workflow.dataset("never", new Tens(calls, "never", false, wrong));
        workflows(node).submit(workflow.build());
        awaitStep(node, "close", "wrong", WorkflowStatus.StepState.FAILED);
        awaitCall("held", 256);
        var running =
                assertThrows(IllegalStateException.class, () -> workflows(node).forget("close"));
        assertEquals("Workflow close is not over: cancel it first", running.getMessage());
        assertFalse(ParentBatches.on(node, "objects", "close").registration().ending());

        if (end == State.CANCELLED) assertTrue(workflows(node).cancel("close"));
        else open("held");
        awaitState(node, "close", end);
        assertTrue(workflows(nodes.get(2)).forget("close"));
        await("nothing left", () -> left(node).isEmpty());

        crashAll();
        startAll();
        assertNull(status(nodes.getFirst(), "close"));
        await("nothing left", () -> left(nodes.getFirst()).isEmpty());
    }

    /// Where a member stops while it forgets.
    private enum Cut {
        BEGUN,
        RECORD,
        STEP,
        DEFINITION
    }

    @ParameterizedTest
    @CsvSource({"BEGUN, false", "RECORD, false", "STEP, false", "STEP, true", "DEFINITION, false", "DEFINITION, true"})
    void aStopInTheMiddleIsTakenUpAgain(Cut cut, boolean submitted) throws Exception {
        var node = startAll();
        var workflow = mixed(node, "close", 3);
        workflows(node).submit(workflow);
        var status = awaitState(node, "close", State.SUCCEEDED);
        var parent = ParentBatches.on(node, "objects", "close");
        var asked = parent.end();
        if (cut != Cut.BEGUN) {
            assertTrue(registry(node).forget(registry(node).read("close")));
            var ended = parent.ended(asked);
            if (cut != Cut.RECORD) parent.erase(status.step("sum").child());
            if (cut == Cut.DEFINITION) {
                for (var step : List.of("sum", "tens", "base")) {
                    parent.erase(BatchSteps.child(
                            "close", step, workflow.definition().keys().get(step), ended.name()));
                }
                node.memberMap("objects")
                        .delete("definition/" + ended.definitions().getFirst());
            }
        }
        crashAll();
        startAll();
        var back = nodes.get(1);
        // Nothing is shown half deleted: either the whole workflow, or none.
        assertEquals(cut == Cut.BEGUN ? status : null, status(back, "close"));
        if (submitted) {
            assertTrue(workflows(back).submit(workflow).created());
            awaitState(back, "close", State.SUCCEEDED);
            assertEquals(Map.of(0L, 2, 1L, 2, 2L, 2), calls("sum"), "what was half deleted is not used");
            assertEquals(3, inserted().size());
        }
        assertTrue(workflows(back).forget("close"));
        assertEquals(List.of(), left(back, cut == Cut.DEFINITION));
        assertFalse(workflows(back).forget("close"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 40, 120, 300})
    void theStopOfEveryMemberAtAnyMomentLeavesNothingOnceForgottenAgain(int millis) throws Exception {
        var node = startAll();
        workflows(node).submit(mixed(node, "close", 3));
        awaitState(node, "close", State.SUCCEEDED);
        var forgetting = CompletableFuture.runAsync(() -> {
            try {
                workflows(node).forget("close");
            } catch (InterruptedException | RuntimeException cut) {
                // the member stops
            }
        });
        Thread.sleep(millis);
        crashAll();
        forgetting.join();
        startAll();
        workflows(nodes.getFirst()).forget("close");
        assertEquals(List.of(), left(nodes.getFirst(), true));
        assertNull(status(nodes.getFirst(), "close"));
    }

    /// What keeps objects under the identifier when a member stops before it withdraws its submission.
    private enum Kept {
        NOTHING,
        ANOTHER_DEFINITION,
        THE_SAME_DEFINITION
    }

    /// A submission recorded the workflow after another call forgot it, then its member stopped.
    @ParameterizedTest
    @EnumSource(Kept.class)
    void aSubmissionCutBeforeItsReceiptCanBeForgotten(Kept kept) throws Exception {
        var node = startAll();
        var workflow = mixed(node, "close", 3);
        workflows(node).submit(workflow);
        var accepted = registry(node).read("close");
        awaitState(node, "close", State.SUCCEEDED);
        assertTrue(workflows(node).forget("close"));
        var parent = ParentBatches.on(node, "objects", "close");
        if (kept == Kept.ANOTHER_DEFINITION)
            parent.define(mixed(node, "close", 4).definition().encode());
        if (kept == Kept.THE_SAME_DEFINITION)
            parent.define(workflow.definition().encode());
        assertNotNull(registry(node).create("close", accepted.plan(), accepted.checkpoint()));
        crashAll();
        startAll();
        var back = nodes.get(1);

        // With its definition, a member can take it over: it then fails by itself.
        if (kept != Kept.THE_SAME_DEFINITION) {
            var refused = assertThrows(
                    io.fginc.legio.JobRefusedException.class,
                    () -> workflows(back).submit(workflow));
            assertTrue(refused.getMessage().contains("forget it first"), refused.getMessage());
        }
        assertTrue(workflows(back).forget("close"));
        assertNull(status(back, "close"));
        await("nothing left", () -> left(back).isEmpty());
        assertTrue(workflows(back).submit(workflow).created());
        awaitState(back, "close", State.SUCCEEDED);
    }

    @Test
    void submissionsAndForgettingAtOnceNeverMixTwoRuns() throws Exception {
        var node = startAll();
        var workflow = mixed(node, "close", 3);
        try (var threads = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = new ArrayList<java.util.concurrent.Future<?>>();
            for (int thread = 0; thread < 6; thread++) {
                var member = workflows(nodes.get(thread % 3));
                boolean submits = thread < 3;
                calls.add(threads.submit(() -> {
                    for (int round = 0; round < 40; round++) {
                        member.status("close");
                        try {
                            if (submits) member.submit(workflow);
                            else {
                                member.cancel("close");
                                member.forget("close");
                            }
                        } catch (io.fginc.legio.JobRefusedException crossed) {
                            assertTrue(crossed.getMessage().contains("send it again"), crossed.getMessage());
                        } catch (IllegalStateException running) {
                            assertTrue(running.getMessage().contains("cancel it first"), running.getMessage());
                        }
                        Thread.sleep(20);
                    }
                    return null;
                }));
            }
            for (var call : calls) call.get();
        }
        workflows(node).submit(workflow);
        await("an end", () -> status(node, "close").state().terminal());
        workflows(node).forget("close");
        await("nothing left", () -> left(node).isEmpty());

        workflows(node).submit(workflow);
        var status = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(49_501L, value(node, status, "sum", 1));
        assertEquals(3, inserted().size());
    }

    /// A submission can record the workflow after another call deleted its definition. It then withdraws it:
    /// whoever reads it in between finds no workflow, and no error.
    @Test
    void aRecordAboutToBeWithdrawnIsNotAnError() throws Exception {
        var node = startAll();
        workflows(node).submit(mixed(node, "close", 3));
        var accepted = registry(node).read("close");
        awaitState(node, "close", State.SUCCEEDED);
        assertTrue(workflows(node).forget("close"));

        assertNotNull(registry(node).create("close", accepted.plan(), accepted.checkpoint()));
        var status = CompletableFuture.supplyAsync(() -> workflows(node).status("close"));
        var history = CompletableFuture.supplyAsync(() -> workflows(node).history("close"));
        Thread.sleep(300);
        for (var entry = registry(node).read("close");
                entry != null;
                entry = registry(node).read("close")) {
            registry(node).forget(entry);
        }
        assertNull(status.get(30, TimeUnit.SECONDS));
        assertNull(history.get(30, TimeUnit.SECONDS));
        assertNothingLeft(node);
    }

    /// A definition lost while the workflow goes on is not taken for a forgotten workflow.
    @Test
    void aLostDefinitionIsReported() throws Exception {
        var node = startAll();
        var receipt = workflows(node).submit(mixed(node, "close", 3));
        awaitState(node, "close", State.SUCCEEDED);
        var objects = node.<String, byte[]>memberMap("objects");
        for (String key : List.copyOf(objects.keySet())) {
            if (key.startsWith("definition/") && key.contains(receipt.definition())) objects.remove(key);
        }
        assertThrows(MissingArtifactException.class, () -> workflows(node).status("close"));
        assertThrows(MissingArtifactException.class, () -> workflows(node).history("close"));
    }

    /// The former conductor, believed dead, still computes a Dataset step when the workflow is forgotten, then
    /// accepted again.
    @Test
    void whatALateConductorWritesDoesNotStay() throws Exception {
        slots = 16; // for the tasks held by three attempts at once
        var node = startAll();
        var builder = named(node, "close");
        var input = builder.input("numbers", numbers(node), Long.class, Long.class);
        builder.dataset("tens", new Tens(calls, "tens", true, input));
        var workflow = builder.build();
        workflows(node).submit(workflow);
        await("the first attempt", () -> !calls("tens").isEmpty());
        var step =
                (Definition.DatasetStep) Progress.tasks(workflow.definition()).getFirst();
        var late = DatasetStepsTest.steps(nodes.get(1), workflow);
        var attempt = CompletableFuture.supplyAsync(() -> DatasetStepsTest.run(late, step));
        await("a second attempt", () -> status(node, "close").step("tens").attempts() == 2);
        await("its tasks", () -> calls("tens").values().stream().anyMatch(count -> count > 1));

        assertTrue(workflows(node).cancel("close"));
        awaitState(node, "close", State.CANCELLED);
        assertTrue(workflows(node).forget("close"));
        assertTrue(workflows(node).submit(workflow).created());
        await("the new attempt", () -> status(node, "close").step("tens").attempts() == 1);
        open("tens");
        var status = awaitState(node, "close", State.SUCCEEDED);
        var expected = new java.util.HashMap<Long, Long>();
        for (long i = 0; i < 100; i++) expected.merge(i % 10, 10 * i, Long::sum);
        assertEquals(
                expected,
                new java.util.HashMap<>(
                        node.<Long, Long>memberMap(status.step("tens").output())));

        String end = attempt.handle((given, refused) -> String.valueOf(refused == null ? given : refused))
                .join();
        assertTrue(end.contains("Workflow close was forgotten"), end);
        assertTrue(workflows(node).forget("close"));
        await("nothing left", () -> left(node).isEmpty());
    }

    // --- backups

    @Test
    void aWorkflowGoesOnFromABackupOlderThanItsExport() throws Exception {
        var node = startAll();
        var workflow = beyond(node);
        workflows(node).submit(workflow);
        awaitStep(node, "close", "tens", WorkflowStatus.StepState.SUCCEEDED);
        awaitCall("held", 256);
        node.backupMaps(tmp.resolve("backup"));
        open("held");
        var before = awaitState(node, "close", State.SUCCEEDED);
        assertEquals(300, inserted().size());
        crashAll();

        home = "blank-";
        var blank = startAll();
        blank.restoreMaps(tmp.resolve("backup"));
        assertNull(status(blank, "close"), "a backup does not hold the state of a workflow");
        assertTrue(workflows(blank).submit(workflow).created());
        var after = awaitState(blank, "close", State.SUCCEEDED);
        assertCalledOnce("first", 3);
        assertCalledOnce("tens", 3);
        var held = calls("held");
        for (long i = 0; i < 256; i++) assertEquals(1, held.get(i), "index " + i);
        assertEquals(49_500 + 299L, value(blank, after, "held", 299));
        assertEquals(300, inserted().size(), "the destination recognizes the export");
        assertEquals(before.step("base").child(), after.step("base").child());
        assertTrue(workflows(blank).forget("close"));
        assertNothingLeft(blank);
    }

    /// A step over before the backup, one that it cuts, and an export that comes after it.
    private Workflow beyond(LegioNode node) throws Exception {
        var workflow = named(node, "close");
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        var first = workflow.batch("first", 0, 3, new Sum(calls, "first", NEVER, 0, input), CREDITS);
        workflow.dataset("tens", new Tens(calls, "tens", false, first));
        var held = workflow.batch("held", 0, 300, new Sum(calls, "held", 256, 0, input), CREDITS);
        workflow.export("base", lines("base", held), "reporting", "daily_amounts");
        return workflow.build();
    }

    @Test
    void whatABackupHoldsOfAWorkflowCanBeForgotten() throws Exception {
        var node = startAll();
        workflows(node).submit(beyond(node));
        awaitStep(node, "close", "tens", WorkflowStatus.StepState.SUCCEEDED);
        awaitCall("held", 256);
        String child = status(node, "close").step("held").child();
        node.backupMaps(tmp.resolve("backup"));
        crashAll();

        home = "blank-";
        var blank = startAll();
        blank.restoreMaps(tmp.resolve("backup"));
        assertEquals(List.of(child), DurableBatches.on(blank, "objects").recover());
        assertTrue(workflows(blank).forget("close"));
        await("nothing left", () -> left(blank).isEmpty());
        assertNull(blank.jobs().status(child));
        assertEquals(List.of(), inserted());
    }

    @Test
    void aWorkflowCancelledBeforeTheBackupIsForgottenBeforeItRunsAgain() throws Exception {
        var node = startAll();
        var workflow = beyond(node);
        workflows(node).submit(workflow);
        awaitCall("held", 256);
        assertTrue(workflows(node).cancel("close"));
        awaitState(node, "close", State.CANCELLED);
        node.backupMaps(tmp.resolve("backup"));
        crashAll();

        home = "blank-";
        var blank = startAll();
        blank.restoreMaps(tmp.resolve("backup"));
        open("held");
        workflows(blank).submit(workflow);
        var again = awaitState(blank, "close", State.FAILED);
        assertTrue(again.step("held").error().contains("was cancelled"), again.toString());
        assertTrue(workflows(blank).forget("close"));
        assertTrue(workflows(blank).submit(workflow).created());
        awaitState(blank, "close", State.SUCCEEDED);
        assertEquals(300, inserted().size());
    }

    @Test
    void anOlderBackupChangesNothingInAClusterThatWentFurther() throws Exception {
        var node = startAll();
        workflows(node).submit(beyond(node));
        awaitStep(node, "close", "tens", WorkflowStatus.StepState.SUCCEEDED);
        awaitCall("held", 256);
        node.backupMaps(tmp.resolve("backup"));
        open("held");
        var before = awaitState(node, "close", State.SUCCEEDED);
        node.restoreMaps(tmp.resolve("backup"));
        assertEquals(before, status(node, "close"));
        assertEquals(49_500 + 299L, value(node, before, "held", 299));
        assertEquals(300, inserted().size());

        assertTrue(workflows(node).forget("close"));
        node.restoreMaps(tmp.resolve("backup"));
        assertNull(status(node, "close"));
        assertNothingLeft(node);
    }
}
