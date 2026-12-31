package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.flow.Amount;
import app.flow.Joined;
import app.flow.Position;
import app.flow.Sum;
import io.fginc.legio.Member;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.workflow.Progress.Step;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/// The decisions on the steps, without any member. Steps are in the order of the definition, which is
/// alphabetical among those that are ready.
class ProgressTest {
    private static Member member(String uuid) {
        return new Member(uuid, "host-" + uuid, 5701, false);
    }

    private static final Step DONE = new Step(StepState.SUCCEEDED, 1, null);
    private static final Step FAILED = new Step(StepState.FAILED, 2, "No price");

    /// `a` gives to `b` and `c`, `d` reads both, `e` reads `d`, `f` reads `c`.
    private static Definition diamond() {
        var workflow = Workflow.named("test", new FrozenCode(Close.digest('c')));
        var input = workflow.input("in", Close.snapshot("positions", Close.digest('1')), String.class, Position.class);
        var a = workflow.batch("a", 0, 1, new Amount("", "", 0, 0, input), Close.CREDITS);
        var b = workflow.batch("b", 0, 1, new Sum("", "", 0, 0, a), Close.CREDITS);
        var c = workflow.batch("c", 0, 1, new Sum("", "", 0, 0, a), Close.CREDITS);
        var d = workflow.batch("d", 0, 1, new Joined("", "", b, c), Close.CREDITS);
        workflow.batch("e", 0, 1, new Sum("", "", 0, 0, d), Close.CREDITS);
        workflow.batch("f", 0, 1, new Sum("", "", 0, 0, c), Close.CREDITS);
        return workflow.build().definition();
    }

    private static final Definition DIAMOND = diamond();
    private static final List<String> NAMES =
            Progress.tasks(DIAMOND).stream().map(Definition.Node::name).toList();

    private static Progress end(Progress progress, String step, Step end) {
        return progress.with(Map.of(NAMES.indexOf(step), end)).advanced(DIAMOND);
    }

    private static void assertStates(Progress progress, String expected) {
        var seen = new StringBuilder();
        for (String name : NAMES.stream().sorted().toList()) {
            seen.append(progress.steps().get(NAMES.indexOf(name)).state().name().charAt(0));
        }
        assertEquals(expected, seen.toString());
    }

    @Test
    void aStepStartsOnceAllItReadsSucceeded() {
        var progress = Progress.first(DIAMOND, member("A"), 1_000);
        assertStates(progress, "RPPPPP");
        assertEquals(progress, progress.advanced(DIAMOND));
        progress = end(progress, "a", DONE);
        assertStates(progress, "SRRPPP");
        progress = end(progress, "c", DONE);
        assertStates(progress, "SRSPPR");
        progress = end(progress, "b", DONE);
        assertStates(progress, "SSSRPR");
        progress = end(end(progress, "d", DONE), "e", DONE);
        assertFalse(progress.over());
        assertEquals(State.RUNNING, progress.state(true));
        progress = end(progress, "f", DONE);
        assertTrue(progress.over());
        assertEquals(State.SUCCEEDED, progress.state(false));
    }

    @Test
    void aFailureBlocksWhatIsBelowAndNothingElse() {
        var progress = end(end(Progress.first(DIAMOND, member("A"), 1_000), "a", DONE), "b", FAILED);
        assertStates(progress, "SFRBBP");
        progress = end(progress, "c", DONE);
        assertStates(progress, "SFSBBR");
        // A step already over keeps its state.
        assertStates(end(progress, "b", DONE), "SFSBBR");
        progress = end(progress, "f", DONE);
        assertTrue(progress.over());
        assertEquals(State.FAILED, progress.state(false));
    }

    @Test
    void aCancellationLeavesOnlyTheStepsInProgressToStop() {
        var progress = end(Progress.first(DIAMOND, member("A"), 1_000), "a", DONE)
                .asCancelled()
                .advanced(DIAMOND);
        assertStates(progress, "SRRCCC");
        assertEquals(State.CANCELLING, progress.state(true));
        var cancelled = new Step(StepState.CANCELLED, 1, null);
        progress = end(end(progress, "b", cancelled), "c", cancelled);
        assertTrue(progress.over());
        assertEquals(State.CANCELLED, progress.state(false));
    }

    @Test
    void onlySoManyStepsRunAtOnce() {
        var workflow = Workflow.named("wide", new FrozenCode(Close.digest('c')));
        for (int i = 0; i < Progress.MAX_RUNNING + 3; i++) {
            workflow.batch("step-" + i, 0, 1, new app.flow.Counted(i), Close.CREDITS);
        }
        var definition = workflow.build().definition();
        var progress = Progress.first(definition, member("A"), 1_000);
        assertEquals(Progress.MAX_RUNNING, running(progress));
        progress = progress.with(Map.of(0, DONE, 1, FAILED)).advanced(definition);
        assertEquals(Progress.MAX_RUNNING, running(progress));
        assertEquals(
                1,
                progress.steps().stream()
                        .filter(step -> step.state() == StepState.PENDING)
                        .count());
    }

    private static long running(Progress progress) {
        return progress.steps().stream()
                .filter(step -> step.state() == StepState.RUNNING)
                .count();
    }

    @Test
    void theBytesGiveTheSameProgress() {
        var progress = end(end(Progress.first(DIAMOND, member("A"), 1_000), "a", DONE), "b", FAILED);
        assertEquals(progress, Progress.decode(progress.encode()));
        assertEquals(
                progress.asCancelled(), Progress.decode(progress.asCancelled().encode()));
        var history = progress.history()
                .cancelled(member("B"), 2_000)
                .takenOver(member("C"), WorkflowHistory.Cause.LEFT, 3_000)
                .decided(
                        progress.steps(),
                        List.of(
                                History.Event.waits(1, WorkflowHistory.Cause.QUEUED, 2_500),
                                History.Event.failed(2, 2_600, WorkflowHistory.Cause.TASK, 1, "app.No")),
                        Map.of(
                                0,
                                WorkflowHistory.Usage.ofBatch(3, 4, 1),
                                2,
                                new WorkflowHistory.Usage("job", 1, 2, 3, 4, 5, 6, 7, 8)),
                        4_000);
        assertEquals(4, history.events().size());
        assertEquals(
                progress.with(history), Progress.decode(progress.with(history).encode()));
        var longest = new Step(StepState.FAILED, 1, "é".repeat(5_000));
        assertTrue(longest.error().length() <= 301, "the record stays small");
        progress = end(progress, "c", longest);
        assertEquals(progress, Progress.decode(progress.encode()));
        byte[] bytes = progress.encode();
        bytes[3] = 9;
        assertThrows(RuntimeException.class, () -> Progress.decode(bytes));
    }

    @Test
    void aRecordWithoutHistoryStaysReadable() throws Exception {
        var bytes = new java.io.ByteArrayOutputStream();
        var out = new java.io.DataOutputStream(bytes);
        out.writeInt(1);
        out.writeBoolean(false);
        out.writeInt(1);
        out.writeUTF("SUCCEEDED");
        out.writeLong(2);
        io.fginc.legio.engine.Codec.writeString(out, null);
        var progress = Progress.decode(bytes.toByteArray());
        assertEquals(List.of(new Step(StepState.SUCCEEDED, 2, null)), progress.steps());
        assertEquals(History.unknown(1), progress.history());
        assertEquals(progress, Progress.decode(progress.encode()), "also once written again");
        var taken = progress.history().takenOver(member("B"), WorkflowHistory.Cause.LEFT, 5_000);
        assertEquals(5_000, taken.events().getFirst().from(), "nobody knows since when");
    }
}
