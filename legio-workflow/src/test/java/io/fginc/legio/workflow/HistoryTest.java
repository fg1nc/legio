package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.Member;
import io.fginc.legio.workflow.History.Event;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Event.Kind;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/// What is kept, without any member.
class HistoryTest {
    private static Member member(String uuid) {
        return new Member(uuid, "host-" + uuid, 5701, false);
    }

    private static final List<Progress.Step> RUNNING =
            Collections.nCopies(3, new Progress.Step(StepState.RUNNING, 0, null));

    private static History decided(History history, long now, Event... facts) {
        return history.decided(RUNNING, List.of(facts), Map.of(), now);
    }

    @Test
    void aNoisyStepLosesItsOwnEventsNotThoseOfTheOthers() {
        var history = decided(
                        History.first(3, member("A"), 0),
                        1,
                        Event.waited(1, Cause.QUEUED, 0, 1),
                        Event.waited(2, Cause.PAUSED, 0, 1))
                .takenOver(member("B"), Cause.LEFT, 2);
        int noise = 2 * History.MAX_EVENTS;
        for (int i = 0; i < noise; i++) {
            history = decided(history, 10 + 2 * i, Event.waited(0, Cause.UNAVAILABLE, 9 + 2 * i, 10 + 2 * i));
        }
        assertEquals(History.MAX_EVENTS, history.events().size());
        assertEquals(noise + 3 - History.MAX_EVENTS, history.dropped());
        for (int step : List.of(1, 2, History.WHOLE)) {
            assertEquals(
                    1,
                    history.events().stream()
                            .filter(event -> event.step() == step)
                            .count());
        }
        assertEquals(10 + 2 * (noise - 1), history.events().getLast().until(), "the oldest go first");
    }

    @Test
    void theFailuresOfOneCauseMakeOneEvent() {
        var history = History.first(3, member("A"), 0);
        for (int attempt = 1; attempt <= 500; attempt++) {
            history = decided(
                    history, attempt, Event.failed(0, attempt, Cause.DESTINATION, attempt, "java.sql.SQLException"));
        }
        history = decided(
                history,
                600,
                Event.failed(1, 599, Cause.DESTINATION, 1, "java.sql.SQLException"),
                Event.failed(0, 600, Cause.TASK, 501, "java.lang.Error"));
        assertEquals(
                List.of(
                        new Event(Kind.FAILURE, 0, 1, 500, null, Cause.DESTINATION, 500, 500, "java.sql.SQLException"),
                        Event.failed(1, 599, Cause.DESTINATION, 1, "java.sql.SQLException"),
                        Event.failed(0, 600, Cause.TASK, 501, "java.lang.Error")),
                history.events());
    }

    @Test
    void aWaitThatLastedEndsWithTheLastDecisionOfItsConductor() {
        var history = decided(History.first(3, member("A"), 0), 5_000, Event.waits(0, Cause.QUEUED, 1_000));
        assertTrue(history.events().getFirst().lasts());
        var taken = history.takenOver(member("B"), Cause.SILENT, 16_000);
        assertEquals(
                List.of(
                        Event.waited(0, Cause.QUEUED, 1_000, 5_000),
                        new Event(Kind.TAKEOVER, History.WHOLE, 5_000, 16_000, "B", Cause.SILENT, 0, 0, null)),
                taken.events());
        assertEquals(
                new Event(Kind.CANCELLATION, History.WHOLE, 7_000, 7_000, "C", null, 0, 0, null),
                history.cancelled(member("C"), 7_000).events().getLast());
        // It is replaced by what the same conductor says next.
        assertEquals(List.of(), decided(history, 6_000).events());
    }

    @Test
    void onlyTheNameOfAClassIsKept() {
        for (String text : List.of("Access denied for desk/pa55", "a:b", "", "x".repeat(300), "a\nb")) {
            assertNull(Event.failed(0, 1, Cause.TASK, 1, text).error(), text);
        }
        for (String name : List.of("java.sql.SQLException", "app.desk.Archive$Once", "app.Task$$Lambda/0x01")) {
            assertEquals(name, Event.failed(0, 1, Cause.TASK, 1, name).error());
        }
    }

    @Test
    void theAddressOfAMemberStaysAsLongAsItsEvents() {
        var history = History.first(3, member("A"), 0);
        for (int i = 0; i < History.MAX_EVENTS + 5; i++) {
            history = history.takenOver(member("M" + i), Cause.LEFT, i);
        }
        assertEquals("host-A:5701", history.addresses().get("A"), "the member that accepted it");
        assertEquals("host-M304:5701", history.addresses().get("M304"));
        assertFalse(history.addresses().containsKey("M0"), "its event was dropped");
        assertTrue(history.addresses().size() <= History.MAX_EVENTS + 2);
    }
}
