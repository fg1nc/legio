package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.desk.Desk;
import app.flow.Amount;
import app.flow.Joined;
import app.flow.Lines;
import app.flow.Position;
import app.flow.Sum;
import app.flow.Tens;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestCrash;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Event;
import io.fginc.legio.workflow.WorkflowHistory.Event.Kind;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/// The history of workflows that really ran, on three members with their disks.
class WorkflowHistoryTest extends WorkflowCluster {
    @AfterEach
    void repairDestinations() {
        Desk.reset();
    }

    /// `base`, then `held` that waits for [#open], then `join`.
    private void submit(LegioNode node, String id) throws Exception {
        load(node);
        var workflow = Workflow.named(id, code(node, "1"));
        var frozen = DurableBatches.on(node, "objects").freeze("today", "positions");
        var input = workflow.input("positions", frozen, String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var held = workflow.batch("held", 0, 10, new Sum(calls, "held", 0, 0, base), CREDITS);
        workflow.batch("join", 0, 10, new Joined(calls, "join", held, base), CREDITS);
        workflows(node).submit(workflow.build());
        awaitCall("held", 0);
        await(
                "what base consumed",
                () -> workflows(node).history(id).step("base").endedAt() != null);
    }

    private static List<Event> takeovers(WorkflowHistory history) {
        return history.events().stream()
                .filter(event -> event.kind() == Kind.TAKEOVER)
                .toList();
    }

    private static void awaitTakeovers(LegioNode node, int count) throws Exception {
        await(count + " takeovers", () -> {
            try {
                return takeovers(workflows(node).history("close")).size() == count;
            } catch (LegioException notYet) {
                return false;
            }
        });
    }

    /// Asks as a console does, from a member that may have neither the service nor this module.
    private static String asked(LegioNode node, String operation, String id) throws Exception {
        var directory = node.serviceDirectory();
        var target = directory.targets(Workflows.COORDINATION).getFirst();
        return new String(
                directory
                        .request(target, operation, id.getBytes(StandardCharsets.UTF_8))
                        .get(30, TimeUnit.SECONDS),
                StandardCharsets.UTF_8);
    }

    private static void assertOrdered(WorkflowHistory history) {
        var before = history.acceptedAt();
        for (String step : List.of("base", "held", "join")) {
            var span = history.step(step);
            assertFalse(span.startedAt().isBefore(before), span.toString());
            assertFalse(span.endedAt().isBefore(span.startedAt()), span.toString());
            before = span.endedAt();
        }
        assertEquals(before, history.decidedAt(), "the last step ends the workflow");
    }

    @Test
    void aTakeoverIsDatedAndSaysWhoConductedAndWhy() throws Exception {
        var node = startAll();
        submit(node, "close");
        var before = workflows(node).history("close");
        assertEquals("A", before.submitter());
        assertEquals("A", before.conductor());
        assertEquals(List.of(), takeovers(before));
        assertEquals(List.of("positions"), before.step("base").dependsOn());
        assertEquals(code(node, "1").digest(), before.code());
        var held = before.step("held").child();
        assertNotNull(held);
        assertEquals(status(node, "close").step("held").child(), held);
        assertEquals(300, before.step("base").usage().done());
        assertEquals(300, before.step("base").usage().total());
        assertNull(before.step("held").endedAt());
        assertNull(before.step("join").startedAt());

        nodes.remove(node);
        TestCrash.crash(node);
        open("held");
        var next = nodes.getFirst();
        awaitState(next, "close", State.SUCCEEDED);
        var history = workflows(next).history("close");
        assertOrdered(history);
        assertEquals("A", history.submitter());
        var takeover = takeovers(history).getFirst();
        assertEquals(1, takeovers(history).size());
        assertEquals(Cause.LEFT, takeover.cause());
        assertEquals(history.conductor(), takeover.member());
        assertNotEquals("A", takeover.member());
        assertEquals(before.addresses().get("A"), history.addresses().get("A"), "a member that left keeps its name");
        assertEquals(
                next.members().stream()
                        .filter(member -> member.uuid().equals(takeover.member()))
                        .map(member -> member.address().toString())
                        .findFirst()
                        .orElseThrow(),
                history.addresses().get(takeover.member()));
        assertFalse(takeover.from().isBefore(before.decidedAt()));
        assertTrue(takeover.until().isAfter(takeover.from()));
        assertEquals(before.step("base").startedAt(), history.step("base").startedAt());
        assertEquals(before.step("held").startedAt(), history.step("held").startedAt());

        String json = asked(next, WorkflowProvider.HISTORY, "close");
        assertTrue(json.contains("\"kind\":\"TAKEOVER\",\"step\":null"), json);
        assertTrue(json.contains("\"dependsOn\":[\"base\",\"held\"]"), json);
        assertEquals("", asked(next, WorkflowProvider.HISTORY, "unknown"));
        String list = asked(next, WorkflowProvider.LIST, "");
        assertTrue(list.contains("\"total\":1,\"workflows\":[{\"id\":\"close\",\"state\":\"SUCCEEDED\""), list);
        assertTrue(list.contains("\"takeovers\":1,\"steps\":{\"SUCCEEDED\":3}"), list);
        assertNull(workflows(next).history("unknown"));
        assertNull(Workflows.on(next, "objects2").history("close"), "the objects of another application");
    }

    /// The first file accepted is the one shown, until the workflow is forgotten.
    @Test
    void theFileStaysWithTheWorkflow() throws Exception {
        var node = startAll();
        load(node);
        var frozen = DurableBatches.on(node, "objects").freeze("today", "positions");
        var builder = Workflow.named("close", code(node, "1"));
        var input = builder.input("positions", frozen, String.class, Position.class);
        builder.batch("base", 0, 10, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var source = WorkflowSourceTest.source("steps: \"é\"");
        assertTrue(workflows(node).submit(builder.source(source).build()).created());
        assertFalse(workflows(node)
                .submit(builder.source(WorkflowSourceTest.source("# other")).build())
                .created());
        awaitState(node, "close", State.SUCCEEDED);

        crashAll();
        node = startAll();
        assertEquals(State.SUCCEEDED, status(node, "close").state());
        assertEquals(source, workflows(node).history("close").source());
        String json = asked(node, WorkflowProvider.HISTORY, "close");
        assertTrue(
                json.contains("\"file\":{\"name\":\"close-${day}\",\"values\":[{\"name\":\"day\","
                        + "\"text\":\"2026-12-24\",\"given\":true},"),
                json);
        assertTrue(json.contains("\"text\":\"steps: \\\"\\u00e9\\\"\",\"steps\":["), json);
        assertTrue(json.contains("\"reads\":[\"read.left\"],\"computedBy\":[\"sum\"]}"), json);
        for (int i = 0; i < 2; i++) {
            String list = asked(node, WorkflowProvider.LIST, "");
            assertTrue(list.contains("\"given\":false}],\"steps\":2},\"steps\":{\"SUCCEEDED\":1}}"), list);
        }

        assertTrue(workflows(node).forget("close"));
        assertNull(workflows(node).history("close"));
        assertTrue(workflows(node).submit(builder.source(null).build()).created());
        assertNull(workflows(node).history("close").source());
    }

    @Test
    void theStopOfEveryMemberKeepsTheHistoryAndLeavesItsMark() throws Exception {
        var node = startAll();
        submit(node, "close");
        var before = workflows(node).history("close");
        for (int stop = 1; stop <= 2; stop++) {
            crashAll();
            startAll();
            long attempts = stop + 1;
            await(
                    "attempt " + attempts,
                    () -> status(nodes.get(1), "close").step("held").attempts() == attempts);
            // The batch goes on by itself, maybe before a member conducts the workflow again.
            awaitTakeovers(nodes.get(1), stop);
        }
        open("held");
        awaitState(nodes.get(1), "close", State.SUCCEEDED);
        var history = workflows(nodes.get(1)).history("close");
        assertOrdered(history);
        assertEquals(before.step("base"), history.step("base"), "written before the stops");
        assertEquals(before.step("held").startedAt(), history.step("held").startedAt());
        assertEquals(3, history.step("held").attempts());
        assertEquals(2, takeovers(history).size());
        for (var takeover : takeovers(history)) {
            assertTrue(List.of(Cause.LEFT, Cause.RESTARTED).contains(takeover.cause()), takeover.toString());
            assertTrue(takeover.until().isAfter(takeover.from()), "nobody conducted meanwhile");
        }

        // Over, it stays as it is.
        crashAll();
        node = startAll();
        status(node, "close");
        assertEquals(history, workflows(node).history("close"));
    }

    @Test
    void aCancellationIsKeptWithTheMemberAsked() throws Exception {
        var node = startAll();
        submit(node, "close");
        assertTrue(workflows(nodes.get(1)).cancel("close"));
        awaitState(node, "close", State.CANCELLED);
        var history = workflows(node).history("close");
        var event = history.events().getLast();
        assertEquals(Kind.CANCELLATION, event.kind());
        assertEquals("B", event.member());
        assertNull(event.cause());
        assertNull(history.step("join").startedAt());
        assertEquals(StepState.CANCELLED, history.step("join").state());
        assertFalse(history.step("held").endedAt().isBefore(event.from()));
    }

    /// Each member looks all the time for workflows nobody conducts, even while it submits or cancels one.
    @Test
    void aMemberDoesNotTakeOverWhatItIsAboutToConduct() throws Exception {
        var node = startAll();
        load(node);
        var code = code(node, "1");
        var frozen = DurableBatches.on(node, "objects").freeze("today", "positions");
        var other = nodes.get(1);
        var over = new AtomicBoolean();
        var scans = Stream.of(node, other)
                .map(member -> Thread.ofVirtual().start(() -> {
                    var conducting = MemberContext.of(member)
                            .engine(WorkflowProvider.class)
                            .conducting();
                    while (!over.get()) conducting.scan();
                }))
                .toList();
        try {
            for (int i = 0; i < 10; i++) {
                String id = "close-" + i;
                var workflow = Workflow.named(id, code);
                var input = workflow.input("positions", frozen, String.class, Position.class);
                workflow.batch("held", 0, 1, new Amount(calls, "held", 0, 0, input), CREDITS);
                workflows(node).submit(workflow.build());
                assertTrue(workflows(other).cancel(id));
                awaitState(node, id, State.CANCELLED);
                var history = workflows(node).history(id);
                assertEquals(List.of(), takeovers(history), id);
                assertEquals("B", history.conductor());
            }
        } finally {
            over.set(true);
            for (var scan : scans) scan.join();
        }
    }

    @Test
    void aDestinationThatIsDownExplainsTheWaitWithoutItsSecrets() throws Exception {
        var node = startAll();
        load(node);
        Desk.broken = () -> new SQLException("Access denied: desk/" + Desk.PASSWORD);
        var workflow = Workflow.named("close", code(node, "1"));
        var frozen = DurableBatches.on(node, "objects").freeze("today", "positions");
        var input = workflow.input("positions", frozen, String.class, Position.class);
        var base = workflow.batch("base", 0, 300, new Amount(calls, "base", NEVER, 0, input), CREDITS);
        var tens = workflow.dataset("tens", new Tens(calls, "tens", false, base));
        workflow.export("publish", new Lines(calls, "publish", -1, -1, tens), "reporting", "daily_amounts");
        workflows(node).submit(workflow.build());
        await(
                "a long wait",
                () -> workflows(node).history("close").events().stream()
                        .anyMatch(event -> event.kind() == Kind.WAIT && event.until() == null));
        var events = workflows(node).history("close").events();
        var failure =
                events.stream().filter(event -> event.kind() == Kind.FAILURE).toList();
        assertEquals(1, failure.size(), events.toString());
        assertEquals("publish", failure.getFirst().step());
        assertEquals(Cause.DESTINATION, failure.getFirst().cause());
        assertEquals("java.sql.SQLException", failure.getFirst().error());
        assertTrue(failure.getFirst().count() > 1, failure.toString());
        String json = asked(nodes.get(1), WorkflowProvider.HISTORY, "close");
        assertTrue(json.contains("java.sql.SQLException"), json);
        assertFalse(json.contains(Desk.PASSWORD) || json.contains("Access denied"), json);
        assertFalse(json.contains("daily_amounts"), "the target stays in the definition: " + json);

        // The dataset it reads is measured.
        var usage = workflows(node).history("close").step("tens").usage();
        assertEquals(10, usage.done());
        assertNotNull(usage.job());
        assertTrue(usage.tasks() > 0 && usage.stageMillis() >= 0 && usage.shuffledBytes() > 0, usage.toString());
        assertTrue(workflows(node).cancel("close"));
        awaitState(node, "close", State.CANCELLED);
        assertTrue(workflows(node).history("close").events().stream().noneMatch(event -> event.until() == null));
    }
}
