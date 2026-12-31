package io.fginc.legio.workflow;

import static org.junit.jupiter.api.Assertions.*;

import app.desk.Desk;
import app.desk.Desk.Moment;
import app.desk.Reporting;
import app.flow.Lines;
import app.flow.Sum;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestCrash;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.workflow.WorkflowStatus.State;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Export steps on three members with their disks, to files and to a database that outlives them.
class ExportStepsTest extends WorkflowCluster {
    /// The rows of [#numbers].
    private static final List<String> ROWS =
            LongStream.range(0, 100).mapToObj(i -> i + "," + 10 * i).sorted().toList();

    private Connection database;
    private Path files;

    @BeforeEach
    void openDestinations() throws Exception {
        Desk.reset();
        Desk.database = "jdbc:h2:mem:" + UUID.randomUUID() + ";LOCK_TIMEOUT=500";
        database = Reporting.connect(); // kept open, since the database ends with its last connection
        execute("CREATE TABLE daily_amounts (id BIGINT, amount BIGINT)"); // no key: a second copy would show
        files = tmp.resolve("files");
    }

    @AfterEach
    void closeDestinations() throws Exception {
        Desk.reset();
        database.close();
    }

    private void execute(String sql) throws SQLException {
        try (var statement = database.createStatement()) {
            statement.execute(sql);
        }
    }

    private List<String> query(String sql) throws SQLException {
        var rows = new ArrayList<String>();
        try (var statement = database.createStatement();
                var found = statement.executeQuery(sql)) {
            while (found.next()) {
                String row = found.getString(1);
                for (int i = 2; i <= found.getMetaData().getColumnCount(); i++) row += "," + found.getString(i);
                rows.add(row);
            }
        }
        return rows.stream().sorted().toList();
    }

    private List<String> inserted() throws SQLException {
        return query("SELECT id, amount FROM daily_amounts");
    }

    /// The lines of the files a reader sees, without the header.
    private static List<String> shown(Path directory) throws Exception {
        if (!Files.isDirectory(directory)) return List.of();
        var lines = new ArrayList<String>();
        try (var listed = Files.list(directory)) {
            for (var file : listed.filter(file -> !file.getFileName().toString().matches("[._].*"))
                    .toList()) {
                var content = Files.readAllLines(file);
                lines.addAll(content.subList(Math.min(1, content.size()), content.size()));
            }
        }
        return lines.stream().sorted().toList();
    }

    private static Snapshot numbers(LegioNode node) throws Exception {
        node.<Long, Long>memberMap("numbers")
                .putAll(LongStream.range(0, 100).boxed().collect(Collectors.toMap(i -> i, i -> 10 * i)));
        return DurableBatches.on(node, "objects").freeze("numbers", "numbers");
    }

    private Workflow.Builder named(LegioNode node, String id) throws Exception {
        return Workflow.named(id, code(node, "1"));
    }

    private Lines lines(String step, Output<Long, Long> from) {
        return new Lines(calls, step, -1, -1, from);
    }

    /// The same rows to both destinations.
    private Workflow both(LegioNode node, String id) throws Exception {
        var workflow = named(node, id);
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        workflow.export("base", lines("base", input), "reporting", "daily_amounts");
        workflow.export("file", lines("file", input), "archive", files.toString());
        return workflow.build();
    }

    /// Only to the database.
    private Workflow base(LegioNode node, String id) throws Exception {
        var workflow = named(node, id);
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        workflow.export("base", lines("base", input), "reporting", "daily_amounts");
        return workflow.build();
    }

    private void assertExportedOnce(WorkflowStatus status) throws Exception {
        assertEquals(ROWS, inserted());
        assertEquals(ROWS, shown(files));
        // An operator finds each export in its destination with what the status shows.
        var base = status.step("base");
        assertEquals(
                List.of("100"),
                query("SELECT row_count FROM legio_commits WHERE part = 0 AND write_id = '" + base.child() + "'"));
        assertTrue(Files.readString(files.resolve("_SUCCESS"))
                .startsWith(status.step("file").child() + " 1 .csv written"));
        for (var step : status.steps()) assertNull(step.output());
    }

    private static void awaitReached(Desk.Hold hold) throws Exception {
        await("the moment", hold::reached);
    }

    // --- what is written

    @Test
    void rowsReachAFileAndADatabase() throws Exception {
        var node = startAll();
        var workflow = both(node, "close");
        workflows(node).submit(workflow);
        var status = awaitState(nodes.get(1), "close", State.SUCCEEDED);
        assertExportedOnce(status);
        for (var step : status.steps()) {
            assertEquals(new WorkflowStatus.Step(step.name(), StepState.SUCCEEDED, step.child(), 1, null, null), step);
        }
        assertCalledOnce("base", 100);

        // The same request changes nothing. Another identifier is another export.
        assertFalse(workflows(nodes.get(2)).submit(workflow).created());
        assertEquals(ROWS, inserted());
        workflows(node).submit(base(node, "again"));
        awaitState(node, "again", State.SUCCEEDED);
        assertEquals(200, inserted().size());
    }

    @Test
    void anExportReadsStepsAndCanBeEmpty() throws Exception {
        var node = startAll();
        var workflow = named(node, "close");
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        var sum = workflow.batch("sum", 0, 3, new Sum(calls, "sum", NEVER, 0, input), CREDITS);
        workflow.export("base", lines("base", sum), "reporting", "daily_amounts");
        workflow.export("file", new Lines(calls, "file", 1_000_000, -1, sum), "archive", files.toString());
        workflows(node).submit(workflow.build());
        awaitState(node, "close", State.SUCCEEDED);
        assertEquals(List.of("0,49500", "1,49501", "2,49502"), inserted());
        assertEquals(List.of(), shown(files));
        assertTrue(Files.exists(files.resolve("_SUCCESS")));
    }

    // --- stops

    @ParameterizedTest
    @EnumSource(Moment.class)
    void theStopOfEveryMemberAtAnyMomentLeavesOneExport(Moment moment) throws Exception {
        var node = startAll();
        var hold = Desk.hold(moment, 2);
        workflows(node).submit(both(node, "close"));
        awaitReached(hold);
        crashAll();
        hold.end(true);
        assertTrue(inserted().isEmpty() || inserted().equals(ROWS), "a part of the rows");
        assertTrue(shown(files).isEmpty() || shown(files).equals(ROWS), "a part of the rows");

        startAll();
        var status = awaitState(nodes.get(1), "close", State.SUCCEEDED);
        assertExportedOnce(status);
        for (var step : status.steps()) assertEquals(2, step.attempts(), step.name());
    }

    /// The former conductor, believed dead, ends its export beside the one of its successor.
    @ParameterizedTest
    @EnumSource(
            value = Moment.class,
            names = {"PREPARED", "ROW", "COMMIT"})
    void aLateConductorDoesNotExportTwice(Moment moment) throws Exception {
        var node = startAll();
        var hold = Desk.hold(moment, 2);
        workflows(node).submit(both(node, "close"));
        awaitReached(hold);
        nodes.remove(node);
        TestCrash.crash(node);
        var next = nodes.getFirst();
        await("a second attempt", () -> status(next, "close").step("base").attempts() >= 2);
        hold.end(false);
        assertExportedOnce(awaitState(next, "close", State.SUCCEEDED));
        await(
                "the end of the jobs",
                () -> Datasets.on(next).jobs().stream().noneMatch(job -> job.status() == DatasetJob.Status.RUNNING));
        assertEquals(ROWS, inserted());
        assertEquals(ROWS, shown(files));
    }

    // --- failures of the destination

    /// Everything the members wrote on their disks.
    private boolean onDisk(String text) throws Exception {
        for (String name : VOTERS) {
            try (var walked = Files.walk(tmp.resolve(name))) {
                for (var file : walked.filter(Files::isRegularFile).toList()) {
                    if (new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1).contains(text)) return true;
                }
            }
        }
        return false;
    }

    private static final class Logged extends Handler {
        private final StringBuffer text = new StringBuffer();

        @Override
        public void publish(LogRecord record) {
            text.append(record.getMessage()).append('\n');
            for (var cause = record.getThrown(); cause != null; cause = cause.getCause()) {
                text.append(cause).append('\n');
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    @Test
    void aDestinationThatComesBackReceivesTheExportAndItsSecretsStayThere() throws Exception {
        var logged = new Logged();
        var root = Logger.getLogger("");
        var level = root.getLevel();
        root.addHandler(logged);
        root.setLevel(Level.FINE);
        try {
            var node = startAll();
            Desk.broken = () -> new SQLException(
                    "Access denied: desk/" + Desk.PASSWORD, "28000", new IllegalStateException(Desk.PASSWORD));
            var workflow = base(node, "close");
            workflows(node).submit(workflow);
            await("many attempts", () -> status(node, "close").step("base").attempts() > 4);
            await("the reason", () -> status(node, "close").step("base").error() != null);
            var step = status(node, "close").step("base");
            assertEquals(StepState.RUNNING, step.state());
            assertEquals(
                    "Destination 'reporting' fails: java.sql.SQLException caused by java.lang.IllegalStateException",
                    step.error());
            // Also when it fails on the member that writes.
            var hold = Desk.hold(Moment.PREPARED, 1);
            Desk.broken = null;
            awaitReached(hold);
            Desk.broken = () -> new SQLException(Desk.PASSWORD);
            hold.end(false);
            await(
                    "a failed job",
                    () -> Datasets.on(node).jobs().stream()
                            .anyMatch(job -> job.error() != null && job.error().contains("'reporting' fails")));
            for (var job : Datasets.on(node).jobs()) {
                assertFalse(String.valueOf(job.error()).contains(Desk.PASSWORD), job.toString());
            }
            assertEquals(List.of(), inserted());

            Desk.broken = null;
            awaitState(node, "close", State.SUCCEEDED);
            assertEquals(ROWS, inserted());
            crashAll();
            assertTrue(onDisk("daily_amounts"), "the definition is searched as it is written");
            assertFalse(onDisk(Desk.PASSWORD));
            assertFalse(logged.text.toString().contains(Desk.PASSWORD));
            assertTrue(logged.text.toString().contains("Workflow close SUCCEEDED"), "the log is searched");
        } finally {
            root.setLevel(level);
            root.removeHandler(logged);
        }
    }

    @Test
    void aRefusalOrAFailedRowEndsTheStepAndLeavesTheOtherBranches() throws Exception {
        Files.createDirectories(files);
        Files.writeString(files.resolve("part-00000.csv"), "another export\n");
        var node = startAll();
        var workflow = named(node, "close");
        var input = workflow.input("numbers", numbers(node), Long.class, Long.class);
        workflow.export("base", lines("base", input), "reporting", "daily_amounts");
        workflow.export("taken", lines("taken", input), "archive", files.toString());
        workflow.export("unexpected", lines("unexpected", input), "reporting", "salaries");
        workflow.export("nothing", lines("nothing", input), "archive", "nothing");
        workflow.export("once", lines("once", input), "archive", "once");
        workflow.export("row", new Lines(calls, "row", -1, 50, input), "reporting", "daily_amounts");
        workflow.export("error", new Lines(calls, "error", -3, 50, input), "reporting", "daily_amounts");
        workflow.export("deaf", new Lines(calls, "deaf", -2, 50, input), "archive", "deaf");
        workflow.export("plan", new Lines(calls, "plan", -1, -2, input), "reporting", "daily_amounts");
        workflows(node).submit(workflow.build());
        var status = awaitState(node, "close", State.FAILED);

        assertEquals(StepState.SUCCEEDED, status.step("base").state());
        assertEquals(ROWS, inserted(), "nothing of the row export");
        assertEquals("another export\n", Files.readString(files.resolve("part-00000.csv")));
        String noLine = "java.lang.IllegalArgumentException: No line for 50";
        var errors = Map.of(
                "taken",
                "Destination 'archive' refuses: java.lang.IllegalStateException: " + files
                        + " already holds 1 files of an earlier write: choose another directory, or overwrite",
                "unexpected",
                "Destination 'reporting' refuses: java.lang.IllegalArgumentException",
                "nothing",
                "Destination 'archive' opens nothing",
                "once",
                "Destination 'archive' gives a app.desk.Archive$Once, which is not repeatable: an export that starts"
                        + " again could be written twice",
                "row",
                noLine,
                "error",
                "java.lang.AssertionError: No line for 50",
                "deaf",
                noLine,
                "plan",
                "java.lang.IllegalArgumentException: Its plan gives no dataset");
        errors.forEach((name, error) -> {
            var step = status.step(name);
            assertEquals(new WorkflowStatus.Step(name, StepState.FAILED, step.child(), 1, error, null), step);
        });
    }

    @Test
    void rowsReadFromADamagedCopyAreNotKept() throws Exception {
        slots = 16;
        var node = startAll();
        var hold = Desk.hold(Moment.ROW, 1);
        var frozen = numbers(node);
        workflows(node).submit(base(node, "close"));
        awaitReached(hold);
        var copy = node.<byte[], byte[]>memberMap(
                ParentBatches.on(node, "objects", "close").rows(frozen));
        var entry = copy.entrySet().iterator().next();
        copy.remove(entry.getKey());
        hold.end(false);
        await("the reason", () -> {
            String error = status(node, "close").step("base").error();
            return error != null && error.contains("numbers");
        });
        assertEquals(List.of(), inserted());

        copy.put(entry.getKey(), entry.getValue());
        awaitState(node, "close", State.SUCCEEDED);
        assertEquals(ROWS, inserted());
    }

    // --- cancellation

    @Test
    void aDeadDestinationDoesNotPreventTheCancellation() throws Exception {
        var node = startAll();
        Desk.broken = () -> new SQLException("down");
        workflows(node).submit(both(node, "close"));
        await("attempts", () -> status(node, "close").step("base").attempts() > 1);
        assertTrue(workflows(nodes.get(1)).cancel("close"));
        var status = awaitState(node, "close", State.CANCELLED);
        var step = status.step("base");
        assertEquals(StepState.CANCELLED, step.state());
        assertEquals("It had started: its destination can have received all of it", step.error());
        assertNotNull(step.child());
        Desk.broken = null;
        crashAll();
        startAll();
        assertEquals(status, status(nodes.getFirst(), "close"));
        assertEquals(List.of(), inserted());
    }

    @Test
    void aCancellationDuringTheWriteLeavesAllTheRowsOrNone() throws Exception {
        var node = startAll();
        var hold = Desk.hold(Moment.ROW, 2);
        workflows(node).submit(both(node, "close"));
        awaitReached(hold);
        assertTrue(workflows(nodes.get(1)).cancel("close"));
        awaitState(node, "close", State.CANCELLED);
        hold.end(false);
        await(
                "the end of the jobs",
                () -> Datasets.on(node).jobs().stream().noneMatch(job -> job.status() == DatasetJob.Status.RUNNING));
        Thread.sleep(500); // for the transaction that nobody waits for
        assertTrue(inserted().isEmpty() || inserted().equals(ROWS), "a part of the rows");
        assertTrue(shown(files).isEmpty() || shown(files).equals(ROWS), "a part of the rows");
    }

    // --- members without the destination

    @Test
    void everyMemberThatComputesNeedsTheDestination() throws Exception {
        Desk.absent = true;
        var node = startAll();
        var workflow = base(node, "close");
        var refused =
                assertThrows(JobRefusedException.class, () -> workflows(node).submit(workflow));
        assertEquals(JobRefusedException.Reason.UNAVAILABLE, refused.reason());
        assertTrue(
                refused.getMessage()
                        .contains("put the destination 'reporting' on every member that computes: [A, B, C] lack it"),
                refused.getMessage());
        assertNull(workflows(node).status("close"));
    }

    @Test
    void onlyAMemberWithTheDestinationTakesTheWorkflowOver() throws Exception {
        var node = startAll();
        var hold = Desk.hold(Moment.ROW, 1);
        workflows(node).submit(base(node, "close"));
        awaitReached(hold);
        crashAll();
        hold.end(true);

        Desk.absent = true;
        var waiting = new CountDownLatch(1);
        var warnings = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage().equals("Workflow close waits for a member with the destination 'reporting'")) {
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
            startAll();
            assertTrue(waiting.await(90, TimeUnit.SECONDS), "nobody waits");
        } finally {
            log.removeHandler(warnings);
        }
        assertEquals(1, status(nodes.getFirst(), "close").step("base").attempts());
        crashAll();
        Desk.absent = false;
        startAll();
        awaitState(nodes.getFirst(), "close", State.SUCCEEDED);
        assertEquals(ROWS, inserted());
    }
}
