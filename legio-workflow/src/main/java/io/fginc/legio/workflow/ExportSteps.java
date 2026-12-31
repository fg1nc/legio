package io.fginc.legio.workflow;

import static java.nio.charset.StandardCharsets.US_ASCII;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.workflow.Definition.ExportStep;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.concurrent.ExecutionException;

/// Runs each export step as a Dataset job that writes one partition, under an identifier that follows from the
/// workflow, the step and its key. The destination knows it: whoever exports again after a stop finds the
/// export done, or does it once.
///
/// @param datasets what it shares with the Dataset steps
record ExportSteps(DatasetSteps datasets) {
    /// Attempts of one conductor that the cluster, not the task, made fail.
    private static final int ATTEMPTS = 3;
    private static final Duration FIRST_PAUSE = Duration.ofMillis(100);
    /// A wrong password is not tried more often.
    private static final Duration LAST_PAUSE = Duration.ofMinutes(1);

    /// Identifier of an export in its destination.
    static String writeId(String workflow, String step, String key) {
        return "wf-"
                + Definition.sha256(String.join("\n", workflow, step, key).getBytes(US_ASCII))
                        .substring(0, 32);
    }

    Progress.Step run(ExportStep step, Conductor.Report report) throws InterruptedException {
        var batches = datasets.batches();
        String id = batches.child(step);
        var classes = datasets.planning();
        int lost = 0;
        for (int turn = 0; ; turn++) {
            long attempt = datasets.answered(report, () -> batches.batches().attempt(id));
            String error;
            String type;
            var cause = Cause.CLUSTER;
            boolean over;
            try {
                export(step, classes, report);
                return new Progress.Step(StepState.SUCCEEDED, attempt, null);
            } catch (DestinationException failure) {
                error = failure.getMessage();
                type = failure.type();
                cause = Cause.DESTINATION;
                over = failure.refusal();
            } catch (LegioException failure) {
                error = BatchSteps.message(failure);
                type = BatchSteps.type(failure);
                over = ++lost >= ATTEMPTS;
            } catch (ExecutionException failure) {
                error = failure.getCause().toString();
                type = BatchSteps.type(failure.getCause());
                cause = Cause.TASK;
                over = true;
            }
            batches.requireConducting(); // a member that stops refuses everything
            report.failed(attempt, cause, type);
            if (over) return BatchSteps.failed(attempt, error);
            report.waits(cause, error);
            pause(turn);
        }
    }

    /// @throws DestinationException if the destination failed
    /// @throws LegioException if the cluster did, or the task with this exception
    /// @throws ExecutionException with what the task threw
    private void export(ExportStep step, StepClasses classes, Conductor.Report report)
            throws DestinationException, ExecutionException, InterruptedException {
        var batches = datasets.batches();
        var definition = batches.definition();
        var inputs = datasets.answered(report, () -> datasets.inputs(step));
        var sources = definition.nodes().stream()
                .filter(node -> step.dependsOn().contains(node.name()))
                .toList();
        var copies = datasets.answered(
                report, () -> sources.stream().map(batches::source).toList());
        var sink = ExportSink.of(step, definition.id(), datasets.objects(), copies);
        String writeId = writeId(definition.id(), step.name(), batches.keys().get(step.name()));
        try {
            var job = datasets.<ExportTask>started(step, classes, inputs, (task, in) -> {
                var rows = task.rows(in);
                if (rows == null) throw DatasetSteps.noDataset();
                // One partition, so that the destination shows all of one computation or nothing.
                return (rows.partitions() == 1 ? rows : rows.repartition(1)).writeTracked(writeId, sink);
            });
            if (!job.result().isDone()) report.proceeds(); // the destination answered
            datasets.await(job, report);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof DestinationException destination) throw destination;
            if (failure.getCause() instanceof LegioException cluster) throw cluster;
            throw failure;
        }
    }

    private void pause(int turn) throws InterruptedException {
        var batches = datasets.batches();
        long millis = Math.min(FIRST_PAUSE.toMillis() << Math.min(turn, 20), LAST_PAUSE.toMillis());
        long end = batches.member().clock().nanos() + Duration.ofMillis(millis).toNanos();
        while (true) {
            batches.requireConducting();
            long left = end - batches.member().clock().nanos();
            if (left <= 0) return;
            batches.member().scheduler().sleep(Duration.ofNanos(Math.min(left, DatasetSteps.LOOK.toNanos())));
        }
    }
}
