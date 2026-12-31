package io.fginc.legio.workflow;

import io.fginc.legio.JobRefusedException;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.batch.protocol.ParentBatches.Child;
import io.fginc.legio.workflow.Definition.BatchStep;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Usage;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/// Runs each batch step of a workflow as a durable batch, whose identifier follows from the workflow, the
/// step and its key. Every member that conducts the workflow therefore finds the same one.
///
/// @param classes frozen classes of the tasks, already verified, or null to only settle steps
/// @param keys key of each input and step
/// @param registration name of the registration of the workflow. Once forgotten and accepted again, it has
///     another one, so that what the former still writes does not meet the new
/// @param conducting false once this member must stop
record BatchSteps(
        MemberContext member,
        ParentBatches batches,
        Definition definition,
        ClassLoader classes,
        Map<String, String> keys,
        String registration,
        BooleanSupplier conducting) {
    private static final int KEY_CHARACTERS = 16;
    private static final Duration FIRST_PAUSE = Duration.ofMillis(50);
    private static final Duration LAST_PAUSE = Duration.ofSeconds(1);
    /// Time a batch waits, queued or without a job, before this member checks that it has one.
    private static final Duration WAITING = Duration.ofSeconds(20);
    /// Publications refused before the step fails: the rows then changed after the batch.
    private static final int PUBLICATIONS = 5;

    static String child(String workflow, String step, String key, String registration) {
        return workflow + "." + published(step, key, registration);
    }

    private static String published(String step, String key, String registration) {
        return step + "." + key.substring(0, KEY_CHARACTERS) + "." + registration;
    }

    String child(Definition.Task step) {
        return child(definition.id(), step.name(), keys.get(step.name()), registration);
    }

    /// Name of the published output of a step. Another definition of the step would have another one.
    String published(String step) {
        return published(step, keys.get(step), registration);
    }

    void pause(int turn) throws InterruptedException {
        long millis = FIRST_PAUSE.toMillis() << Math.min(turn, 10);
        member.scheduler().sleep(Duration.ofMillis(Math.min(millis, LAST_PAUSE.toMillis())));
    }

    void requireConducting() throws InterruptedException {
        if (!conducting.getAsBoolean()) throw new InterruptedException("This member stops conducting");
    }

    // --- running

    Progress.Step run(BatchStep step, Conductor.Report report) throws InterruptedException {
        String id = child(step);
        // The first look at once: a batch that comes from a backup has no job yet.
        long idle = member.clock().nanos() - WAITING.toNanos();
        int refused = 0;
        long attempts = 0;
        for (int turn = 0; ; turn++) {
            requireConducting();
            try {
                var child = batches.child(id);
                if (child == null) {
                    submit(step, id);
                    continue;
                }
                attempts = child.attempts();
                report.used(Usage.ofBatch(child.saved(), child.toExclusive() - child.fromInclusive(), child.failed()));
                if (child.failed() > step.toleratedFailures()) {
                    var first = firstFailure(id);
                    report.failed(attempts, Cause.INDICES, first == null ? null : first.type());
                    return failed(attempts, tooMany(step, child, first));
                }
                switch (child.state()) {
                    case SUCCEEDED, EXPIRED -> {
                        batches.publishValues(published(step.name()), id);
                        return new Progress.Step(StepState.SUCCEEDED, attempts, null);
                    }
                    case FAILED -> {
                        report.failed(attempts, Cause.CLUSTER, null);
                        return failed(attempts, child.error());
                    }
                    case CANCELLED -> {
                        report.failed(attempts, Cause.CANCELLED, null);
                        return failed(attempts, "Its batch " + id + " was cancelled");
                    }
                    case SUSPENDED ->
                        report.waits(Cause.PAUSED, child.error() == null ? "Its batch is paused" : child.error());
                    case WAITING -> {
                        report.waits(Cause.QUEUED, child.error());
                        if (member.clock().nanos() - idle < WAITING.toNanos()) break;
                        // Its submitter may have stopped before giving it a job.
                        idle = member.clock().nanos();
                        batches.resume(id);
                    }
                    case RUNNING -> {
                        if (child.error() == null) report.proceeds();
                        else report.waits(Cause.CLUSTER, child.error());
                        idle = member.clock().nanos();
                    }
                }
            } catch (LegioException unavailable) {
                // Includes a missing copy, which can come back with its machine or from a backup.
                if (unavailable instanceof JobRefusedException conflict
                        && conflict.reason() == JobRefusedException.Reason.CONFLICT) {
                    report.failed(attempts, Cause.TASK, type(conflict));
                    return failed(attempts, conflict.getMessage());
                }
                report.waits(Cause.UNAVAILABLE, unavailable.getMessage());
            } catch (IllegalStateException changed) {
                requireConducting(); // a member that stops refuses everything
                if (++refused == PUBLICATIONS) {
                    report.failed(attempts, Cause.CLUSTER, type(changed));
                    return failed(attempts, message(changed));
                }
                report.waits(Cause.UNAVAILABLE, changed.getMessage());
            } catch (RuntimeException | LinkageError failure) {
                requireConducting();
                report.failed(attempts, Cause.TASK, type(failure));
                return failed(attempts, message(failure));
            }
            pause(turn);
        }
    }

    private void submit(BatchStep step, String id) throws InterruptedException {
        var sources = new TreeMap<String, Snapshot>();
        for (var node : definition.nodes()) {
            if (!step.dependsOn().contains(node.name())) continue;
            sources.put(node.name(), source(node));
        }
        var task = (BatchTask<?>) Tasks.read(member, classes, step);
        var batch = new DurableBatch<>(
                step.fromInclusive(),
                step.toExclusive(),
                new BatchFunction<>(task),
                new FrozenCode(definition.code()),
                step.credits(),
                batches.output(id));
        try {
            batches.submit(id, batch, sources);
        } catch (JobRefusedException refused) {
            // A member that registers other types describes the same batch in another way. Follow it as it is.
            boolean ours = refused.reason() == JobRefusedException.Reason.CONFLICT && batches.child(id) != null;
            if (!ours) throw refused;
        }
    }

    /// {@return what gives this input, or this step once it succeeded}
    Snapshot source(Definition.Node node) {
        if (node instanceof Definition.Input input) return input.snapshot();
        var snapshot = batches.published(published(node.name()));
        if (snapshot == null) throw new LegioException("The output of step '" + node.name() + "' cannot be read");
        return snapshot;
    }

    static Progress.Step failed(long attempts, String error) {
        return new Progress.Step(StepState.FAILED, attempts, error == null ? "Its batch failed" : error);
    }

    static String message(Throwable failure) {
        return failure.getMessage() == null ? failure.toString() : failure.getMessage();
    }

    static String type(Throwable failure) {
        return failure.getClass().getName();
    }

    /// {@return one failure of this batch, or null if it cannot be read}
    private Batch.Failure<?> firstFailure(String id) {
        try {
            return batches.failure(id);
        } catch (RuntimeException unavailable) {
            return null;
        }
    }

    private static String tooMany(BatchStep step, Child child, Batch.Failure<?> failure) {
        String message = child.failed() + " of the " + child.saved() + " indices computed failed, "
                + step.toleratedFailures() + " tolerated";
        if (failure == null) return message;
        return message + ". Index " + failure.index() + ": " + failure.type() + ": " + failure.message();
    }

    // --- stopping

    long settle(BatchStep step) throws InterruptedException {
        String id = child(step);
        for (int turn = 0; ; turn++) {
            requireConducting();
            try {
                batches.cancel(id);
                var child = batches.child(id);
                return child == null ? 0 : child.attempts();
            } catch (SecurityException foreign) {
                return 0; // the step failed because of it, and this workflow has nothing to stop
            } catch (LegioException unavailable) {
                pause(turn);
            }
        }
    }
}
