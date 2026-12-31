package io.fginc.legio.workflow;

import io.fginc.legio.LegioNode;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetDiagnostics;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.Definition.DatasetStep;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.WorkflowHistory.Usage;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.ToLongFunction;

/// Runs each Dataset step as a Dataset job, from its beginning at each attempt.
///
/// An attempt writes in a map of its own. The first one whose complete map is published, under a name that
/// follows from the step and its key, gives the output: the others change nothing, even if they end later.
/// After the publication, nothing is computed again.
///
/// @param batches what the steps of both kinds share
/// @param objects prefix of the maps of the frozen objects
record DatasetSteps(LegioNode node, BatchSteps batches, String objects) {
    /// Attempts of one conductor that the cluster, not the task, made fail.
    private static final int ATTEMPTS = 3;
    static final Duration LOOK = Duration.ofSeconds(1);

    /// A result that no other attempt would improve.
    private static final class Refusal extends Exception {
        private static final long serialVersionUID = 1;

        Refusal(String message) {
            super(message);
        }
    }

    private String child(Definition.Task step) {
        return batches.child(step);
    }

    /// {@return the frozen classes, for the plans made here}
    StepClasses planning() {
        return StepClasses.planning(
                batches.member(),
                batches.batches(),
                batches.definition().id(),
                objects,
                batches.definition().code(),
                batches.classes());
    }

    Progress.Step run(DatasetStep step, Conductor.Report report) throws InterruptedException {
        String id = child(step);
        String name = batches.published(step.name());
        var parent = batches.batches();
        var classes = planning();
        var published = answered(report, () -> parent.published(name));
        for (int lost = 0; published == null; ) {
            long attempt = answered(report, () -> parent.attempt(id));
            String error;
            String type = null;
            var cause = Cause.CLUSTER;
            try {
                published = attempt(step, classes, name, parent.rows(id, attempt), report);
                break;
            } catch (LegioException | IllegalStateException failure) {
                error = BatchSteps.message(failure);
                type = BatchSteps.type(failure);
            } catch (ExecutionException failure) {
                // An exception of the task comes back at each attempt.
                boolean cluster = failure.getCause() instanceof LegioException;
                error = cluster
                        ? BatchSteps.message(failure.getCause())
                        : failure.getCause().toString();
                type = BatchSteps.type(failure.getCause());
                if (!cluster) {
                    cause = Cause.TASK;
                    lost = ATTEMPTS;
                }
            } catch (Refusal refusal) {
                error = refusal.getMessage();
                cause = Cause.TASK;
                lost = ATTEMPTS;
            }
            batches.requireConducting(); // a member that stops refuses everything
            report.failed(attempt, cause, type);
            discard(id, attempt);
            published = answered(report, () -> parent.published(name)); // by another member meanwhile
            if (published != null) break;
            if (++lost >= ATTEMPTS) return BatchSteps.failed(attempt, error);
            report.waits(Cause.CLUSTER, error);
            batches.pause(lost);
        }
        var output = published;
        var format = classes.format();
        answered(
                report,
                () -> classes.run(() -> {
                    parent.expose(output, id, key -> StoredKeys.encode(format, format.fromBytes(key)));
                    return null;
                }));
        long attempts = answered(report, () -> parent.attempts(id));
        discard(id, attempts);
        return new Progress.Step(StepState.SUCCEEDED, attempts, null);
    }

    /// @throws ExecutionException with what the task or its job threw
    /// @throws IllegalStateException if the rows are not what the job wrote
    private Snapshot attempt(DatasetStep step, StepClasses classes, String name, String rows, Conductor.Report report)
            throws ExecutionException, InterruptedException, Refusal {
        var parent = batches.batches();
        var inputs = answered(report, () -> inputs(step));
        report.proceeds();
        long entries = compute(step, classes, inputs, rows, report);
        // A copy that lost entries meanwhile gave a wrong result.
        inputs(step);
        long keys =
                answered(report, () -> (long) batches.member().storedMap(rows).size());
        if (keys < entries) {
            throw new Refusal("Its dataset gives " + entries + " entries for " + keys
                    + " keys: reduce or group them, so that each key comes once");
        }
        if (keys > entries) throw new IllegalStateException("A task that ran again gave other keys");
        return answered(report, () -> parent.publish(name, rows, entries));
    }

    /// {@return the map to read for each input or step the task names}
    Map<String, String> inputs(Definition.Task step) {
        var rows = new HashMap<String, String>();
        for (var node : batches.definition().nodes()) {
            if (!step.dependsOn().contains(node.name())) continue;
            rows.put(node.name(), batches.batches().rows(batches.source(node)));
        }
        return rows;
    }

    /// {@return the number of entries written}
    private long compute(
            DatasetStep step, StepClasses classes, Map<String, String> inputs, String rows, Conductor.Report report)
            throws ExecutionException, InterruptedException {
        return await(
                this.<DatasetTask<?, ?>>started(step, classes, inputs, (task, in) -> {
                    var result = task.plan(in);
                    if (result == null) throw noDataset();
                    return write(result, sink(rows));
                }),
                report);
    }

    private <K, V> StepRows.Sink<K, V> sink(String rows) {
        return new StepRows.Sink<>(rows, batches.definition().id(), objects, batches.registration());
    }

    static IllegalArgumentException noDataset() {
        return new IllegalArgumentException("Its plan gives no dataset");
    }

    /// Starts the job that a task describes, with the frozen classes.
    ///
    /// @param inputs map to read for each input or step the task names
    /// @throws ExecutionException with what the task threw, or what refused the job
    @SuppressWarnings("unchecked")
    <T> DatasetJob.Handle<Long> started(
            Definition.Task step,
            StepClasses classes,
            Map<String, String> inputs,
            BiFunction<T, DatasetInputs, DatasetJob.Handle<Long>> job)
            throws ExecutionException, InterruptedException {
        try {
            return classes.run(() -> {
                var datasets = Datasets.on(node).requiring(Workflows.COORDINATION);
                return job.apply((T) Tasks.read(batches.member(), classes, step), new DatasetInputs() {
                    @Override
                    public <K, V> KeyedDataset<K, V> dataset(Output<K, V> output) {
                        return datasets.<byte[], byte[]>fromMap(inputs.get(output.name()))
                                .entries()
                                .toKeyed(new StepRows.Key<K>(), new StepRows.Value<V>());
                    }

                    @Override
                    public <E> Dataset<E> read(DataSource<E, ?> source) {
                        return datasets.read(source);
                    }
                });
            });
        } catch (InterruptedException stopping) {
            throw stopping;
        } catch (Exception | LinkageError failure) {
            throw new ExecutionException(failure);
        }
    }

    /// Cancels the job if this member stops conducting.
    ///
    /// @return the number of entries written
    long await(DatasetJob.Handle<Long> tracked, Conductor.Report report)
            throws ExecutionException, InterruptedException {
        report.used(Usage.started(tracked.id()));
        var job = tracked.result();
        long entries = -1;
        try {
            while (true) {
                batches.requireConducting();
                try {
                    entries = batches.member().scheduler().await(job, LOOK);
                    return entries;
                } catch (TimeoutException running) {
                    // looks again whether this member still conducts
                }
            }
        } finally {
            boolean over = job.isDone(); // otherwise this member stops, and records nothing more
            job.cancel(true);
            if (over) used(tracked.id(), entries, report);
        }
    }

    /// Reads what a job consumed while the cluster still knows it. Without an answer, the step goes on.
    private void used(String job, long entries, Conductor.Report report) {
        try {
            var known = Datasets.on(node).jobDiagnostics(job);
            if (known.isPresent()) report.used(usage(known.get(), entries));
        } catch (RuntimeException unavailable) {
            // only the numbers are lost
        }
    }

    private static Usage usage(DatasetDiagnostics known, long entries) {
        return new Usage(
                known.job().id(),
                entries,
                -1,
                -1,
                known.job().tasks(),
                sum(known, DatasetDiagnostics.Stage::retries),
                sum(known, stage -> stage.durationMicros() < 0 ? -1 : stage.durationMicros() / 1_000),
                sum(known, DatasetDiagnostics.Stage::shuffleBytes),
                sum(known, DatasetDiagnostics.Stage::receivedBytes));
    }

    /// {@return the sum over the stages that measured it, or -1 if none did}
    private static long sum(DatasetDiagnostics known, ToLongFunction<DatasetDiagnostics.Stage> measure) {
        var measured = known.stages().values().stream()
                .mapToLong(measure)
                .filter(value -> value >= 0)
                .summaryStatistics();
        return measured.getCount() == 0 ? -1 : measured.getSum();
    }

    private static <K, V> DatasetJob.Handle<Long> write(KeyedDataset<K, V> result, StepRows.Sink<K, V> sink) {
        return result.entries().writeTracked(sink);
    }

    /// The rows of an attempt cut by a stop, or whose job goes on, stay until the workflow is forgotten.
    private void discard(String id, long attempt) {
        try {
            batches.batches().discard(id, attempt);
        } catch (LegioException unavailable) {
            // nobody reads them
        }
    }

    /// Asks again until the maps answer. A missing copy can come back with its machine or from a backup.
    <T> T answered(Conductor.Report report, Callable<T> question) throws InterruptedException {
        for (int turn = 0; ; turn++) {
            batches.requireConducting();
            try {
                T answer = question.call();
                if (turn > 0) report.proceeds();
                return answer;
            } catch (LegioException unavailable) {
                report.waits(Cause.UNAVAILABLE, unavailable.getMessage());
            } catch (InterruptedException | RuntimeException failure) {
                throw failure;
            } catch (Exception impossible) {
                throw new AssertionError(impossible);
            }
            batches.pause(turn);
        }
    }

    /// Its job stopped with the conductor that followed it, or goes on without effect.
    long settle(Definition.Task step) throws InterruptedException {
        return answered(Conductor.Report.NONE, () -> batches.batches().attempts(child(step)));
    }
}
