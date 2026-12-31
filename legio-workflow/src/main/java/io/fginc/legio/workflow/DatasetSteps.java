package io.fginc.legio.workflow;

import io.fginc.legio.LegioNode;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.Definition.DatasetStep;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.Consumer;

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

    Progress.Step run(DatasetStep step, Consumer<String> waiting) throws InterruptedException {
        String id = child(step);
        String name = batches.published(step.name());
        var parent = batches.batches();
        var classes = planning();
        var published = answered(waiting, () -> parent.published(name));
        for (int lost = 0; published == null; ) {
            long attempt = answered(waiting, () -> parent.attempt(id));
            String error;
            try {
                published = attempt(step, classes, name, parent.rows(id, attempt), waiting);
                break;
            } catch (LegioException | IllegalStateException failure) {
                error = BatchSteps.message(failure);
            } catch (ExecutionException failure) {
                // An exception of the task comes back at each attempt.
                boolean cluster = failure.getCause() instanceof LegioException;
                error = cluster
                        ? BatchSteps.message(failure.getCause())
                        : failure.getCause().toString();
                if (!cluster) lost = ATTEMPTS;
            } catch (Refusal refusal) {
                error = refusal.getMessage();
                lost = ATTEMPTS;
            }
            batches.requireConducting(); // a member that stops refuses everything
            discard(id, attempt);
            published = answered(waiting, () -> parent.published(name)); // by another member meanwhile
            if (published != null) break;
            if (++lost >= ATTEMPTS) return BatchSteps.failed(attempt, error);
            waiting.accept(error);
            batches.pause(lost);
        }
        var output = published;
        var format = classes.format();
        answered(
                waiting,
                () -> classes.run(() -> {
                    parent.expose(output, id, key -> StoredKeys.encode(format, format.fromBytes(key)));
                    return null;
                }));
        long attempts = answered(waiting, () -> parent.attempts(id));
        discard(id, attempts);
        return new Progress.Step(StepState.SUCCEEDED, attempts, null);
    }

    /// @throws ExecutionException with what the task or its job threw
    /// @throws IllegalStateException if the rows are not what the job wrote
    private Snapshot attempt(DatasetStep step, StepClasses classes, String name, String rows, Consumer<String> waiting)
            throws ExecutionException, InterruptedException, Refusal {
        var parent = batches.batches();
        var inputs = answered(waiting, () -> inputs(step));
        waiting.accept(null);
        long entries = compute(step, classes, inputs, rows);
        // A copy that lost entries meanwhile gave a wrong result.
        inputs(step);
        long keys =
                answered(waiting, () -> (long) batches.member().storedMap(rows).size());
        if (keys < entries) {
            throw new Refusal("Its dataset gives " + entries + " entries for " + keys
                    + " keys: reduce or group them, so that each key comes once");
        }
        if (keys > entries) throw new IllegalStateException("A task that ran again gave other keys");
        return answered(waiting, () -> parent.publish(name, rows, entries));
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
    private long compute(DatasetStep step, StepClasses classes, Map<String, String> inputs, String rows)
            throws ExecutionException, InterruptedException {
        return await(this.<DatasetTask<?, ?>, Long>started(step, classes, inputs, (task, in) -> {
            var result = task.plan(in);
            if (result == null) throw noDataset();
            return write(result, sink(rows));
        }));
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
    <T, R> CompletableFuture<R> started(
            Definition.Task step,
            StepClasses classes,
            Map<String, String> inputs,
            BiFunction<T, DatasetInputs, CompletableFuture<R>> job)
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
    <R> R await(CompletableFuture<R> job) throws ExecutionException, InterruptedException {
        try {
            while (true) {
                batches.requireConducting();
                try {
                    return batches.member().scheduler().await(job, LOOK);
                } catch (TimeoutException running) {
                    // looks again whether this member still conducts
                }
            }
        } finally {
            job.cancel(true);
        }
    }

    private static <K, V> CompletableFuture<Long> write(KeyedDataset<K, V> result, StepRows.Sink<K, V> sink) {
        return result.entries().writeAsync(sink);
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
    <T> T answered(Consumer<String> waiting, Callable<T> question) throws InterruptedException {
        for (int turn = 0; ; turn++) {
            batches.requireConducting();
            try {
                T answer = question.call();
                if (turn > 0) waiting.accept(null);
                return answer;
            } catch (LegioException unavailable) {
                waiting.accept(unavailable.getMessage());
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
        return answered(reason -> {}, () -> batches.batches().attempts(child(step)));
    }
}
