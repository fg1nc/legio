package io.fginc.legio.workflow;

import java.util.function.Consumer;

/// The work of a conductor, by kind of step.
record Steps(BatchSteps batches, DatasetSteps datasets, ExportSteps exports) implements Conductor.Work {
    @Override
    public Progress.Step run(Definition.Task step, Consumer<String> waiting) throws InterruptedException {
        return switch (step) {
            case Definition.BatchStep batch -> batches.run(batch, waiting);
            case Definition.DatasetStep dataset -> datasets.run(dataset, waiting);
            case Definition.ExportStep export -> exports.run(export, waiting);
        };
    }

    @Override
    public long settle(Definition.Task step) throws InterruptedException {
        return switch (step) {
            case Definition.BatchStep batch -> batches.settle(batch);
            case Definition.DatasetStep dataset -> datasets.settle(dataset);
            case Definition.ExportStep export -> datasets.settle(export);
        };
    }
}
