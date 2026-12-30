package io.fginc.legio.workflow;

import io.fginc.legio.batch.DurableBatch;

/// The task of a batch step, as the function of a durable batch. Each output it reads is a snapshot named
/// after the step or the input that gives it.
record BatchFunction<T>(BatchTask<T> task) implements DurableBatch.Function<T> {
    @Override
    public T apply(long index, DurableBatch.Sources sources) throws Exception {
        return task.apply(index, new BatchInputs() {
            @Override
            public <K, V> DurableBatch.Source<K, V> map(Output<K, V> output) {
                return sources.map(output.name());
            }
        });
    }
}
