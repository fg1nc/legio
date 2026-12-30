package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Keeps the results over a limit.
public record Above(long limit, Output<Long, Long> from) implements DatasetTask<Long, Long> {
    @Override
    public KeyedDataset<Long, Long> plan(DatasetInputs in) {
        return in.dataset(from).filter((index, value) -> value > limit);
    }
}
