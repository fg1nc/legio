package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Adds two steps key by key.
public record Both(Output<Long, Long> left, Output<Long, Long> right) implements DatasetTask<Long, Long> {
    @Override
    public KeyedDataset<Long, Long> plan(DatasetInputs in) {
        return in.dataset(left).join(in.dataset(right)).mapValues(pair -> pair.left() + pair.right());
    }
}
