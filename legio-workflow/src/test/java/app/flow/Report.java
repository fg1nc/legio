package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Joins the results of a batch step and of a Dataset step.
public record Report(Output<Long, Double> losses, Output<String, Double> exposure)
        implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.dataset(losses)
                .values()
                .toKeyed(loss -> "total", loss -> loss)
                .reduceByKey(Double::sum)
                .join(in.dataset(exposure))
                .values()
                .toKeyed(pair -> "total", pair -> pair.left() + pair.right())
                .reduceByKey(Double::sum);
    }
}
