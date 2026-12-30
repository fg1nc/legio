package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Reads the positions in a Dataset step.
public record Exposure(double factor, Output<String, Position> positions) implements DatasetTask<String, Double> {
    @Override
    public KeyedDataset<String, Double> plan(DatasetInputs in) {
        return in.dataset(positions)
                .values()
                .toKeyed(Position::desk, position -> position.amount() * factor)
                .reduceByKey(Double::sum);
    }
}
