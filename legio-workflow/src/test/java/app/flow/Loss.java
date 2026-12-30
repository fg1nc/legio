package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.Output;

/// Reads the positions in a batch step.
public record Loss(long seed, String desk, Output<String, Position> positions) implements BatchTask<Double> {
    @Override
    public Double apply(long index, BatchInputs in) {
        return in.map(positions).get(desk).amount() * (seed + index);
    }
}
