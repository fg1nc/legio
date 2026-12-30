package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.Output;

/// Compares two dates of the positions.
public record Gap(Output<String, Position> before, Output<String, Position> after) implements BatchTask<String> {
    @Override
    public String apply(long index, BatchInputs in) {
        double[] sums = new double[2];
        in.map(before).forEach((key, position) -> sums[0] += position.amount());
        in.map(after).forEach((key, position) -> sums[1] += position.amount());
        return in.map(before).size() + " " + in.map(after).size() + " " + (sums[1] - sums[0]);
    }
}
