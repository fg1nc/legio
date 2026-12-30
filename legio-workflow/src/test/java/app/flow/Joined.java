package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.Output;

/// Adds the results of two steps, index by index.
public record Joined(String calls, String step, Output<Long, Long> left, Output<Long, Long> right)
        implements BatchTask<Long> {
    @Override
    public Long apply(long index, BatchInputs in) throws Exception {
        Calls.record(calls, step, index, false);
        return in.map(left).get(index) + in.map(right).get(index);
    }
}
