package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.Output;

/// Gives, for each index, the sum of the results of another step plus the index. Waits from `blocked` on, and
/// throws below `failing`.
public record Sum(String calls, String step, long blocked, long failing, Output<Long, Long> from)
        implements BatchTask<Long> {
    @Override
    public Long apply(long index, BatchInputs in) throws Exception {
        Calls.record(calls, step, index, index >= blocked);
        if (index < failing) throw new IllegalArgumentException("No price for " + index);
        long[] sum = {index};
        in.map(from).forEach((key, value) -> sum[0] += value);
        return sum[0];
    }
}
