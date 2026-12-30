package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.Output;

/// Reads one position per index. Waits from `blocked` on, and throws below `failing`.
public record Amount(String calls, String step, long blocked, long failing, Output<String, Position> positions)
        implements BatchTask<Long> {
    @Override
    public Long apply(long index, BatchInputs in) throws Exception {
        Calls.record(calls, step, index, index >= blocked);
        if (index < failing) throw new IllegalArgumentException("No price for " + index);
        var all = in.map(positions);
        return (long) all.get("p" + index % all.size()).amount();
    }
}
