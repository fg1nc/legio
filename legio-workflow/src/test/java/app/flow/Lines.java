package app.flow;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.ExportTask;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// One row per entry over `limit`. Throws on the entry `failing`, an error if there is no limit.
public record Lines(String calls, String step, long limit, long failing, Output<Long, Long> from)
        implements ExportTask {
    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        if (failing == -2) return null;
        return in.dataset(from)
                .entries()
                .filter(entry -> entry.getValue() > limit)
                .map(entry -> row(entry.getKey(), entry.getValue()));
    }

    private Row row(long index, long amount) {
        if (index == failing && limit < -1) throw new AssertionError("No line for " + index);
        if (index == failing) throw new IllegalArgumentException("No line for " + index);
        return Row.of(List.of("id", "amount"), index, Calls.pass(calls, step, index, false, amount));
    }
}
