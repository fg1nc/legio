package app.flow;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.ExportTask;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// One row per entry over `limit`. Throws on the entry `failing`: while the destination reads if the limit is under
/// -1, and an error if it is under -2.
public record Lines(String calls, String step, long limit, long failing, Output<Long, Long> from)
        implements ExportTask {
    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        if (failing == -2) return null;
        var entries = in.dataset(from).entries().filter(entry -> entry.getValue() > limit);
        return (limit < -1 ? entries.repartition(1) : entries).map(entry -> row(entry.getKey(), entry.getValue()));
    }

    private Row row(long index, long amount) {
        if (index == failing && limit < -2) throw new AssertionError("No line for " + index);
        if (index == failing) throw new IllegalArgumentException("No line for " + index);
        return Row.of(List.of("id", "amount"), index, Calls.pass(calls, step, index, false, amount));
    }
}
