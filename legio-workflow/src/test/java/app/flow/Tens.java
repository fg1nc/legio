package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Adds the results whose indices end with the same digit. Waits, if `held`, before it gives the sums.
public record Tens(String calls, String step, boolean held, Output<Long, Long> from)
        implements DatasetTask<Long, Long> {
    @Override
    public KeyedDataset<Long, Long> plan(DatasetInputs in) {
        return in.dataset(from)
                .entries()
                .toKeyed(row -> row.getKey() % 10, row -> row.getValue())
                .reduceByKey(Long::sum)
                .entries()
                .toKeyed(sum -> sum.getKey(), sum -> Calls.pass(calls, step, sum.getKey(), held, sum.getValue()));
    }
}
