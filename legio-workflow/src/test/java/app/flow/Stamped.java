package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;
import java.util.UUID;

/// Breaks the rule that the same parameters give the same result, so that the test knows which attempt wrote
/// each entry.
public record Stamped(String calls, String step, boolean held, Output<Long, Long> from)
        implements DatasetTask<Long, String> {
    @Override
    public KeyedDataset<Long, String> plan(DatasetInputs in) {
        String stamp = UUID.randomUUID().toString();
        return in.dataset(from)
                .entries()
                .toKeyed(row -> row.getKey(), row -> Calls.pass(calls, step, row.getKey(), held, stamp));
    }
}
