package app.flow;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;

/// Fails in the way it is told.
public record Broken(String calls, String how, Output<Long, Long> from) implements DatasetTask<Long, Long> {
    @Override
    public KeyedDataset<Long, Long> plan(DatasetInputs in) {
        var rows = in.dataset(from);
        return switch (how) {
            case "throws" ->
                rows.mapValues(value -> {
                    throw new IllegalArgumentException("No price");
                });
            case "cluster" ->
                rows.filter((index, value) -> index == 0).mapValues(value -> {
                    Calls.pass(calls, how, 0, false, value);
                    throw new LegioException("The disk is full");
                });
            case "twice" -> rows.values().toKeyed(value -> 0L, value -> value);
            case "null" -> rows.mapValues(value -> null);
            case "cache" -> rows.cache();
            default -> null;
        };
    }
}
