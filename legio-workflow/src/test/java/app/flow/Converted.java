package app.flow;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;
import java.util.ServiceLoader;

/// Adds the positions by desk, at the rate of the frozen code. Its shuffle moves registered types.
public record Converted(String calls, Output<String, Position> positions) implements DatasetTask<Desk, Position> {
    @Override
    public KeyedDataset<Desk, Position> plan(DatasetInputs in) {
        return in.dataset(positions)
                .values()
                .toKeyed(position -> new Desk(position.desk()), position -> position)
                .reduceByKey((one, other) -> new Position(one.desk(), one.amount() + other.amount()))
                .mapValues(sum ->
                        new Position(sum.desk(), Calls.pass(calls, "converted", 0, false, sum.amount()) * rate()));
    }

    private static double rate() {
        return ServiceLoader.load(Rate.class).findFirst().orElseThrow().value();
    }
}
