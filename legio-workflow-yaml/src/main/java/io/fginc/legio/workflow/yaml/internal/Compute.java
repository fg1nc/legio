package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// A step whose rows are kept: others read them, or they cost an exchange between the members.
public record Compute(Plan plan, List<Output<Row, Stored>> from, List<Output<Object, Row>> maps)
        implements DatasetTask<Row, Stored> {
    public Compute {
        from = List.copyOf(from);
        maps = List.copyOf(maps);
    }

    @Override
    public KeyedDataset<Row, Stored> plan(DatasetInputs in) {
        return plan.stored(new Inputs(in, from, maps));
    }
}
