package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.ExportTask;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// A step that writes outside the cluster.
public record Write(Plan plan, List<Output<Row, Stored>> from, List<Output<Object, Row>> maps) implements ExportTask {
    public Write {
        from = List.copyOf(from);
        maps = List.copyOf(maps);
    }

    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        return plan.rows(new Inputs(in, from, maps));
    }
}
