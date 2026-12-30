package app.flow;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.ExportTask;
import io.fginc.legio.workflow.Output;
import java.util.List;

/// Exports the entries of a report.
public record ReportRows(Output<String, Double> report) implements ExportTask {
    @Override
    public Dataset<Row> rows(DatasetInputs in) {
        return in.dataset(report)
                .entries()
                .map(line -> Row.of(List.of("desk", "amount"), line.getKey(), line.getValue()));
    }
}
