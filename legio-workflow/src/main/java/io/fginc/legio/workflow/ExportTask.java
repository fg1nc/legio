package io.fginc.legio.workflow;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;

/// The rows of an export step. Implement it with a named record. Its components are its parameters, and those
/// declared [Output] are the steps it reads.
///
/// ```java
/// record ReportRows(Output<String, Double> report) implements ExportTask {
///     public Dataset<Row> rows(DatasetInputs in) {
///         return in.dataset(report).entries()
///                 .map(line -> Row.of(List.of("desk", "amount"), line.getKey(), line.getValue()));
///     }
/// }
/// ```
@FunctionalInterface
public interface ExportTask extends Serializable {
    /// Describes the rows, without computing them: no `collect`, no `write`. The same parameters must describe
    /// the same rows. Their order in the destination is not kept.
    ///
    /// @param in the outputs this record declares
    /// @return the rows, as the destination expects them
    Dataset<Row> rows(DatasetInputs in);
}
