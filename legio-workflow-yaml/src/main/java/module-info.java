/** Workflows described in YAML files; see {@code io.fginc.legio.workflow.yaml.WorkflowFile}. */
module io.fginc.legio.workflow.yaml {
    requires transitive io.fginc.legio.workflow;
    requires io.fginc.legio.dataset.csv;
    requires io.fginc.legio.dataset.jdbc;
    requires io.fginc.legio.dataset.parquet;
    requires org.slf4j;
    requires org.snakeyaml.engine;

    exports io.fginc.legio.workflow.yaml;

    // The members serialize the records of the steps.
    opens io.fginc.legio.workflow.yaml.internal;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.workflow.yaml.internal.CsvFolder,
            io.fginc.legio.workflow.yaml.internal.ParquetFolder,
            io.fginc.legio.workflow.yaml.internal.JdbcTables,
            io.fginc.legio.workflow.yaml.internal.MapEntries;
}
