/** SQL queries on datasets; see {@code io.fginc.legio.sql.LegioSql}. */
@SuppressWarnings("requires-automatic") // Calcite, by its jars' names
module io.fginc.legio.sql {
    requires transitive io.fginc.legio.dataset.client;
    requires transitive io.fginc.legio.dataset.parquet;
    requires io.fginc.legio.dataset.jdbc;
    requires static org.apiguardian.api; // annotations of Calcite, read by the compiler only
    requires calcite.core;
    requires calcite.linq4j;
    requires com.google.common; // of Calcite, whose jar cannot ask for it

    exports io.fginc.legio.sql;

    provides io.fginc.legio.engine.MapArchive.Catalog with
            io.fginc.legio.sql.internal.SqlArchiveCatalog;
    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.sql.SqlCapability;
}
