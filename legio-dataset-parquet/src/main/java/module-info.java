/** Dataset sources and sinks for Parquet files; see {@code io.fginc.legio.DataSource} and {@code io.fginc.legio.DataSink}. */
module io.fginc.legio.dataset.parquet {
    requires transitive io.fginc.legio.dataset.client;
    requires io.fginc.legio.dataset.files;
    requires org.slf4j;

    exports io.fginc.legio.dataset.parquet;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.dataset.parquet.ParquetCapability;
}
