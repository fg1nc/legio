/** Dataset sources and sinks for CSV files; see {@code io.fginc.legio.DataSource} and {@code io.fginc.legio.DataSink}. */
module io.fginc.legio.dataset.csv {
    requires transitive io.fginc.legio.dataset.client;
    requires de.siegmar.fastcsv;
    requires io.fginc.legio.dataset.files;
    requires org.slf4j;

    exports io.fginc.legio.dataset.csv;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.dataset.csv.CsvCapability;
}
