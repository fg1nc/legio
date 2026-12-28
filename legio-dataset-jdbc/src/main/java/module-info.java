/** Dataset sources and sinks for database tables through JDBC; see {@code io.fginc.legio.DataSource} and {@code io.fginc.legio.DataSink}. */
module io.fginc.legio.dataset.jdbc {
    requires transitive io.fginc.legio.dataset.client;
    requires transitive java.sql;
    requires org.slf4j;

    exports io.fginc.legio.dataset.jdbc;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.dataset.jdbc.JdbcCapability;
}
