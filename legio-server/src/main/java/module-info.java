@SuppressWarnings({"module", "requires-automatic"})
module io.fginc.legio.server {
    requires io.fginc.legio.operations;
    requires transitive io.fginc.legio;
    requires io.fginc.legio.batch;
    requires io.fginc.legio.compute;
    requires io.fginc.legio.workflow.yaml;
    requires io.fginc.legio.stream.client;
    requires io.fginc.legio.dataset.client;
    requires io.fginc.legio.jdbc.server;
    requires io.fginc.legio.files;
    requires io.fginc.legio.metrics;
    requires io.fginc.legio.reports;
    requires org.slf4j;
    requires ch.qos.logback.classic;
    requires ch.qos.logback.core;
    requires jdk.httpserver;
    requires jdk.management;

    uses io.fginc.legio.reports.spi.Telemetry.Provider;
    uses io.fginc.legio.server.spi.ServerExtension.Provider;

    exports io.fginc.legio.server.spi;
    exports io.fginc.legio.server to
            io.fginc.legio.examples;
}
