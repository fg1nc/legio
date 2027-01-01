/** Shared reports for HTTP and embedded commands. */
@SuppressWarnings("module")
module io.fginc.legio.reports {
    requires io.fginc.legio.operations;
    requires transitive io.fginc.legio;
    requires static io.fginc.legio.compute;
    requires io.fginc.legio.files;
    requires io.fginc.legio.dataset.client;
    requires io.fginc.legio.metrics;
    requires java.net.http;
    requires jdk.httpserver;
    requires info.picocli;

    exports io.fginc.legio.reports to
            io.fginc.legio.server,
            io.fginc.legio.console;
    exports io.fginc.legio.reports.spi to
            io.fginc.legio.server,
            io.fginc.legio.otlp;

    provides io.fginc.legio.ClusterInfo.Renderer with
            io.fginc.legio.reports.Banner;
    provides io.fginc.legio.spi.ValueRenderer with
            io.fginc.legio.reports.ValueText;
}
