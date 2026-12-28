@SuppressWarnings("requires-automatic")
module io.fginc.legio.console {
    requires io.fginc.legio.operations;
    requires io.fginc.legio;
    requires io.fginc.legio.collections;
    requires io.fginc.legio.files;
    requires io.fginc.legio.cli;
    requires io.fginc.legio.reports;
    requires io.fginc.legio.sql;
    requires io.fginc.legio.dataset.parquet;
    requires io.fginc.legio.dataset.jdbc;
    requires org.slf4j;
    requires ch.qos.logback.classic;
    requires ch.qos.logback.core;
    requires info.picocli;
    requires org.jline;
    requires info.picocli.shell.jline3;
    requires jdk.httpserver;
    requires java.net.http;

    opens io.fginc.legio.console to
            info.picocli;
}
