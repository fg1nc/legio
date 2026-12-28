/** Sends the logs, metrics and traces of legio-server by OTLP. */
@SuppressWarnings("requires-automatic")
module io.fginc.legio.otlp {
    requires io.fginc.legio;
    requires io.fginc.legio.metrics;
    requires io.fginc.legio.otel;
    requires io.fginc.legio.reports;
    requires java.logging;
    requires org.slf4j;
    requires ch.qos.logback.classic;
    requires ch.qos.logback.core;
    requires io.opentelemetry.api;
    requires io.opentelemetry.exporter.internal;
    requires io.opentelemetry.sdk.common;
    requires io.opentelemetry.sdk;
    requires io.opentelemetry.sdk.logs;
    requires io.opentelemetry.sdk.metrics;
    requires io.opentelemetry.sdk.trace;
    requires io.opentelemetry.context;
    requires io.opentelemetry.sdk.autoconfigure;
    requires io.opentelemetry.sdk.autoconfigure.spi;

    provides io.fginc.legio.reports.spi.Telemetry.Provider with
            io.fginc.legio.otlp.OtlpProvider;
}
