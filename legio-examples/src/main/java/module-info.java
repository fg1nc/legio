@SuppressWarnings("requires-automatic")
open module io.fginc.legio.examples {
    requires io.fginc.legio.query;
    requires io.fginc.legio.batch;
    requires io.fginc.legio.workflow;
    requires io.fginc.legio.workflow.yaml;
    requires io.fginc.legio;
    requires io.fginc.legio.stream.client;
    requires io.fginc.legio.files;
    requires io.fginc.legio.metrics;
    requires io.fginc.legio.otel;
    requires io.opentelemetry.sdk;
    requires io.opentelemetry.sdk.trace;
    requires io.opentelemetry.sdk.testing;
    requires java.net.http;
    requires jdk.httpserver;
    requires com.google.gson;
    requires java.sql;
    requires java.naming; // H2's JdbcDataSource is Referenceable
    requires com.h2database;
    requires org.slf4j;
    requires io.fginc.legio.python;
    requires io.fginc.legio.nuntius;
    requires io.fginc.legio.cli;
    requires io.fginc.legio.server;
    requires io.fginc.legio.dataset.csv;
    requires io.fginc.legio.dataset.jdbc;
    requires io.fginc.legio.dataset.parquet;
    requires io.fginc.legio.sql;
    requires io.fginc.legio.spring.boot;
    requires spring.beans;
    requires spring.core;
    requires io.fginc.legio.jcache;

    provides io.fginc.legio.server.spi.ServerExtension.Provider with
            io.fginc.legio.examples.security.BadgeExtension;
    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.examples.workflow.ParcelDatabase;
}
