package io.fginc.legio.examples.metrics;

import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.otel.OpenTelemetryMapTracer;
import io.fginc.legio.server.HttpApi;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import javax.management.openmbean.CompositeData;

/**
 * Observe a write with three tools in one JVM. Run {@code ./gradlew demo -Pdemo=metrics}.
 * The exporter keeps spans in memory for inspection, so no external collector is needed.
 */
public final class MetricsDemo {
    private MetricsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("metrics");
    }

    public static void run(DemoOutput out) throws Exception {
        // The application chooses the exporter and closes its SDK after the cluster.
        var exporter = InMemorySpanExporter.create();
        var provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        try (var sdk = OpenTelemetrySdk.builder().setTracerProvider(provider).build();
                var cluster = DemoCluster.withSlots(1)) {
            var node = cluster.start(0, config -> config.mapTracer(new OpenTelemetryMapTracer(sdk)));
            try (var jmx = new NodeMetrics(node).register();
                    var api = HttpApi.local(node);
                    var http = HttpClient.newHttpClient()) {
                out.step("Trace a map write with OpenTelemetry");
                node.memberMap("prices").put("coffee", "3");
                var span = exporter.getFinishedSpanItems().getFirst();
                out.println(span.getName());
                Expect.that(span.getName().equals("legio.map.Put"), "one write span");

                out.step("Read the local entry count over JMX");
                var data = (CompositeData)
                        ManagementFactory.getPlatformMBeanServer().getAttribute(jmx.name(), "Snapshot");
                out.printf("%s entries=%s", jmx.name(), data.get("entries"));
                Expect.that(Long.valueOf(1).equals(data.get("entries")), "one local entry");

                out.step("Scrape the same count from the HTTP server");
                var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/metrics"))
                        .build();
                var response = http.send(request, HttpResponse.BodyHandlers.ofString());
                out.println(response.body());
                Expect.that(
                        response.statusCode() == 200 && response.body().contains("legio_primary_entries 1\n"),
                        "one primary entry");
            }
        }
    }
}
