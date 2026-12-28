package io.fginc.legio.otlp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.LoggerContext;
import io.fginc.legio.reports.spi.Telemetry;
import java.util.Map;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class OtlpProviderTest {
    private static final String ENDPOINT = "OTEL_EXPORTER_OTLP_ENDPOINT";

    @Test
    void nothingIsSentWithoutADestination() {
        assertFalse(OtlpProvider.logs(Map.of()));
        assertFalse(OtlpProvider.logs(Map.of(ENDPOINT, " ")));
        assertFalse(OtlpProvider.logs(Map.of(ENDPOINT, "http://loki:3100/otlp", "OTEL_LOGS_EXPORTER", "none")));
        assertFalse(OtlpProvider.logs(Map.of(ENDPOINT, "http://loki:3100/otlp", "OTEL_SDK_DISABLED", "true")));
        assertTrue(OtlpProvider.logs(Map.of(ENDPOINT, "http://loki:3100/otlp")));
        assertTrue(OtlpProvider.logs(Map.of("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://loki:3100/otlp/v1/logs")));
        assertTrue(OtlpProvider.logs(Map.of("OTEL_LOGS_EXPORTER", "console, otlp")));
    }

    @Test
    void theMetricsMustBeAskedFor() {
        assertFalse(OtlpProvider.metrics(Map.of(ENDPOINT, "http://loki:3100/otlp")), "Loki takes only logs");
        assertTrue(OtlpProvider.metrics(Map.of("OTEL_METRICS_EXPORTER", "otlp")));
        var alone = Map.of("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://prometheus:9090/api/v1/otlp/v1/metrics");
        assertTrue(OtlpProvider.metrics(alone));
        assertFalse(OtlpProvider.logs(alone));
    }

    @Test
    void theTracesMustBeAskedFor() {
        assertFalse(OtlpProvider.traces(Map.of(ENDPOINT, "http://loki:3100/otlp")), "Loki takes only logs");
        assertTrue(OtlpProvider.traces(Map.of("OTEL_TRACES_EXPORTER", "otlp")));
        var alone = Map.of("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://tempo:4318/v1/traces");
        assertTrue(OtlpProvider.traces(alone));
        assertFalse(OtlpProvider.logs(alone) || OtlpProvider.metrics(alone));
        var without = new java.util.HashMap<>(alone);
        without.put("OTEL_TRACES_EXPORTER", "none");
        assertFalse(OtlpProvider.traces(without));
    }

    @Test
    void theLauncherFindsIt() {
        assertTrue(ServiceLoader.load(Telemetry.Provider.class).stream()
                .anyMatch(provider -> provider.type() == OtlpProvider.class));
    }

    @Test
    void anotherProtocolIsRefused() {
        var wrong = Map.of(ENDPOINT, "http://collector:4317", "OTEL_EXPORTER_OTLP_PROTOCOL", "grpc");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new OtlpProvider().start(wrong))
                .getMessage()
                .contains("grpc"));
    }

    @Test
    void aWrongSettingIsNamedWithoutItsSecret() {
        var context = new LoggerContext();
        var url = assertThrows(
                IllegalArgumentException.class,
                () -> OtlpTelemetry.start(context, false, false, Map.of(ENDPOINT, "loki:3100")));
        assertTrue(url.getMessage().toLowerCase().contains("endpoint"), url.getMessage());
        var headers = assertThrows(
                IllegalArgumentException.class,
                () -> OtlpTelemetry.start(
                        context,
                        false,
                        false,
                        Map.of(ENDPOINT, "http://loki:3100", "OTEL_EXPORTER_OTLP_HEADERS", "hunter2")));
        assertFalse(headers.toString().contains("hunter2"), headers.toString());
        var rate = assertThrows(
                IllegalArgumentException.class,
                () -> OtlpTelemetry.start(null, false, true, Map.of("OTEL_TRACES_SAMPLER_ARG", "many")));
        assertTrue(rate.getMessage().contains("otel.traces.sampler.arg"), rate.getMessage());
        assertFalse(context.getLogger("ROOT").iteratorForAppenders().hasNext(), "nothing is left behind");
    }

    @Test
    void theDomainIsThePartOfLegioThatSpeaks() {
        assertEquals(
                "partition",
                io.fginc.legio.reports.spi.LogText.domain("io.fginc.legio.internal.partition.PartitionService"));
        assertEquals("stream", io.fginc.legio.reports.spi.LogText.domain("io.fginc.legio.stream.StreamCoordinator"));
        assertEquals("node", io.fginc.legio.reports.spi.LogText.domain("io.fginc.legio.LegioNode"));
        assertEquals("external", io.fginc.legio.reports.spi.LogText.domain("org.example.Application"));
    }
}
