package io.fginc.legio.otlp;

import ch.qos.logback.classic.LoggerContext;
import io.fginc.legio.reports.spi.Telemetry;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.slf4j.LoggerFactory;

/**
 * Sends the logs when the standard OpenTelemetry variables name a destination:
 * {@code OTEL_EXPORTER_OTLP_ENDPOINT} or {@code OTEL_EXPORTER_OTLP_LOGS_ENDPOINT}, or
 * {@code OTEL_LOGS_EXPORTER=otlp} for the default one, {@code http://localhost:4318}.
 *
 * <p>The metrics must be asked for, by {@code OTEL_METRICS_EXPORTER=otlp} or {@code
 * OTEL_EXPORTER_OTLP_METRICS_ENDPOINT}: they are already on {@code /metrics}, and the common
 * endpoint may be Loki, which takes only logs. So must the traces, by {@code
 * OTEL_TRACES_EXPORTER=otlp} or {@code OTEL_EXPORTER_OTLP_TRACES_ENDPOINT}.
 */
public final class OtlpProvider implements Telemetry.Provider {

    /** For {@link java.util.ServiceLoader}. */
    public OtlpProvider() {}

    @Override
    public Optional<Telemetry> start(Map<String, String> environment) {
        boolean logs = logs(environment);
        boolean metrics = metrics(environment);
        boolean traces = traces(environment);
        if (!logs && !metrics && !traces) return Optional.empty();
        if (logs) checkProtocol(environment, "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL");
        if (metrics) checkProtocol(environment, "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL");
        if (traces) checkProtocol(environment, "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL");
        if (!logs) return Optional.of(OtlpTelemetry.start(null, metrics, traces, environment));
        if (!(LoggerFactory.getILoggerFactory() instanceof LoggerContext logback)) {
            throw new IllegalArgumentException("the logs do not go through Logback");
        }
        return Optional.of(OtlpTelemetry.start(logback, metrics, traces, environment));
    }

    private static void checkProtocol(Map<String, String> environment, String own) {
        String protocol = first(environment, own, "OTEL_EXPORTER_OTLP_PROTOCOL");
        if (!protocol.isEmpty() && !protocol.equals("http/protobuf")) {
            throw new IllegalArgumentException("OTLP protocol " + protocol + " is not supported, only http/protobuf");
        }
    }

    static boolean logs(Map<String, String> environment) {
        return wanted(
                environment, "OTEL_LOGS_EXPORTER", "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT");
    }

    static boolean metrics(Map<String, String> environment) {
        return wanted(environment, "OTEL_METRICS_EXPORTER", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT");
    }

    static boolean traces(Map<String, String> environment) {
        return wanted(environment, "OTEL_TRACES_EXPORTER", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT");
    }

    /** What {@code exporter} says when it is set, otherwise whether there is one of {@code endpoints}. */
    private static boolean wanted(Map<String, String> environment, String exporter, String... endpoints) {
        if (first(environment, "OTEL_SDK_DISABLED").equalsIgnoreCase("true")) return false;
        String exporters = first(environment, exporter);
        if (!exporters.isEmpty()) {
            return Arrays.stream(exporters.toLowerCase(Locale.ROOT).split(","))
                    .map(String::strip)
                    .anyMatch("otlp"::equals);
        }
        return !first(environment, endpoints).isEmpty();
    }

    /** The first of {@code names} that is set and not blank, or an empty string. */
    private static String first(Map<String, String> environment, String... names) {
        for (String name : names) {
            String value = environment.get(name);
            if (value != null && !value.isBlank()) return value.strip();
        }
        return "";
    }
}
