package io.fginc.legio.otel;

import io.fginc.legio.spi.MapTracer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import java.util.Objects;

/**
 * One client-side span per map operation, nested in the current OpenTelemetry context and current
 * itself until the operation ends, so that the lines logged meanwhile carry its trace.
 * The application owns the SDK, sampling policy, exporter and shutdown.
 */
public final class OpenTelemetryMapTracer implements MapTracer {
    private final Tracer tracer;

    /// Uses the application's configured OpenTelemetry provider.
    ///
    /// @param telemetry OpenTelemetry instance used to obtain the tracer for map calls
    public OpenTelemetryMapTracer(OpenTelemetry telemetry) {
        tracer = Objects.requireNonNull(telemetry).getTracer("io.fginc.legio.otel");
    }

    @Override
    public Span start(String operation) {
        var span = tracer.spanBuilder("legio.map." + operation).startSpan();
        var scope = span.makeCurrent();
        return success -> {
            try {
                scope.close();
                if (!success) span.setStatus(StatusCode.ERROR);
            } finally {
                span.end();
            }
        };
    }

    /// Nested in the current context like the others, but never current itself.
    @Override
    public Span startDetached(String operation) {
        var span = tracer.spanBuilder("legio.map." + operation).startSpan();
        return success -> {
            if (!success) span.setStatus(StatusCode.ERROR);
            span.end();
        };
    }
}
