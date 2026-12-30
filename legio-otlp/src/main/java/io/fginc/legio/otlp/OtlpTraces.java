package io.fginc.legio.otlp;

import io.fginc.legio.otel.OpenTelemetryMapTracer;
import io.fginc.legio.reports.spi.Telemetry;
import io.fginc.legio.spi.MapTracer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One span per map operation of the member. Its configuration needs a tracer before the SDK exists:
 * the operations of its start are not traced. Says once that the destination fails, and once that it
 * answers again.
 */
final class OtlpTraces implements MapTracer {
    private static final Logger LOG = LoggerFactory.getLogger(OtlpTraces.class);
    private static final TextMapGetter<UnaryOperator<String>> HEADERS =
            (header, name) -> header == null ? null : header.apply(name);

    private final AtomicBoolean failing = new AtomicBoolean();
    private volatile MapTracer tracer = operation -> success -> {};

    void sendTo(OpenTelemetry sdk) {
        tracer = new OpenTelemetryMapTracer(sdk);
    }

    @Override
    public Span start(String operation) {
        return tracer.start(operation);
    }

    @Override
    public Span startDetached(String operation) {
        return tracer.startDetached(operation);
    }

    /** Continues the trace of {@code traceparent}; a missing or malformed one changes nothing. */
    Telemetry.Scope received(UnaryOperator<String> header) {
        var scope = W3CTraceContextPropagator.getInstance()
                .extract(Context.current(), header, HEADERS)
                .makeCurrent();
        return scope::close;
    }

    SpanExporter watch(SpanExporter exporter) {
        return new SpanExporter() {
            @Override
            public CompletableResultCode export(Collection<SpanData> spans) {
                CompletableResultCode result = exporter.export(spans);
                return result.whenComplete(() -> done(result));
            }

            @Override
            public CompletableResultCode flush() {
                return exporter.flush();
            }

            @Override
            public CompletableResultCode shutdown() {
                return exporter.shutdown();
            }
        };
    }

    private void done(CompletableResultCode result) {
        if (result.isSuccess()) {
            if (failing.compareAndSet(true, false)) LOG.info("Traces are sent by OTLP again");
        } else if (failing.compareAndSet(false, true)) {
            LOG.warn(
                    "Cannot send traces by OTLP, spans are lost until the destination answers: {}",
                    Delivery.reason(result.getFailureThrowable()));
        }
    }
}
