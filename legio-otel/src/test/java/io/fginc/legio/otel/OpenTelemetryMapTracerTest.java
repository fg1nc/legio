package io.fginc.legio.otel;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.MapTracer;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class OpenTelemetryMapTracerTest {
    @RegisterExtension
    static final OpenTelemetryExtension telemetry = OpenTelemetryExtension.create();

    private static LegioNode start(MapTracer tracer) throws Exception {
        int port = TestPorts.one();
        return LegioNode.start(LegioConfig.builder()
                .clusterName("tracing-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .banner(false)
                .mapTracer(tracer)
                .build());
    }

    @Test
    @SuppressWarnings("try")
    void tracesInsideTheCurrentContextWithoutRecordingUserData() throws Exception {
        var otel = telemetry.getOpenTelemetry();
        var tracer = new OpenTelemetryMapTracer(otel);
        try (var node = start(tracer)) {
            var map = node.memberMap("hidden");
            var parent = otel.getTracer("test").spanBuilder("outer").startSpan();
            try (var scope = parent.makeCurrent()) {
                map.put("secret", "private");
                assertEquals("private", map.get("secret"));
            } finally {
                parent.end();
            }
            var spans = telemetry.getSpans();
            assertEquals(3, spans.size());
            assertEquals("legio.map.Put", spans.get(0).getName());
            assertEquals("legio.map.Get", spans.get(1).getName());
            for (var span : spans.subList(0, 2)) {
                assertEquals(parent.getSpanContext(), span.getParentSpanContext());
                assertTrue(span.getAttributes().isEmpty());
                assertEquals(StatusCode.UNSET, span.getStatus().getStatusCode());
            }
            node.shutdown();
            assertThrows(LegioException.class, () -> map.get("secret"));
            assertEquals(
                    StatusCode.ERROR, telemetry.getSpans().getLast().getStatus().getStatusCode());
        }
    }

    @Test
    void theSpanIsCurrentUntilTheOperationEnds() {
        var operation = new OpenTelemetryMapTracer(telemetry.getOpenTelemetry()).start("Get");
        var context = Span.current().getSpanContext();
        assertTrue(context.isValid());
        operation.end(true);
        assertFalse(Span.current().getSpanContext().isValid());
        assertEquals(context, telemetry.getSpans().getFirst().getSpanContext());
    }

    @Test
    void brokenInstrumentationCannotChangeResults() throws Exception {
        try (var node = start(operation -> {
            if (operation.equals("Put")) throw new IllegalStateException();
            return success -> {
                throw new IllegalStateException();
            };
        })) {
            var map = node.memberMap("orders");
            assertNull(map.put("key", "value"));
            assertEquals("value", map.get("key"));
        }
    }
}
