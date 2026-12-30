package io.fginc.legio.otlp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class OtlpTelemetryTest {
    private static final Attributes MEMBER =
            Attributes.of(OtlpTelemetry.CLUSTER, "roma", OtlpTelemetry.INSTANCE, "member-442f");

    private final LoggerContext context = new LoggerContext();
    private final Logger log = context.getLogger("io.fginc.legio.internal.partition.PartitionService");
    /** Path, token and body of each request; the body is protobuf, where text stays readable. */
    private final List<String> received = new CopyOnWriteArrayList<>();

    /** The same bodies in hexadecimal, for the identifiers of the traces. */
    private final List<String> hex = new CopyOnWriteArrayList<>();

    private final AtomicInteger refused = new AtomicInteger();
    private volatile int answer = 200;
    private HttpServer destination;

    @BeforeEach
    void listen() throws IOException {
        destination = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        destination.createContext("/", exchange -> {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            String body = new String(bytes, StandardCharsets.UTF_8);
            if (answer == 200) {
                hex.add(HexFormat.of().formatHex(bytes));
                received.add(exchange.getRequestURI() + " "
                        + exchange.getRequestHeaders().getFirst("Authorization") + " " + body);
            }
            if (answer != 200) refused.incrementAndGet();
            exchange.sendResponseHeaders(answer, -1);
            exchange.close();
        });
        destination.start();
    }

    @AfterEach
    void stop() {
        destination.stop(0);
    }

    private Map<String, String> environment(String... more) {
        var environment = new HashMap<>(Map.of(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://127.0.0.1:" + destination.getAddress().getPort() + "/otlp",
                "OTEL_BLRP_SCHEDULE_DELAY",
                "50"));
        for (int i = 0; i < more.length; i += 2) environment.put(more[i], more[i + 1]);
        return environment;
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "not in time");
            Thread.sleep(20);
        }
    }

    @Test
    void everyLineArrivesWithTheMemberIncludingThoseBeforeItStarted() {
        var logs = OtlpTelemetry.start(
                context, false, false, environment("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20abc"));
        log.info("early line");
        logs.open(MEMBER);
        log.warn("later line");
        logs.close();
        log.info("after the end");

        String all = String.join("\n", received);
        assertTrue(all.startsWith("/otlp/v1/logs Bearer abc "), all);
        assertTrue(all.indexOf("early line") > 0 && all.indexOf("early line") < all.indexOf("later line"), all);
        assertTrue(all.contains("roma") && all.contains("member-442f") && all.contains("legio-server"), all);
        assertFalse(all.contains("after the end"), all);
    }

    @Test
    void theMetricsArriveAloneAndSurviveARefusal() throws Exception {
        var telemetry = OtlpTelemetry.start(null, true, false, environment("OTEL_METRIC_EXPORT_INTERVAL", "50"));
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName("otlp-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build())) {
            node.memberMap("hidden").put("secret", "private");
            answer = 404;
            telemetry.joined(node);
            await(() -> refused.get() > 0);
            answer = 200;
            await(() -> !received.isEmpty());
            String all = received.getFirst();
            assertTrue(all.startsWith("/otlp/v1/metrics "), all);
            for (Measure measure : new NodeMetrics(node).measures()) {
                String name = "legio." + measure.name().replaceFirst("_total$", "");
                assertTrue(all.contains(name) && all.contains(measure.help()), name);
            }
            assertTrue(
                    all.contains("otlp-" + port)
                            && all.contains(node.localMember().uuid()),
                    all);
            assertFalse(all.contains("hidden") || all.contains("secret") || all.contains("private"), all);
            assertFalse(all.contains("otel.sdk."), "nothing about the SDK itself");
        }
        telemetry.close();
        int sent = received.size();
        Thread.sleep(200);
        assertEquals(sent, received.size(), "nothing after the end");
    }

    @Test
    void theSeriesOfTheJvmKeepTheirUnitTheirTypeAndTheStartOfTheProcess() throws Exception {
        long joined = System.currentTimeMillis() * 1_000_000;
        var metrics = new OtlpMetrics();
        var telemetry = OtlpTelemetry.start(null, false, true, environment());
        try (var node = member(telemetry)) {
            metrics.read(new NodeMetrics(node)::measures);
            var series = metrics.produce(Resource.empty());
            assertEquals(
                    List.of(
                            "legio.jvm_heap_used_bytes By LONG_GAUGE",
                            "legio.jvm_heap_max_bytes By LONG_GAUGE",
                            "legio.jvm_direct_buffer_bytes By LONG_GAUGE",
                            "legio.jvm_platform_threads  LONG_GAUGE",
                            "legio.jvm_uptime_seconds s DOUBLE_GAUGE",
                            "legio.jvm_gc_cycles  LONG_SUM",
                            "legio.jvm_gc_seconds s DOUBLE_SUM",
                            "legio.jvm_available_processors  LONG_GAUGE",
                            "legio.jvm_cpu_seconds s DOUBLE_SUM"),
                    series.stream()
                            .filter(metric -> metric.getName().startsWith("legio.jvm_"))
                            .map(metric -> metric.getName() + " " + metric.getUnit() + " " + metric.getType())
                            .toList());
            long process = ManagementFactory.getRuntimeMXBean().getStartTime() * 1_000_000;
            for (MetricData metric : series) {
                long start = metric.getData().getPoints().iterator().next().getStartEpochNanos();
                if (metric.getName().startsWith("legio.jvm_")) assertEquals(process, start, metric.getName());
                else assertTrue(start >= joined, metric.getName());
            }
        }
        telemetry.close();
    }

    private static LegioNode member(OtlpTelemetry telemetry) throws Exception {
        int port = TestPorts.one();
        return LegioNode.start(LegioConfig.builder()
                .clusterName("otlp-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .mapTracer(telemetry.mapTracer().orElseThrow())
                .build());
    }

    private static UnaryOperator<String> caller(String trace, String flags) {
        return name -> name.equals("traceparent") ? "00-" + trace + "-b7ad6b7169203331-" + flags : null;
    }

    @Test
    void theOperationsArriveInTheTraceOfTheirCallerWithoutAnyData() throws Exception {
        String sampled = "0af7651916cd43dd8448eb211c80319c";
        String ignored = "1bf7651916cd43dd8448eb211c80319d";
        // No operation of its own: only the callers decide.
        var telemetry = OtlpTelemetry.start(null, false, true, environment("OTEL_TRACES_SAMPLER_ARG", "0"));
        try (var node = member(telemetry)) {
            telemetry.joined(node);
            var map = node.memberMap("hidden");
            map.put("secret", "private");
            try (var _ = telemetry.received(caller(sampled, "01"))) {
                map.get("secret");
            }
            try (var _ = telemetry.received(caller(ignored, "00"))) {
                map.remove("secret");
            }
            try (var _ = telemetry.received(name -> "malformed")) {
                map.remove("secret");
            }
            telemetry.close();
            assertEquals(1, received.size(), received::toString);
            String all = received.getFirst();
            assertTrue(all.startsWith("/otlp/v1/traces ") && all.contains("legio.map.Get"), all);
            assertFalse(all.contains("legio.map.Put") || all.contains("legio.map.Remove"), all);
            assertTrue(hex.getFirst().contains(sampled) && !hex.getFirst().contains(ignored));
            assertTrue(
                    all.contains(node.info().clusterName())
                            && all.contains(node.localMember().uuid()),
                    all);
            assertFalse(all.contains("hidden") || all.contains("secret") || all.contains("private"), all);
            map.get("secret"); // after the end, nothing breaks
        }
        assertEquals(1, received.size());
    }

    @Test
    void theRateIsLowUnlessTheUserSaysOtherwise() {
        assertTrue(sent(environment()) < 100, "about ten in a thousand");
        assertEquals(1_000, sent(environment("OTEL_TRACES_SAMPLER", "always_on")));
        assertEquals(1_000, sent(environment("OTEL_TRACES_SAMPLER_ARG", "1")));
        assertEquals(0, sent(environment("OTEL_TRACES_SAMPLER", "always_off")));
    }

    /** How many operations out of a thousand are sent. */
    private int sent(Map<String, String> environment) {
        received.clear();
        var telemetry = OtlpTelemetry.start(null, false, true, environment);
        telemetry.open(MEMBER);
        var tracer = telemetry.mapTracer().orElseThrow();
        for (int i = 0; i < 1_000; i++) tracer.start("Get").end(true);
        telemetry.close();
        return String.join("", received).split("legio\\.map\\.Get", -1).length - 1;
    }

    @Test
    void aLineLoggedDuringAnOperationCarriesItsTrace() {
        String trace = "0af7651916cd43dd8448eb211c80319c";
        var telemetry = OtlpTelemetry.start(context, false, true, environment());
        telemetry.open(MEMBER);
        try (var _ = telemetry.received(caller(trace, "01"))) {
            var operation = telemetry.mapTracer().orElseThrow().start("Get");
            log.warn("slow partition");
            operation.end(false);
        }
        telemetry.close();
        int line = -1;
        for (int i = 0; i < received.size(); i++) if (received.get(i).contains("slow partition")) line = i;
        assertTrue(line >= 0, received::toString);
        String batch = received.get(line);
        assertTrue(batch.contains("roma") && batch.contains("member-442f"));
        assertTrue(batch.contains("legio.domain") && batch.contains("partition"));
        assertTrue(hex.get(line).contains(trace));
    }

    @Test
    void tracesThatCannotLeaveCostNeitherTimeNorTheOtherSignals() throws Exception {
        int nobody = TestPorts.one();
        var said = new ListAppender<ILoggingEvent>();
        var logger = (Logger) LoggerFactory.getLogger(OtlpTraces.class);
        said.start();
        logger.addAppender(said);
        try {
            var telemetry = OtlpTelemetry.start(
                    context,
                    false,
                    true,
                    environment(
                            "OTEL_TRACES_SAMPLER",
                            "always_on",
                            "OTEL_BSP_SCHEDULE_DELAY",
                            "50",
                            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                            "http://127.0.0.1:" + nobody + "/v1/traces"));
            telemetry.open(MEMBER);
            var tracer = telemetry.mapTracer().orElseThrow();
            long start = System.nanoTime();
            for (int i = 0; i < 100_000; i++) tracer.start("Get").end(true);
            assertTrue(Duration.ofNanos(System.nanoTime() - start).toSeconds() < 10, "an operation does not wait");
            await(() -> !said.list.isEmpty());
            log.info("the logs still leave");
            start = System.nanoTime();
            telemetry.close();
            assertTrue(Duration.ofNanos(System.nanoTime() - start).toSeconds() < 8);
            assertTrue(String.join("", received).contains("the logs still leave"));
            assertEquals(1, said.list.size(), "said once");
        } finally {
            logger.detachAppender(said);
        }
    }

    @Test
    void aMemberThatNeverStartedHasNoMetrics() {
        OtlpTelemetry.start(null, true, false, environment()).close();
        assertTrue(received.isEmpty());
    }

    @Test
    void aFailedStartIsSentToo() {
        var logs = OtlpTelemetry.start(context, false, false, environment());
        log.error("Not started: port in use");
        logs.close();
        assertTrue(String.join("", received).contains("port in use"));
    }

    @Test
    void theNameTheUserGivesWins() {
        var logs = OtlpTelemetry.start(
                context,
                false,
                false,
                environment(
                        "OTEL_SERVICE_NAME", "orders-grid", "OTEL_RESOURCE_ATTRIBUTES", "service.instance.id=mine"));
        logs.open(MEMBER);
        log.info("hello");
        logs.close();
        String all = String.join("", received);
        assertTrue(
                all.contains("orders-grid")
                        && all.contains("mine")
                        && !all.contains("legio-server")
                        && !all.contains("member-442f"),
                all);
    }

    @Test
    void aFailingDestinationCostsLinesNotTimeAndIsForgivenLater() throws Exception {
        answer = 401; // refused for good: the exporter does not try again
        var delivery = new Delivery(10);
        for (int i = 0; i < 12; i++) delivery.admit();
        assertEquals(12, delivery.undelivered(), "ten wait, two are lost");

        var logs = OtlpTelemetry.start(context, false, false, environment("OTEL_BLRP_MAX_QUEUE_SIZE", "512"));
        logs.open(MEMBER);
        long start = System.nanoTime();
        for (int i = 0; i < 100_000; i++) log.info("line {}", i);
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toSeconds() < 10, "logging does not wait");
        await(() -> refused.get() > 0);
        assertTrue(received.isEmpty());
        answer = 200;
        await(() -> {
            log.info("back again");
            return String.join("", received).contains("back again");
        });
        logs.close();
    }

    @Test
    void aDestinationThatIsAwayDoesNotHoldTheStop() {
        var logs = OtlpTelemetry.start(context, false, false, environment());
        logs.open(MEMBER);
        destination.stop(0);
        log.info("nobody listens");
        long start = System.nanoTime();
        logs.close();
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toSeconds() < 8);
    }

    @Test
    void aDestinationThatNeverAnswersDoesNotHoldTheStopNorTheLastLines() throws Exception {
        var release = new CountDownLatch(1);
        var asked = new CountDownLatch(1);
        var silent = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        silent.createContext("/", exchange -> {
            asked.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        silent.start();
        try {
            var telemetry = OtlpTelemetry.start(
                    context,
                    true,
                    false,
                    environment(
                            "OTEL_METRIC_EXPORT_INTERVAL",
                            "50",
                            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
                            "http://127.0.0.1:" + silent.getAddress().getPort() + "/v1/metrics"));
            telemetry.read(() -> List.of(new Measure("ready", "Ready.", false, 1L)));
            telemetry.open(MEMBER);
            assertTrue(asked.await(20, TimeUnit.SECONDS));
            log.info("last line");
            long start = System.nanoTime();
            telemetry.close();
            long seconds = Duration.ofNanos(System.nanoTime() - start).toSeconds();
            assertTrue(seconds < 8, seconds + " s");
            assertTrue(String.join("", received).contains("last line"));
        } finally {
            release.countDown();
            silent.stop(0);
        }
    }

    @Test
    void aLateRefusalOfAnOldBatchIsNotAnOutage() {
        var sent = new java.util.ArrayDeque<CompletableResultCode>();
        var metrics = new OtlpMetrics();
        metrics.read(() -> List.of(new Measure("syncs_total", "Syncs.", true, 3L)));
        var exporter = metrics.watch(new HeldExporter(sent));
        var said = new ListAppender<ILoggingEvent>();
        var logger = (Logger) LoggerFactory.getLogger(OtlpMetrics.class);
        said.start();
        logger.addAppender(said);
        try {
            for (int i = 0; i < 3; i++) exporter.export(metrics.produce(Resource.empty()));
            var old = sent.poll();
            sent.poll().succeed();
            old.fail();
            assertTrue(said.list.isEmpty(), said.list::toString);
            sent.poll().fail();
            assertEquals(1, said.list.size());
        } finally {
            logger.detachAppender(said);
        }
    }

    private record HeldExporter(java.util.Queue<CompletableResultCode> sent) implements MetricExporter {
        @Override
        public CompletableResultCode export(Collection<MetricData> metrics) {
            var result = new CompletableResultCode();
            sent.add(result);
            return result;
        }

        @Override
        public AggregationTemporality getAggregationTemporality(InstrumentType type) {
            return AggregationTemporality.CUMULATIVE;
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    @Test
    void aLineKeepsItsLevelItsErrorAndItsDomain() {
        var exporter = InMemoryLogRecordExporter.create();
        var provider = SdkLoggerProvider.builder()
                .addLogRecordProcessor(SimpleLogRecordProcessor.create(exporter))
                .build();
        var appender = new OtlpAppender(new Delivery(100));
        appender.setContext(context);
        appender.start();
        context.getLogger("ROOT").addAppender(appender);
        appender.sendTo(provider);

        log.error("\u001b[1;36mcolored\u001b[0m {}", 7, new IllegalStateException("broken token=unsafe"));
        context.getLogger("io.opentelemetry.exporter").warn("about sending");

        var lines = exporter.getFinishedLogRecordItems();
        assertEquals(1, lines.size(), "sending does not feed itself");
        var line = lines.getFirst();
        assertEquals("colored 7", line.getBodyValue().asString());
        assertEquals(Severity.ERROR, line.getSeverity());
        assertEquals("partition", line.getAttributes().get(OtlpAppender.DOMAIN));
        String attributes = line.getAttributes().toString();
        assertFalse(attributes.contains("unsafe"));
        assertTrue(
                attributes.contains("IllegalStateException") && attributes.contains("OtlpTelemetryTest"), attributes);
    }
}
