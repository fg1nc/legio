package io.fginc.legio.otlp;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import io.fginc.legio.LegioNode;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import io.fginc.legio.reports.spi.Telemetry;
import io.fginc.legio.spi.MapTracer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.spi.ConfigProperties;
import io.opentelemetry.sdk.resources.Resource;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.slf4j.LoggerFactory;

/**
 * The logs of this process, the metrics and the map operations of its member, sent by one OpenTelemetry SDK. Lines logged before the member has its
 * identity wait in {@link OtlpAppender}, because the identity describes the whole flow and cannot
 * change once the SDK exists.
 */
final class OtlpTelemetry implements Telemetry {
    static final AttributeKey<String> CLUSTER = AttributeKey.stringKey("legio.cluster");
    private static final AttributeKey<String> SERVICE = AttributeKey.stringKey("service.name");
    static final AttributeKey<String> INSTANCE = AttributeKey.stringKey("service.instance.id");
    static final AttributeKey<String> VERSION = AttributeKey.stringKey("service.version");
    private static final AttributeKey<String> NAMESPACE = AttributeKey.stringKey("service.namespace");

    private static final String QUEUE = "otel.blrp.max.queue.size";
    private static final int DEFAULT_QUEUE = 2048;
    private static final String SAMPLER = "otel.traces.sampler";
    private static final String RATE = "otel.traces.sampler.arg";
    /** One operation in a hundred, and all those of a request whose caller is sampled. */
    private static final String DEFAULT_SAMPLER = "parentbased_traceidratio";

    private static final String DEFAULT_RATE = "0.01";
    private static final long CLOSE_SECONDS = 5;

    /**
     * The SDK reports through java.util.logging, beside the logs of the server, with a stack trace per
     * failure and settings that may hold a token. {@link Delivery}, {@link OtlpMetrics}, {@link OtlpTraces} and {@link #check} say what matters.
     * Kept here: the JDK forgets the level of a logger that nobody holds.
     */
    private static final java.util.logging.Logger SDK_LOG = java.util.logging.Logger.getLogger("io.opentelemetry");

    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(OtlpTelemetry.class);

    private final Logger root;
    /** Null when the logs are not sent. */
    private final OtlpAppender appender;

    private final Delivery delivery;
    /** Null when the metrics are not sent. */
    private final OtlpMetrics metrics;
    /** Null when the traces are not sent. */
    private final OtlpTraces traces;

    private final Map<String, String> properties;
    private OpenTelemetrySdk sdk;
    private boolean closed;

    private OtlpTelemetry(
            Logger root,
            OtlpAppender appender,
            Delivery delivery,
            OtlpMetrics metrics,
            OtlpTraces traces,
            Map<String, String> properties) {
        this.root = root;
        this.appender = appender;
        this.delivery = delivery;
        this.metrics = metrics;
        this.traces = traces;
        this.properties = properties;
    }

    /** Sends the logs of {@code context}, unless it is null, the metrics if {@code measured}, the operations if {@code traced}. */
    static OtlpTelemetry start(
            LoggerContext context, boolean measured, boolean traced, Map<String, String> environment) {
        if (SDK_LOG.getLevel() == null) SDK_LOG.setLevel(java.util.logging.Level.OFF);
        Map<String, String> properties = properties(context != null, measured, traced, environment);
        // Reads every setting now, and connects to nothing: a wrong one is reported at the start.
        int queue = check(properties);
        var delivery = new Delivery(queue);
        var metrics = measured ? new OtlpMetrics() : null;
        var traces = traced ? new OtlpTraces() : null;
        if (context == null) return new OtlpTelemetry(null, null, delivery, metrics, traces, properties);
        var appender = new OtlpAppender(delivery);
        appender.setContext(context);
        appender.setName("OTLP");
        appender.start();
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.addAppender(appender);
        return new OtlpTelemetry(root, appender, delivery, metrics, traces, properties);
    }

    @Override
    public Optional<MapTracer> mapTracer() {
        return Optional.ofNullable(traces);
    }

    @Override
    public Scope received(UnaryOperator<String> header) {
        return traces == null ? Telemetry.super.received(header) : traces.received(header);
    }

    @Override
    public void joined(LegioNode node) {
        read(new NodeMetrics(node)::measures);
        String cluster = node.info().clusterName();
        AttributesBuilder identity = Attributes.builder()
                .put(CLUSTER, cluster)
                .put(NAMESPACE, cluster)
                .put(INSTANCE, node.localMember().uuid());
        // Absent when Legio does not run from its jar.
        String version = LegioNode.class.getPackage().getImplementationVersion();
        if (version != null) identity.put(VERSION, version);
        open(identity.build());
    }

    void read(Supplier<List<Measure>> measures) {
        if (metrics != null) metrics.read(measures);
    }

    synchronized void open(Attributes identity) {
        if (sdk != null || closed) return;
        sdk = sdk(identity);
        if (appender != null) appender.sendTo(sdk.getSdkLoggerProvider());
        if (traces != null) traces.sendTo(sdk);
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        if (appender != null) {
            // The member never started: its last lines say why.
            open(Attributes.empty());
            root.detachAppender(appender);
            appender.stop();
        }
        closed = true;
        // The member has stopped: there is nothing left to read.
        read(List::of);
        if (sdk == null) return;
        sdk.shutdown().join(CLOSE_SECONDS, TimeUnit.SECONDS);
        long lost = delivery.undelivered();
        if (lost > 0) LOG.warn("{} log lines were not sent by OTLP", lost);
    }

    /** The {@code OTEL_*} variables under the names of the SDK's properties. */
    private static Map<String, String> properties(
            boolean logs, boolean metrics, boolean traces, Map<String, String> environment) {
        Map<String, String> properties = new HashMap<>();
        environment.forEach((name, value) -> {
            if (name.startsWith("OTEL_"))
                properties.put(name.toLowerCase(Locale.ROOT).replace('_', '.'), value);
        });
        properties.put("otel.logs.exporter", logs ? "otlp" : "none");
        properties.put("otel.metrics.exporter", metrics ? "otlp" : "none");
        properties.put("otel.exporter.otlp.protocol", "http/protobuf");
        properties.put("otel.exporter.otlp.logs.protocol", "http/protobuf");
        properties.put("otel.exporter.otlp.metrics.protocol", "http/protobuf");
        properties.put("otel.exporter.otlp.traces.protocol", "http/protobuf");
        properties.put("otel.traces.exporter", traces ? "otlp" : "none");
        if (properties.getOrDefault(SAMPLER, "").isBlank()) {
            properties.put(SAMPLER, DEFAULT_SAMPLER);
            if (properties.getOrDefault(RATE, "").isBlank()) properties.put(RATE, DEFAULT_RATE);
        }
        return properties;
    }

    private static int check(Map<String, String> properties) {
        int[] queue = {DEFAULT_QUEUE};
        try {
            var builder = builder(properties)
                    .addLogRecordProcessorCustomizer((processor, config) -> {
                        queue[0] = config.getInt(QUEUE, DEFAULT_QUEUE);
                        return processor;
                    })
                    // Closing would send what the SDK measures about itself.
                    .addMetricExporterCustomizer((exporter, config) -> new OtlpMetrics().watch(exporter));
            builder.build().getOpenTelemetrySdk().close();
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(explain(e));
        }
        return queue[0];
    }

    /** The SDK's own message, unless it may quote the headers, which hold the token. */
    private static String explain(RuntimeException e) {
        String message = String.valueOf(e.getMessage());
        return message.toLowerCase(Locale.ROOT).contains("header")
                ? "OTEL_EXPORTER_OTLP_HEADERS: expected name=value,name=value"
                : message;
    }

    private OpenTelemetrySdk sdk(Attributes identity) {
        var builder = builder(properties)
                .addResourceCustomizer((resource, config) -> identified(resource, identity, config))
                .addLogRecordExporterCustomizer((exporter, config) -> delivery.watch(exporter));
        if (metrics != null) {
            builder.addMeterProviderCustomizer((provider, config) -> provider.registerMetricProducer(metrics))
                    .addMetricExporterCustomizer((exporter, config) -> metrics.watch(exporter));
        }
        if (traces != null) builder.addSpanExporterCustomizer((exporter, config) -> traces.watch(exporter));
        return builder.build().getOpenTelemetrySdk();
    }

    private static io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdkBuilder builder(
            Map<String, String> properties) {
        return AutoConfiguredOpenTelemetrySdk.builder()
                .disableShutdownHook()
                .addPropertiesCustomizer((ConfigProperties config) -> properties);
    }

    /** What the user says in OTEL_RESOURCE_ATTRIBUTES or OTEL_SERVICE_NAME wins; the SDK's defaults do not. */
    private static Resource identified(Resource resource, Attributes identity, ConfigProperties config) {
        AttributesBuilder ours = identity.toBuilder();
        if (config.getString("otel.service.name") == null) ours.put(SERVICE, "legio-server");
        config.getMap("otel.resource.attributes").keySet().forEach(name -> ours.remove(AttributeKey.stringKey(name)));
        return resource.merge(Resource.create(ours.build()));
    }
}
