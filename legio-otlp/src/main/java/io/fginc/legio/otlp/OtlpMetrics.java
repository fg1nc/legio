package io.fginc.legio.otlp;

import io.fginc.legio.metrics.NodeMetrics.Measure;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.Data;
import io.opentelemetry.sdk.metrics.data.DoublePointData;
import io.opentelemetry.sdk.metrics.data.GaugeData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.MetricDataType;
import io.opentelemetry.sdk.metrics.data.SumData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.MetricProducer;
import io.opentelemetry.sdk.resources.Resource;
import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The series of {@code /metrics} for the SDK, read from the member at each interval, under names that
 * Prometheus turns back into the same ones. Counters are cumulative, as there. Says once that the
 * destination fails, and once that it answers again.
 */
final class OtlpMetrics implements MetricProducer {
    private static final Logger LOG = LoggerFactory.getLogger(OtlpMetrics.class);
    private static final InstrumentationScopeInfo SCOPE = InstrumentationScopeInfo.create("io.fginc.legio");
    private static final String TOTAL = "_total";

    /** The series of the whole process, whose counters started with the JVM rather than with the member. */
    private static final String JVM = "jvm_";

    private static final long JVM_START = ManagementFactory.getRuntimeMXBean().getStartTime() * 1_000_000L;

    /** Before the member, whose counters start at zero. */
    private final long start = now();

    private final AtomicLong batches = new AtomicLong();
    /** The latest batch that arrived; guarded by this. */
    private long arrived;

    /** Guarded by this. */
    private boolean failing;

    private volatile Supplier<List<Measure>> source = List::of;

    void read(Supplier<List<Measure>> source) {
        this.source = source;
    }

    @Override
    public Collection<MetricData> produce(Resource resource) {
        long now = now();
        List<Measure> measures;
        try {
            measures = source.get();
        } catch (RuntimeException e) {
            LOG.debug("The member cannot be measured"); // it is stopping
            return List.of();
        }
        return measures.stream()
                .map(measure ->
                        (MetricData) series(resource, measure, measure.name().startsWith(JVM) ? JVM_START : start, now))
                .toList();
    }

    private static Series series(Resource resource, Measure measure, long start, long now) {
        // Prometheus adds the suffix of a counter itself.
        String name = measure.name().endsWith(TOTAL)
                ? measure.name().substring(0, measure.name().length() - TOTAL.length())
                : measure.name();
        String unit = name.endsWith("_bytes") ? "By" : name.endsWith("_seconds") ? "s" : "";
        Attributes none = Attributes.empty();
        MetricDataType type;
        Data<?> data;
        if (measure.value() instanceof Long value) {
            var points = List.of(LongPointData.create(start, now, none, value));
            type = measure.counter() ? MetricDataType.LONG_SUM : MetricDataType.LONG_GAUGE;
            data = measure.counter()
                    ? SumData.createLongSumData(true, AggregationTemporality.CUMULATIVE, points)
                    : GaugeData.createLongGaugeData(points);
        } else {
            var points = List.of(
                    DoublePointData.create(start, now, none, measure.value().doubleValue(), List.of()));
            type = measure.counter() ? MetricDataType.DOUBLE_SUM : MetricDataType.DOUBLE_GAUGE;
            data = measure.counter()
                    ? SumData.createDoubleSumData(true, AggregationTemporality.CUMULATIVE, points)
                    : GaugeData.createDoubleGaugeData(points);
        }
        return new Series(resource, "legio." + name, measure.help(), unit, type, data);
    }

    private static long now() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    private record Series(
            Resource getResource,
            String getName,
            String getDescription,
            String getUnit,
            MetricDataType getType,
            Data<?> getData)
            implements MetricData {
        @Override
        public InstrumentationScopeInfo getInstrumentationScopeInfo() {
            return SCOPE;
        }
    }

    /** Lets through the series of the member only, not what the SDK measures about itself. */
    MetricExporter watch(MetricExporter exporter) {
        return new MetricExporter() {
            @Override
            public CompletableResultCode export(Collection<MetricData> metrics) {
                List<MetricData> ours =
                        metrics.stream().filter(Series.class::isInstance).toList();
                if (ours.isEmpty()) return CompletableResultCode.ofSuccess();
                long batch = batches.incrementAndGet();
                CompletableResultCode result = exporter.export(ours);
                return result.whenComplete(() -> done(batch, result));
            }

            @Override
            public AggregationTemporality getAggregationTemporality(InstrumentType type) {
                return AggregationTemporality.CUMULATIVE;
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

    private synchronized void done(long batch, CompletableResultCode result) {
        // Tried again and overtaken by a later one: Prometheus refuses it, and nothing is missing.
        if (batch < arrived) return;
        if (result.isSuccess()) {
            arrived = batch;
            if (failing) LOG.info("Metrics are sent by OTLP again");
            failing = false;
        } else if (!failing) {
            failing = true;
            LOG.warn(
                    "Cannot send metrics by OTLP until the destination answers: {}",
                    Delivery.reason(result.getFailureThrowable()));
        }
    }
}
