package io.fginc.legio.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.JvmInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import io.fginc.legio.metrics.internal.JvmReading;
import io.fginc.legio.metrics.internal.JvmSampler;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class JvmSeriesTest {
    private static LegioNode node;

    /** What {@link #metrics} reads. */
    private JvmReading reading = new JvmReading(90_500, 12_340_000_000L, 8, 1_000, 4_000, 300, 42, 17, 250);

    private final NodeMetrics metrics = new NodeMetrics(node, () -> reading);

    @BeforeAll
    static void start() {
        int port = TestPorts.one();
        node = LegioNode.start(LegioConfig.builder()
                .clusterName("metrics-jvm-" + port)
                .bindAddress("127.0.0.1")
                .port(port)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    private static Map<String, Measure> jvm(NodeMetrics metrics) {
        return metrics.measures().stream()
                .filter(measure -> measure.name().startsWith("jvm_"))
                .collect(Collectors.toMap(Measure::name, measure -> measure, (a, b) -> a, LinkedHashMap::new));
    }

    private static double value(NodeMetrics metrics, String name) {
        return jvm(metrics).get(name).value().doubleValue();
    }

    private static List<String> jvmLines(NodeMetrics metrics) {
        return metrics.prometheus()
                .lines()
                .filter(line -> line.contains("legio_jvm_") && !line.startsWith("# HELP "))
                .toList();
    }

    @Test
    void prometheusAndJavaGiveTheSameSeries() {
        assertEquals(
                List.of(
                        "# TYPE legio_jvm_heap_used_bytes gauge",
                        "legio_jvm_heap_used_bytes 1000",
                        "# TYPE legio_jvm_heap_max_bytes gauge",
                        "legio_jvm_heap_max_bytes 4000",
                        "# TYPE legio_jvm_direct_buffer_bytes gauge",
                        "legio_jvm_direct_buffer_bytes 300",
                        "# TYPE legio_jvm_platform_threads gauge",
                        "legio_jvm_platform_threads 42",
                        "# TYPE legio_jvm_uptime_seconds gauge",
                        "legio_jvm_uptime_seconds 90.5",
                        "# TYPE legio_jvm_gc_cycles_total counter",
                        "legio_jvm_gc_cycles_total 17",
                        "# TYPE legio_jvm_gc_seconds_total counter",
                        "legio_jvm_gc_seconds_total 0.25",
                        "# TYPE legio_jvm_available_processors gauge",
                        "legio_jvm_available_processors 8",
                        "# TYPE legio_jvm_cpu_seconds_total counter",
                        "legio_jvm_cpu_seconds_total 12.34"),
                jvmLines(metrics));
        assertEquals(
                jvmLines(metrics),
                jvm(metrics).values().stream()
                        .flatMap(measure -> List.of(
                                "# TYPE legio_" + measure.name() + (measure.counter() ? " counter" : " gauge"),
                                "legio_" + measure.name() + " " + measure.value())
                                .stream())
                        .toList());
    }

    @Test
    void whatTheJvmCannotMeasureIsAbsent() {
        reading = new JvmReading(-1, -1, -1, -1, -1, -1, -1, -1, -1);
        assertEquals(List.of(), jvmLines(metrics));
        assertEquals(Map.of(), jvm(metrics));
        assertTrue(metrics.prometheus().contains("legio_ready 1\n"), "the member is still measured");
    }

    @Test
    void aHeapWithoutLimitHasNoMaximum() {
        reading = new JvmReading(1, 1, 1, 1, Long.MAX_VALUE, 1, 1, 1, 1);
        assertFalse(jvm(metrics).containsKey("jvm_heap_max_bytes"));
        assertEquals(1, value(metrics, "jvm_heap_used_bytes"));
    }

    @Test
    void aMeasuredZeroStays() {
        reading = new JvmReading(0, 0, 1, 0, 0, 0, 0, 0, 0);
        assertEquals(9, jvm(metrics).size());
        assertTrue(metrics.prometheus().contains("legio_jvm_direct_buffer_bytes 0\n"));
        assertTrue(metrics.prometheus().contains("legio_jvm_gc_cycles_total 0\n"));
        assertTrue(metrics.prometheus().contains("legio_jvm_cpu_seconds_total 0.0\n"));
    }

    @Test
    void theFirstScrapeOfThisProcessIsComplete() {
        var real = new NodeMetrics(node);
        assertEquals(9, jvm(real).size(), () -> jvm(real).toString());
        assertEquals(Runtime.getRuntime().maxMemory(), value(real, "jvm_heap_max_bytes"));
        assertEquals(Runtime.getRuntime().availableProcessors(), value(real, "jvm_available_processors"));
        double uptime = ManagementFactory.getRuntimeMXBean().getUptime() / 1e3;
        assertEquals(uptime, value(real, "jvm_uptime_seconds"), 60);
        double cpu = value(real, "jvm_cpu_seconds_total");
        assertTrue(cpu > 0 && cpu <= value(real, "jvm_cpu_seconds_total"), () -> "cpu " + cpu);
    }

    @Test
    void twoDistantScrapesGiveTheCpuRateAndARestartIsVisible() {
        double cpu = value(metrics, "jvm_cpu_seconds_total");
        double uptime = value(metrics, "jvm_uptime_seconds");
        // A minute later, two of the eight processors were busy.
        reading = new JvmReading(150_500, 132_340_000_000L, 8, 1_000, 4_000, 300, 42, 17, 250);
        double busy = (value(metrics, "jvm_cpu_seconds_total") - cpu) / (value(metrics, "jvm_uptime_seconds") - uptime);
        assertEquals(2, busy, 1e-9);
        assertEquals(0.25, busy / value(metrics, "jvm_available_processors"), 1e-9);

        reading = new JvmReading(1_500, 800_000_000L, 8, 1_000, 4_000, 300, 42, 1, 3);
        assertEquals(1.5, value(metrics, "jvm_uptime_seconds"));
        assertEquals(0.8, value(metrics, "jvm_cpu_seconds_total"));
        assertEquals(1, value(metrics, "jvm_gc_cycles_total"));
    }

    /** Observatory every two seconds, Prometheus every 15 seconds: each sees what it would see alone. */
    @Test
    void scrapesAndObservatoryLeaveEachOtherAlone() {
        long[] nanos = {Duration.ofHours(1).toNanos()};
        var sampler = new JvmSampler(() -> nanos[0], () -> reading);
        sampler.sample("a", 1);
        for (int second = 1; second <= 60; second++) {
            nanos[0] += TimeUnit.SECONDS.toNanos(1);
            // Every other second is idle, so that a shorter window would give another percentage.
            long cpu = reading.cpuNanos() + (second % 2 == 0 ? 0 : TimeUnit.SECONDS.toNanos(4));
            reading = new JvmReading(reading.uptimeMs() + 1_000, cpu, 8, 1_000, 4_000, 300, 42, 17, 250);
            if (second % 15 == 0) assertEquals(cpu / 1e9, value(metrics, "jvm_cpu_seconds_total"));
            if (second % 2 == 0) assertEquals(25, sampler.sample("a", 1).cpuPercent());
        }
    }

    @Test
    void aScrapeNeitherFillsNorReadsTheCacheOfTheProbe() throws Exception {
        var real = new NodeMetrics(node);
        value(real, "jvm_uptime_seconds");
        long scraped = System.currentTimeMillis();
        Thread.sleep(5);
        JvmInfo info = probe();
        assertTrue(info.sampledAt() > scraped, "the probe reads by itself");
        Thread.sleep(5);
        assertTrue(value(real, "jvm_uptime_seconds") * 1e3 > info.uptimeMs(), "the scrape reads by itself");
        assertEquals(info, probe(), "still in the cache");
    }

    private static JvmInfo probe() throws Exception {
        var self = node.info().members().stream()
                .filter(MemberInfo::local)
                .findFirst()
                .orElseThrow();
        return node.jvmInfo(self.member().uuid(), self.generation()).get(5, TimeUnit.SECONDS);
    }
}
