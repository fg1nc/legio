package io.fginc.legio.bench;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.examples.DemoCluster;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.LongStream;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** Measures the submitting member alone. The two data members run in child JVMs. */
public final class Ranking {
    private static final int CITIES = 1_000_000;
    private static final int HOT = 10_000;
    private static final int K = 10;
    private static final int SLICES = 32;

    private enum Phase {
        END_TO_END,
        COUNT_AND_CACHE,
        TAKE_ORDERED,
        TAKE_ORDERED_ASYNC,
        COLLECT
    }

    private Ranking() {}

    public static void main(String[] args) throws IOException {
        List<Sample> samples = new ArrayList<>();
        try (Recording recording = new Recording();
                DemoCluster cluster = DemoCluster.withSlots(3)) {
            recording.enable("jdk.SocketRead").withThreshold(Duration.ZERO).withoutStackTrace();
            recording.start();
            cluster.startInChildJvm(0);
            cluster.startInChildJvm(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, app);

            // One order per city, another for the first half, then HOT extra orders for city 0.
            var counts = Datasets.on(app)
                    .range(0, CITIES + CITIES / 2 + HOT, SLICES)
                    .countBy(n -> city(n < CITIES + CITIES / 2 ? n % CITIES : 0))
                    .entries();
            String fullPlan = counts.explainTakeOrdered(K, Ranking::compare);
            System.out.print(fullPlan);
            check(
                    fullPlan.contains("reduce by key")
                            && fullPlan.contains("local takeOrdered(10)")
                            && fullPlan.contains("merge candidates"),
                    "incomplete ranking plan");
            var direct = measure(app, samples, Phase.END_TO_END, () -> counts.takeOrdered(K, Ranking::compare));

            // Isolate ranking from counting by materializing the same immutable dataset once.
            var totals = counts.cache();
            long distinct = measure(app, samples, Phase.COUNT_AND_CACHE, totals::count);
            check(distinct == CITIES, "wrong number of cities");
            String plan = totals.explainTakeOrdered(K, Ranking::compare);
            System.out.print(plan);
            check(plan.contains("cache ") && !plan.contains("into cache"), "incomplete cache");

            var sync = measure(app, samples, Phase.TAKE_ORDERED, () -> totals.takeOrdered(K, Ranking::compare));
            var async = measure(
                    app,
                    samples,
                    Phase.TAKE_ORDERED_ASYNC,
                    () -> totals.takeOrderedAsync(K, Ranking::compare).join());
            var all = measure(app, samples, Phase.COLLECT, totals::collect);
            recording.stop();
            report(recording, samples);

            // Both full sorts happen after measurement. The oracle derives counts directly from city ids.
            Comparator<Entry<String, Long>> order =
                    Entry.<String, Long>comparingByValue().reversed().thenComparing(Entry.comparingByKey());
            var expected = LongStream.range(0, CITIES)
                    .mapToObj(i -> Map.entry(city(i), i == 0 ? HOT + 2L : i < CITIES / 2 ? 2L : 1L))
                    .sorted(order)
                    .limit(K)
                    .toList();
            check(all.size() == CITIES, "incomplete collect");
            check(expected.equals(all.stream().sorted(order).limit(K).toList()), "collect mismatch");
            check(expected.equals(direct), "end-to-end mismatch");
            check(expected.equals(sync), "takeOrdered mismatch");
            check(expected.equals(async), "takeOrderedAsync mismatch");
            System.out.println("Verified top ten: " + expected);
        }
    }

    private static String city(long id) {
        return "city-" + id;
    }

    private static int compare(Entry<String, Long> a, Entry<String, Long> b) {
        int count = Long.compare(b.getValue(), a.getValue());
        return count != 0 ? count : a.getKey().compareTo(b.getKey());
    }

    private static void check(boolean success, String message) {
        if (!success) {
            throw new IllegalStateException(message);
        }
    }

    private record Sample(Phase phase, Instant start, Instant end, long baseline, long peak, DatasetStats stats) {}

    private static DatasetStats stats(LegioNode app) {
        var counters = app.executor().broadcast(ctx -> Datasets.on(ctx.legio()).localStats());
        check(counters.size() == 2, "expected two data members");
        return counters.values().stream()
                .map(CompletableFuture::join)
                .reduce(DatasetStats::plus)
                .orElseThrow();
    }

    private static <T> T measure(LegioNode app, List<Sample> samples, Phase phase, Supplier<T> action) {
        DatasetStats before = stats(app);
        var memory = ManagementFactory.getMemoryMXBean();
        System.gc();
        long baseline = memory.getHeapMemoryUsage().getUsed();
        AtomicLong peak = new AtomicLong(baseline);
        Runnable sample =
                () -> peak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed(), Math::max);
        Thread sampler = Thread.ofPlatform().daemon().start(() -> {
            try {
                while (true) {
                    Thread.sleep(5);
                    sample.run();
                }
            } catch (InterruptedException stopped) {
                // End of measurement.
            }
        });
        Instant start = Instant.now();
        T result;
        try {
            result = action.get();
        } finally {
            sampler.interrupt();
        }
        Instant end = Instant.now();
        sample.run();
        samples.add(
                new Sample(phase, start, end, baseline, peak.get(), stats(app).minus(before)));
        return result;
    }

    private static void report(Recording recording, List<Sample> samples) throws IOException {
        Path path = Files.createTempFile("legio-ranking-", ".jfr");
        long[] received = new long[samples.size()];
        try {
            recording.dump(path);
            try (RecordingFile events = new RecordingFile(path)) {
                while (events.hasMoreEvents()) {
                    var event = events.readEvent();
                    if (event.getEventType().getName().equals("jdk.SocketRead")) {
                        Instant end = event.getEndTime();
                        for (int i = 0; i < samples.size(); i++) {
                            var s = samples.get(i);
                            if (!end.isBefore(s.start) && end.isBefore(s.end)) {
                                received[i] += Math.max(0, event.getLong("bytesRead"));
                            }
                        }
                    }
                }
            }
        } finally {
            Files.deleteIfExists(path);
        }
        for (int i = 0; i < samples.size(); i++) {
            var s = samples.get(i);
            check(received[i] > 0, "missing socket events for " + s.phase);
            System.out.printf(
                    "%s received=%d heapBaseline=%d heapPeak=%d %s%n",
                    s.phase, received[i], s.baseline, s.peak, s.stats);

            // One byte per city is already far below the serialized size of all city names.
            long written = s.stats.shuffleBytesWritten();
            switch (s.phase) {
                case END_TO_END -> check(received[i] < CITIES, "full result returned during ranking");
                case COUNT_AND_CACHE -> check(written > CITIES, "missing counting shuffle");
                case TAKE_ORDERED, TAKE_ORDERED_ASYNC -> {
                    check(written > 0 && written < CITIES, "unexpected candidate shuffle size");
                    check(received[i] < CITIES, "full result returned during ranking");
                }
                case COLLECT -> check(written == 0 && received[i] > CITIES, "expected full cached result");
            }
        }
    }
}
