package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Task locality: each dataset task runs on the member that holds its input. A task reading a map
 * runs on the primary of its partition; a task reading a shuffle runs on the member that keeps most
 * of its bytes, as the map tasks reported them to the coordinator.
 *
 * <p>What you should see: the readings of 300 sensors, flattened then regrouped by sensor. The
 * shuffle is spread like the maps and its keys stay in their partition, so every reduce task runs
 * where its whole input was written: 100% of the shuffle bytes are read locally, and the peaks are
 * saved to a map by the primaries of their keys. Regrouped by region into 6 hash partitions instead,
 * the bytes of each partition come from every member, and only part of them can be read locally.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-locality}.
 */
public final class DatasetLocalityDemo {

    private static final int SENSORS = 300;
    private static final int READINGS = 24;
    private static final int REGIONS = 5;

    private DatasetLocalityDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-locality");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            List<LegioNode> data = List.of(cluster.start(0), cluster.start(1), cluster.start(2));
            LegioNode app = cluster.start(3, config -> config.liteMember(true));
            cluster.awaitMembers(4, data.get(0), data.get(1), data.get(2), app);

            Map<String, List<Double>> readings = new HashMap<>();
            Map<String, Double> peaks = new TreeMap<>();
            Map<String, Double> regionPeaks = new TreeMap<>();
            for (int s = 0; s < SENSORS; s++) {
                List<Double> day = new ArrayList<>();
                for (int h = 0; h < READINGS; h++) {
                    day.add((s * 31 + h * 17) % (300 + s % REGIONS * 25) / 10.0);
                }
                readings.put(sensor(s), day);
                double peak =
                        day.stream().mapToDouble(Double::doubleValue).max().orElseThrow();
                peaks.put(sensor(s), peak);
                regionPeaks.merge(region(s), peak, Math::max);
            }
            app.<String, List<Double>>memberMap("readings").putAll(readings);
            DemoCluster.awaitRedundancy(app, Redundancy.SAFE);
            Await.until(
                    "partition transfers done",
                    () -> app.clusterInfo().join().migrations().isEmpty());

            out.step("peak per sensor: readings flattened, then regrouped by sensor (a shuffle like the maps)");
            KeyedDataset<String, Double> bySensor = Datasets.on(app)
                    .<String, List<Double>>fromMap("readings")
                    .entries()
                    .flatMap(e -> e.getValue().stream()
                            .map(v -> Map.entry(e.getKey(), v))
                            .toList())
                    .toKeyed(Map.Entry::getKey, Map.Entry::getValue)
                    .reduceByKey(Math::max);
            bySensor.explain().lines().forEach(line -> out.println("  " + line));
            DatasetStats before = stats(data);
            long start = System.nanoTime();
            bySensor.saveToMap("peaks");
            long millis = (System.nanoTime() - start) / 1_000_000;
            DatasetStats aligned = stats(data).minus(before);
            report(out, aligned, millis);
            Expect.that(
                    new TreeMap<>(app.<String, Double>memberMap("peaks")).equals(peaks), "every sensor's peak saved");
            Expect.that(aligned.shuffleBytesWritten() > 0, "the job shuffled");
            Expect.that(
                    aligned.shuffleBytesReadRemotely() == 0,
                    "every reduce task ran where its input was written: nothing crossed the network");

            out.step("peak per region: the same readings regrouped by region, in 6 hash partitions");
            KeyedDataset<String, Double> byRegion = Datasets.on(app)
                    .<String, List<Double>>fromMap("readings")
                    .entries()
                    .flatMap(e -> e.getValue().stream()
                            .map(v ->
                                    Map.entry(region(Integer.parseInt(e.getKey().substring("sensor-".length()))), v))
                            .toList())
                    .toKeyed(Map.Entry::getKey, Map.Entry::getValue)
                    .reduceByKey(Math::max, Partitioning.hash(6));
            before = stats(data);
            start = System.nanoTime();
            Map<String, Double> regions = new TreeMap<>(byRegion.collectAsMap());
            millis = (System.nanoTime() - start) / 1_000_000;
            DatasetStats spread = stats(data).minus(before);
            report(out, spread, millis);
            regions.forEach((region, peak) -> out.printf("  %s: %.1f", region, peak));
            Expect.that(regions.equals(regionPeaks), "every region's peak");
            Expect.that(
                    spread.shuffleBytesReadRemotely() > 0, "a key spread over every member is read remotely in part");
        }
    }

    private static void report(DemoOutput out, DatasetStats job, long millis) {
        out.printf(
                "  %d partitions computed in %d ms; shuffle: %d bytes written, %d read locally, %d over the network"
                        + " (%.0f%% local)",
                job.partitions(),
                millis,
                job.shuffleBytesWritten(),
                job.shuffleBytesReadLocally(),
                job.shuffleBytesReadRemotely(),
                job.localShare() * 100);
    }

    /** The stats of the data members, added up: the lite member runs no task. */
    private static DatasetStats stats(List<LegioNode> data) {
        DatasetStats total = new DatasetStats(0, 0, 0, 0);
        for (LegioNode node : data) {
            total = total.plus(Datasets.on(node).localStats());
        }
        return total;
    }

    private static String sensor(int s) {
        return "sensor-" + s;
    }

    private static String region(int s) {
        return "region-" + s % REGIONS;
    }
}
