package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.ArrayList;
import java.util.List;

/** Inspect six partitions without collecting the entire result. Run with {@code ./gradlew demo -Pdemo=dataset-actions}. */
public final class DatasetActionsDemo {
    private DatasetActionsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-actions");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            Dataset<Long> ids = Datasets.on(a).range(1, 25, 6);

            out.step("Read a prefix across partitions in collect order");
            List<Long> prefix = ids.take(5);
            out.printf("  First five IDs %s", prefix);
            Expect.that(prefix.equals(List.of(1L, 2L, 3L, 4L, 5L)), "first five IDs");
            Expect.that(ids.first().orElseThrow() == 1, "first ID");
            Expect.that(ids.filter(id -> id > 24).isEmpty(), "no ID above 24");

            out.step("Stop local reading at the first match after all partitions have been computed");
            List<Long> seen = new ArrayList<>();
            boolean found = ids.anyMatch(id -> {
                seen.add(id);
                return id == 5;
            });
            out.printf("  Found ID 5 after reading %d IDs", seen.size());
            Expect.that(found && seen.equals(prefix), "first match ends the scan");

            out.step("Sample four occurrences without replacement and repeat with the same seed");
            List<Long> sample = ids.sample(4, 42);
            out.printf("  Sample with seed 42 %s", sample);
            Expect.that(sample.size() == 4 && sample.stream().distinct().count() == 4, "four distinct IDs");
            Expect.that(sample.equals(ids.sample(4, 42)), "same sequence and seed give the same sample");
        }
    }
}
