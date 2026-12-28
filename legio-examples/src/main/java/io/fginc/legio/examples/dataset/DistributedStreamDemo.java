package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.HashMap;
import java.util.Map;

/**
 * Sum positive payments on two data members from a lite member. Compare the Stream-style
 * pipeline with the equivalent Dataset action and the local Java stream over the original input.
 * Run with {@code ./gradlew demo -Pdemo=distributed-stream}.
 */
public final class DistributedStreamDemo {
    private DistributedStreamDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("distributed-stream");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            LegioNode client = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, a, b, client);

            out.step("Build the pipeline on a map before loading the payments");
            Dataset<String> payments =
                    Datasets.on(client).<Integer, String>fromMap("payments").values();
            var cents = payments.stream()
                    .map(Long::parseLong)
                    .filter(amount -> amount > 0)
                    .mapToLong(Long::longValue);
            Expect.that(Datasets.on(client).jobs().isEmpty(), "no job until a terminal operation");

            Map<Integer, String> input = new HashMap<>();
            for (int id = 0; id < 1_000; id++) {
                input.put(id, Integer.toString(id - 250));
            }
            a.<Integer, String>memberMap("payments").putAll(input);

            out.step("Run the sum on the primaries and combine the subtotals on the lite member");
            long total = cents.sum();
            var stats = Datasets.on(a).localStats().plus(Datasets.on(b).localStats());
            out.printf(
                    "  %d payments, %d partitions, %d shuffle bytes, total %d cents",
                    input.size(), stats.partitions(), stats.shuffleBytesWritten(), total);
            Expect.that(stats.shuffleBytesWritten() == 0, "no shuffle for the sum");
            Expect.that(Datasets.on(client).localStats().partitions() == 0, "no partition runs on the lite member");

            out.step("Compare the same calculation using Dataset and a local Java stream");
            long dataset =
                    payments.map(Long::parseLong).filter(amount -> amount > 0).sum(Long::longValue);
            long local = input.values().stream()
                    .mapToLong(Long::parseLong)
                    .filter(amount -> amount > 0)
                    .sum();
            out.printf("  DistributedStream %d, Dataset %d, Java stream %d", total, dataset, local);
            Expect.that(total == dataset && total == local, "all three sums agree");
        }
    }
}
