package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * A cached dataset: the first action computes it and stores each partition in the cluster's memory,
 * the next actions read the stored partitions back, each on the member that holds it, instead of
 * computing them again from the map.
 *
 * <p>What you should see: the plan before and after the first action (from the map, then from the
 * cache); an accumulator that counts the orders the lineage reads, which stops growing once the
 * dataset is stored; a data member leaving without the cache being lost; {@code unpersist()} making
 * the next action read the map again.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-cache}.
 */
public final class DatasetCacheDemo {

    private static final int ORDERS = 20_000;
    private static final String[] COUNTRIES = {"FR", "DE", "IT", "ES", "PT"};

    /** A map value. */
    record Order(String country, double amount) {}

    private DatasetCacheDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-cache");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode data3 = cluster.start(2);
            LegioNode app = cluster.start(3, config -> config.liteMember(true));
            cluster.awaitMembers(4, data1, data2, data3, app);

            Map<String, Order> batch = new HashMap<>();
            Map<String, Double> expected = new TreeMap<>();
            int large = 0;
            for (int i = 0; i < ORDERS; i++) {
                Order order = new Order(COUNTRIES[i % COUNTRIES.length], (i * 7919) % 1000 + 0.5);
                batch.put("order-" + i, order);
                expected.merge(order.country(), order.amount(), Double::sum);
                if (order.amount() >= 900) {
                    large++;
                }
            }
            app.<String, Order>memberMap("orders").putAll(batch);

            Accumulator<Long> read = Datasets.on(app).counter();
            KeyedDataset<String, Double> amounts = Datasets.on(app)
                    .<String, Order>fromMap("orders")
                    .values()
                    .map(order -> {
                        read.add(1L);
                        return order;
                    })
                    .toKeyed(Order::country, Order::amount)
                    .cache();

            out.step("before the first action: the plan reads the map and stores what it computes");
            amounts.explain().lines().forEach(line -> out.println("  " + line));
            Expect.that(amounts.explain().contains("into cache"), "the first job stores the dataset");

            long start = System.nanoTime();
            long count = amounts.count();
            out.printf(
                    "  count: %d orders in %d ms; orders read from the map: %d",
                    count, (System.nanoTime() - start) / 1_000_000, read.value());
            Expect.that(count == ORDERS, "every order counted");
            Expect.that(read.value() == ORDERS, "the map read once");

            out.step("the next actions read the stored partitions, on the members that hold them");
            amounts.explain().lines().forEach(line -> out.println("  " + line));
            Expect.that(amounts.explain().contains(": cache "), "the plan reads the cache");
            start = System.nanoTime();
            Map<String, Double> totals =
                    new TreeMap<>(amounts.reduceByKey(Double::sum).collectAsMap());
            long big = amounts.filter((country, amount) -> amount >= 900).count();
            out.printf(
                    "  totals per country and %d large orders in %d ms; orders read from the map: %d",
                    big, (System.nanoTime() - start) / 1_000_000, read.value());
            totals.forEach((country, total) -> out.printf("  %s: %.1f", country, total));
            Expect.that(totals.keySet().equals(expected.keySet()), "five countries");
            totals.forEach((country, total) ->
                    Expect.that(Math.abs(total - expected.get(country)) < 1e-6, country + " adds up"));
            Expect.that(big == large, "the large orders");
            Expect.that(read.value() == ORDERS, "nothing read from the map again");

            out.step("a data member leaves: its stored partitions are read from their backups");
            data3.shutdown();
            cluster.awaitMembers(3, data1, data2, app);
            long after = amounts.count();
            out.printf("  count: %d; orders read from the map: %d", after, read.value());
            Expect.that(after == ORDERS, "every order still counted");
            Expect.that(read.value() == ORDERS, "still read from the cache");

            out.step("unpersist: the stored partitions are removed, the next action reads the map");
            amounts.unpersist();
            long again = amounts.count();
            out.printf("  count: %d; orders read from the map: %d", again, read.value());
            Expect.that(again == ORDERS, "every order counted");
            Expect.that(read.value() == 2L * ORDERS, "the map read a second time");
        }
    }
}
