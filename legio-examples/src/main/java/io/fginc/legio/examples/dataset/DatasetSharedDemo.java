package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Accumulator;
import io.fginc.legio.dataset.api.Broadcast;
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
 * Shared variables of datasets: a broadcast lookup table that each member reads once instead of
 * receiving it with every task, and accumulators that the tasks add to and the submitter reads once
 * the job ends, each partition counted once.
 *
 * <p>What you should see: the orders of a map totalled per country through a broadcast table, in two
 * stages where a join needs three; the malformed orders skipped and the largest amount, gathered by
 * accumulators during the same job; a second action over the same dataset counting again.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-shared}.
 */
public final class DatasetSharedDemo {

    private static final int ORDERS = 5_000;
    private static final int CUSTOMERS = 200;
    private static final String[] COUNTRIES = {"FR", "DE", "IT", "ES"};

    /** A map value; a negative amount marks a malformed order. */
    record Order(String customer, double amount) {}

    private DatasetSharedDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-shared");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, data1, data2, app);

            Map<String, String> countryOf = new HashMap<>();
            for (int c = 0; c < CUSTOMERS; c++) {
                countryOf.put("customer-" + c, COUNTRIES[c % COUNTRIES.length]);
            }
            Map<String, Order> batch = new HashMap<>();
            Map<String, Double> expected = new TreeMap<>();
            int malformed = 0;
            double largest = 0;
            for (int i = 0; i < ORDERS; i++) {
                String customer = "customer-" + i % CUSTOMERS;
                boolean bad = i % 97 == 0;
                double amount = bad ? -1 : (i * 7919) % 1000 + 0.5;
                batch.put("order-" + i, new Order(customer, amount));
                if (bad) {
                    malformed++;
                } else {
                    expected.merge(countryOf.get(customer), amount, Double::sum);
                    largest = Math.max(largest, amount);
                }
            }
            app.<String, Order>memberMap("orders").putAll(batch);

            out.step("broadcast: a table of " + CUSTOMERS + " customers written once, read once per member");
            try (Broadcast<Map<String, String>> countries = Datasets.on(app).broadcast(countryOf)) {
                Accumulator<Long> skipped = Datasets.on(app).counter();
                Accumulator<Double> max = Datasets.on(app).accumulator(0.0, Math::max);
                KeyedDataset<String, Double> perCountry = Datasets.on(app)
                        .<String, Order>fromMap("orders")
                        .values()
                        .filter(order -> {
                            boolean ok = order.amount() >= 0;
                            if (ok) {
                                max.add(order.amount());
                            } else {
                                skipped.add(1L);
                            }
                            return ok;
                        })
                        .toKeyed(order -> countries.value().get(order.customer()), Order::amount)
                        .reduceByKey(Double::sum);
                perCountry.explain().lines().forEach(line -> out.println("  " + line));
                Expect.that(perCountry.explain().lines().count() == 2, "no shuffle of the table: two stages");

                long start = System.nanoTime();
                Map<String, Double> totals = new TreeMap<>(perCountry.collectAsMap());
                out.printf(
                        "  %d orders totalled per country in %d ms", ORDERS, (System.nanoTime() - start) / 1_000_000);
                totals.forEach((country, total) -> out.printf("  %s: %.1f", country, total));
                Expect.that(totals.keySet().equals(expected.keySet()), "four countries");
                totals.forEach((country, total) ->
                        Expect.that(Math.abs(total - expected.get(country)) < 1e-6, country + " adds up"));

                out.step("accumulators: gathered by the same job, merged here when it ends");
                out.printf("  malformed orders skipped: %d, largest amount: %.1f", skipped.value(), max.value());
                Expect.that(skipped.value() == malformed, "each malformed order counted once");
                Expect.that(max.value() == largest, "the largest amount");

                out.step("a second action computes the dataset again, and counts again");
                long countries2 = perCountry.count();
                out.printf("  %d countries; malformed orders counted so far: %d", countries2, skipped.value());
                Expect.that(skipped.value() == 2L * malformed, "two actions, two counts");
            }
        }
    }
}
