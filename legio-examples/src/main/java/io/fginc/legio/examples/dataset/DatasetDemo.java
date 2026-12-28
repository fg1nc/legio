package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Datasets: a lazy chain of transformations over a map or a collection, computed by the members
 * when an action asks for a result. There is no driver: any member submits a job, here a lite
 * member, and the job's state lives in the cluster, so another member finishes it if its
 * coordinator dies.
 *
 * <p>What you should see: the stages of a plan, cut at each shuffle; a word count; the orders of a
 * map totalled per customer where they live and saved to another map; a join of two keyed
 * datasets.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset}.
 */
public final class DatasetDemo {

    private static final int ORDERS = 5_000;
    private static final List<String> COUNTRIES = List.of("FR", "DE", "IT");

    /** A map value: records travel in Legio's compact format. */
    record Order(String customer, double amount) {}

    private DatasetDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, data1, data2, app);

            Map<String, Order> orders = app.memberMap("orders");
            Map<String, String> countries = app.memberMap("countries");
            Map<String, Double> expected = new TreeMap<>();
            Map<String, Order> batch = new HashMap<>();
            for (int i = 0; i < ORDERS; i++) {
                String customer = "customer-" + i % 40;
                double amount = (i * 7919) % 100 + 0.5;
                batch.put("order-" + i, new Order(customer, amount));
                expected.merge(customer, amount, Double::sum);
            }
            orders.putAll(batch);
            for (int c = 0; c < 40; c++) {
                countries.put("customer-" + c, COUNTRIES.get(c % COUNTRIES.size()));
            }

            out.step("explain: a plan is cut into stages at each shuffle; nothing runs yet");
            KeyedDataset<String, Order> byCustomer =
                    Datasets.on(app).<String, Order>fromMap("orders").values().keyBy(Order::customer);
            KeyedDataset<String, Double> totals =
                    byCustomer.mapValues(Order::amount).reduceByKey(Double::sum);
            totals.explain().lines().forEach(line -> out.println("  " + line));
            Expect.that(totals.explain().lines().count() == 2, "one shuffle, two stages");

            out.step("word count: flatMap, then countBy for each word");
            Map<String, Long> words = Datasets.on(app)
                    .fromCollection(List.of("to be or not to be", "that is the question", "to be is to do"), 2)
                    .flatMap(line -> Arrays.asList(line.split(" ")))
                    .countBy(word -> word)
                    .collectAsMap();
            out.println("  " + new TreeMap<>(words));
            Expect.that(words.get("to") == 4 && words.get("be") == 3, "every word counted once");

            out.step("countByKey: keep the order counts in the cluster");
            byCustomer.countByKey().saveToMap("order-counts");
            Map<String, Long> counts = data1.memberMap("order-counts");
            out.printf("  %d customers, customer-0: %d orders", counts.size(), counts.get("customer-0"));
            Expect.that(counts.size() == 40 && counts.get("customer-0") == ORDERS / 40, "orders counted by customer");

            out.step("statisticsByKey: merge cents and counts before computing averages");
            var summaries = byCustomer
                    .statisticsByKey(order -> Math.round(order.amount() * 100))
                    .collectAsMap();
            Expect.that(
                    summaries.size() == expected.size()
                            && summaries.entrySet().stream()
                                    .allMatch(entry -> entry.getValue().avg()
                                            == expected.get(entry.getKey()) * 100 / counts.get(entry.getKey())),
                    "average in cents per customer");

            out.step("saveToMap: " + ORDERS + " orders totalled per customer where they live");
            long start = System.nanoTime();
            totals.saveToMap("totals");
            Map<String, Double> saved = new TreeMap<>(app.<String, Double>memberMap("totals"));
            out.printf(
                    "  %d customers totalled in %d ms, customer-0: %.1f",
                    saved.size(), (System.nanoTime() - start) / 1_000_000, saved.get("customer-0"));
            Expect.that(saved.equals(expected), "the totals match the orders");

            out.step("join: totals by customer joined with each customer's country, then summed by country");
            Dataset<Map.Entry<String, Double>> byCountry = Datasets.on(app)
                    .<String, Double>fromMap("totals")
                    .join(Datasets.on(app).<String, String>fromMap("countries"))
                    .values()
                    .toKeyed(KeyedDataset.Joined::right, KeyedDataset.Joined::left)
                    .reduceByKey(Double::sum)
                    .entries();
            Map<String, Double> perCountry = new TreeMap<>();
            byCountry.collect().forEach(e -> perCountry.put(e.getKey(), e.getValue()));
            perCountry.forEach((country, total) -> out.printf("  %s: %.1f", country, total));
            double all = perCountry.values().stream()
                    .mapToDouble(Double::doubleValue)
                    .sum();
            double ordered =
                    expected.values().stream().mapToDouble(Double::doubleValue).sum();
            Expect.that(perCountry.keySet().equals(new TreeSet<>(COUNTRIES)), "three countries");
            Expect.that(Math.abs(all - ordered) < 1e-6, "the countries add up to every order");
        }
    }
}
