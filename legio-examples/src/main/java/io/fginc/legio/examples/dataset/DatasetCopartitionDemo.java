package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetStats;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Co-partitioning: two maps keyed alike have every key in the same partition, so they join without
 * a shuffle. Each task reads its partition of both maps on their primary and pairs the entries there;
 * nothing crosses the network but the result.
 *
 * <p>What you should see: the join of customers and balances in a single stage, with no shuffle byte
 * written; the same join forced into 12 hash partitions, in three stages, shuffling both maps; and
 * orders totalled per customer (one shuffle, spread like the maps) joined with the customers without
 * a second one.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-copartition}.
 */
public final class DatasetCopartitionDemo {

    private static final int CUSTOMERS = 2_000;
    private static final int ORDERS = 6_000;
    private static final double VIP = 900;

    /** A map value: records travel in Legio's compact format. */
    record Customer(String name, String country) {}

    private DatasetCopartitionDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-copartition");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            List<LegioNode> data = List.of(cluster.start(0), cluster.start(1), cluster.start(2));
            LegioNode app = cluster.start(3, config -> config.liteMember(true));
            cluster.awaitMembers(4, data.get(0), data.get(1), data.get(2), app);

            Map<String, Customer> customers = new HashMap<>();
            Map<String, Double> balances = new HashMap<>();
            Map<String, Double> orders = new HashMap<>();
            Map<String, String> vips = new TreeMap<>();
            Map<String, Double> spent = new TreeMap<>();
            for (int i = 0; i < CUSTOMERS; i++) {
                String id = "customer-" + i;
                customers.put(id, new Customer("name-" + i, i % 2 == 0 ? "FR" : "DE"));
                double balance = (i * 7919) % 1000;
                balances.put(id, balance);
                if (balance > VIP) {
                    vips.put(id, "name-" + i);
                }
            }
            for (int o = 0; o < ORDERS; o++) {
                String customer = "customer-" + (o * 13) % CUSTOMERS;
                double amount = o % 50 + 1;
                orders.put("order-" + o + "/" + customer, amount);
                spent.merge(customer, amount, Double::sum);
            }
            app.<String, Customer>memberMap("customers").putAll(customers);
            app.<String, Double>memberMap("balances").putAll(balances);
            app.<String, Double>memberMap("orders").putAll(orders);

            out.step("customers joined with their balances: both maps are keyed by customer id");
            KeyedDataset<String, String> vipNames = Datasets.on(app)
                    .<String, Customer>fromMap("customers")
                    .join(Datasets.on(app).<String, Double>fromMap("balances"))
                    .filter((id, joined) -> joined.right() > VIP)
                    .mapValues(joined -> joined.left().name());
            vipNames.explain().lines().forEach(line -> out.println("  " + line));
            Expect.that(vipNames.explain().lines().count() == 1, "one stage: the join reads both maps in place");
            DatasetStats inPlace = run(out, data, () -> vipNames.saveToMap("vip"));
            Expect.that(new TreeMap<>(app.<String, String>memberMap("vip")).equals(vips), "every VIP saved");
            Expect.that(inPlace.shuffleBytesWritten() == 0, "no shuffle byte written");

            out.step("the same join forced into 12 hash partitions: both maps are shuffled");
            KeyedDataset<String, String> hashed = Datasets.on(app)
                    .<String, Customer>fromMap("customers")
                    .join(Datasets.on(app).<String, Double>fromMap("balances"), Partitioning.hash(12))
                    .filter((id, joined) -> joined.right() > VIP)
                    .mapValues(joined -> joined.left().name());
            hashed.explain().lines().forEach(line -> out.println("  " + line));
            Map<String, String> collected = new TreeMap<>();
            DatasetStats shuffled = run(out, data, () -> collected.putAll(hashed.collectAsMap()));
            Expect.that(collected.equals(vips), "the same VIPs");
            Expect.that(hashed.explain().lines().count() == 3, "two shuffles, three stages");
            Expect.that(shuffled.shuffleBytesWritten() > 0, "both maps crossed the network");

            out.step("orders totalled per customer (one shuffle, like the maps), joined with the customers");
            KeyedDataset<String, KeyedDataset.Joined<Customer, Double>> totals = Datasets.on(app)
                    .<String, Customer>fromMap("customers")
                    .join(Datasets.on(app)
                            .<String, Double>fromMap("orders")
                            .entries()
                            .toKeyed(e -> e.getKey().substring(e.getKey().indexOf('/') + 1), Map.Entry::getValue)
                            .reduceByKey(Double::sum));
            totals.explain().lines().forEach(line -> out.println("  " + line));
            Map<String, Double> byCustomer = new TreeMap<>();
            run(out, data, () -> totals.collectAsMap().forEach((id, joined) -> byCustomer.put(id, joined.right())));
            out.printf(
                    "  %d customers with orders, customer-13 spent %.1f",
                    byCustomer.size(), byCustomer.get("customer-13"));
            Expect.that(byCustomer.equals(spent), "every customer's total");
            Expect.that(totals.explain().lines().count() == 2, "one shuffle for the totals, none for the join");
        }
    }

    /** Runs {@code job} and prints what the data members' tasks did meanwhile. */
    private static DatasetStats run(DemoOutput out, List<LegioNode> data, Runnable job) {
        DatasetStats before = stats(data);
        long start = System.nanoTime();
        job.run();
        long millis = (System.nanoTime() - start) / 1_000_000;
        DatasetStats done = stats(data).minus(before);
        out.printf(
                "  %d partitions computed in %d ms; %d shuffle bytes written, %d read over the network",
                done.partitions(), millis, done.shuffleBytesWritten(), done.shuffleBytesReadRemotely());
        return done;
    }

    private static DatasetStats stats(List<LegioNode> data) {
        DatasetStats total = new DatasetStats(0, 0, 0, 0);
        for (LegioNode node : data) {
            total = total.plus(Datasets.on(node).localStats());
        }
        return total;
    }
}
