package io.fginc.legio.examples.map;

import static io.fginc.legio.query.Predicates.and;
import static io.fginc.legio.query.Predicates.between;
import static io.fginc.legio.query.Predicates.equal;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.Projection;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.query.Aggregators;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Distributed queries: each member tests the entries it is primary for and sends back only what
 * the query asks, the matches, a projection of them, or one partial aggregate per partition.
 * Conditions built with {@code Predicates} use the map's indexes.
 *
 * <p>What you should see: a catalogue of 40,000 products on three nodes; cheap products found with a
 * lambda; the products of one category found through a hash index, and a price range through a
 * sorted index, with the time of the same query on a copy of the map without indexes; names
 * projected on the members; counts, averages and a group by computed where the data is; and the
 * same answers after a node leaves, the index rebuilt by the new primaries.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=queries}.
 */
public final class QueryDemo {

    /** A value; its components are the attributes that queries and indexes name. */
    public record Product(String name, String category, double price, int stock) {}

    private static final List<String> CATEGORIES =
            List.of("tools", "garden", "kitchen", "books", "toys", "music", "sport", "office");

    private static final int PRODUCTS = 40_000;

    /** Every node declares the same indexes; "catalogue-plain" has none, for comparison. */
    private static final UnaryOperator<LegioConfig.Builder> INDEXES = c -> c.map(
            "catalogue",
            MapConfig.builder()
                    .index("category", IndexType.HASH)
                    .index("price", IndexType.SORTED)
                    .build());

    private QueryDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("queries");
    }

    static Product product(int i) {
        return new Product("product-" + i, CATEGORIES.get(i % CATEGORIES.size()), (i * 37 % 10_000) / 100.0, i % 50);
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0, INDEXES);
            LegioNode node2 = cluster.start(1, INDEXES);
            LegioNode node3 = cluster.start(2, INDEXES);
            cluster.awaitMembers(3, node1, node2, node3);
            LegioMap<Integer, Product> catalogue = node1.memberMap("catalogue");
            LegioMap<Integer, Product> plain = node1.memberMap("catalogue-plain");

            out.step("Three nodes hold " + PRODUCTS + " products, twice: with indexes and without");
            Map<Integer, Product> batch = new HashMap<>();
            for (int i = 0; i < PRODUCTS; i++) {
                batch.put(i, product(i));
                if (batch.size() == 2_000) {
                    catalogue.putAll(batch);
                    plain.putAll(batch);
                    batch.clear();
                }
            }
            out.printf("catalogue: %,d entries", catalogue.size());
            Thread.sleep(1_500); // each member builds the indexes of its partitions in the background

            out.step("Any condition as a lambda: every member tests its own entries, only the matches travel");
            Collection<Product> cheap = catalogue.values((id, p) -> p.price() < 0.5);
            out.printf(
                    "%d products under 0.50, e.g. %s",
                    cheap.size(), cheap.iterator().next());
            Expect.that(cheap.size() == 200, "200 products under 0.50");

            out.step("Conditions on attributes use the indexes: same answers, fewer entries tested");
            EntryPredicate<Integer, Product> tools = equal("category", "tools");
            EntryPredicate<Integer, Product> toolsUnder5 = and(equal("category", "tools"), between("price", 1, 5));
            for (var query : List.of(tools, toolsUnder5)) {
                String label = query == tools ? "category = tools" : "category = tools and 1 <= price <= 5";
                int indexed = catalogue.keySet(query).size();
                int scanned = plain.keySet(query).size();
                out.printf(
                        "%-38s %,6d matches  index %6.1f ms   scan %6.1f ms",
                        label, indexed, bestOf(() -> catalogue.keySet(query)), bestOf(() -> plain.keySet(query)));
                Expect.that(indexed == scanned, "the index and the scan agree on " + label);
            }

            out.step("A projection runs on the members: only the names come back");
            List<String> names = catalogue.project(Projection.attribute("name"), toolsUnder5);
            out.printf(
                    "%d names, e.g. %s",
                    names.size(), names.stream().sorted().limit(3).toList());
            Expect.that(names.size() == catalogue.keySet(toolsUnder5).size(), "one name per match");

            out.step("Aggregations: one partial result per partition, combined here");
            long inStock = catalogue.aggregate(Aggregators.count(), (id, p) -> p.stock() > 0);
            double average = catalogue.aggregate(Aggregators.avg("price"));
            Double maxTools = catalogue.aggregate(Aggregators.max("price"), tools);
            Map<String, Long> perCategory = catalogue.aggregate(Aggregators.groupBy("category", Aggregators.count()));
            out.printf("in stock: %,d   average price: %.2f   most expensive tool: %.2f", inStock, average, maxTools);
            out.printf("per category: %s", new TreeMap<>(perCategory));
            Expect.that(inStock == PRODUCTS - PRODUCTS / 50, "every product but one in 50 is in stock");
            Expect.that(
                    perCategory.size() == CATEGORIES.size()
                            && perCategory.values().stream().allMatch(n -> n == PRODUCTS / CATEGORIES.size()),
                    "5,000 products per category");

            out.step("Add an index to a populated map and drop it on all data members");
            node1.changeIndex("catalogue-plain", "category", IndexType.HASH);
            Expect.that(
                    node2.indexes("catalogue-plain").containsKey("category")
                            && plain.keySet(tools).size() == PRODUCTS / CATEGORIES.size(),
                    "new index covers existing products");
            node1.changeIndex("catalogue-plain", "category", null);
            Expect.that(node2.indexes("catalogue-plain").isEmpty(), "index removed");
            out.step("Node 3 leaves: its partitions move, the new primaries index them, answers stay complete");
            node3.shutdown();
            cluster.awaitMembers(2, node1, node2);
            int toolsAfter = catalogue.keySet(tools).size();
            long countAfter = node2.<Integer, Product>memberMap("catalogue").aggregate(Aggregators.count());
            out.printf("tools: %,d   products: %,d", toolsAfter, countAfter);
            Expect.that(toolsAfter == PRODUCTS / CATEGORIES.size() && countAfter == PRODUCTS, "nothing missing");
        }
    }

    /** The best of five runs, in milliseconds. */
    private static double bestOf(Supplier<?> query) {
        long best = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            long start = System.nanoTime();
            query.get();
            best = Math.min(best, System.nanoTime() - start);
        }
        return best / 1e6;
    }
}
