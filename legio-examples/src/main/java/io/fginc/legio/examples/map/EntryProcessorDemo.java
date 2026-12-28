package io.fginc.legio.examples.map;

import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Entry processors: code sent to the primary of a key, which reads and changes the entry there,
 * atomically, in one round trip. No compare-and-set loop, no value travelling back and forth.
 *
 * <p>What you should see: a stock decremented by two nodes at once, 200 times, ending exactly at
 * 0; a processor that refuses to go below zero, its exception thrown on the caller with nothing
 * written; the same processor run on a few keys, then on every entry of the map.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=entry-processor}.
 */
public final class EntryProcessorDemo {

    /**
     * Takes one item from the stock; refuses when there is none left. A processor is serializable
     * code: a lambda works too, a named class reads better when it is reused.
     */
    static final class TakeOne implements EntryProcessor<String, Integer, Integer> {
        private static final long serialVersionUID = 1L;

        @Override
        public Integer process(Entry<String, Integer> entry) {
            int left = entry.exists() ? entry.value() : 0;
            if (left == 0) {
                throw new IllegalStateException("no " + entry.key() + " left");
            }
            entry.setValue(left - 1); // kept when process returns, then copied to the backup
            return left - 1; // the result travels back to the caller
        }
    }

    private EntryProcessorDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("entry-processor");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            cluster.awaitMembers(2, node1, node2);
            LegioMap<String, Integer> stockOn1 = node1.memberMap("stock");
            LegioMap<String, Integer> stockOn2 = node2.memberMap("stock");

            out.step("Two nodes take 100 apples each from a stock of 200, at the same time");
            stockOn1.put("apples", 200);
            CompletableFuture<Void> first = CompletableFuture.runAsync(() -> take(stockOn1, 100));
            CompletableFuture<Void> second = CompletableFuture.runAsync(() -> take(stockOn2, 100));
            CompletableFuture.allOf(first, second).join();
            out.printf(
                    "apples left: %d (each decrement ran on the primary, under its partition lock)",
                    stockOn1.get("apples"));
            Expect.that(stockOn1.get("apples") == 0, "200 decrements, none lost");

            out.step("The processor refuses to go below zero: its exception reaches the caller");
            try {
                stockOn2.executeOnKey("apples", new TakeOne());
                Expect.that(false, "the processor should have refused");
            } catch (IllegalStateException e) {
                out.printf("refused on the primary: %s; apples still %d", e.getMessage(), stockOn2.get("apples"));
            }

            out.step("A few keys at once: one request per member, each key atomic");
            stockOn1.putAll(Map.of("pears", 5, "plums", 3, "figs", 1));
            Map<String, Integer> left = stockOn2.executeOnKeys(Set.of("pears", "plums"), new TakeOne());
            out.printf("left after one sale each: %s", new java.util.TreeMap<>(left));
            Expect.that(left.equals(Map.of("pears", 4, "plums", 2)), "pears and plums decremented");

            out.step("Every entry: restock the whole map on the primaries, nothing copied to this JVM");
            Map<String, Integer> restocked = stockOn1.executeOnEntries(entry -> {
                entry.setValue(entry.value() + 10);
                return entry.value();
            });
            out.printf("restocked: %s", new java.util.TreeMap<>(restocked));
            Expect.that(restocked.size() == 4 && restocked.get("apples") == 10, "every entry restocked once");
            out.printf(
                    "processors run, summed over the members: %d",
                    stockOn1.stats().processorRuns());
        }
    }

    private static void take(LegioMap<String, Integer> stock, int count) {
        for (int i = 0; i < count; i++) {
            try {
                stock.executeOnKey("apples", new TakeOne());
            } catch (LegioException e) {
                throw new IllegalStateException("decrement failed", e);
            }
        }
    }
}
