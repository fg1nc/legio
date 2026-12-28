package io.fginc.legio.examples.map;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Locale;
import java.util.concurrent.locks.LockSupport;

/**
 * Near cache: an application that reads a map far more than it writes keeps the entries it read in
 * its own memory; the primaries tell it when they change.
 *
 * <p>What you should see: 20 rounds of reads of 500 products by a lite member, with and without
 * near cache, and the time per read of each; a price changed on another node, seen by the reader
 * a few milliseconds later; a {@code clear} on another node, seen at once; the near cache
 * statistics (hits, misses, invalidations, partition resets).
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=near-cache}.
 */
public final class NearCacheDemo {

    private static final int PRODUCTS = 500;
    private static final int ROUNDS = 20;

    /** A product of the catalog: a record, kept serialized in the near cache. */
    public record Product(String name, int priceCents) {}

    private NearCacheDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("near-cache");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            // The application: a lite member (stores nothing) with a near cache for "catalog". Only the
            // JVMs that read need the setting; "catalog-plain" has none, for comparison.
            LegioNode app = cluster.start(
                    2,
                    b -> b.liteMember(true)
                            .map(
                                    "catalog",
                                    MapConfig.builder()
                                            .nearCache(NearCacheConfig.builder()
                                                    .maxSize(10_000)
                                                    .build())
                                            .build()));
            cluster.awaitMembers(3, node1, node2, app);

            LegioMap<String, Product> catalog = node1.memberMap("catalog");
            LegioMap<String, Product> plainCatalog = node1.memberMap("catalog-plain");
            for (int i = 0; i < PRODUCTS; i++) {
                Product p = new Product("product " + i, 100 + i);
                catalog.set("p" + i, p);
                plainCatalog.set("p" + i, p);
            }

            out.step(String.format(
                    Locale.ROOT,
                    "%d rounds of %d reads on the application, with and without near cache",
                    ROUNDS,
                    PRODUCTS));
            LegioMap<String, Product> cached = app.memberMap("catalog");
            LegioMap<String, Product> plain = app.memberMap("catalog-plain");
            double plainMicros = readAll(plain);
            // The first read of each key goes to its primary and fills the near cache; the next ones
            // are answered from the application's memory, without network.
            double cachedMicros = readAll(cached);
            NearCacheStats stats = cached.nearCacheStats();
            out.printf("  without near cache: %8.1f µs per read", plainMicros);
            out.printf(
                    "  with near cache:    %8.1f µs per read (hit ratio %.1f %%, %d entries, %,d bytes)",
                    cachedMicros, stats.hitRatio() * 100, stats.entries(), stats.bytes());
            Expect.that(stats.hitRatio() > 0.9, "after the first round, reads are hits");
            Expect.that(cachedMicros < plainMicros, "a hit is faster than a network read");

            out.step("another node changes a price: the primary sends the application an invalidation");
            long start = System.nanoTime();
            node2.<String, Product>memberMap("catalog").set("p7", new Product("product 7", 999));
            // Until the invalidation arrives, the application still reads the old price from its memory.
            long deadline = start + 10_000_000_000L;
            while (cached.get("p7").priceCents() != 999 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(50_000);
            }
            Expect.that(cached.get("p7").priceCents() == 999, "the new price reaches the application");
            out.printf(
                    "  new price seen after %.1f ms; invalidations so far: %d",
                    (System.nanoTime() - start) / 1e6, cached.nearCacheStats().invalidations());
            // A write through the application drops its own copy at once: it reads its own writes.
            cached.set("p8", new Product("product 8", 1));
            Expect.that(cached.get("p8").priceCents() == 1, "the application reads its own write");
            // QUORUM and ALL reads never use the near cache.
            Expect.that(cached.withConsistency(Consistency.QUORUM).get("p7").priceCents() == 999, "strong read");

            out.step("another node clears the map: every partition of the near cache is dropped");
            long resetsBefore = cached.nearCacheStats().partitionResets();
            node1.<String, Product>memberMap("catalog").clear();
            // Each primary numbers the clearing of its partitions in their event streams, like a change.
            Await.until(
                    "an empty near cache on the application",
                    () -> cached.nearCacheStats().entries() == 0);
            Expect.that(cached.get("p1") == null, "the cleared catalog is empty for the application");
            stats = cached.nearCacheStats();
            out.printf("  %d partitions reset by the clear", stats.partitionResets() - resetsBefore);
            out.printf(
                    "  hits %,d, misses %,d, invalidations %d, entries %d",
                    stats.hits(), stats.misses(), stats.invalidations(), stats.entries());
        }
    }

    /** Reads every product {@value #ROUNDS} times; the mean time of one read, in microseconds. */
    private static double readAll(LegioMap<String, Product> map) {
        long start = System.nanoTime();
        for (int round = 0; round < ROUNDS; round++) {
            for (int i = 0; i < PRODUCTS; i++) {
                if (map.get("p" + i) == null) {
                    throw new IllegalStateException("p" + i + " missing");
                }
            }
        }
        return (System.nanoTime() - start) / 1e3 / ((double) ROUNDS * PRODUCTS);
    }
}
