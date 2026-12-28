package io.fginc.legio.examples.map;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStats;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.spi.EvictionPolicy;
import java.time.Duration;
import java.util.Locale;
import java.util.function.UnaryOperator;

/**
 * Entries that do not live forever: a time to live per entry, a maximum idle time per map, a
 * maximum size with eviction, and the statistics of a map ({@link MapStats}).
 *
 * <p>What you should see: a token gone after its second; of two sessions, the one nobody reads
 * expires while the one read keeps living; a cache of 6,000 entries kept under its maximum size by
 * evictions; the counters of each map.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=expiry}.
 */
public final class ExpiryDemo {

    private static final Duration MAX_IDLE = Duration.ofMillis(800);
    private static final int MAX_SIZE = 1_000;

    private ExpiryDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("expiry");
    }

    public static void run(DemoOutput out) throws Exception {
        // Map settings are given by code, the same on every node: "sessions" expire when idle, every
        // map whose name starts with "cache-" keeps at most MAX_SIZE primary entries per member.
        UnaryOperator<LegioConfig.Builder> maps = config -> config.map(
                        "sessions", MapConfig.builder().maxIdle(MAX_IDLE).build())
                .map(
                        "cache-*",
                        MapConfig.builder()
                                .maxSize(MAX_SIZE)
                                .evictionPolicy(EvictionPolicy.LRU)
                                .build());
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0, maps);
            LegioNode node2 = cluster.start(1, maps);
            cluster.awaitMembers(2, node1, node2);

            out.step("time to live of one entry: put(key, value, ttl)");
            LegioMap<String, String> tokens = node1.memberMap("tokens");
            long written = System.nanoTime();
            tokens.put("reset-password", "7f3a9c", Duration.ofSeconds(1));
            out.println("right after put: " + tokens.get("reset-password"));
            LegioMap<String, String> tokensOn2 = node2.memberMap("tokens");
            Await.until("the token to expire", () -> tokensOn2.get("reset-password") == null);
            out.printf("gone for node 2 after %d ms (ttl 1,000 ms)", (System.nanoTime() - written) / 1_000_000);

            out.step("max idle " + MAX_IDLE.toMillis() + " ms: a session read now and then stays, the other expires");
            LegioMap<String, String> sessions = node1.memberMap("sessions");
            sessions.put("alice", "cart: 3 items");
            sessions.put("bob", "cart: empty");
            long start = System.nanoTime();
            // Read alice's session while waiting; size() reads no entry, so bob stays idle.
            Await.until("bob's session to expire", () -> sessions.get("alice") != null && sessions.size() == 1);
            out.printf(
                    "after %d ms: alice %s, bob %s",
                    (System.nanoTime() - start) / 1_000_000,
                    sessions.containsKey("alice") ? "still there" : "gone",
                    sessions.containsKey("bob") ? "still there" : "gone");
            Expect.that(sessions.containsKey("alice") && !sessions.containsKey("bob"), "only bob's session expired");

            out.step(String.format(
                    Locale.ROOT, "max size %,d per member: write 6,000 entries into cache-products", MAX_SIZE));
            LegioMap<Integer, String> cache = node2.memberMap("cache-products");
            for (int i = 0; i < 6_000; i++) {
                cache.set(i, "product " + i);
            }
            int size = cache.size();
            out.printf(
                    "%,d entries kept on 2 members (at most %,d each, a little less: the limit holds per partition)",
                    size, MAX_SIZE);
            Expect.that(size <= 2 * MAX_SIZE, "the cache stays under its maximum size");

            out.step("statistics: stats() sums the members, localStats() is this node only");
            // Expired entries are counted when the background purge, every second, removes them.
            Await.until(
                    "the purge to count the expirations",
                    () -> tokens.stats().expirations() >= 1 && sessions.stats().expirations() >= 1);
            print(out, "tokens", tokens.stats());
            print(out, "sessions", sessions.stats());
            MapStats cacheStats = cache.stats();
            print(out, "cache-products", cacheStats);
            Expect.that(cacheStats.evictions() > 0, "entries over the maximum size were evicted");
        }
    }

    private static void print(DemoOutput out, String map, MapStats stats) {
        out.printf(
                "  %-15s entries %,6d  backups %,6d  ~%,8d bytes  hits %,4d  misses %,4d  puts %,6d"
                        + "  expirations %d  evictions %,d",
                map,
                stats.entries(),
                stats.backupEntries(),
                stats.memoryBytes(),
                stats.hits(),
                stats.misses(),
                stats.puts(),
                stats.expirations(),
                stats.evictions());
    }
}
