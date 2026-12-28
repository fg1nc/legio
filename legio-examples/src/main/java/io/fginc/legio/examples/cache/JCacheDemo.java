package io.fginc.legio.examples.cache;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.jcache.LegioCachingProvider;
import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import javax.cache.Cache;
import javax.cache.CacheManager;
import javax.cache.Caching;
import javax.cache.configuration.FactoryBuilder;
import javax.cache.configuration.MutableCacheEntryListenerConfiguration;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.event.CacheEntryCreatedListener;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryExpiredListener;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
import javax.cache.integration.CacheLoader;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.MutableEntry;
import javax.cache.spi.CachingProvider;

/**
 * JCache (JSR-107, {@code javax.cache}): the standard Java cache API, with Legio maps behind it. The
 * application codes against {@code javax.cache} only, like with Caffeine's or Hazelcast's
 * provider; {@code Caching.getCachingProvider()} finds Legio's.
 *
 * <p>Three nodes: two in this JVM, each with its cache manager, the third in a JVM of its own,
 * holding its share of the entries.
 *
 * <p>What you should see: a quote computed once by node 1 in about 300 ms, then read by node 2 in
 * a millisecond or so, without computing it again; a session that expires after one second on every
 * node, a listener on node 2 printing its creation and its expiry; 1,000 increments of a counter by
 * 8 threads on two nodes, through an entry processor run on the primary of the key, ending at
 * exactly 1,000; the third node killed with {@code kill -9}, and every entry still read.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=jcache}.
 */
public final class JCacheDemo {

    /** The slow computation behind the quotes cache: what the cache saves. */
    static final class SlowQuotes implements CacheLoader<String, String>, Serializable {
        private static final long serialVersionUID = 1L;
        private final AtomicInteger computed = new AtomicInteger();

        @Override
        public String load(String pair) {
            computed.incrementAndGet();
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return pair + " = 1.0842";
        }

        @Override
        public Map<String, String> loadAll(Iterable<? extends String> pairs) {
            Map<String, String> loaded = new HashMap<>();
            pairs.forEach(p -> loaded.put(p, load(p)));
            return loaded;
        }
    }

    /** Prints what node 2's cache hears, whichever node made the change. */
    static final class Printer
            implements CacheEntryCreatedListener<String, String>,
                    CacheEntryExpiredListener<String, String>,
                    Serializable {
        private static final long serialVersionUID = 1L;
        private final transient DemoOutput out;
        private final transient List<String> heard;

        Printer(DemoOutput out, List<String> heard) {
            this.out = out;
            this.heard = heard;
        }

        @Override
        public void onCreated(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            events.forEach(this::print);
        }

        @Override
        public void onExpired(Iterable<CacheEntryEvent<? extends String, ? extends String>> events) {
            events.forEach(this::print);
        }

        private void print(CacheEntryEvent<? extends String, ? extends String> e) {
            out.printf("  listener on node 2: %s %s = %s", e.getEventType(), e.getKey(), e.getValue());
            heard.add(e.getEventType() + " " + e.getKey());
        }
    }

    /** Adds one to a counter, on the primary of its key: no lost update, whoever calls. */
    static final class AddOne implements EntryProcessor<String, Long, Long>, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public Long process(MutableEntry<String, Long> entry, Object... arguments) {
            long next = (entry.exists() ? entry.getValue() : 0) + 1;
            entry.setValue(next);
            return next;
        }
    }

    private JCacheDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("jcache");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            ChildNode node3 = cluster.startInChildJvm(2);
            cluster.awaitMembers(3, node1, node2);

            CachingProvider provider = Caching.getCachingProvider();
            out.printf("javax.cache found the provider %s", provider.getClass().getName());
            CacheManager on1 = provider.getCacheManager(URI.create("legio:demo-node-1"), null, node(node1));
            CacheManager on2 = provider.getCacheManager(URI.create("legio:demo-node-2"), null, node(node2));
            try {
                sharedCache(out, on1, on2);
                expiry(out, on1, on2);
                counter(out, on1, on2);
                memberDown(out, cluster, node3, on1, on2);
            } finally {
                on1.close();
                on2.close();
            }
        }
    }

    /** The properties that give a cache manager the node it works on. */
    private static Properties node(LegioNode legio) {
        Properties properties = new Properties();
        properties.put(LegioCachingProvider.LEGIO_INSTANCE, legio);
        return properties;
    }

    private static void sharedCache(DemoOutput out, CacheManager on1, CacheManager on2) {
        out.step("One cache, two nodes: node 2 reads what node 1 computed");
        SlowQuotes quotes = new SlowQuotes();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setReadThrough(true)
                .setCacheLoaderFactory(FactoryBuilder.factoryOf(quotes));
        Cache<String, String> quotesOn1 = on1.createCache("quotes", config);
        Cache<String, String> quotesOn2 = on2.createCache("quotes", config);

        long start = System.nanoTime();
        String first = quotesOn1.get("EUR/USD");
        double computedMs = (System.nanoTime() - start) / 1e6;
        start = System.nanoTime();
        String second = quotesOn2.get("EUR/USD");
        double readMs = (System.nanoTime() - start) / 1e6;
        out.printf(
                "node 1: get(\"EUR/USD\") -> %s, computed in %.0f ms (cache miss, loader called)", first, computedMs);
        out.printf("node 2: get(\"EUR/USD\") -> %s, read in %.1f ms (cache hit)", second, readMs);
        out.printf("computations: %d", quotes.computed.get());
        Expect.that(second.equals(first) && quotes.computed.get() == 1, "node 2 read the quote without computing it");
        Expect.that(readMs < computedMs, "the cached read is faster than the computation");
    }

    private static void expiry(DemoOutput out, CacheManager on1, CacheManager on2) {
        out.step("A session that expires after 1 s on every node; a listener on node 2 prints the events");
        List<String> heard = new CopyOnWriteArrayList<>();
        MutableConfiguration<String, String> config = new MutableConfiguration<String, String>()
                .setTypes(String.class, String.class)
                .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.SECONDS, 1)));
        Cache<String, String> sessionsOn1 = on1.createCache("sessions", config);
        Cache<String, String> sessionsOn2 = on2.createCache("sessions", config);
        sessionsOn2.registerCacheEntryListener(new MutableCacheEntryListenerConfiguration<>(
                FactoryBuilder.factoryOf(new Printer(out, heard)), null, true, false));

        // JCache expiry uses whole wall-clock milliseconds. A second on that clock can
        // span slightly less than a second when measured independently with nanoTime.
        long start = System.currentTimeMillis();
        sessionsOn1.put("session-42", "alice");
        Await.until("the creation heard", () -> heard.contains("CREATED session-42"));
        out.printf("node 2: get(\"session-42\") -> %s", sessionsOn2.get("session-42"));
        Await.until("the session to expire", () -> !sessionsOn2.containsKey("session-42"));
        long goneMs = System.currentTimeMillis() - start;
        Await.until("the expiry heard", () -> heard.contains("EXPIRED session-42"));
        out.printf(
                "node 2: get(\"session-42\") -> %s after %d ms, node 1 -> %s",
                sessionsOn2.get("session-42"), goneMs, sessionsOn1.get("session-42"));
        Expect.that(goneMs >= 1000, "the session lived its second");
    }

    private static void counter(DemoOutput out, CacheManager on1, CacheManager on2) throws Exception {
        out.step("8 threads on two nodes add 1,000 page views with an EntryProcessor");
        MutableConfiguration<String, Long> config =
                new MutableConfiguration<String, Long>().setTypes(String.class, Long.class);
        List<Cache<String, Long>> counters =
                List.of(on1.createCache("counters", config), on2.createCache("counters", config));
        long start = System.nanoTime();
        try (ExecutorService threads = Executors.newFixedThreadPool(8)) {
            List<CompletableFuture<Void>> runs = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                Cache<String, Long> cache = counters.get(t % 2);
                runs.add(CompletableFuture.runAsync(
                        () -> {
                            for (int i = 0; i < 125; i++) cache.invoke("page-views", new AddOne());
                        },
                        threads));
            }
            CompletableFuture.allOf(runs.toArray(CompletableFuture[]::new)).join();
        }
        double ms = (System.nanoTime() - start) / 1e6;
        long views = counters.getFirst().get("page-views");
        LegioMap<?, ?> map = counters.getFirst().unwrap(LegioMap.class);
        out.printf("page-views = %,d after %.0f ms; no lost update", views, ms);
        out.printf(
                "the processor ran %,d times, each on the primary of the key, under its lock",
                map.stats().processorRuns());
        Expect.that(views == 1_000, "1,000 increments, none lost");
    }

    private static void memberDown(
            DemoOutput out, DemoCluster cluster, ChildNode node3, CacheManager on1, CacheManager on2)
            throws InterruptedException {
        out.step("kill -9 the third node: its entries come back from their backup copies");
        MutableConfiguration<Integer, String> config =
                new MutableConfiguration<Integer, String>().setTypes(Integer.class, String.class);
        Cache<Integer, String> catalogOn1 = on1.createCache("catalog", config);
        Cache<Integer, String> catalogOn2 = on2.createCache("catalog", config);
        Map<Integer, String> products = new HashMap<>();
        IntStream.range(0, 1_000).forEach(i -> products.put(i, "product " + i));
        catalogOn1.putAll(products);
        LegioNode node1 = catalogOn1.unwrap(LegioNode.class);
        LegioMap<Integer, Object> map = node1.memberMap("jcache:catalog"); // the Legio map behind the cache
        long onNode3 = products.keySet().stream()
                .filter(k -> map.ownerOf(k).map(node3::is).orElse(false))
                .count();
        out.printf("1,000 products cached; node 3 is the primary of %,d of them", onNode3);

        node3.kill();
        LegioNode node2 = catalogOn2.unwrap(LegioNode.class);
        cluster.awaitMembers(2, node1, node2);
        long start = System.nanoTime();
        long found = IntStream.range(0, 1_000)
                .filter(i -> ("product " + i).equals(catalogOn2.get(i)))
                .count();
        out.printf(
                "node 2 reads %,d of the 1,000 products in %.0f ms, after the kill",
                found, (System.nanoTime() - start) / 1e6);
        Expect.that(found == 1_000, "no cached entry lost with the killed node");
    }
}
