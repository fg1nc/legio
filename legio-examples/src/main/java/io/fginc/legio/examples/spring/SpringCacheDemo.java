package io.fginc.legio.examples.spring;

import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.spring.boot.LegioAutoConfiguration;
import io.fginc.legio.spring.boot.cache.LegioCache;
import io.fginc.legio.spring.boot.cache.LegioCacheAutoConfiguration;
import io.fginc.legio.spring.boot.cache.LegioCacheManager;
import io.fginc.legio.spring.boot.cache.LegioCacheProperties;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

/**
 * Spring's cache on Legio: {@code @Cacheable} methods of a Spring application whose instances share
 * their cache through the cluster, as with Hazelcast, with a near cache for local reads, as with
 * Caffeine.
 *
 * <p>Two instances of the application run in this JVM, each a Spring context with its own Legio
 * node; a third member, in a JVM of its own, only stores data. The application's catalog reads a slow
 * database (500 ms per query). The starter's {@code LegioCacheAutoConfiguration} gives each instance
 * its {@code CacheManager}, configured by the same properties: prices live 1 s, products have a near
 * cache.
 *
 * <p>What you should see: a product computed once in 500 ms then read in about a millisecond, also by
 * the other instance; 10 simultaneous calls of a {@code sync = true} method on both instances
 * answered after one computation; a price computed again after its time to live; a product evicted by
 * one instance and read fresh by the other; after a {@code kill -9} of the third member, 50 cached
 * products still read without querying the database.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=spring-cache}.
 */
public final class SpringCacheDemo {

    private static final int PRODUCTS = 50;

    /** What each instance of the application is given, as in its {@code application.properties}. */
    private static final Map<String, String> PROPERTIES = Map.of(
            "legio.cache.caches.prices.time-to-live", "1s",
            "legio.cache.caches.products.near-cache.enabled", "true");

    private SpringCacheDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("spring-cache");
    }

    /** A product of the catalog; a record, stored by Legio without Java serialization. */
    public record Product(int id, String name) {}

    /** The daily report, and the instance that computed it. */
    public record Report(String day, int orders, String computedBy) {}

    /** The application's service; Spring caches what it returns. */
    public interface Catalog {
        @Cacheable("products")
        Product product(int id);

        @Cacheable("prices")
        Integer price(int id);

        @Cacheable(cacheNames = "reports", sync = true)
        Report report(String day);

        @CacheEvict(cacheNames = "products", key = "#p0")
        void rename(int id, String name);
    }

    /** The database both instances read: 500 ms per query, every query counted. */
    static final class Database {
        private final Map<Integer, String> names = new ConcurrentHashMap<>();
        private final AtomicInteger queries = new AtomicInteger();

        String name(int id) {
            query();
            return names.getOrDefault(id, "product " + id);
        }

        void rename(int id, String name) {
            names.put(id, name);
        }

        int queries() {
            return queries.get();
        }

        void query() {
            queries.incrementAndGet();
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    /** The catalog of one instance, without any caching code. */
    static final class SlowCatalog implements Catalog {
        private final String instance;
        private final Database database;

        SlowCatalog(String instance, Database database) {
            this.instance = instance;
            this.database = database;
        }

        @Override
        public Product product(int id) {
            return new Product(id, database.name(id));
        }

        @Override
        public Integer price(int id) {
            database.query();
            return 100 + id;
        }

        @Override
        public Report report(String day) {
            database.query();
            return new Report(day, 1_234, instance);
        }

        @Override
        public void rename(int id, String name) {
            database.rename(id, name);
        }
    }

    /** The application: caching on, the Legio starter's configuration. */
    @Configuration(proxyBeanMethods = false)
    @EnableCaching
    @ImportAutoConfiguration({LegioAutoConfiguration.class, LegioCacheAutoConfiguration.class})
    static class Application {}

    public static void run(DemoOutput out) throws Exception {
        // The node of each instance needs the map settings of the caches (near cache): the same
        // properties, bound as the starter binds them.
        LegioCacheProperties caches = new Binder(new MapConfigurationPropertySource(PROPERTIES))
                .bindOrCreate("legio.cache", LegioCacheProperties.class);
        Database database = new Database();
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode nodeA = cluster.start(0, config -> {
                caches.mapConfigs().forEach(config::map);
                return config;
            });
            LegioNode nodeB = cluster.start(1, config -> {
                caches.mapConfigs().forEach(config::map);
                return config;
            });
            ChildNode storage = cluster.startInChildJvm(2);
            cluster.awaitMembers(3, nodeA, nodeB);
            try (var a = instance("A", nodeA, database);
                    var b = instance("B", nodeB, database)) {
                Catalog catalogA = a.getBean(Catalog.class);
                Catalog catalogB = b.getBean(Catalog.class);
                out.step("Two instances of a Spring application, each with its Legio node, and a third member");
                out.println("instance A: "
                        + a.getBean(LegioCacheManager.class).getClass().getSimpleName()
                        + ", instance B: "
                        + b.getBean(LegioCacheManager.class).getClass().getSimpleName()
                        + ", members: " + nodeA.members().size());

                out.step("@Cacheable(\"products\"): instance A asks product 42, the database answers in 500 ms");
                long first = timed(out, "A", "product(42)", () -> catalogA.product(42));
                long again = timed(out, "A", "product(42)", () -> catalogA.product(42));
                Expect.that(first >= 500 && again < 100, "the second call is served by the cache");

                out.step("Instance B asks the same product: read from the shared cache, not computed again");
                long other = timed(out, "B", "product(42)", () -> catalogB.product(42));
                out.printf("database queries so far: %d", database.queries());
                Expect.that(other < 400 && database.queries() == 1, "instance B reads what A cached");

                out.step("@Cacheable(sync = true): 10 simultaneous calls, 5 per instance, for a report not cached yet");
                syncCalls(out, catalogA, catalogB, database);

                out.step("Time to live: prices live 1 s (legio.cache.caches.prices.time-to-live=1s)");
                timed(out, "A", "price(42)", () -> catalogA.price(42));
                long cached = timed(out, "B", "price(42)", () -> catalogB.price(42));
                Thread.sleep(1_200);
                long expired = timed(out, "B", "price(42) after 1.2 s", () -> catalogB.price(42));
                Expect.that(cached < 400 && expired >= 500, "the price is computed again once expired");

                out.step("@CacheEvict: instance B renames product 42, instance A reads the new name");
                catalogB.rename(42, "organic bread");
                Product renamed = catalogA.product(42);
                out.println("A product(42) -> " + renamed);
                Expect.that(renamed.name().equals("organic bread"), "the eviction reached instance A");

                out.step(
                        "Near cache (legio.cache.caches.products.near-cache.enabled=true): A reads from its own memory");
                LegioCache productsA = a.getBean(LegioCacheManager.class).getCache("products");
                // The near cache keeps what it reads once it receives the map's invalidations.
                Await.until(
                        "a read from A's near cache",
                        () -> catalogA.product(42) != null
                                && productsA.getNativeCache().nearCacheStats().hits() > 0);
                long reads = System.nanoTime();
                for (int i = 0; i < 1_000; i++) catalogA.product(42);
                out.printf(
                        "1,000 reads of product 42 by A: %d µs each on average, %,d served by the near cache in all",
                        (System.nanoTime() - reads) / 1_000 / 1_000,
                        productsA.getNativeCache().nearCacheStats().hits());
                Expect.that(
                        productsA.getNativeCache().nearCacheStats().hits() >= 1_000,
                        "the reads are served by A's near cache");
                out.printf(
                        "cache counters of A: %,d hits, %d misses, %d puts",
                        productsA.stats().hits(),
                        productsA.stats().misses(),
                        productsA.stats().puts());

                out.step(String.format(
                        "Instance A caches %d products, then the third member is killed (kill -9)", PRODUCTS));
                long warm = System.nanoTime();
                warmUp(catalogA);
                out.printf("%d products computed and cached in %d ms (in parallel)", PRODUCTS, millis(warm));
                int before = database.queries();
                storage.kill();
                long start = System.nanoTime();
                long found = IntStream.rangeClosed(1, PRODUCTS)
                        .filter(id -> catalogB.product(id).id() == id)
                        .count();
                out.printf(
                        "instance B reads %d products in %d ms, database queries meanwhile: %d",
                        found, millis(start), database.queries() - before);
                Expect.that(found == PRODUCTS && database.queries() == before, "no cached entry lost with the member");
            }
        }
    }

    private static void syncCalls(DemoOutput out, Catalog catalogA, Catalog catalogB, Database database)
            throws Exception {
        int queries = database.queries();
        var go = new CountDownLatch(1);
        List<Future<Report>> calls = new ArrayList<>();
        long start;
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10; i++) {
                Catalog catalog = i % 2 == 0 ? catalogA : catalogB;
                calls.add(executor.submit(() -> {
                    go.await();
                    return catalog.report("2026-12-23");
                }));
            }
            start = System.nanoTime();
            go.countDown();
            for (Future<Report> call : calls) call.get();
        }
        Report report = calls.getFirst().get();
        int computed = database.queries() - queries;
        out.printf(
                "10 calls answered in %d ms, report computed %d time(s), by instance %s",
                millis(start), computed, report.computedBy());
        Expect.that(computed == 1, "one computation for the whole cluster");
        Expect.that(calls.stream().allMatch(c -> c.resultNow().equals(report)), "every caller gets the same report");
    }

    private static void warmUp(Catalog catalog) throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Product>> loads = new ArrayList<>();
            for (int id = 1; id <= PRODUCTS; id++) {
                int product = id;
                loads.add(executor.submit(() -> catalog.product(product)));
            }
            for (Future<Product> load : loads) load.get();
        }
    }

    private static AnnotationConfigApplicationContext instance(String name, LegioNode node, Database database) {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment()
                .getPropertySources()
                .addFirst(new MapPropertySource("application.properties", Map.copyOf(PROPERTIES)));
        context.register(Application.class);
        // The demo's node: the starter uses it and leaves its shutdown to the demo.
        context.registerBean(LegioNode.class, () -> node, bean -> bean.setDestroyMethodName(""));
        context.registerBean(Catalog.class, () -> new SlowCatalog(name, database));
        context.refresh();
        return context;
    }

    private static <T> long timed(DemoOutput out, String instance, String call, Supplier<T> body) {
        long start = System.nanoTime();
        T value = body.get();
        long took = millis(start);
        out.printf("%s %-22s -> %-40s %4d ms", instance, call, value, took);
        return took;
    }

    private static long millis(long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }
}
