package io.fginc.legio.spring.boot.cache;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.concurrent.ConcurrentMapCacheManager;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

@Timeout(value = 2, unit = TimeUnit.MINUTES)
class LegioCacheAutoConfigurationTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableCaching
    static class CachingApplication {}

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class PlainApplication {}

    /** What the application caches; Spring proxies the interface. */
    interface Prices {
        @Cacheable("prices")
        Integer price(String product);

        @Cacheable(cacheNames = "prices", sync = true)
        Integer priceOnce(String product);

        @Cacheable("prices")
        Integer price(String product, int quantity);

        @Cacheable("prices")
        Integer missing(String product);

        @CachePut(cacheNames = "prices", key = "#p0")
        Integer update(String product, Integer price);

        @Caching(evict = {@CacheEvict(cacheNames = "prices", key = "#p0"), @CacheEvict("stock")})
        void remove(String product);

        int computations();
    }

    static final class SlowPrices implements Prices {
        private final AtomicInteger computations = new AtomicInteger();

        private Integer compute(String product) {
            computations.incrementAndGet();
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return product.length() * 10;
        }

        @Override
        public Integer price(String product) {
            return compute(product);
        }

        @Override
        public Integer priceOnce(String product) {
            return compute(product);
        }

        @Override
        public Integer price(String product, int quantity) {
            return compute(product) * quantity;
        }

        @Override
        public Integer missing(String product) {
            computations.incrementAndGet();
            return null;
        }

        @Override
        public Integer update(String product, Integer price) {
            return price;
        }

        @Override
        public void remove(String product) {}

        @Override
        public int computations() {
            return computations.get();
        }
    }

    private static AnnotationConfigApplicationContext context(Class<?> application, Map<String, Object> properties) {
        var context = new AnnotationConfigApplicationContext();
        var sources = context.getEnvironment().getPropertySources();
        sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        var all = new HashMap<>(properties);
        // Proxies of the interface: the services here are final classes.
        all.put("spring.aop.proxy-target-class", "false");
        sources.addFirst(new MapPropertySource("test", all));
        context.register(application);
        context.registerBean(Prices.class, SlowPrices::new);
        return context;
    }

    /** Properties of {@code count} instances of one application, each with its node, seeded with the others. */
    private static List<Map<String, Object>> instances(int count, Map<String, Object> common) {
        int[] ports = TestPorts.free(count);
        String cluster = "prices-" + UUID.randomUUID();
        List<String> seeds = new ArrayList<>();
        for (int port : ports) seeds.add("127.0.0.1:" + port);
        List<Map<String, Object>> instances = new ArrayList<>();
        for (int port : ports) {
            Map<String, Object> properties = new HashMap<>(common);
            properties.put("legio.cluster-name", cluster);
            properties.put("legio.port", Integer.toString(port));
            properties.put("legio.port-auto-increment", "false");
            properties.put("legio.seeds", String.join(",", seeds));
            instances.add(properties);
        }
        return instances;
    }

    @Test
    void twoInstancesShareTheirCache() throws Exception {
        var properties = instances(
                2,
                Map.of(
                        "legio.cache.caches.prices.near-cache.enabled", "true",
                        "legio.cache.caches.prices.max-size", "1000"));
        try (var first = context(CachingApplication.class, properties.get(0));
                var second = context(CachingApplication.class, properties.get(1))) {
            first.refresh();
            second.refresh();
            LegioNode node = first.getBean(LegioNode.class);
            TestCluster.await("two members", () -> node.members().size() == 2);
            assertInstanceOf(LegioCacheManager.class, first.getBean(CacheManager.class));
            assertEquals(
                    1000,
                    first.getBean(LegioCacheProperties.class).settings("prices").maxSize());

            Prices one = first.getBean(Prices.class);
            Prices two = second.getBean(Prices.class);
            assertEquals(50, one.price("bread"));
            assertEquals(50, one.price("bread"));
            assertEquals(50, two.price("bread"));
            assertEquals(1, one.computations() + two.computations(), "the second instance reads the shared value");

            assertEquals(150, two.price("bread", 3));
            assertEquals(150, one.price("bread", 3));
            assertEquals(2, one.computations() + two.computations(), "SimpleKey(bread, 3) is one entry");

            assertNull(one.missing("air"));
            assertNull(two.missing("air"));
            assertEquals(3, one.computations() + two.computations(), "a null result is cached too");

            two.update("bread", 99);
            TestCluster.await("the update seen by the first instance", () -> one.price("bread") == 99);
            two.remove("bread");
            TestCluster.await("the eviction seen by the first instance", () -> one.price("bread") == 50);
            // The starter started the node with the near cache of the map.
            TestCluster.await(
                    "a read from the near cache",
                    () -> one.price("x") == 10
                            && node.memberMap("cache.prices").nearCacheStats().hits() > 0);
        }
    }

    @Test
    void synchronizedCallsOfTwoInstancesComputeOnce() throws Exception {
        var properties = instances(2, Map.of());
        try (var first = context(CachingApplication.class, properties.get(0));
                var second = context(CachingApplication.class, properties.get(1))) {
            first.refresh();
            second.refresh();
            LegioNode node = first.getBean(LegioNode.class);
            TestCluster.await("two members", () -> node.members().size() == 2);
            Prices one = first.getBean(Prices.class);
            Prices two = second.getBean(Prices.class);
            var start = new CountDownLatch(1);
            List<Future<Integer>> calls = new ArrayList<>();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 10; i++) {
                    Prices prices = i % 2 == 0 ? one : two;
                    calls.add(executor.submit(() -> {
                        start.await();
                        return prices.priceOnce("cheese");
                    }));
                }
                start.countDown();
                for (var call : calls) assertEquals(60, call.get(30, TimeUnit.SECONDS));
            }
            assertEquals(1, one.computations() + two.computations());
        }
    }

    @Test
    void reportsCacheMetricsThroughMicrometer() {
        var properties = instances(1, Map.of("legio.cache.cache-names", "prices"));
        try (var context = context(CachingApplication.class, properties.get(0))) {
            context.registerBean(MeterRegistry.class, SimpleMeterRegistry::new);
            context.refresh();
            Prices prices = context.getBean(Prices.class);
            prices.price("milk");
            prices.price("milk");
            prices.remove("milk");
            var registry = context.getBean(MeterRegistry.class);
            assertEquals(
                    1.0,
                    registry.get("cache.gets")
                            .tags("cache", "prices", "result", "hit")
                            .functionCounter()
                            .count());
            assertEquals(
                    1.0,
                    registry.get("cache.gets")
                            .tags("cache", "prices", "result", "miss")
                            .functionCounter()
                            .count());
            assertEquals(
                    1.0,
                    registry.get("cache.puts")
                            .tags("cache", "prices")
                            .functionCounter()
                            .count());
            assertEquals(
                    1.0,
                    registry.get("cache.removals")
                            .tags("cache", "prices")
                            .functionCounter()
                            .count());
            // A cache created on demand is bound too.
            context.getBean(CacheManager.class).getCache("stock");
            assertNotNull(registry.find("cache.gets").tags("cache", "stock").functionCounter());
        }
    }

    @Test
    void aFixedListOfCachesRefusesOthers() {
        var properties =
                instances(1, Map.of("legio.cache.dynamic", "false", "legio.cache.cache-names", "prices,stock"));
        try (var context = context(CachingApplication.class, properties.get(0))) {
            context.refresh();
            var manager = context.getBean(CacheManager.class);
            assertEquals(
                    List.of("prices", "stock"),
                    manager.getCacheNames().stream().sorted().toList());
            assertNull(manager.getCache("other"));
        }
    }

    @Test
    void leavesTheCacheToTheApplicationOrToOtherProviders() {
        var properties = instances(1, Map.of()).getFirst();
        try (var context = context(CachingApplication.class, properties)) {
            context.registerBean(CacheManager.class, () -> new ConcurrentMapCacheManager("prices"));
            context.refresh();
            assertInstanceOf(ConcurrentMapCacheManager.class, context.getBean(CacheManager.class));
            assertTrue(context.getBeansOfType(LegioCacheManager.class).isEmpty());
        }
        var disabled = new HashMap<>(properties);
        disabled.put("legio.cache.enabled", "false");
        try (var context = context(CachingApplication.class, disabled)) {
            context.refresh();
            assertTrue(context.getBeansOfType(LegioCacheManager.class).isEmpty());
            // Spring Boot's own cache configuration takes over.
            assertFalse(context.getBeansOfType(CacheManager.class).isEmpty());
        }
        try (var context = context(PlainApplication.class, properties)) {
            context.refresh();
            assertTrue(context.getBeansOfType(CacheManager.class).isEmpty(), "no @EnableCaching, no manager");
            assertFalse(context.getBeansOfType(LegioNode.class).isEmpty());
        }
    }
}
