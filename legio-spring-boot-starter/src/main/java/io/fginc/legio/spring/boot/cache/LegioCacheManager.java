package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.LegioNode;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.cache.CacheManager;

/**
 * Spring's {@link CacheManager} on Legio: each cache is a {@link LegioCache} kept in the map
 * {@code mapPrefix + name} of the node, so every instance of the application in the cluster shares
 * it. The starter declares one when the application enables caching; to build one yourself:
 *
 * <pre>{@code
 * @Bean
 * CacheManager cacheManager(Legio node) {
 *     return new LegioCacheManager(node, LegioCacheProperties.standard()
 *             .withCache("products", new LegioCacheSettings(Duration.ofMinutes(10), 50_000, null)));
 * }
 * }</pre>
 *
 * <p>The time to live applies to every node, since each write carries it. The size limit and the
 * near cache are map settings: give the node {@link LegioCacheProperties#mapConfigs()} when you
 * start it (the starter does when it starts the node).
 */
public final class LegioCacheManager implements CacheManager {

    /** Told of each cache created on demand, after the manager was built. */
    @FunctionalInterface
    public interface Listener {
        void created(LegioCache cache);
    }

    private final LegioNode node;
    private final LegioCacheProperties properties;
    private final Listener listener;
    private final ConcurrentMap<String, LegioCache> caches = new ConcurrentHashMap<>();

    /** A manager of the caches of {@code node}, with {@code properties}. */
    public LegioCacheManager(LegioNode node, LegioCacheProperties properties) {
        this(node, properties, cache -> {});
    }

    /** A manager that tells {@code listener} of each cache it creates on demand. */
    public LegioCacheManager(LegioNode node, LegioCacheProperties properties, Listener listener) {
        this.node = Objects.requireNonNull(node, "node");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.listener = Objects.requireNonNull(listener, "listener");
        for (String name : properties.cacheNames()) {
            caches.put(name, newCache(name));
        }
    }

    /**
     * The cache {@code name}; created on first use unless {@code dynamic} is off, in which case only
     * the configured names exist and the others give {@code null}.
     */
    @Override
    public LegioCache getCache(String name) {
        LegioCache cache = caches.get(name);
        if (cache != null || !properties.dynamic()) {
            return cache;
        }
        LegioCache created = newCache(name);
        LegioCache prior = caches.putIfAbsent(name, created);
        if (prior != null) {
            return prior;
        }
        listener.created(created);
        return created;
    }

    @Override
    public Collection<String> getCacheNames() {
        return Collections.unmodifiableSet(caches.keySet());
    }

    /** The settings this manager was given. */
    public LegioCacheProperties properties() {
        return properties;
    }

    private LegioCache newCache(String name) {
        return new LegioCache(
                name,
                node,
                properties.mapName(name),
                properties.settings(name),
                properties.allowNullValues(),
                properties.syncTimeout());
    }

    @Override
    public String toString() {
        return "LegioCacheManager" + getCacheNames();
    }
}
