package io.fginc.legio.spring.boot.cache;

import io.fginc.legio.MapConfig;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings of the Spring caches kept in Legio maps. Each cache {@code name} is the map
 * {@code mapPrefix + name}, shared by every instance of the application in the cluster.
 *
 * <pre>{@code
 * legio.cache.defaults.time-to-live=10m
 * legio.cache.caches.products.max-size=50000
 * legio.cache.caches.products.near-cache.enabled=true
 * }</pre>
 *
 * @param enabled whether to provide the {@code CacheManager} when the application enables caching
 * @param mapPrefix prefix of the name of each cache's map
 * @param allowNullValues whether a {@code null} result is cached; otherwise caching it is refused
 * @param dynamic whether a cache is created the first time it is named; otherwise only
 *     {@code cacheNames} exist
 * @param cacheNames caches created at start
 * @param syncTimeout longest wait for a computation of {@code @Cacheable(sync = true)} running on a
 *     member that is still in the cluster; after it, another member computes the value
 * @param defaults settings of every cache
 * @param caches settings of named caches, over the defaults
 */
@ConfigurationProperties("legio.cache")
public record LegioCacheProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("cache.") String mapPrefix,
        @DefaultValue("true") boolean allowNullValues,
        @DefaultValue("true") boolean dynamic,
        List<String> cacheNames,
        @DefaultValue("2m") Duration syncTimeout,
        LegioCacheSettings defaults,
        Map<String, LegioCacheSettings> caches) {

    /** Name prefix of the maps that record which member computes a value; map patterns never apply to them. */
    static final String SYNC_PREFIX = "__legio.cache-sync.";

    public LegioCacheProperties {
        mapPrefix = mapPrefix == null ? "" : mapPrefix;
        cacheNames = cacheNames == null ? List.of() : List.copyOf(cacheNames);
        if (syncTimeout == null || syncTimeout.isNegative() || syncTimeout.isZero()) {
            throw new IllegalArgumentException("sync-timeout must be positive: " + syncTimeout);
        }
        defaults = defaults == null ? LegioCacheSettings.NONE : defaults;
        // In the order given, so that the map settings come out in that order.
        caches = caches == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(caches));
    }

    /** The default settings: caches created on demand in maps {@code cache.<name>}, without limits. */
    public static LegioCacheProperties standard() {
        return new LegioCacheProperties(true, "cache.", true, true, List.of(), Duration.ofMinutes(2), null, null);
    }

    /** These settings with {@code settings} for the cache {@code name}. */
    public LegioCacheProperties withCache(String name, LegioCacheSettings settings) {
        Map<String, LegioCacheSettings> more = new LinkedHashMap<>(caches);
        more.put(name, settings);
        return new LegioCacheProperties(
                enabled, mapPrefix, allowNullValues, dynamic, cacheNames, syncTimeout, defaults, more);
    }

    /** The settings of the cache {@code name}: its own, completed by the defaults. */
    public LegioCacheSettings settings(String name) {
        LegioCacheSettings own = caches.get(name);
        return own == null ? defaults : own.orElse(defaults);
    }

    /** The map holding the cache {@code name}. */
    public String mapName(String name) {
        return mapPrefix + name;
    }

    /**
     * The map settings a node needs for these caches, by map name or pattern: one per named cache,
     * and {@code mapPrefix*} for the others when the prefix is not empty. The starter gives them to
     * the node it starts; give them to a node of your own with {@code LegioConfig.Builder.map}.
     */
    public Map<String, MapConfig> mapConfigs() {
        Map<String, MapConfig> configs = new LinkedHashMap<>();
        if (!mapPrefix.isEmpty()) {
            configs.put(mapPrefix + "*", defaults.toMapConfig());
        }
        for (String name : names()) {
            configs.put(mapName(name), settings(name).toMapConfig());
        }
        return configs;
    }

    private Set<String> names() {
        var names = new java.util.LinkedHashSet<>(cacheNames);
        names.addAll(caches.keySet());
        return names;
    }
}
