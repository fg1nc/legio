package io.fginc.legio.jcache;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.function.BooleanSupplier;
import javax.cache.Cache;
import javax.cache.CacheException;
import javax.cache.CacheManager;
import javax.cache.configuration.CompleteConfiguration;
import javax.cache.configuration.Configuration;
import javax.cache.management.CacheMXBean;
import javax.cache.management.CacheStatisticsMXBean;
import javax.cache.spi.CachingProvider;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.StandardMBean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A JCache {@link CacheManager} on a Legio node. The node is the one given in the properties under
 * {@link LegioCachingProvider#LEGIO_INSTANCE} (this manager never stops it), or else one this
 * manager starts at its first cache and stops when it closes, configured like any Legio node by
 * the {@code LEGIO_*} environment variables, overridden by the {@code LEGIO_*} system properties,
 * overridden by the {@code LEGIO_*} properties given to the manager.
 *
 * <p>The cache {@code name} is the Legio map {@code jcache:name}: two managers on two members of
 * a cluster that create a cache of the same name share its entries. Each member creates the cache
 * it uses, with its own configuration (loader, writer, expiry policy, listeners); this manager
 * knows only the caches it created.
 */
public final class LegioCacheManager implements CacheManager {

    private static final Logger LOG = LoggerFactory.getLogger(LegioCacheManager.class);

    /** The prefix of the Legio maps that hold the caches. */
    public static final String MAP_PREFIX = "jcache:";

    private final LegioCachingProvider provider;
    private final URI uri;
    private final ClassLoader classLoader;
    private final Properties properties;
    private final LegioNode shared;
    private final Map<String, LegioCache<?, ?>> caches = new LinkedHashMap<>();
    // Guarded by caches. A close removes the cache before waiting for its loads. Keep the name
    // reserved through the clear and through any map write that outlives that wait.
    private final Set<String> destroying = new HashSet<>();
    private final Map<String, Integer> loadWrites = new HashMap<>();
    private LegioNode owned;
    private volatile boolean closed;

    LegioCacheManager(LegioCachingProvider provider, URI uri, ClassLoader classLoader, Properties properties) {
        this.provider = provider;
        this.uri = Objects.requireNonNull(uri, "uri");
        this.classLoader = Objects.requireNonNull(classLoader, "classLoader");
        this.properties = new Properties();
        if (properties != null) this.properties.putAll(properties);
        Object instance = this.properties.get(LegioCachingProvider.LEGIO_INSTANCE);
        if (instance != null && !(instance instanceof LegioNode)) {
            throw new IllegalArgumentException(LegioCachingProvider.LEGIO_INSTANCE
                    + " expects an io.fginc.legio.LegioNode, got " + instance.getClass());
        }
        this.shared = (LegioNode) instance;
    }

    /** The Legio node of this manager, started if needed. */
    synchronized LegioNode legio() {
        if (shared != null) return shared;
        if (owned == null) {
            if (closed) throw new IllegalStateException("Cache manager " + uri + " is closed");
            owned = start();
        }
        return owned;
    }

    private LegioNode start() {
        Map<String, String> environment = new HashMap<>(System.getenv());
        Properties system = System.getProperties();
        for (String name : system.stringPropertyNames()) {
            if (name.startsWith("LEGIO_")) environment.put(name, system.getProperty(name));
        }
        for (String name : properties.stringPropertyNames()) {
            if (name.startsWith("LEGIO_")) environment.put(name, properties.getProperty(name));
        }
        LegioConfig config = LegioConfig.builder()
                .environment(environment)
                // the exceptions entry processors throw come back from the primaries
                .javaSerializationAllow("javax.cache.**")
                .build();
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(classLoader);
        try {
            LOG.debug("Cache manager starts its Legio node");
            return LegioNode.start(config);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    @Override
    public CachingProvider getCachingProvider() {
        return provider;
    }

    @Override
    public URI getURI() {
        return uri;
    }

    @Override
    public ClassLoader getClassLoader() {
        return classLoader;
    }

    @Override
    public Properties getProperties() {
        return properties;
    }

    /**
     * Creates the cache {@code name} for this manager. Its entries are those of the cluster's map
     * {@code jcache:name}: whatever other members put there is already in it.
     *
     * @throws UnsupportedOperationException for a store-by-reference configuration: values always
     *                                       travel serialized
     * @throws CacheException                if the name is in use, including a destroy or a load write in progress
     */
    @Override
    public <K, V, C extends Configuration<K, V>> Cache<K, V> createCache(String name, C configuration) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(configuration, "configuration");
        if (!configuration.isStoreByValue()) {
            throw new UnsupportedOperationException("Legio caches store by value only");
        }
        synchronized (caches) {
            checkOpen();
            if (destroying.contains(name) || loadWrites.containsKey(name)) {
                throw new CacheException("Cache name " + name + " is still in use in " + uri);
            }
            if (caches.containsKey(name)) {
                throw new CacheException("A cache named " + name + " already exists in " + uri);
            }
            LegioMap<K, CachedValue<V>> map = legio().memberMap(MAP_PREFIX + name);
            LegioCache<K, V> cache = new LegioCache<>(this, name, map, configuration);
            caches.put(name, cache);
            if (cache.configuration().isStatisticsEnabled()) register(cache, true);
            if (cache.configuration().isManagementEnabled()) register(cache, false);
            return cache;
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <K, V> Cache<K, V> getCache(String name, Class<K> keyType, Class<V> valueType) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(keyType, "keyType");
        Objects.requireNonNull(valueType, "valueType");
        LegioCache<?, ?> cache;
        synchronized (caches) {
            cache = caches.get(name);
        }
        if (cache == null) return null;
        CompleteConfiguration<?, ?> configuration = cache.configuration();
        if (!keyType.equals(configuration.getKeyType())) {
            throw new ClassCastException(
                    "Cache " + name + " has keys of " + configuration.getKeyType() + ", not " + keyType);
        }
        if (!valueType.equals(configuration.getValueType())) {
            throw new ClassCastException(
                    "Cache " + name + " has values of " + configuration.getValueType() + ", not " + valueType);
        }
        return (Cache<K, V>) cache;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <K, V> Cache<K, V> getCache(String name) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        synchronized (caches) {
            return (Cache<K, V>) caches.get(name);
        }
    }

    @Override
    public Iterable<String> getCacheNames() {
        checkOpen();
        synchronized (caches) {
            return Set.copyOf(caches.keySet());
        }
    }

    /**
     * Empties the cache in the whole cluster and closes this manager's cache object; other members'
     * cache objects stay open, on an empty map.
     *
     * @throws CacheException if another destroy is running or a load is still writing after close
     */
    @Override
    public void destroyCache(String name) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        LegioCache<?, ?> cache;
        synchronized (caches) {
            if (!destroying.add(name)) throw new CacheException("Cache " + name + " is being destroyed");
            cache = caches.get(name);
        }
        try {
            if (cache != null) cache.close();
            synchronized (caches) {
                if (loadWrites.containsKey(name)) {
                    throw new CacheException("A load is still writing to cache " + name + ". Retry destruction later.");
                }
            }
            if (cache != null) cache.map().clear();
            else if (shared != null || running())
                legio().memberMap(MAP_PREFIX + name).clear();
        } catch (io.fginc.legio.api.LegioException e) {
            throw new CacheException("Cannot destroy cache " + name, e);
        } finally {
            synchronized (caches) {
                destroying.remove(name);
            }
        }
    }

    /**
     * Admit the final map operation of a load after the expiry policy returned. Either destruction
     * wins and the load writes nothing, or destruction sees the write until it finishes. Never hold
     * the registry lock across user code or a network call.
     */
    boolean commitLoad(LegioCache<?, ?> cache, BooleanSupplier write) {
        String name = cache.getName();
        synchronized (caches) {
            if (cache.isClosed() || destroying.contains(name)) {
                throw new IllegalStateException("Cache " + name + " is closed");
            }
            loadWrites.merge(name, 1, Integer::sum);
        }
        try {
            return write.getAsBoolean();
        } finally {
            synchronized (caches) {
                loadWrites.compute(name, (key, count) -> count == 1 ? null : count - 1);
            }
        }
    }

    private synchronized boolean running() {
        return owned != null;
    }

    @Override
    public void enableManagement(String name, boolean enabled) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        LegioCache<?, ?> cache = known(name);
        if (cache == null) return;
        cache.managementEnabled(enabled);
        if (enabled) register(cache, false);
        else unregister(cache, false);
    }

    @Override
    public void enableStatistics(String name, boolean enabled) {
        checkOpen();
        Objects.requireNonNull(name, "name");
        LegioCache<?, ?> cache = known(name);
        if (cache == null) return;
        cache.statisticsEnabled(enabled);
        if (enabled) register(cache, true);
        else unregister(cache, true);
    }

    private LegioCache<?, ?> known(String name) {
        synchronized (caches) {
            return caches.get(name);
        }
    }

    /** Closes the caches of this manager and the Legio node it started; the caches' entries stay in the cluster. */
    @Override
    public void close() {
        LegioNode stopping;
        LegioCache<?, ?>[] closing;
        synchronized (this) {
            if (closed) return;
            closed = true;
            stopping = owned;
            owned = null;
        }
        provider.released(this);
        synchronized (caches) {
            closing = caches.values().toArray(LegioCache<?, ?>[]::new);
        }
        for (LegioCache<?, ?> cache : closing) {
            try {
                cache.close();
            } catch (RuntimeException e) {
                LOG.warn("Closing cache {} failed", cache.getName(), e);
            }
        }
        if (stopping != null) stopping.shutdown();
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    /** Unwraps to this manager or to its Legio node. */
    @Override
    public <T> T unwrap(Class<T> type) {
        if (type.isInstance(this)) return type.cast(this);
        if (type == LegioNode.class) return type.cast(legio());
        throw new IllegalArgumentException("A Legio cache manager does not unwrap to " + type.getName());
    }

    void released(LegioCache<?, ?> cache) {
        synchronized (caches) {
            caches.remove(cache.getName(), cache);
        }
        unregister(cache, true);
        unregister(cache, false);
    }

    private void checkOpen() {
        if (closed) throw new IllegalStateException("Cache manager " + uri + " is closed");
    }

    // ---- JMX

    private void register(LegioCache<?, ?> cache, boolean statistics) {
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        ObjectName name = objectName(cache, statistics);
        try {
            if (server.isRegistered(name)) return;
            StandardMBean bean = statistics
                    ? new StandardMBean(cache.statistics(), CacheStatisticsMXBean.class, true)
                    : new StandardMBean(cache.management(), CacheMXBean.class, true);
            server.registerMBean(bean, name);
        } catch (javax.management.InstanceAlreadyExistsException raced) {
            // registered meanwhile
        } catch (Exception e) {
            throw new CacheException("Cannot register " + name, e);
        }
    }

    private void unregister(LegioCache<?, ?> cache, boolean statistics) {
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        ObjectName name = objectName(cache, statistics);
        try {
            if (server.isRegistered(name)) server.unregisterMBean(name);
        } catch (javax.management.InstanceNotFoundException raced) {
            // unregistered meanwhile
        } catch (Exception e) {
            throw new CacheException("Cannot unregister " + name, e);
        }
    }

    private ObjectName objectName(LegioCache<?, ?> cache, boolean statistics) {
        String text = "javax.cache:type=" + (statistics ? "CacheStatistics" : "CacheConfiguration") + ",CacheManager="
                + safe(uri.toString()) + ",Cache=" + safe(cache.getName());
        try {
            return new ObjectName(text);
        } catch (MalformedObjectNameException e) {
            throw new CacheException("Not a JMX name: " + text, e);
        }
    }

    private static String safe(String text) {
        return text == null ? "" : text.replaceAll("[,:=\n]", ".");
    }

    @Override
    public String toString() {
        return "LegioCacheManager[" + uri + "]";
    }
}
