package io.fginc.legio.jcache;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.WeakHashMap;
import javax.cache.CacheManager;
import javax.cache.configuration.OptionalFeature;
import javax.cache.spi.CachingProvider;

/**
 * The JCache provider of Legio, found by {@link javax.cache.Caching#getCachingProvider()} through
 * the service loader.
 *
 * <pre>{@code
 * CachingProvider provider = Caching.getCachingProvider();
 * // a manager on a node it starts from the LEGIO_* environment variables
 * CacheManager manager = provider.getCacheManager();
 * // or on a node the application already runs
 * Properties properties = new Properties();
 * properties.put(LegioCachingProvider.LEGIO_INSTANCE, legio);
 * CacheManager onMyNode = provider.getCacheManager(URI.create("legio:orders"), null, properties);
 * }</pre>
 *
 * <p>There is one manager per URI and class loader. {@code Caching} keeps the providers it found in
 * a static map, as the specification wants: the one static state of this module.
 */
public final class LegioCachingProvider implements CachingProvider {

    /** The property that gives a manager the {@link io.fginc.legio.LegioNode} node to use. */
    public static final String LEGIO_INSTANCE = "legio.instance";

    private static final URI DEFAULT_URI = URI.create("legio:default");

    private final Map<ClassLoader, Map<URI, LegioCacheManager>> managers = new WeakHashMap<>();

    /** Called by the service loader. */
    public LegioCachingProvider() {}

    @Override
    public synchronized CacheManager getCacheManager(URI uri, ClassLoader classLoader, Properties properties) {
        URI key = uri == null ? getDefaultURI() : uri;
        ClassLoader loader = classLoader == null ? getDefaultClassLoader() : classLoader;
        return managers.computeIfAbsent(loader, l -> new HashMap<>())
                .computeIfAbsent(key, u -> new LegioCacheManager(this, u, loader, properties));
    }

    @Override
    public CacheManager getCacheManager(URI uri, ClassLoader classLoader) {
        return getCacheManager(uri, classLoader, getDefaultProperties());
    }

    @Override
    public CacheManager getCacheManager() {
        return getCacheManager(getDefaultURI(), getDefaultClassLoader(), getDefaultProperties());
    }

    @Override
    public ClassLoader getDefaultClassLoader() {
        return getClass().getClassLoader();
    }

    /** {@code legio:default}. */
    @Override
    public URI getDefaultURI() {
        return DEFAULT_URI;
    }

    @Override
    public Properties getDefaultProperties() {
        return new Properties();
    }

    @Override
    public void close() {
        Map<ClassLoader, Map<URI, LegioCacheManager>> closing;
        synchronized (this) {
            closing = new HashMap<>(managers);
            managers.clear();
        }
        closing.values().forEach(byUri -> byUri.values().forEach(CacheManager::close));
    }

    @Override
    public void close(ClassLoader classLoader) {
        Map<URI, LegioCacheManager> closing;
        synchronized (this) {
            closing = managers.remove(classLoader == null ? getDefaultClassLoader() : classLoader);
        }
        if (closing != null) closing.values().forEach(CacheManager::close);
    }

    @Override
    public void close(URI uri, ClassLoader classLoader) {
        LegioCacheManager closing;
        synchronized (this) {
            Map<URI, LegioCacheManager> byUri =
                    managers.get(classLoader == null ? getDefaultClassLoader() : classLoader);
            closing = byUri == null ? null : byUri.get(uri == null ? getDefaultURI() : uri);
        }
        if (closing != null) closing.close();
    }

    synchronized void released(LegioCacheManager manager) {
        Map<URI, LegioCacheManager> byUri = managers.get(manager.getClassLoader());
        if (byUri != null && byUri.remove(manager.getURI(), manager) && byUri.isEmpty()) {
            managers.remove(manager.getClassLoader());
        }
    }

    /** Store by reference is not: values always travel serialized. No other optional feature either. */
    @Override
    public boolean isSupported(OptionalFeature feature) {
        return false;
    }
}
