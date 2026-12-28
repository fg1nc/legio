package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.api.LegioException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

final class Deployments extends Applications {
    static Class<? extends ClassLoader> loaderType() {
        return Loader.class;
    }

    @Override
    public boolean deployArchive(String id, java.io.InputStream input) throws java.io.IOException {
        return ApplicationArchive.deploy(this, id, input);
    }
    /**
     * The stored value of an application.
     *
     * @param deployed hybrid logical clock timestamp of the deployment: later for a deployment
     *                 that follows another one its member knew of, close to physical time otherwise
     * @param classes  class files by binary name
     */
    record Bundle(long deployed, Map<String, byte[]> classes) {

        Application describe(String id) {
            long bytes = 0;
            for (byte[] c : classes.values()) bytes += c.length;
            return new Application(
                    id, classes.size(), bytes, Instant.ofEpochMilli(MemberContext.physicalMillis(deployed)));
        }
    }

    /** How long loaders are not kept after the listener could not be registered. */
    private static final long WATCH_RETRY_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(30);

    private final MemberContext node;
    private final LegioMap<String, Bundle> bundles;
    private final Map<String, Loader> loaders = new ConcurrentHashMap<>();
    /** Changes of the map seen by the watch; a loader opened while one came in is not kept. */
    private final AtomicLong changes = new AtomicLong();

    private final Object watchLock = new Object();
    private volatile ListenerRegistration watch;
    /** When registering the listener failed, {@code clock().nanos()} before which it is not tried again. */
    private long watchRetry;

    private boolean watchFailed;

    Deployments(MemberContext node) {
        this.node = node;
        bundles = node.maps(ClusterExecutor.SERVICE).dataMap("apps");
    }

    @Override
    public boolean deploy(String application, Map<String, byte[]> classes) {
        if (application.isBlank() || classes.isEmpty())
            throw new IllegalArgumentException("Expected application and classes");
        for (var c : classes.entrySet()) {
            if (reserved(c.getKey()) || c.getValue().length == 0)
                throw new IllegalArgumentException("Invalid application class: " + c.getKey());
        }
        return bundles.putIfAbsent(application, new Bundle(node.timestamp(), Map.copyOf(classes))) == null;
    }

    @Override
    public boolean undeploy(String application) {
        Objects.requireNonNull(application, "application");
        boolean removed = bundles.remove(application) != null;
        loaders.remove(application);
        return removed;
    }

    @Override
    public List<Application> list() {
        return bundles.entrySet().stream()
                .map(e -> e.getValue().describe(e.getKey()))
                .sorted(Comparator.comparing(Application::id))
                .toList();
    }

    @Override
    public List<String> retain(String prefix, int keep) {
        Objects.requireNonNull(prefix, "prefix");
        if (prefix.isEmpty()) throw new IllegalArgumentException("Expected a prefix");
        if (keep < 0) throw new IllegalArgumentException("keep must be at least 0: " + keep);
        record Version(String id, long deployed) {}
        List<Version> versions = new ArrayList<>();
        for (var e : bundles.entrySet()) {
            if (e.getKey().startsWith(prefix))
                versions.add(new Version(e.getKey(), e.getValue().deployed()));
        }
        versions.sort(Comparator.comparingLong(Version::deployed)
                .thenComparing(Version::id)
                .reversed());
        List<String> removed = new ArrayList<>();
        for (Version v : versions.subList(Math.min(keep, versions.size()), versions.size())) {
            if (undeploy(v.id())) removed.add(v.id());
        }
        return List.copyOf(removed);
    }

    @Override
    public <R> Mandatum<R> task(String application, Mandatum<R> task) {
        return new Deployed<>(application, MemberContext.encodeTask(task));
    }

    @Override
    public <K, V, R> EntryProcessor<K, V, R> processor(String application, EntryProcessor<K, V, R> processor) {
        return deployedProcessor(application, MemberContext.encodeTask(processor));
    }

    @Override
    public <K, V, R> PartitionMapper<K, V, R> mapper(String application, PartitionMapper<K, V, R> mapper) {
        return new DeployedMapper<>(application, MemberContext.encodeTask(mapper));
    }

    @Override
    public Mandatum<Object> task(String application, String className) {
        return ctx -> {
            Loader loader = ((Deployments) ctx.legio().applications()).loader(application);
            if (!loader.classes.containsKey(className))
                throw new IllegalArgumentException("Class is not in this application");
            return loader.execute(
                    ctx,
                    () -> loader.loadClass(className)
                            .asSubclass(Mandatum.class)
                            .getConstructor()
                            .newInstance());
        };
    }

    /** The classes of a deployed application, read from the cluster on first use. */
    @Override
    public Classes classes(String application) {
        return loader(application);
    }

    /** A mapper to resolve in an application's classes; only the partition's primary opens it. */
    record DeployedMapper<K, V, R>(String application, byte[] bytes) implements PartitionMapper<K, V, R> {
        @Override
        public R map(Stream<Map.Entry<K, V>> entries) {
            throw new IllegalStateException("A deployed mapper runs on the partition's primary");
        }
    }

    /** Whether a class name belongs to {@code java.*} or to a package of the core itself. */
    private static boolean reserved(String className) {
        int dot = className.lastIndexOf('.');
        String pkg = dot < 0 ? "" : className.substring(0, dot);
        return className.startsWith("java.")
                || pkg.equals("io.fginc.legio")
                || pkg.equals("io.fginc.legio.api")
                || pkg.startsWith("io.fginc.legio.api.")
                || pkg.equals("io.fginc.legio.compute")
                || pkg.startsWith("io.fginc.legio.compute.")
                || pkg.equals("io.fginc.legio.engine")
                || pkg.startsWith("io.fginc.legio.engine.")
                || pkg.equals("io.fginc.legio.spi")
                || pkg.startsWith("io.fginc.legio.spi.")
                || pkg.equals("io.fginc.legio.internal")
                || pkg.startsWith("io.fginc.legio.internal.");
    }

    /** Ids of the applications whose class loader this member keeps open. */
    Set<String> openLoaders() {
        return Set.copyOf(loaders.keySet());
    }

    private Loader loader(String id) {
        Loader cached = loaders.get(id);
        if (cached != null) return cached;
        boolean watching = watch();
        long seen = changes.get();
        Bundle bundle = bundles.get(id);
        if (bundle == null) throw new LegioException("Application not deployed: " + id);
        if (!watching) return new Loader(id, bundle.classes());
        Loader loader = loaders.computeIfAbsent(id, key -> new Loader(id, bundle.classes()));
        // A change seen since the read may be this application's removal, delivered before the
        // loader was kept: this call still uses it, the next one reads the map again.
        if (changes.get() != seen) loaders.remove(id, loader);
        return loader;
    }

    /**
     * Listens to the changes of the bundles, once, before the first loader is kept: a changed or
     * removed application loses its loader, and so does every application when events were lost.
     *
     * @return false when the listener could not be registered: loaders are then not kept, and
     *         registering is tried again after {@link #WATCH_RETRY_NANOS}
     */
    private boolean watch() {
        if (watch != null) return true;
        synchronized (watchLock) {
            if (watch != null) return true;
            long now = node.clock().nanos();
            if (watchFailed && now - watchRetry < 0) return false;
            try {
                watch = bundles.addEntryListener(
                        new EntryListener<>() {
                            @Override
                            public void onEvent(EntryEvent<String, Bundle> event) {
                                changes.incrementAndGet();
                                loaders.remove(event.key());
                            }

                            @Override
                            public void onLost(EventsLost lost) {
                                changes.incrementAndGet();
                                loaders.clear();
                            }
                        },
                        false);
                return true;
            } catch (LegioException e) {
                watchFailed = true;
                watchRetry = now + WATCH_RETRY_NANOS;
                System.getLogger(Applications.class.getName())
                        .log(
                                System.Logger.Level.WARNING,
                                "Cannot listen to the deployed applications; their class loaders are not kept",
                                e);
                return false;
            }
        }
    }

    private record Deployed<R>(String application, byte[] bytes) implements Mandatum<R> {
        public R call(TaskContext context) throws Exception {
            return ((Deployments) context.legio().applications())
                    .loader(application)
                    .execute(context, () -> MemberContext.of(context.legio()).decodeTask(bytes));
        }
    }

    private static final class Loader extends ClassLoader implements Classes {
        private final String application;
        private final Map<String, byte[]> classes;

        Loader(String application, Map<String, byte[]> classes) {
            super(Applications.class.getClassLoader());
            this.application = application;
            this.classes = classes;
        }

        @Override
        public String application() {
            return application;
        }

        @Override
        protected synchronized Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            byte[] bytes = classes.get(name);
            if (bytes == null) return super.loadClass(name, resolve);
            Class<?> type = findLoadedClass(name);
            if (type == null) type = defineClass(name, bytes, 0, bytes.length);
            if (resolve) resolveClass(type);
            return type;
        }

        @SuppressWarnings("unchecked")
        <R> R execute(TaskContext context, java.util.concurrent.Callable<Object> factory) throws Exception {
            return run(() -> ((Mandatum<R>) factory.call()).call(context));
        }

        @Override
        public <T> T run(java.util.concurrent.Callable<T> action) throws Exception {
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(this);
                return action.call();
            } finally {
                thread.setContextClassLoader(previous);
            }
        }
    }
}
