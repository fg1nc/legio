package io.fginc.legio.batch.internal;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;

/// Classes and resources of one frozen application. Beyond them it only reaches the JDK and the
/// packages an application programs against. A dependency left out of the frozen files is an error
/// that names it, never the version the member happens to have.
public final class CodeLoader extends ClassLoader {
    private static final Set<String> SHARED = Set.of(
            "io.fginc.legio",
            "io.fginc.legio.api",
            "io.fginc.legio.api.protocol",
            "io.fginc.legio.batch",
            "io.fginc.legio.spi");

    private static final Pattern LEGIO = Pattern.compile("io\\.fginc\\.legio(\\.[a-z][a-z0-9_]*)+");

    static {
        registerAsParallelCapable();
    }

    private final Map<String, byte[]> files;
    /// Packages the member provides besides [#SHARED].
    private final Set<String> added;

    /// @param files contents by path, as in a JAR
    public CodeLoader(Map<String, byte[]> files) {
        this(files, List.of());
    }

    /// @param files contents by path, as in a JAR
    /// @param added packages of Legio these files also see, as the member has them. Each name stands for one
    ///     package, without those below it. A class the member lacks is reported by name when it is needed
    /// @throws IllegalArgumentException if a package is not one of Legio, or if the files define one of its
    ///     classes
    public CodeLoader(Map<String, byte[]> files, Collection<String> added) {
        super("legio-frozen", getPlatformClassLoader());
        this.files = Map.copyOf(files);
        this.added = Set.copyOf(added);
        for (String name : added) {
            if (!LEGIO.matcher(name).matches()) {
                throw new IllegalArgumentException("Frozen code sees packages of Legio only, not '" + name + "'");
            }
        }
        if (added.isEmpty()) return;
        for (String path : files.keySet()) {
            if (!path.endsWith(".class")) continue;
            String name = path.substring(0, path.length() - 6).replace('/', '.');
            if (this.added.contains(packageOf(name))) {
                throw new IllegalArgumentException("The frozen code defines " + name + ", which the member provides");
            }
        }
    }

    /// Whether a class name belongs to the JDK core or to Legio, so that no application may define it.
    public static boolean reserved(String name) {
        return name.startsWith("java.") || SHARED.contains(packageOf(name));
    }

    private static String packageOf(String name) {
        return name.substring(0, Math.max(0, name.lastIndexOf('.')));
    }

    private boolean shared(String name) {
        String owner = packageOf(name);
        return SHARED.contains(owner) || added.contains(owner);
    }

    /// Whether the frozen files, the JDK or Legio provide `type`.
    public boolean provides(Class<?> type) {
        while (type.isArray()) type = type.getComponentType();
        ClassLoader loader = type.getClassLoader();
        return loader == null || loader == this || loader == getPlatformClassLoader() || shared(type.getName());
    }

    /// Whether the frozen files define this class.
    public boolean contains(String name) {
        return files.containsKey(path(name));
    }

    /// Runs `action` with these classes as the thread's context class loader.
    public <T> T run(Callable<T> action) throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(this);
        try {
            return action.call();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private static String path(String name) {
        return name.replace('.', '/') + ".class";
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        synchronized (getClassLoadingLock(name)) {
            Class<?> type = findLoadedClass(name);
            if (type != null) return type;
            if (shared(name)) return CodeLoader.class.getClassLoader().loadClass(name);
            byte[] bytes = files.get(path(name));
            if (bytes != null) return defineClass(name, bytes, 0, bytes.length);
            try {
                return super.loadClass(name, resolve);
            } catch (ClassNotFoundException absent) {
                throw new ClassNotFoundException(name + " is not in the frozen code", absent);
            }
        }
    }

    @Override
    protected URL findResource(String name) {
        byte[] bytes = files.get(name);
        if (bytes == null) return null;
        try {
            return URL.of(new URI("legio-frozen", null, "/" + name, null), new Bytes(bytes));
        } catch (URISyntaxException | MalformedURLException invalid) {
            return null;
        }
    }

    @Override
    protected Enumeration<URL> findResources(String name) {
        URL found = findResource(name);
        return Collections.enumeration(found == null ? List.of() : List.of(found));
    }

    private static final class Bytes extends URLStreamHandler {
        private final byte[] content;

        Bytes(byte[] content) {
            this.content = content;
        }

        @Override
        protected URLConnection openConnection(URL url) {
            return new URLConnection(url) {
                @Override
                public void connect() {}

                @Override
                public int getContentLength() {
                    return content.length;
                }

                @Override
                public InputStream getInputStream() throws IOException {
                    return new ByteArrayInputStream(content);
                }
            };
        }
    }
}
