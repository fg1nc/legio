package io.fginc.legio.internal.serial;

import java.io.ObjectInputFilter;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The classes Java deserialization accepts on a node: an allow list, every other class is refused
 * before it is instantiated. Accepted by default: primitives, the exported packages of
 * {@code java.base}, Legio's classes ({@code io.fginc.legio.**}), the classes a trusted deployment loader
 * defines (deployed applications) and the application types given at construction; then the
 * patterns given at construction. Arrays follow their element type.
 *
 * <p>A pattern is a class name ({@code com.acme.Order}), a package ({@code com.acme.*}, its
 * classes only), a package and its subpackages ({@code com.acme.**}) or a name prefix
 * ({@code com.acme.Order*}).
 *
 * <p>A filter set for the whole JVM ({@code jdk.serialFilter}) still applies: a class it refuses
 * stays refused.
 */
public final class SerialFilter implements ObjectInputFilter {

    /** The default list only. */
    public static final SerialFilter DEFAULT = new SerialFilter(List.of(), Set.of());

    /** What to do about a refused class, for error messages. */
    public static final String HINT = "Java deserialization only accepts the JDK, Legio, deployed applications and"
            + " registered types: allow the class on every node (LEGIO_JAVA_SERIALIZATION_ALLOW,"
            + " LegioConfig.Builder.javaSerializationAllow)";

    private static final Module JAVA_BASE = Object.class.getModule();
    private static final String LEGIO_PACKAGE = "io.fginc.legio.";

    private final List<String> patterns;
    private final Set<Class<?>> types;

    /**
     * @param patterns classes and patterns accepted beyond the default list
     * @param types    application types accepted by class (registered records and enums,
     *                 types with their own serializer)
     */
    public SerialFilter(List<String> patterns, Collection<Class<?>> types) {
        this.patterns = List.copyOf(patterns);
        this.types = Set.copyOf(types);
    }

    @Override
    public Status checkInput(FilterInfo info) {
        Class<?> type = info.serialClass();
        if (type == null) {
            return Status.UNDECIDED; // a limit check: see withJvmFilter(int)
        }
        if (accepts(type)) {
            return Status.ALLOWED;
        }
        // ObjectInputStream reports a refusal without the class: the cause of its exception names it.
        throw new IllegalArgumentException("class " + type.getName() + " is not allowed");
    }

    /** Whether {@code type}, or the element type of an array, may be deserialized. */
    public boolean accepts(Class<?> type) {
        Class<?> element = type;
        while (element.isArray()) {
            element = element.getComponentType();
        }
        if (element.isPrimitive()) {
            return true;
        }
        if (element.getModule() == JAVA_BASE) {
            return JAVA_BASE.isExported(element.getPackageName());
        }
        return element.getName().startsWith(LEGIO_PACKAGE)
                || Deployments.trusted(element.getClassLoader())
                || types.contains(element)
                || matches(element.getName());
    }

    private static final class Deployments {
        private static final java.util.Set<Class<? extends ClassLoader>> LOADERS = java.util.ServiceLoader.load(
                        io.fginc.legio.spi.DeploymentTrust.class, SerialFilter.class.getClassLoader())
                .stream()
                .map(p -> p.get().loaderType())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());

        private static boolean trusted(ClassLoader loader) {
            return loader != null && LOADERS.contains(loader.getClass());
        }
    }

    private boolean matches(String name) {
        for (String pattern : patterns) {
            if (pattern.endsWith(".**")) {
                if (name.startsWith(pattern.substring(0, pattern.length() - 2))) return true;
            } else if (pattern.endsWith(".*")) {
                String pkg = pattern.substring(0, pattern.length() - 1);
                if (name.startsWith(pkg) && name.indexOf('.', pkg.length()) < 0) return true;
            } else if (pattern.endsWith("*")) {
                if (name.startsWith(pattern.substring(0, pattern.length() - 1))) return true;
            } else if (name.equals(pattern)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code e} reports a class a filter refused (and not, say, a version mismatch). */
    public static boolean refused(java.io.InvalidClassException e) {
        return e.getMessage() != null && e.getMessage().contains("REJECTED");
    }

    /** What {@code e}, a refusal, says: the refused class when this filter refused it. */
    public static String describe(java.io.InvalidClassException e) {
        return e.getCause() != null && e.getCause().getMessage() != null
                ? e.getCause().getMessage()
                : e.getMessage();
    }

    /** Deepest object nesting accepted in a Java serialization stream. */
    public static final int MAX_JAVA_DEPTH = 256;

    /**
     * The filter to set on a stream of {@code streamLength} bytes: this one, bounds no honest stream
     * exceeds (an array has at most one element per byte of the stream, a stream at most one object
     * reference per byte, objects nest at most {@link #MAX_JAVA_DEPTH} deep), and the JVM-wide
     * filter when there is one (a class either refuses is refused). The bounds stop a few bytes from
     * claiming gigabytes or exhausting the reading thread's stack; they cannot stop every costly
     * graph (nested hash sets sharing their elements), which is why only trusted bytes are read.
     */
    public ObjectInputFilter withJvmFilter(int streamLength) {
        ObjectInputFilter bounded = info -> {
            if (info.arrayLength() > streamLength) {
                throw new IllegalArgumentException("an array of " + info.arrayLength() + " elements in a stream of "
                        + streamLength + " bytes is not allowed");
            }
            if (info.depth() > MAX_JAVA_DEPTH) {
                throw new IllegalArgumentException(
                        "objects nested more than " + MAX_JAVA_DEPTH + " levels deep are not allowed");
            }
            if (info.references() > streamLength) {
                throw new IllegalArgumentException("more object references than bytes in the stream are not allowed");
            }
            return checkInput(info);
        };
        ObjectInputFilter jvm = ObjectInputFilter.Config.getSerialFilter();
        return jvm == null ? bounded : ObjectInputFilter.merge(bounded, jvm);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SerialFilter other && patterns.equals(other.patterns) && types.equals(other.types);
    }

    @Override
    public int hashCode() {
        return Objects.hash(patterns, types);
    }

    @Override
    public String toString() {
        return "SerialFilter" + patterns;
    }
}
