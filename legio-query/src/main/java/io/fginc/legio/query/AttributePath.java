package io.fginc.legio.query;

import io.fginc.legio.Projection;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serial;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * An attribute of a map entry, named by a path, as {@link Predicates}, {@link Projection#attribute},
 * {@link Aggregators} and indexes name it.
 *
 * <p>A path is a dot-separated list of names: {@code "city"}, {@code "address.city"}. Each name is,
 * on the current object: a record component, a public no-argument method {@code name()},
 * {@code getName()} or {@code isName()}, a public field, or the entry of a {@link Map} with that
 * key. {@value #KEY} is the entry's key ({@code "__key.id"} an attribute of the key), {@value #THIS}
 * the whole value. A {@code null} on the way gives {@code null}.
 *
 * <p>The reflective lookups are cached per class in this object, which is rebuilt empty after
 * deserialization: reuse one path for many entries.
 */
final class AttributePath implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    /** The path of the entry's key. */
    static final String KEY = "__key";

    /** The path of the whole value. */
    static final String THIS = "this";

    private final String path;
    private transient List<String> names;
    private transient boolean onKey;
    private transient Map<Lookup, Function<Object, Object>> getters;

    AttributePath(String path) {
        this.path = Objects.requireNonNull(path, "attribute");
        if (path.isBlank() || path.startsWith(".") || path.endsWith(".") || path.contains("..")) {
            throw new IllegalArgumentException("Not an attribute path: '" + path + "'");
        }
        init();
    }

    @Serial
    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        init();
    }

    private void init() {
        List<String> all = List.of((path.startsWith("@") ? path.substring(1) : path).split("\\."));
        onKey = all.getFirst().equals(KEY);
        names = onKey || all.getFirst().equals(THIS) ? all.subList(1, all.size()) : all;
        getters = new ConcurrentHashMap<>();
    }

    String path() {
        return path;
    }

    /** The attribute of the entry; {@code null} when absent on the way. */
    Object read(Object key, Object value) {
        Object current = onKey ? key : value;
        for (int i = 0; i < names.size() && current != null; i++) {
            current = get(current, names.get(i));
        }
        return current;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof AttributePath other && other.path.equals(path);
    }

    @Override
    public int hashCode() {
        return path.hashCode();
    }

    @Override
    public String toString() {
        return path;
    }

    private Object get(Object target, String name) {
        if (target instanceof Map<?, ?> map) {
            return map.get(name);
        }
        return getters.computeIfAbsent(new Lookup(target.getClass(), name), this::find)
                .apply(target);
    }

    private record Lookup(Class<?> type, String name) {}

    private Function<Object, Object> find(Lookup lookup) {
        Class<?> type = lookup.type();
        String name = lookup.name();
        if (type.isRecord()) {
            for (RecordComponent component : type.getRecordComponents()) {
                if (component.getName().equals(name)) {
                    return invoking(component.getAccessor());
                }
            }
        }
        // A data path is safe to accept from a remote reader: no arbitrary bean methods.
        if (path.startsWith("@")) throw new LegioException("Not a map key or record component: " + name);
        String capitalized = Character.toUpperCase(name.charAt(0)) + name.substring(1);
        for (String candidate : List.of(name, "get" + capitalized, "is" + capitalized)) {
            Method method = publicMethod(type, candidate);
            if (method != null) {
                return invoking(method);
            }
        }
        for (Field field : type.getFields()) {
            if (field.getName().equals(name) && !Modifier.isStatic(field.getModifiers())) {
                return target -> {
                    try {
                        return field.get(target);
                    } catch (IllegalAccessException e) {
                        throw new LegioException("Cannot read attribute '" + name + "' of " + type.getName(), e);
                    }
                };
            }
        }
        throw new LegioException("No attribute '" + name + "' on " + type.getName()
                + ": expected a record component, a public method " + name + "(), get" + capitalized
                + "() or is" + capitalized + "(), a public field, or a Map key");
    }

    private static Method publicMethod(Class<?> type, String name) {
        try {
            Method method = type.getMethod(name);
            return Modifier.isStatic(method.getModifiers()) || method.getReturnType() == void.class ? null : method;
        } catch (NoSuchMethodException e) {
            return null;
        }
    }

    private static Function<Object, Object> invoking(Method method) {
        try {
            method.setAccessible(true); // a record or class that is not public
        } catch (RuntimeException e) {
            // a type of a named module: only its exported public methods are callable
        }
        return target -> {
            try {
                return method.invoke(target);
            } catch (ReflectiveOperationException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                throw new LegioException(
                        "Cannot read attribute " + method.getName() + "() of "
                                + method.getDeclaringClass().getName() + ": " + cause,
                        cause);
            }
        };
    }

    boolean readsKey() {
        return onKey;
    }
}
