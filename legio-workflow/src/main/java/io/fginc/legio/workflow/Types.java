package io.fginc.legio.workflow;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/// Names of generic types, the same in every JVM. A type variable that nothing resolves has no name.
final class Types {
    private Types() {}

    /// Types of the keys and of the values of an output, by name.
    record Entry(String key, String value) {
        @Override
        public String toString() {
            return "Output<" + key + ", " + value + ">";
        }
    }

    /// Name of a class, without its type parameters.
    static String name(Class<?> type) {
        return type.isArray() ? name(type.getComponentType()) + "[]" : type.getName();
    }

    /// Arguments that `type` gives to the generic class or interface `target`, inherited ones included. An
    /// argument is null when it is raw or depends on a type variable that `type` leaves open.
    static List<String> arguments(Type type, Class<?> target) {
        return arguments(type, Map.of(), target);
    }

    private static List<String> arguments(Type type, Map<TypeVariable<?>, String> scope, Class<?> target) {
        var raw = (Class<?>) (type instanceof ParameterizedType generic ? generic.getRawType() : type);
        if (!target.isAssignableFrom(raw)) return null;
        var variables = raw.getTypeParameters();
        var given = type instanceof ParameterizedType generic ? generic.getActualTypeArguments() : variables;
        var names = new ArrayList<String>();
        var inner = new HashMap<TypeVariable<?>, String>();
        for (int i = 0; i < variables.length; i++) {
            names.add(name(given[i], scope));
            inner.put(variables[i], names.get(i));
        }
        if (raw == target) return names;
        var parents =
                Stream.concat(Stream.ofNullable(raw.getGenericSuperclass()), Stream.of(raw.getGenericInterfaces()));
        for (var parent : parents.toList()) {
            var found = arguments(parent, inner, target);
            if (found != null) return found;
        }
        return null;
    }

    private static String name(Type type, Map<TypeVariable<?>, String> scope) {
        return switch (type) {
            case Class<?> plain -> name(plain);
            case TypeVariable<?> variable -> scope.get(variable);
            case GenericArrayType array -> suffixed(name(array.getGenericComponentType(), scope), "[]");
            case WildcardType wildcard -> wildcard(wildcard, scope);
            case ParameterizedType generic -> {
                String raw = name((Class<?>) generic.getRawType());
                // An inner class also depends on the arguments of the class around it.
                if (generic.getOwnerType() instanceof ParameterizedType around) {
                    raw = suffixed(name(around, scope), raw.substring(raw.lastIndexOf('$')));
                }
                String arguments = joined(generic.getActualTypeArguments(), scope, ", ");
                if (arguments == null) yield null;
                yield arguments.isEmpty() ? raw : suffixed(raw, "<" + arguments + ">");
            }
            default -> null;
        };
    }

    private static String wildcard(WildcardType type, Map<TypeVariable<?>, String> scope) {
        if (type.getLowerBounds().length > 0) {
            String bound = joined(type.getLowerBounds(), scope, " & ");
            return bound == null ? null : "? super " + bound;
        }
        String bound = joined(type.getUpperBounds(), scope, " & ");
        if (bound == null) return null;
        return bound.equals("java.lang.Object") ? "?" : "? extends " + bound;
    }

    private static String joined(Type[] types, Map<TypeVariable<?>, String> scope, String separator) {
        var names = new ArrayList<String>();
        for (var type : types) {
            String name = name(type, scope);
            if (name == null) return null;
            names.add(name);
        }
        return String.join(separator, names);
    }

    private static String suffixed(String name, String suffix) {
        return name == null ? null : name + suffix;
    }
}
