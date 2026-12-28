package io.fginc.legio.batch;

import io.fginc.legio.batch.internal.CodeLoader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/// Builds a computation that only the frozen code defines, from the name of its record and the text of
/// its components.
final class NamedFunction {
    private NamedFunction() {}

    static DurableBatch.Function<?> create(CodeLoader loader, String className, Map<String, String> parameters) {
        try {
            return loader.run(() -> instantiate(loader.loadClass(className), parameters));
        } catch (IllegalArgumentException refused) {
            throw refused;
        } catch (ClassNotFoundException absent) {
            throw new IllegalArgumentException(absent.getMessage(), absent);
        } catch (InvocationTargetException refused) {
            throw new IllegalArgumentException(
                    className + " refuses its parameters: " + refused.getCause(), refused.getCause());
        } catch (Exception | LinkageError failure) {
            throw new IllegalArgumentException("Cannot create " + className + ": " + failure, failure);
        }
    }

    private static DurableBatch.Function<?> instantiate(Class<?> type, Map<String, String> parameters)
            throws ReflectiveOperationException {
        boolean computes = DurableBatch.Function.class.isAssignableFrom(type);
        if (!type.isRecord() || !computes && !Supplier.class.isAssignableFrom(type))
            throw new IllegalArgumentException(
                    type.getName() + " is not a record implementing DurableBatch.Function or supplying one");
        var components = type.getRecordComponents();
        var names = Arrays.stream(components).map(RecordComponent::getName).toList();
        var unknown = new TreeSet<>(parameters.keySet());
        names.forEach(unknown::remove);
        if (!unknown.isEmpty())
            throw new IllegalArgumentException("Unknown parameter " + String.join(", ", unknown) + ": "
                    + type.getName() + " declares "
                    + (names.isEmpty() ? "none" : String.join(", ", names)));
        String missing =
                names.stream().filter(name -> !parameters.containsKey(name)).collect(Collectors.joining(", "));
        if (!missing.isEmpty())
            throw new IllegalArgumentException("Missing parameter " + missing + " of " + type.getName());
        var values = new ArrayList<>();
        for (var component : components) values.add(value(component, parameters.get(component.getName())));
        var constructor = type.getDeclaredConstructor(
                Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new));
        constructor.setAccessible(true);
        Object built = constructor.newInstance(values.toArray());
        if (computes) return (DurableBatch.Function<?>) built;
        if (((Supplier<?>) built).get() instanceof DurableBatch.Function<?> function) return function;
        throw new IllegalArgumentException(type.getName() + " does not supply a DurableBatch.Function");
    }

    private static Object value(RecordComponent component, String text) {
        Class<?> type = component.getType();
        try {
            if (type == String.class) return text;
            if (type == int.class || type == Integer.class) return Integer.valueOf(text);
            if (type == long.class || type == Long.class) return Long.valueOf(text);
            if (type == double.class || type == Double.class) return Double.valueOf(text);
            if (type == BigDecimal.class) return new BigDecimal(text);
            if (type == boolean.class || type == Boolean.class) {
                if (text.equals("true") || text.equals("false")) return Boolean.valueOf(text);
                throw new NumberFormatException();
            }
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(
                    "Parameter " + component.getName() + " expects " + type.getSimpleName() + ", not '" + text + "'");
        }
        throw new IllegalArgumentException("Parameter " + component.getName() + " has type " + type.getName()
                + ": expected String, int, long, double, BigDecimal or boolean");
    }
}
