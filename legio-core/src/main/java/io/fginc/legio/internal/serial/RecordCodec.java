package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import java.lang.invoke.MethodType;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.util.HashMap;
import java.util.Map;

/**
 * Writes a record as its components, each with its name and its length, and reads it back through
 * the canonical constructor. Only reflection on record components; no Java serialization.
 *
 * <p>Format: {@code count, (name, length, value)*}, in declaration order. Reading matches by name,
 * so the record may change between writer and reader:
 * <ul>
 *   <li>a component the reader has but the bytes lack gets {@code null}, {@code 0} or {@code false};</li>
 *   <li>a component in the bytes the reader lacks is skipped unread (its type need not exist);</li>
 *   <li>reordering components changes nothing;</li>
 *   <li>a renamed component is a removed one plus an added one: its value is lost;</li>
 *   <li>a component whose type changed fails with an error naming it, except when the stored
 *       value still fits (a {@code List} component that becomes a {@code Collection}).</li>
 * </ul>
 * The canonical constructor runs on read, so it can fill defaults or reject stored values.
 */
final class RecordCodec implements Codec {

    private final Class<?> type;
    private final String[] names;
    private final Class<?>[] boxedTypes;
    private final Object[] defaults;
    private final Method[] accessors;
    private final Constructor<?> constructor;
    private final Map<String, Integer> indexByName = new HashMap<>();

    RecordCodec(Class<?> type) {
        if (!type.isRecord()) {
            throw new IllegalArgumentException(type.getName() + " is not a record");
        }
        this.type = type;
        RecordComponent[] components = type.getRecordComponents();
        int count = components.length;
        names = new String[count];
        boxedTypes = new Class<?>[count];
        defaults = new Object[count];
        accessors = new Method[count];
        Class<?>[] parameterTypes = new Class<?>[count];
        for (int i = 0; i < count; i++) {
            RecordComponent component = components[i];
            Class<?> componentType = component.getType();
            names[i] = component.getName();
            parameterTypes[i] = componentType;
            boxedTypes[i] = MethodType.methodType(componentType).wrap().returnType();
            defaults[i] = componentType.isPrimitive() ? Array.get(Array.newInstance(componentType, 1), 0) : null;
            accessors[i] = component.getAccessor();
            accessors[i].trySetAccessible();
            indexByName.put(names[i], i);
        }
        try {
            constructor = type.getDeclaredConstructor(parameterTypes);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("Record without canonical constructor: " + type.getName(), e);
        }
        constructor.trySetAccessible();
    }

    @Override
    public void write(Object value, ByteWriter out) {
        out.writeVarInt(names.length);
        for (int i = 0; i < names.length; i++) {
            out.writeString(names[i]);
            out.writeSkippableValue(component(value, i));
        }
    }

    @Override
    public Object read(ByteReader in) {
        Object[] arguments = defaults.clone();
        int count = in.readLength();
        for (int c = 0; c < count; c++) {
            String name = in.readString();
            int length = in.readLength();
            int end = in.position() + length;
            Integer i = indexByName.get(name);
            if (i == null) {
                in.skipTo(end);
                continue;
            }
            Object value = in.readValue();
            if (in.position() != end) {
                throw new LegioException(
                        "Corrupt value: component " + describe(i) + " is not " + length + " bytes long");
            }
            if (value != null) {
                if (!boxedTypes[i].isInstance(value)) {
                    throw new LegioException("Cannot read " + describe(i) + ": it is a " + boxedTypes[i].getName()
                            + " but the stored value is a " + value.getClass().getName()
                            + ". A component cannot change type; give the new type a new component name.");
                }
                arguments[i] = value;
            }
        }
        try {
            return constructor.newInstance(arguments);
        } catch (InvocationTargetException e) {
            throw new LegioException(
                    "The constructor of " + type.getName() + " rejected the stored values: " + e.getCause(),
                    e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new LegioException(inaccessible(), e);
        }
    }

    private Object component(Object record, int i) {
        try {
            return accessors[i].invoke(record);
        } catch (InvocationTargetException e) {
            throw new LegioException("Accessor of " + describe(i) + " failed: " + e.getCause(), e.getCause());
        } catch (IllegalAccessException e) {
            throw new LegioException(inaccessible(), e);
        }
    }

    private String describe(int i) {
        return type.getName() + "." + names[i];
    }

    private String inaccessible() {
        return "Legio cannot access record " + type.getName()
                + ": make it public in an exported package, or open its package to module io.fginc.legio";
    }
}
