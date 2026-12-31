package io.fginc.legio.internal;

import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Every message type of the node, found on the class path, with a sample of each built from its
 * record components: a value per component type (7 for an int, "s" for a string, two elements per
 * list...).
 */
final class MessageSamples {

    private MessageSamples() {}

    /** Discover all messages across the production artifacts and check IDs together. */
    static Map<Integer, MessageType<?>> types() {
        Map<Integer, MessageType<?>> types = new TreeMap<>();
        collect(types, Message.class, "io/fginc/legio/internal");
        collect(types, io.fginc.legio.raft.RaftMessages.class, "io/fginc/legio/raft");
        collect(types, io.fginc.legio.compute.ComputeMessages.class, "io/fginc/legio/compute");
        collect(types, io.fginc.legio.dataset.DatasetMessages.class, "io/fginc/legio/dataset");
        collect(types, io.fginc.legio.stream.StreamMessages.class, "io/fginc/legio/stream");
        return types;
    }

    private static void collect(Map<Integer, MessageType<?>> types, Class<?> source, String root) {
        try {
            Path location = Path.of(
                    source.getProtectionDomain().getCodeSource().getLocation().toURI());
            try (FileSystem jar = Files.isDirectory(location) ? null : FileSystems.newFileSystem(location)) {
                Path classes = jar == null ? location : jar.getPath("/");
                try (Stream<Path> files = Files.walk(classes.resolve(root))) {
                    for (Path file :
                            files.filter(f -> f.toString().endsWith(".class")).toList()) {
                        String name = classes.relativize(file).toString();
                        Class<?> type = Class.forName(name.substring(0, name.length() - ".class".length())
                                .replace(file.getFileSystem().getSeparator(), "."));
                        if (type.isRecord() && Message.class.isAssignableFrom(type) && !isTest(type)) {
                            MessageType<?> declared = declaredType(type);
                            MessageType<?> previous = types.put(declared.id(), declared);
                            if (previous != null && previous != declared) {
                                throw new IllegalStateException("Message id " + declared.id() + " used twice");
                            }
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (URISyntaxException | ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Messages declared by tests, next to this class, are not part of the protocol. */
    private static boolean isTest(Class<?> type) {
        return type.getProtectionDomain()
                .getCodeSource()
                .equals(MessageSamples.class.getProtectionDomain().getCodeSource());
    }

    /** The sample message of {@code type}. */
    static Message sample(MessageType<?> type) {
        return (Message) value(type.type());
    }

    /** The body of {@code message}, without the type id and timestamp the {@link Messenger} adds. */
    static byte[] encode(Message message) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            message.write(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static MessageType<?> declaredType(Class<?> type) {
        try {
            Field field = type.getDeclaredField("TYPE");
            if (!Modifier.isStatic(field.getModifiers())) {
                throw new IllegalStateException(type + ".TYPE is not static");
            }
            field.setAccessible(true);
            return (MessageType<?>) field.get(null);
        } catch (NoSuchFieldException e) {
            throw new IllegalStateException(type.getName() + " declares no TYPE", e);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object value(Type type) {
        if (type instanceof ParameterizedType p) {
            Class<?> raw = (Class<?>) p.getRawType();
            Type[] args = p.getActualTypeArguments();
            if (raw == List.class) {
                return List.of(value(args[0]), value(args[0]));
            }
            if (raw == Map.class) {
                return Map.of(value(args[0]), value(args[1]));
            }
            throw new IllegalStateException("No sample for " + type);
        }
        Class<?> c = (Class<?>) type;
        if (c == int.class || c == Integer.class) return 7;
        if (c == long.class || c == Long.class) return 42L;
        if (c == boolean.class || c == Boolean.class) return true;
        if (c == byte.class || c == Byte.class) return (byte) 1;
        if (c == short.class || c == Short.class) return (short) 3;
        if (c == double.class || c == Double.class) return 0.5;
        if (c == String.class) return "s";
        if (c == byte[].class) return new byte[] {1, 2, 3};
        if (c == int[].class) return new int[] {7, 7};
        if (c == long[].class) return new long[] {42, 42};
        if (c == BitSet.class) return BitSet.valueOf(new long[] {42});
        if (c == ByteBuffer.class) return ByteBuffer.wrap(new byte[] {1, 2, 3});
        if (c.isEnum()) return c.getEnumConstants()[0];
        if (c.isRecord()) return record(c);
        if (c.isSealed()) return value(c.getPermittedSubclasses()[0]);
        throw new IllegalStateException("No sample for " + c.getName() + ": extend MessageSamples");
    }

    private static Object record(Class<?> c) {
        RecordComponent[] components = c.getRecordComponents();
        Class<?>[] types = new Class<?>[components.length];
        Object[] values = new Object[components.length];
        for (int i = 0; i < components.length; i++) {
            types[i] = components[i].getType();
            values[i] = value(components[i].getGenericType());
        }
        try {
            Constructor<?> constructor = c.getDeclaredConstructor(types);
            constructor.setAccessible(true);
            return constructor.newInstance(values);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot build a sample of " + c.getName(), e);
        }
    }
}
