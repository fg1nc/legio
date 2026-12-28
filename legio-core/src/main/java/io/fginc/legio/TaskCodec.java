package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.serial.SerialFilter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.Serializable;
import java.util.function.UnaryOperator;

/**
 * Java serialization of tasks, partition mappers and the exceptions they throw. Tasks are code:
 * they always use Java serialization, whatever {@link io.fginc.legio.spi.Serializer} the maps use.
 * Classes resolve with the thread context class loader first, then the default resolution; only the
 * classes the node's {@link SerialFilter} allows are read.
 */
final class TaskCodec {

    private TaskCodec() {}

    static byte[] encode(Serializable value) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(buffer)) {
            out.writeObject(value);
        } catch (IOException e) {
            throw new LegioException(
                    "Cannot serialize " + value.getClass().getName()
                            + ": a task and everything it captures must be Serializable",
                    e);
        }
        return buffer.toByteArray();
    }

    static Object decode(byte[] bytes, SerialFilter filter) throws IOException, ClassNotFoundException {
        return decode(bytes, filter, UnaryOperator.identity());
    }

    /**
     * Decodes {@code bytes}, giving each object read to {@code resolve}, which returns the object
     * to use in its place (itself to keep it), as {@link ObjectInputStream#resolveObject} does.
     */
    static Object decode(byte[] bytes, SerialFilter filter, UnaryOperator<Object> resolve)
            throws IOException, ClassNotFoundException {
        try (ObjectInputStream in = new ContextClassLoaderInputStream(new ByteArrayInputStream(bytes), resolve)) {
            in.setObjectInputFilter(filter.withJvmFilter(bytes.length));
            return in.readObject();
        } catch (InvalidClassException e) {
            if (!SerialFilter.refused(e)) throw e;
            InvalidClassException refused =
                    new InvalidClassException(SerialFilter.describe(e) + ". " + SerialFilter.HINT);
            refused.initCause(e);
            throw refused;
        }
    }

    private static final class ContextClassLoaderInputStream extends ObjectInputStream {
        private final UnaryOperator<Object> resolve;

        ContextClassLoaderInputStream(InputStream in, UnaryOperator<Object> resolve) throws IOException {
            super(in);
            this.resolve = resolve;
            enableResolveObject(true);
        }

        @Override
        protected Object resolveObject(Object obj) {
            return resolve.apply(obj);
        }

        @Override
        protected Class<?> resolveClass(ObjectStreamClass desc) throws IOException, ClassNotFoundException {
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            if (loader != null) {
                try {
                    return Class.forName(desc.getName(), false, loader);
                } catch (ClassNotFoundException ignored) {
                    // fall back to the default resolution
                }
            }
            return super.resolveClass(desc);
        }
    }
}
