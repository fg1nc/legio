package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.Serializable;

/**
 * Java serialization, the fallback for {@link Serializable} objects Legio has no compact form for.
 * Deserializing runs code of the classes named in the bytes: reading accepts only the classes a
 * {@link SerialFilter} allows, and only bytes from trusted nodes should be read.
 */
final class JavaSerialization {

    private JavaSerialization() {}

    static byte[] serialize(Serializable value) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(buffer)) {
            out.writeObject(value);
        } catch (IOException e) {
            throw new LegioException("Cannot serialize " + value.getClass().getName() + ": " + e, e);
        }
        return buffer.toByteArray();
    }

    static Object deserialize(byte[] bytes, SerialFilter filter) {
        try (ObjectInputStream in = new ContextClassLoaderInputStream(new ByteArrayInputStream(bytes))) {
            in.setObjectInputFilter(filter.withJvmFilter(bytes.length));
            return in.readObject();
        } catch (InvalidClassException e) {
            String why = SerialFilter.refused(e) ? SerialFilter.describe(e) + ". " + SerialFilter.HINT : e.getMessage();
            throw new LegioException("Cannot deserialize a stored value: " + why, e);
        } catch (IOException | ClassNotFoundException e) {
            throw new LegioException("Cannot deserialize a stored value: " + e, e);
        }
    }

    /** Resolves classes with the thread context class loader first, as application servers need. */
    private static final class ContextClassLoaderInputStream extends ObjectInputStream {
        ContextClassLoaderInputStream(InputStream in) throws IOException {
            super(in);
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
