package io.fginc.legio.jcache.internal;

import java.io.Serializable;
import java.lang.reflect.Constructor;
import javax.cache.CacheException;

/**
 * What an entry processor threw on the primary, as it travels back: class names, messages and
 * stack traces only, so that the caller reads it whatever classes its node allows to deserialize.
 * The caller rebuilds the exception from its own classes.
 *
 * @param type    the exception's class
 * @param message its message
 * @param trace   its stack trace
 * @param cause   its cause, {@code null} when none
 */
public record Failure(String type, String message, StackTraceElement[] trace, Failure cause) implements Serializable {

    /** Causes kept, at most. */
    private static final int DEPTH = 16;

    public static Failure of(Throwable thrown) {
        return of(thrown, 0);
    }

    private static Failure of(Throwable thrown, int depth) {
        Throwable cause = thrown.getCause();
        return new Failure(
                thrown.getClass().getName(),
                thrown.getMessage(),
                thrown.getStackTrace(),
                cause == null || cause == thrown || depth >= DEPTH ? null : of(cause, depth + 1));
    }

    /**
     * The exception again, of its own class when {@code loader} (or this module) has it and it has a constructor
     * taking a message (and a cause), else a {@link CacheException} naming it.
     */
    public Throwable rebuild(ClassLoader loader) {
        Throwable rebuiltCause = cause == null ? null : cause.rebuild(loader);
        Throwable rebuilt = instance(loader, rebuiltCause);
        if (rebuilt == null) {
            rebuilt = new CacheException(type + (message == null ? "" : ": " + message), rebuiltCause);
        }
        if (rebuiltCause != null && rebuilt.getCause() == null) {
            try {
                rebuilt.initCause(rebuiltCause);
            } catch (IllegalStateException | IllegalArgumentException ignored) {
                // its constructor fixed the cause
            }
        }
        if (trace != null) rebuilt.setStackTrace(trace);
        return rebuilt;
    }

    private Class<?> find(ClassLoader loader) throws ClassNotFoundException {
        try {
            return Class.forName(type, false, loader);
        } catch (ClassNotFoundException e) {
            return Class.forName(type, false, Failure.class.getClassLoader());
        }
    }

    private Throwable instance(ClassLoader loader, Throwable rebuiltCause) {
        try {
            Class<?> found = find(loader);
            if (!Throwable.class.isAssignableFrom(found)) return null;
            Class<? extends Throwable> kind = found.asSubclass(Throwable.class);
            try {
                Constructor<? extends Throwable> withCause = kind.getConstructor(String.class, Throwable.class);
                return withCause.newInstance(message, rebuiltCause);
            } catch (NoSuchMethodException e) {
                // next form
            }
            try {
                return kind.getConstructor(String.class).newInstance(message);
            } catch (NoSuchMethodException e) {
                // next form
            }
            if (message == null) return kind.getConstructor().newInstance();
            return null;
        } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
            return null;
        }
    }
}
