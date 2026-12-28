package io.fginc.legio.console;

import io.fginc.legio.Applications;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Class files this JVM ships to the cluster with {@link Applications#deploy}, so that members
 * started without them ({@code legio-server}, another application) can run tasks made of them.
 *
 * <p>{@link #of} reads the class files of the given classes and of their nested classes from this
 * JVM's class path. The application id ends with a digest of the bytes: the same classes give the
 * same id on every console, changed classes a new one, as {@link Applications#deploy} requires.
 * Deploying is idempotent: the first console of a version stores the bundle, the others find it.
 * The console keeps only its current version in the cluster: the console that stores a new version
 * undeploys the older ones of the same prefix. Two consoles of different versions on one cluster
 * thus undeploy each other's version in turn, and a command of the other one running at that
 * instant may fail with "Application not deployed"; it works again when retried.
 *
 * @param application id of the application, {@code <prefix>-<16 hex digits>}
 * @param classes class files by binary name
 */
record TaskClasses(String application, Map<String, byte[]> classes) {

    /**
     * The classes {@code roots} and every class nested in them.
     *
     * @param prefix start of the application id, such as {@code legio-console}
     * @throws UncheckedIOException when a class file cannot be read from the class path
     */
    static TaskClasses of(String prefix, Class<?>... roots) {
        Map<String, byte[]> classes = new TreeMap<>();
        for (Class<?> root : roots) {
            for (Class<?> type : root.getNestMembers()) {
                classes.put(type.getName(), classFile(type));
            }
        }
        return new TaskClasses(prefix + "-" + digest(classes), Map.copyOf(classes));
    }

    /**
     * Stores the classes in the cluster under {@link #application}, unless they are already there;
     * when it stores them, undeploys the other versions of the same prefix.
     *
     * @return the ids of the versions undeployed, empty when this version was already deployed
     */
    List<String> deploy(Applications applications) {
        return applications.deploy(application, classes) ? applications.retain(prefix(), 1) : List.of();
    }

    /** The start of the ids of every version, such as {@code legio-console-}. */
    String prefix() {
        return application.substring(0, application.lastIndexOf('-') + 1);
    }

    private static byte[] classFile(Class<?> type) {
        String path = "/" + type.getName().replace('.', '/') + ".class";
        try (InputStream in = type.getResourceAsStream(path)) {
            if (in == null) {
                throw new IOException("class file " + path + " not found");
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the class file of " + type.getName(), e);
        }
    }

    private static String digest(Map<String, byte[]> sorted) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sorted.forEach((name, bytes) -> {
                sha.update(name.getBytes(StandardCharsets.UTF_8));
                sha.update((byte) 0);
                sha.update(bytes);
            });
            return HexFormat.of().formatHex(sha.digest(), 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is part of every Java platform", e);
        }
    }
}
