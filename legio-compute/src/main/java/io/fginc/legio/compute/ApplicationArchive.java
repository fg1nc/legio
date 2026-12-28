package io.fginc.legio.compute;

import io.fginc.legio.*;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.zip.ZipInputStream;

/** Shared validation and size limits for trusted class-only application archives. */
final class ApplicationArchive {
    private ApplicationArchive() {}

    /** Consumes and closes the archive. */
    static boolean deploy(Applications applications, String id, InputStream input) throws IOException {
        var classes = new HashMap<String, byte[]>();
        int remaining = 16 * 1024 * 1024;
        try (var jar = new ZipInputStream(input)) {
            for (int count = 1; ; count++) {
                var entry = jar.getNextEntry();
                if (entry == null) break;
                if (count > 4096) throw new IllegalArgumentException("Too many JAR entries");
                byte[] data = jar.readNBytes(remaining + 1);
                remaining -= data.length;
                if (remaining < 0) throw new IllegalArgumentException("JAR exceeds 16 MiB expanded");
                String name = entry.getName();
                if (!name.endsWith(".class") || name.startsWith("META-INF/") || name.equals("module-info.class"))
                    continue;
                String type = name.substring(0, name.length() - 6).replace('/', '.');
                if (data.length < 8
                        || java.nio.ByteBuffer.wrap(data).getInt() != 0xcafebabe
                        || classes.put(type, data) != null)
                    throw new IllegalArgumentException("Invalid or duplicate class");
            }
        }

        return applications.deploy(id, classes);
    }
}
