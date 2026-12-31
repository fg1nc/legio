package io.fginc.legio.server;

import com.sun.management.OperatingSystemMXBean;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.PrivateFiles;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

/**
 * The heap an operator chose for a supervised server, in a file that the supervisor and the server
 * share. The server writes the size asked for beside it and exits; the supervisor starts the next
 * JVM with that size; this JVM keeps it once its API answers. A size that no JVM kept is dropped.
 *
 * <p>The file is in the server's data directory when the supervisor can name it before the start
 * ({@code LEGIO_DATA_DIR} or an approved profile), and outlives the supervisor. A default identity
 * slot is known to the server only: the size then lasts as long as the supervisor.
 */
final class ServerHeap {
    /** Given by the supervisor: the path of the file. */
    static final String FILE = "LEGIO_SUPERVISOR_HEAP";
    /** Given by the supervisor: the last size with which the server did not start. */
    static final String REFUSED = "LEGIO_SUPERVISOR_HEAP_REFUSED";

    private static final String NAME = "server.heap";
    private static final long MIN_BYTES = 128L << 20;

    private final Path kept;
    private final Path asked;

    ServerHeap(Path file) {
        kept = file;
        asked = file.resolveSibling(file.getFileName() + ".next");
    }

    /** The file of the server that this supervisor is about to start. */
    static ServerHeap of(Supplier<Map<String, String>> environment) throws IOException {
        Path directory = null;
        try {
            directory = directory(
                    LegioConfig.builder().environment(environment.get()).build());
        } catch (RuntimeException e) {
            // The server reads the same settings and says what is wrong.
        }
        if (directory == null) {
            directory = Files.createTempDirectory("legio-supervisor");
            directory.toFile().deleteOnExit();
            var heap = new ServerHeap(directory.resolve(NAME));
            heap.kept.toFile().deleteOnExit();
            heap.asked.toFile().deleteOnExit();
            return heap;
        }
        return new ServerHeap(directory.resolve(NAME).toAbsolutePath());
    }

    /** Where the member keeps its identity, or null when only the member can tell. */
    static Path directory(LegioConfig config) {
        if (!config.persistIdentity()) return null;
        if (config.trustDirectory() != null) {
            Path root = config.dataDir() != null
                    ? config.dataDir()
                    : Path.of(System.getProperty("user.home"), ".legio", config.clusterName());
            return root.resolve("trusted-" + config.nodeId());
        }
        return config.nodeId() == null ? config.dataDir() : null;
    }

    Path file() {
        return kept;
    }

    /** The size asked for, or null. */
    String asked() {
        return read(asked);
    }

    /** The size to keep using, or null for the options of the JVM. */
    String kept() {
        return read(kept);
    }

    /** Asks for {@code size} at the next start. */
    void ask(String size) throws IOException {
        PrivateFiles.write(asked, size.getBytes(StandardCharsets.US_ASCII));
    }

    /** Forgets the size asked for. */
    void drop() throws IOException {
        Files.deleteIfExists(asked);
    }

    /** Keeps the size asked for, if any: the JVM started with it works. */
    void keep() throws IOException {
        if (Files.exists(asked))
            Files.move(asked, kept, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static String read(Path file) {
        try {
            String size = Files.readString(file, StandardCharsets.US_ASCII).strip();
            return wellFormed(size) ? size : null;
        } catch (IOException e) {
            return null;
        }
    }

    private static boolean wellFormed(String size) {
        return size.matches("[1-9][0-9]{0,6}[mg]");
    }

    /**
     * The size as the JVM reads it.
     *
     * @param offHeapMax most native memory of the maps kept off-heap, {@link Long#MAX_VALUE} without limit
     * @param memory     memory of the machine, or of the container
     * @throws LegioException when this server could not run with it
     */
    static String check(String text, long offHeapMax, long memory) {
        String size = text.strip().toLowerCase(Locale.ROOT);
        if (!wellFormed(size)) throw new LegioException("Expected a heap size such as 512m or 8g");
        long bytes = LegioConfig.Builder.bytesOf(size);
        if (bytes < MIN_BYTES) throw new LegioException("The heap needs at least 128m");
        long offHeap = offHeapMax == Long.MAX_VALUE ? 0 : offHeapMax;
        if (bytes >= memory - offHeap)
            throw new LegioException("A heap of " + size + " does not fit: this server has " + (memory >> 20) + "m"
                    + (offHeap == 0 ? "" : ", " + (offHeap >> 20) + "m of it for off-heap maps"));
        return size;
    }

    /** Memory of the machine, or of the container. */
    static long memory() {
        return ((OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getTotalMemorySize();
    }

    /**
     * What sets the heap of this JVM whatever the supervisor gives, or null. The packaged launcher takes
     * the size through {@code JAVA_TOOL_OPTIONS}, which the options of its {@code .cfg} file override.
     */
    static String fixedBy(boolean packaged, List<String> jvmOptions, Map<String, String> env) {
        if (sizesHeap(env.getOrDefault("_JAVA_OPTIONS", ""))) return "_JAVA_OPTIONS";
        String given = env.getOrDefault("JAVA_TOOL_OPTIONS", "");
        return packaged && jvmOptions.stream().anyMatch(o -> sizesHeap(o) && !given.contains(o))
                ? "the .cfg file of the launcher"
                : null;
    }

    private static boolean sizesHeap(String options) {
        return options.contains("-Xmx") || options.contains("-XX:MaxHeapSize");
    }
}
