package io.fginc.legio.internal.node;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.PrivateFiles;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * The uuid a node runs under, kept across restarts so that a restarted process is the same member
 * (same partitions, same place in the ranking) instead of a new one. See
 * {@link LegioConfig.Builder#dataDir}, {@link LegioConfig.Builder#nodeId} and
 * {@link LegioConfig.Builder#persistIdentity}.
 *
 * <ul>
 *   <li>Persistent managed members lock their own maintenance state under the configured
 *       data directory or a dedicated slot. Their profile remains the source of the id.</li>
 *   <li>Other members with {@code nodeId} set: that id, nothing on disk.</li>
 *   <li>{@code persistIdentity(false)}: a new id at each start, nothing on disk.</li>
 *   <li>{@code dataDir} set: the id in {@code <dataDir>/node.id}, created on the first start. The
 *       directory is locked while the node runs: a second process on the same directory fails to start.</li>
 *   <li>Otherwise: {@code <user.home>/.legio/<clusterName>/node-<n>}, the first of {@code node-0},
 *       {@code node-1}... not locked by a running node, so several nodes on one machine each keep
 *       their own id. Which slot a process takes depends on the start order.</li>
 * </ul>
 *
 * <p>{@link #close()} releases the lock; the node calls it when it stops.
 */
final class NodeIdentity implements AutoCloseable {

    static final String ID_FILE = "node.id";
    private static final String LOCK_FILE = "node.lock";
    /** Slots tried under the default directory before giving up. */
    private static final int MAX_SLOTS = 1000;

    private final String uuid;
    private final Path directory;
    private final FileChannel lockChannel;

    private NodeIdentity(String uuid, Path directory, FileChannel lockChannel) {
        this.uuid = uuid;
        this.directory = directory;
        this.lockChannel = lockChannel;
    }

    /**
     * Reads or creates the identity {@code config} asks for.
     *
     * @param newUuid     draws a new uuid, for a first start or an ephemeral identity
     * @param defaultBase where the slots are when no data directory is configured: {@link #defaultBase}
     * @throws LegioException if the directory cannot be written, or is locked by another process
     */
    static NodeIdentity open(LegioConfig config, Supplier<String> newUuid, Path defaultBase) {
        if (config.trustDirectory() != null && config.persistIdentity() && !config.liteMember()) {
            Path root = config.dataDir() == null ? defaultBase : config.dataDir();
            Path slot = root.resolve("trusted-" + config.nodeId());
            var managed = tryOpen(slot, config::nodeId);
            if (managed == null) throw new LegioException("Trusted node identity already in use: " + slot);
            if (!managed.uuid.equals(config.nodeId())) {
                managed.close();
                throw new LegioException("Unexpected managed identity in " + slot);
            }
            return managed;
        }
        if (config.nodeId() != null) {
            return new NodeIdentity(config.nodeId(), null, null);
        }
        if (!config.persistIdentity()) {
            return new NodeIdentity(newUuid.get(), null, null);
        }
        if (config.dataDir() != null) {
            NodeIdentity identity = tryOpen(config.dataDir(), newUuid);
            if (identity == null) {
                throw new LegioException("Data directory " + config.dataDir() + " is in use by another Legio node");
            }
            return identity;
        }
        for (int slot = 0; slot < MAX_SLOTS; slot++) {
            NodeIdentity identity = tryOpen(defaultBase.resolve("node-" + slot), newUuid);
            if (identity != null) {
                return identity;
            }
        }
        throw new LegioException("No free identity slot under " + defaultBase);
    }

    /** {@code <user.home>/.legio/<clusterName>}: where the identity slots are by default. */
    static Path defaultBase(LegioConfig config) {
        return Path.of(System.getProperty("user.home"), ".legio", config.clusterName());
    }

    /** Locks {@code directory} and reads or creates its id; {@code null} when another node holds it. */
    private static NodeIdentity tryOpen(Path directory, Supplier<String> newUuid) {
        FileChannel channel = null;
        try {
            PrivateFiles.createDirectories(directory);
            channel = PrivateFiles.open(
                    directory.resolve(LOCK_FILE), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock lock;
            try {
                lock = channel.tryLock();
            } catch (OverlappingFileLockException e) {
                lock = null; // held by another node of this JVM
            }
            if (lock == null) {
                channel.close();
                return null;
            }
            return new NodeIdentity(readOrCreate(directory.resolve(ID_FILE), newUuid), directory, channel);
        } catch (IOException e) {
            closeQuietly(channel);
            throw new LegioException("Cannot keep the node identity in " + directory + ": " + e.getMessage(), e);
        }
    }

    private static String readOrCreate(Path file, Supplier<String> newUuid) throws IOException {
        if (Files.exists(file)) {
            String stored = Files.readString(file, StandardCharsets.UTF_8).trim();
            if (stored.isEmpty()) {
                throw new IOException(file + " is empty: delete it to draw a new identity");
            }
            return stored;
        }
        String uuid = newUuid.get();
        Path temporary = file.resolveSibling(ID_FILE + ".tmp");
        PrivateFiles.replace(temporary, file, (uuid + "\n").getBytes(StandardCharsets.UTF_8));
        return uuid;
    }

    /** A version 4 UUID string drawn from {@code random}. */
    static String randomUuid(RandomGenerator random) {
        long high = (random.nextLong() & ~0xF000L) | 0x4000L;
        long low = (random.nextLong() & ~(0xC000L << 48)) | (0x8000L << 48);
        return new UUID(high, low).toString();
    }

    String uuid() {
        return uuid;
    }

    /** Where the identity is kept; {@code null} when it is not kept. */
    Path directory() {
        return directory;
    }

    @Override
    public void close() {
        closeQuietly(lockChannel);
    }

    private static void closeQuietly(FileChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (IOException e) {
            // the lock goes with the process anyway
        }
    }
}
