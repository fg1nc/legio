package io.fginc.legio.spi;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;

/**
 * Creates the files and directories a node keeps for itself (stored data, backups, shuffle passes,
 * identity) readable by its own user only: {@code rwx------} for directories and {@code rw-------}
 * for files on POSIX file systems, whatever the umask. Elsewhere they are created as usual. Paths
 * that already exist keep the permissions chosen by the operator. Files the user asks Legio to
 * write (sinks, downloads) do not go through here.
 */
public abstract class PrivateFiles {
    private static final FileAttribute<Set<PosixFilePermission>> DIRECTORY =
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));
    private static final FileAttribute<Set<PosixFilePermission>> FILE =
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));

    protected PrivateFiles() {}

    /** Like {@link Files#createDirectories}; every directory it creates is private. */
    public static void createDirectories(Path dir) throws IOException {
        if (posix(dir)) {
            Files.createDirectories(dir, DIRECTORY);
        } else {
            Files.createDirectories(dir);
        }
    }

    /** Like {@link Files#createTempDirectory(Path, String, FileAttribute[])}, always private. */
    public static Path createTempDirectory(Path parent, String prefix) throws IOException {
        return posix(parent)
                ? Files.createTempDirectory(parent, prefix, DIRECTORY)
                : Files.createTempDirectory(parent, prefix);
    }

    /** Like {@link FileChannel#open}; the file is private when this call creates it. */
    public static FileChannel open(Path path, StandardOpenOption... options) throws IOException {
        return posix(path) ? FileChannel.open(path, Set.of(options), FILE) : FileChannel.open(path, options);
    }

    /** A stream on a new private file; fails when {@code path} exists. */
    public static OutputStream newOutputStream(Path path) throws IOException {
        return Channels.newOutputStream(open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE));
    }

    private static boolean posix(Path path) {
        return path.getFileSystem().supportedFileAttributeViews().contains("posix");
    }

    /**
     * Writes {@code bytes} to a new private file, replacing whatever was at {@code path}, and syncs
     * them to the disk.
     */
    public static void write(Path path, byte[] bytes) throws IOException {
        Files.deleteIfExists(path);
        try (FileChannel out = open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                out.write(buffer);
            }
            out.force(true);
        }
    }

    /**
     * Writes {@code bytes} to {@code temporary}, then renames it to {@code path} atomically and syncs
     * their directory: after a power loss, {@code path} holds either its previous content or these
     * bytes, never an empty or partial file.
     */
    public static void replace(Path temporary, Path path, byte[] bytes) throws IOException {
        write(temporary, bytes);
        Files.move(
                temporary,
                path,
                java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(path.toAbsolutePath().getParent());
    }

    /** Sync directory entries where the file system supports it. */
    public static void syncDirectory(Path dir) {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException ignored) {
            // not supported here: nothing more can be done
        }
    }
}
