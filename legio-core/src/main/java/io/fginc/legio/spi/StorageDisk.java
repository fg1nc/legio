package io.fginc.legio.spi;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BiConsumer;

/** Local storage operations, including the durability primitives shared with consensus. */
public interface StorageDisk extends JournalDisk {
    /** Directory entries sorted by name. */
    List<Path> list(Path dir) throws IOException;
    /** Length in bytes, zero for an absent file. */
    long size(Path file) throws IOException;

    /**
     * Takes the exclusive lock of this process on {@code file} (created if missing) until the
     * returned handle is closed.
     *
     * @throws IOException when another process, or another store of this one, holds it
     */
    AutoCloseable lock(Path file) throws IOException;

    /**
     * Forces every file of {@code files}, as {@link AppendFile#force} does, and reports each failure
     * to {@code failed}; returns once all are done. A disk that can sync several files at once does
     * so: it costs little more than syncing one.
     */
    default void forceAll(List<? extends AppendFile> files, BiConsumer<AppendFile, IOException> failed) {
        for (AppendFile file : files) {
            try {
                file.force();
            } catch (IOException e) {
                failed.accept(file, e);
            }
        }
    }

    /** Deletes {@code path} and, for a directory, everything under it; nothing when it does not exist. */
    default void deleteTree(Path path) throws IOException {
        if (isDirectory(path)) {
            for (Path child : list(path)) {
                deleteTree(child);
            }
        }
        delete(path);
    }
}
