package io.fginc.legio.spi;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;

/**
 * The few file operations a consensus journal needs, so that a simulation can replace the machine's
 * disk with one that loses what was not synced when its "power" goes out.
 *
 * <p>Durability follows POSIX: bytes appended to a file are durable once {@link AppendFile#force}
 * returned; a file created, renamed or deleted is durable once {@link #syncDirectory} of its
 * directory returned. A process that dies without either loses nothing (the operating system still
 * writes it); a machine that loses power may lose any of it, a torn tail of the last appends included.
 *
 * <p>Thread-safety: an implementation is safe for concurrent use; one {@link AppendFile} may be
 * appended to by one thread while another forces it.
 */
public interface JournalDisk {

    /** A file opened to add bytes at its end. */
    interface AppendFile extends AutoCloseable {

        /** Writes every remaining byte of {@code buffers} at the end of the file, in order. */
        void append(ByteBuffer... buffers) throws IOException;

        /**
         * Returns once every byte appended so far is on the disk. Two calls at once are allowed. After one
         * failed, no later call of this file succeeds: the system reports a write it lost only once.
         */
        void force() throws IOException;

        /** The file's length, appends included. */
        long size();

        @Override
        void close() throws IOException;
    }

    /** Creates {@code dir} and its missing parents. */
    void createDirectories(Path dir) throws IOException;

    boolean exists(Path path);

    boolean isDirectory(Path path);

    /**
     * Creates {@code file}, replacing one that exists (truncated), and opens it for appending. The
     * creation is durable once its directory is synced.
     */
    AppendFile create(Path file) throws IOException;

    /** Opens an existing file for appending after its current end. */
    AppendFile append(Path file) throws IOException;

    /** Reads the file from its start; the caller closes the stream. */
    InputStream read(Path file) throws IOException;

    /** Renames {@code source} to {@code target} atomically, replacing {@code target}. */
    void move(Path source, Path target) throws IOException;

    /** Deletes a file or an empty directory; nothing when it does not exist. */
    void delete(Path path) throws IOException;

    /** Makes the creations, renames and deletions done in {@code dir} durable. */
    void syncDirectory(Path dir) throws IOException;
}
