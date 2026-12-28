package io.fginc.legio.files;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;

/**
 * What the metadata map holds for one node (a file or a directory), under the node's id. The node's
 * name and place are in its parent's {@link DirectoryRecord}: moving a node rewrites no entry here.
 *
 * <p>A file's bytes live in the content {@code contentId}, split into {@code blockCount} blocks of
 * {@code blockSize} bytes (the last one shorter). Replacing a file writes a new content and swaps
 * this entry, so an entry always points to a complete content.
 *
 * @param directory  true for a directory; the content fields are then empty
 * @param size       file size in bytes
 * @param created    creation time, epoch milliseconds
 * @param modified   last modification time, epoch milliseconds
 * @param contentId  content holding the bytes; {@code ""} for a directory
 * @param blockSize  size of every block but the last
 * @param blockCount number of blocks; 0 for an empty file
 * @param touched    epoch milliseconds of the node's creation or last move, never set by users: the
 *                   sweep leaves a node unlinked for less than its stale delay alone, as it may be
 *                   in the middle of being created or moved
 */
record FileEntry(
        boolean directory,
        long size,
        long created,
        long modified,
        String contentId,
        int blockSize,
        int blockCount,
        long touched)
        implements BasicFileAttributes {

    private static final byte FORMAT = 2;

    static FileEntry directory(long now) {
        return new FileEntry(true, 0, now, now, "", 0, 0, now);
    }

    static FileEntry file(
            long size, long created, long modified, String contentId, int blockSize, int blockCount, long touched) {
        return new FileEntry(false, size, created, modified, contentId, blockSize, blockCount, touched);
    }

    FileEntry withTimes(long newCreated, long newModified) {
        return new FileEntry(directory, size, newCreated, newModified, contentId, blockSize, blockCount, touched);
    }

    FileEntry touchedAt(long now) {
        return new FileEntry(directory, size, created, modified, contentId, blockSize, blockCount, now);
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeBoolean(directory);
            out.writeLong(size);
            out.writeLong(created);
            out.writeLong(modified);
            out.writeUTF(contentId);
            out.writeInt(blockSize);
            out.writeInt(blockCount);
            out.writeLong(touched);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static FileEntry decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IOException("unknown file entry format " + format);
            }
            return new FileEntry(
                    in.readBoolean(),
                    in.readLong(),
                    in.readLong(),
                    in.readLong(),
                    in.readUTF(),
                    in.readInt(),
                    in.readInt(),
                    in.readLong());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // --- BasicFileAttributes --------------------------------------------------------------------

    @Override
    public FileTime lastModifiedTime() {
        return FileTime.fromMillis(modified);
    }

    /** Not tracked: the last modification time. */
    @Override
    public FileTime lastAccessTime() {
        return lastModifiedTime();
    }

    @Override
    public FileTime creationTime() {
        return FileTime.fromMillis(created);
    }

    @Override
    public boolean isRegularFile() {
        return !directory;
    }

    @Override
    public boolean isDirectory() {
        return directory;
    }

    @Override
    public boolean isSymbolicLink() {
        return false;
    }

    @Override
    public boolean isOther() {
        return false;
    }

    /** The content id: two paths with the same key share the same bytes. {@code null} for a directory. */
    @Override
    public Object fileKey() {
        return directory ? null : contentId;
    }
}
