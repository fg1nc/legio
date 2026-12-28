package io.fginc.legio.files;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.FileSystemException;

/**
 * Reads one content, block by block: at most one block in memory. Any position can be read: the
 * block holding it is fetched on demand.
 *
 * <p>The content is pinned by a lease taken when the reader opens, renewed as blocks are read and
 * returned on {@link #close()}: replacing or deleting the file meanwhile does not change what this
 * reader sees. A reader left unused for longer than {@link FileTree#LEASE} may lose its content and
 * then fails on its next block fetch. Not thread-safe.
 */
public final class BlockReader implements SeekableByteChannel {

    private final FileTree tree;
    private final String path;
    private final FileEntry entry;
    private final String reader;
    private long position;
    private int blockIndex = -1;
    private byte[] block;
    private long renewAt;
    private boolean open = true;

    BlockReader(FileTree tree, String path, FileEntry entry, String reader) {
        this.tree = tree;
        this.path = path;
        this.entry = entry;
        this.reader = reader;
        this.renewAt = tree.millis() + FileTree.LEASE.toMillis() / 2;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        ensureOpen();
        if (position >= entry.size()) {
            return -1;
        }
        int total = 0;
        while (dst.hasRemaining() && position < entry.size()) {
            int index = (int) (position / entry.blockSize());
            byte[] bytes = load(index);
            int offset = (int) (position - (long) index * entry.blockSize());
            int n = Math.min(dst.remaining(), bytes.length - offset);
            dst.put(bytes, offset, n);
            position += n;
            total += n;
        }
        return total;
    }

    private byte[] load(int index) throws IOException {
        if (index == blockIndex) {
            return block;
        }
        long now = tree.millis();
        if (now >= renewAt) {
            if (!tree.lease(entry.contentId(), reader, true)) {
                throw lost();
            }
            renewAt = now + FileTree.LEASE.toMillis() / 2;
        }
        long expected = Math.min(entry.blockSize(), entry.size() - (long) index * entry.blockSize());
        byte[] bytes = tree.readBlock(entry.contentId(), index, expected);
        if (bytes == null) {
            throw new FileSystemException(path, null, "missing block " + index);
        }
        block = bytes;
        blockIndex = index;
        return bytes;
    }

    private FileSystemException lost() {
        return new FileSystemException(
                path,
                null,
                "content removed while being read: the reader was idle for longer than " + FileTree.LEASE
                        + ", or the cluster lost every copy of a block");
    }

    @Override
    public int write(ByteBuffer src) {
        throw new NonWritableChannelException();
    }

    @Override
    public long position() throws IOException {
        ensureOpen();
        return position;
    }

    @Override
    public SeekableByteChannel position(long newPosition) throws IOException {
        ensureOpen();
        if (newPosition < 0) {
            throw new IllegalArgumentException("negative position " + newPosition);
        }
        position = newPosition;
        return this;
    }

    @Override
    public long size() throws IOException {
        ensureOpen();
        return entry.size();
    }

    @Override
    public SeekableByteChannel truncate(long size) {
        throw new NonWritableChannelException();
    }

    @Override
    public boolean isOpen() {
        return open;
    }

    /** Returns the lease; the last reader of a replaced or deleted content removes its blocks. */
    @Override
    public void close() throws IOException {
        if (open) {
            open = false;
            block = null;
            tree.unlease(entry.contentId(), reader);
        }
    }

    private void ensureOpen() throws ClosedChannelException {
        if (!open) {
            throw new ClosedChannelException();
        }
    }
}
