package io.fginc.legio.files;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonReadableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.FileSystemException;
import java.util.Arrays;

/**
 * Writes a new content, block by block (at most one block in memory), and publishes it on
 * {@link #close()}: the file then shows the whole new content at once. Until then the file keeps its
 * previous content, or does not exist.
 *
 * <p>Writes are sequential: the position only moves by writing. If storing a block fails, the
 * writer is broken: {@code close()} drops the content and throws. {@link #abort()} drops it on purpose.
 * Not thread-safe.
 */
public final class BlockWriter implements SeekableByteChannel {

    private final FileTree tree;
    private final String key;
    private final String contentId;
    private final boolean createNew;
    private final boolean create;
    private byte[] buffer;
    private int filled;
    private int blocks;
    private long size;
    private long heartbeatAt;
    private boolean open = true;
    private IOException failure;

    BlockWriter(FileTree tree, String key, String contentId, boolean createNew, boolean create) {
        this.tree = tree;
        this.key = key;
        this.contentId = contentId;
        this.createNew = createNew;
        this.create = create;
        this.heartbeatAt = tree.millis() + FileTree.HEARTBEAT.toMillis();
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
        ensureWritable();
        int written = 0;
        while (src.hasRemaining()) {
            if (buffer == null) {
                // A fresh array per block: the local store may keep a reference to the stored one.
                buffer = new byte[tree.blockSize()];
                filled = 0;
            }
            int n = Math.min(src.remaining(), buffer.length - filled);
            src.get(buffer, filled, n);
            filled += n;
            written += n;
            size += n;
            if (filled == buffer.length) {
                flushBlock();
            }
        }
        return written;
    }

    private void flushBlock() throws IOException {
        byte[] bytes = filled == buffer.length ? buffer : Arrays.copyOf(buffer, filled);
        buffer = null;
        filled = 0;
        try {
            tree.storeBlock(contentId, blocks, bytes);
            blocks++;
            long now = tree.millis();
            if (now >= heartbeatAt) {
                if (!tree.heartbeat(contentId, blocks)) {
                    throw new FileSystemException(
                            "/" + key, null, "write abandoned: silent for longer than the sweep's stale delay");
                }
                heartbeatAt = now + FileTree.HEARTBEAT.toMillis();
            }
        } catch (IOException e) {
            failure = e;
            throw e;
        }
    }

    /** Publishes the content: stores the last block, then swaps the file's entry. */
    @Override
    public void close() throws IOException {
        if (!open) {
            return;
        }
        if (failure != null) {
            abort();
            throw new IOException("Nothing published: a block could not be stored", failure);
        }
        open = false;
        try {
            if (buffer != null && filled > 0) {
                flushBlock();
            }
        } catch (IOException e) {
            tree.abort(contentId);
            throw e;
        }
        tree.commit(key, contentId, size, blocks, createNew, create);
    }

    /** Drops what was written; the file keeps its previous content. Nothing if already closed. */
    public void abort() throws IOException {
        if (open) {
            open = false;
            buffer = null;
            tree.abort(contentId);
        }
    }

    @Override
    public int read(ByteBuffer dst) {
        throw new NonReadableChannelException();
    }

    /** Bytes written so far. */
    @Override
    public long position() {
        return size;
    }

    /** Unsupported unless {@code newPosition} is the current position: writes are sequential. */
    @Override
    public SeekableByteChannel position(long newPosition) {
        if (newPosition != size) {
            throw new UnsupportedOperationException("Legio files are written sequentially");
        }
        return this;
    }

    @Override
    public long size() {
        return size;
    }

    /** Unsupported unless {@code newSize} is at least the current size (then nothing changes). */
    @Override
    public SeekableByteChannel truncate(long newSize) {
        if (newSize < size) {
            throw new UnsupportedOperationException("Legio files are written sequentially");
        }
        return this;
    }

    @Override
    public boolean isOpen() {
        return open;
    }

    private void ensureWritable() throws IOException {
        if (!open) {
            throw new ClosedChannelException();
        }
        if (failure != null) {
            throw new IOException("A block could not be stored: nothing will be published", failure);
        }
    }
}
