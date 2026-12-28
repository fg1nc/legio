package io.fginc.legio.spi;

import java.io.IOException;
import java.util.function.BiConsumer;

/**
 * Where a node keeps the bytes of large values, the blocks of file contents, apart from the
 * {@link PartitionStore} that keeps their versions. Blocks are filed by partition, so a partition's
 * blocks move, are copied and are dropped with it; within a partition, an id names one block.
 *
 * <p>Each block has a small {@code header} written and read back with it: the caller keeps there
 * what it needs to rebuild its own records after a restart (see {@link #headers}). The store does
 * not read it.
 *
 * <p>A store must:
 * <ul>
 *   <li>replace a block atomically: a reader, or a node restarted after a crash, finds the
 *       previous block or the new one, never a mix;</li>
 *   <li>detect a damaged block (truncated, flipped bits) when reading it, set it aside, and throw
 *       {@link CorruptBlockException} rather than return wrong bytes;</li>
 *   <li>refuse a write it cannot keep (disk full, size limit) with an {@link IOException}, leaving
 *       the previous block, if any, unchanged.</li>
 * </ul>
 *
 * <p>Concurrency: like the {@link PartitionStore}, Legio never calls two methods for the same
 * partition at the same time; calls for different partitions may run concurrently.
 *
 * <p>Built in: in memory (lost when the node stops), and on disk under the node's data directory
 * (kept across restarts). See {@code LegioConfig.Builder#fileStorage}.
 */
public interface BlockStore extends AutoCloseable {

    /// Stores `data` as block `id` of `partition`, replacing the block of that id. Returns once the store
    /// keeps the block as it promises (on disk: synced).
    ///
    /// @param partition zero-based partition holding the data
    /// @param id a non-empty name of letters, digits, `-` and `_`, at most 128 characters
    /// @param header metadata stored alongside the block
    /// @param data bytes of the block payload
    /// @throws IOException when the block cannot be kept; nothing changed then
    void write(int partition, String id, byte[] header, byte[] data) throws IOException;

    /// The data of block `id`, checked; `null` when the partition has no such block.
    ///
    /// @param partition zero-based partition holding the data
    /// @param id block identifier within this partition
    /// @return the stored block bytes, or `null` if absent
    /// @throws CorruptBlockException when the block is damaged: it is set aside, and missing from
    ///     then on
    /// @throws IOException when the block cannot be read now
    byte[] read(int partition, String id) throws IOException;

    /// Removes block `id`; nothing if there is none.
    ///
    /// @param partition zero-based partition holding the data
    /// @param id block identifier within this partition
    /// @throws IOException if the underlying I/O operation fails
    void delete(int partition, String id) throws IOException;

    /// Removes every block of the partition.
    ///
    /// @param partition zero-based partition holding the data
    /// @throws IOException if the underlying I/O operation fails
    void clear(int partition) throws IOException;

    /// The id and header of every block of the partition, without reading their data. A block found
    /// damaged on the way (truncated, unreadable header) is set aside and skipped.
    ///
    /// @param partition zero-based partition holding the data
    /// @param action callback receiving each block identifier and header
    /// @throws IOException if the underlying I/O operation fails
    void headers(int partition, BiConsumer<String, byte[]> action) throws IOException;

    /// {@return bytes the blocks take, headers and checksums included}
    long usedBytes();

    /// {@return number of blocks held}
    long blockCount();

    /** Releases files and locks; the blocks stay where the store keeps them. */
    @Override
    void close();

    /** Reject ids that are unsafe as file names, including on an in-memory store. */
    static void checkId(String id) {
        final int maxLength = 128;
        if (id.isEmpty() || id.length() > maxLength) {
            throw new IllegalArgumentException("A block id has 1 to " + maxLength + " characters: " + id);
        }
        for (int i = 0; i < id.length(); i++) {
            char c = id.charAt(i);
            boolean ok = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_';
            if (!ok) {
                throw new IllegalArgumentException("A block id has letters, digits, - and _ only: " + id);
            }
        }
    }
}
