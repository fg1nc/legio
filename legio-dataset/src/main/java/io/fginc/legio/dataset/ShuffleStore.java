package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * The map outputs of shuffles that this member wrote, and the format of their blocks. Each map task
 * writes one output, split into one block per reduce partition; a reduce task reads its block of
 * every output, here or from other members, a range at a time, and merges their records.
 *
 * <p>An output lives as long as its job, or until this process stops: a job whose outputs are lost
 * computes them again from its plan. Implementations are thread-safe.
 */
public interface ShuffleStore {

    /** Starts the output {@code id}, with {@code partitions} reduce partitions. */
    Writer writer(OutputId id, int partitions);

    /**
     * At most {@code max} bytes of the block of {@code partition} of the committed output {@code id},
     * from byte {@code offset}, with the size of the block; {@code null} when the output is not here
     * or {@code offset} is past the end of the block. A block is read a range at a time: never whole
     * on the heap, whatever its size.
     */
    Slice read(OutputId id, int partition, long offset, int max);

    /**
     * The records of the blocks of one reduce partition, from several outputs: each block is read
     * from its source {@code range} bytes at a time (more for a record that does not fit), as the
     * records are consumed, so that reading holds about {@code blocks.size() * range} bytes of
     * blocks. A source that fails makes the iterator throw an {@link java.io.UncheckedIOException}
     * around its {@link IOException}.
     */
    Iterator<Record> records(List<BlockSource> blocks, int range);

    /** Drops every output of {@code job}. */
    void release(String job);

    /**
     * Drops the output {@code id}, when it is here: an output the job will never read, such as the
     * one of a task that a copy of it beat. A block asked for it afterwards is {@code null}.
     */
    void release(OutputId id);

    /** The jobs that have outputs here. */
    Set<String> jobs();

    /** One map task's output; nothing is visible before {@link #commit}. */
    interface Writer {

        /** Adds a record to reduce partition {@code partition}. */
        void add(int partition, byte[] key, byte[] value) throws IOException;

        /** Makes the output readable; returns the size in bytes of each block. */
        long[] commit() throws IOException;

        /** Forgets what was written. */
        void abort();
    }

    /**
     * Bytes of a block read from {@code offset}.
     *
     * @param blockSize the size of the whole block
     * @param bytes     the bytes read, none at the end of the block
     */
    record Slice(long blockSize, byte[] bytes) {}

    /** A block being read in order, a range of bytes at a time: from this member or from another. */
    interface BlockSource {

        /**
         * The next bytes of the block: from 1 to {@code max} of them, none at its end.
         *
         * @throws IOException when the block cannot be read any more (its member left, the output
         *                     was lost)
         */
        byte[] next(int max) throws IOException;
    }

    /**
     * One map task's output. {@code attempt} tells two runs of the same task apart: a job reads only
     * the attempt it recorded, never a late one.
     */
    record OutputId(String job, int shuffle, int mapPartition, long attempt) {}
}
