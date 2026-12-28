package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

/**
 * Map outputs on the heap. A block is its records one after the other, each as
 * {@code int length | key | int length | value}, length {@code -1} for no key. Records are read in
 * the order they were written, block after block: no sorting, no spilling.
 */
public final class MemoryShuffleStore implements ShuffleStore {

    private final ConcurrentMap<OutputId, byte[][]> outputs = new ConcurrentHashMap<>();

    @Override
    public Writer writer(OutputId id, int partitions) {
        return new Writer() {
            private final ByteArrayOutputStream[] blocks = new ByteArrayOutputStream[partitions];

            @Override
            public void add(int partition, byte[] key, byte[] value) throws IOException {
                if (blocks[partition] == null) {
                    blocks[partition] = new ByteArrayOutputStream();
                }
                DataOutputStream out = new DataOutputStream(blocks[partition]);
                writeBytes(out, key);
                writeBytes(out, value);
            }

            @Override
            public long[] commit() {
                byte[][] done = new byte[partitions][];
                long[] sizes = new long[partitions];
                for (int p = 0; p < partitions; p++) {
                    done[p] = blocks[p] == null ? new byte[0] : blocks[p].toByteArray();
                    sizes[p] = done[p].length;
                }
                outputs.put(id, done);
                return sizes;
            }

            @Override
            public void abort() {
                Arrays.fill(blocks, null);
            }
        };
    }

    @Override
    public Slice read(OutputId id, int partition, long offset, int max) {
        byte[][] output = outputs.get(id);
        if (output == null || offset < 0 || offset > output[partition].length || max < 1) {
            return null;
        }
        byte[] block = output[partition];
        int end = (int) Math.min(block.length, offset + max);
        return new Slice(block.length, Arrays.copyOfRange(block, (int) offset, end));
    }

    @Override
    public Iterator<Record> records(List<BlockSource> blocks, int range) {
        return new Iterator<>() {
            private int block;
            private BlockRecords current;
            private Record next;

            @Override
            public boolean hasNext() {
                try {
                    while (next == null) {
                        if (current == null) {
                            if (block == blocks.size()) {
                                return false;
                            }
                            current = new BlockRecords(blocks.get(block++), range);
                        }
                        next = current.next();
                        if (next == null) {
                            current = null;
                        }
                    }
                    return true;
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public Record next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                Record record = next;
                next = null;
                return record;
            }
        };
    }

    @Override
    public void release(String job) {
        outputs.keySet().removeIf(id -> id.job().equals(job));
    }

    @Override
    public void release(OutputId id) {
        outputs.remove(id);
    }

    @Override
    public Set<String> jobs() {
        return outputs.keySet().stream().map(OutputId::job).collect(Collectors.toUnmodifiableSet());
    }

    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        if (bytes == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }
}
