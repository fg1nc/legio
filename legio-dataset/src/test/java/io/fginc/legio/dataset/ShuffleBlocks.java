package io.fginc.legio.dataset;

import io.fginc.legio.dataset.ShuffleStore.BlockSource;
import io.fginc.legio.dataset.ShuffleStore.OutputId;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.List;

/** Whole shuffle blocks for tests, read and served a few bytes at a time to cross every boundary. */
final class ShuffleBlocks {

    /** The most bytes read or served at a time: smaller than most records. */
    static final int STEP = 7;

    private ShuffleBlocks() {}

    /** The whole block, read {@link #STEP} bytes at a time; {@code null} when the output is not there. */
    static byte[] block(ShuffleStore store, OutputId id, int partition) {
        ByteArrayOutputStream block = new ByteArrayOutputStream();
        while (true) {
            ShuffleStore.Slice slice = store.read(id, partition, block.size(), STEP);
            if (slice == null) {
                return null;
            }
            block.writeBytes(slice.bytes());
            if (block.size() >= slice.blockSize()) {
                return block.toByteArray();
            }
        }
    }

    /** Sources of {@code blocks}, each serving at most {@link #STEP} bytes at a time. */
    static List<BlockSource> sources(List<byte[]> blocks) {
        return blocks.stream().map(ShuffleBlocks::source).toList();
    }

    static BlockSource source(byte[] block) {
        return source(block, STEP);
    }

    /** A source of {@code block} serving at most {@code step} bytes at a time. */
    static BlockSource source(byte[] block, int step) {
        return new BlockSource() {
            private int offset;

            @Override
            public byte[] next(int max) {
                int end = (int) Math.min(block.length, offset + (long) Math.min(max, step));
                byte[] bytes = Arrays.copyOfRange(block, offset, end);
                offset = end;
                return bytes;
            }
        };
    }
}
