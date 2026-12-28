package io.fginc.legio.files;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Who uses one stored block, kept in the refs map under the block's hash. A block is shared by
 * every content that holds the same bytes; it is stored once, under {@code <hash>:<generation>}.
 *
 * <pre>
 *   first holder ──► generation g, not stored ──writer stores──► stored ──last holder gone──►
 *   generation g+1, not stored, g dead ──g deleted on every copy──► record removed
 * </pre>
 *
 * <p>When the last holder leaves, the current generation is retired at once: a writer that comes
 * afterwards gets a new generation and stores its own copy under a new key, so deleting the dead
 * generation can never remove bytes a new holder relies on. A dead generation is deleted by
 * whoever retired it, or by the sweep when that one died; deleting it twice is harmless.
 *
 * @param generation the key suffix of the current copy
 * @param stored     whether the current generation's bytes are stored: a new holder then stores nothing
 * @param dead       retired generations whose bytes may still be on some copy
 * @param holders    contents using the block. A set rather than a count, so that an update retried
 *                   after a lost answer changes nothing, and the sweep can find holders that died.
 */
record BlockRef(long generation, boolean stored, List<Long> dead, List<Holder> holders) {

    /** A content using the block, since {@code since} (epoch milliseconds). */
    record Holder(String content, long since) {}

    private static final byte FORMAT = 1;

    BlockRef {
        dead = List.copyOf(dead);
        holders = List.copyOf(holders);
    }

    /** No holder, nothing stored. */
    static BlockRef empty() {
        return new BlockRef(0, false, List.of(), List.of());
    }

    /** The block key of the current generation. */
    String key(String hash) {
        return key(hash, generation);
    }

    static String key(String hash, long generation) {
        return hash + ":" + generation;
    }

    boolean holds(String content) {
        return holders.stream().anyMatch(h -> h.content().equals(content));
    }

    /** {@code content} uses the block; unchanged if it already did. */
    BlockRef withHolder(String content, long now) {
        return holds(content)
                ? this
                : new BlockRef(
                        generation,
                        stored,
                        dead,
                        Stream.concat(holders.stream(), Stream.of(new Holder(content, now)))
                                .toList());
    }

    /**
     * {@code content} no longer uses the block; unchanged if it did not. Without holders left, the
     * current generation becomes dead (even when not marked stored: a writer may have stored it
     * and died before saying so).
     */
    BlockRef withoutHolder(String content) {
        if (!holds(content)) {
            return this;
        }
        List<Holder> left =
                holders.stream().filter(h -> !h.content().equals(content)).toList();
        if (!left.isEmpty()) {
            return new BlockRef(generation, stored, dead, left);
        }
        return new BlockRef(
                generation + 1,
                false,
                Stream.concat(dead.stream(), Stream.of(generation)).toList(),
                List.of());
    }

    /** Generation {@code g}'s bytes are stored; unchanged if {@code g} is no longer current. */
    BlockRef storedAt(long g) {
        return g == generation && !stored ? new BlockRef(generation, true, dead, holders) : this;
    }

    /** Generation {@code g} is deleted everywhere. */
    BlockRef withoutDead(long g) {
        return dead.contains(g)
                ? new BlockRef(
                        generation, stored, dead.stream().filter(d -> d != g).toList(), holders)
                : this;
    }

    /** True when the record may go: nobody uses the block and no dead copy is left to delete. */
    boolean removable() {
        return holders.isEmpty() && dead.isEmpty();
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeLong(generation);
            out.writeBoolean(stored);
            out.writeInt(dead.size());
            for (long d : dead) {
                out.writeLong(d);
            }
            out.writeInt(holders.size());
            for (Holder h : holders) {
                out.writeUTF(h.content());
                out.writeLong(h.since());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static BlockRef decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IOException("unknown block ref format " + format);
            }
            long generation = in.readLong();
            boolean stored = in.readBoolean();
            int deadCount = BoundedInput.count(in, 1);
            List<Long> dead = new ArrayList<>(deadCount);
            for (int i = 0; i < deadCount; i++) {
                dead.add(in.readLong());
            }
            int n = BoundedInput.count(in, 1);
            List<Holder> holders = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                holders.add(new Holder(in.readUTF(), in.readLong()));
            }
            return new BlockRef(generation, stored, dead, holders);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
