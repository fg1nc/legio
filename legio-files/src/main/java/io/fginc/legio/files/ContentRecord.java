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
 * Life of one content (the blocks of one version of a file), kept in the contents map under its id.
 *
 * <pre>
 *   WRITING ──commit──► LIVE ──last node gone──► RETIRED ──no reader left──► blocks and record removed
 *      └────────────── abort, or writer silent for staleAfter ──────────────────────┘
 * </pre>
 *
 * <p>Only the holder of this record decides when blocks may go: they are removed once the record is
 * {@code RETIRED} and holds no unexpired reader lease. A reader takes a lease before its first block
 * and may only take one on a {@code LIVE} record, so a content being read is never removed under it.
 *
 * @param state      where the content is in its life
 * @param since      epoch milliseconds of the last change: writer heartbeat, commit, retirement
 * @param nodes      ids of the file nodes pointing to this content (two for a moment when a node
 *                   is re-created while being published). A set rather than a count, so that an
 *                   update retried after a lost answer changes nothing.
 * @param blockCount blocks written; exact once {@code LIVE}, a lower bound while {@code WRITING}
 * @param leases     readers currently pinning this content
 */
record ContentRecord(State state, long since, List<String> nodes, int blockCount, List<Lease> leases) {

    enum State {
        WRITING,
        LIVE,
        RETIRED
    }

    /** A reader pinning the content until {@code expiresAt} (epoch milliseconds), renewed while it reads. */
    record Lease(String reader, long expiresAt) {}

    private static final byte FORMAT = 1;

    ContentRecord {
        nodes = List.copyOf(nodes);
        leases = List.copyOf(leases);
    }

    static ContentRecord writing(long now, int blockCount) {
        return new ContentRecord(State.WRITING, now, List.of(), blockCount, List.of());
    }

    /** Still being written, {@code blockCount} blocks stored at {@code now}. */
    ContentRecord heartbeat(long now, int newBlockCount) {
        return new ContentRecord(state, now, nodes, newBlockCount, leases);
    }

    /** Written completely, in {@code newBlockCount} blocks; no node points to it yet. */
    ContentRecord committed(long now, int newBlockCount) {
        return new ContentRecord(State.LIVE, now, List.of(), newBlockCount, leases);
    }

    /** One more node points to this content. */
    ContentRecord withNode(String node, long now) {
        return nodes.contains(node)
                ? this
                : new ContentRecord(
                        state,
                        now,
                        Stream.concat(nodes.stream(), Stream.of(node)).toList(),
                        blockCount,
                        leases);
    }

    /** {@code node} will not point to this content after all: removed, the state kept. */
    ContentRecord withoutNodeKept(String node, long now) {
        return nodes.contains(node)
                ? new ContentRecord(
                        state, now, nodes.stream().filter(n -> !n.equals(node)).toList(), blockCount, leases)
                : this;
    }

    /**
     * Only {@code kept} point to this content any more; with none left a live content retires.
     * Unchanged ({@code this}) when {@code kept} equals the current nodes.
     */
    ContentRecord withNodes(List<String> kept, long now) {
        if (kept.equals(nodes) && (state != State.LIVE || !kept.isEmpty())) {
            return this;
        }
        State next = kept.isEmpty() && state == State.LIVE ? State.RETIRED : state;
        return new ContentRecord(next, now, kept, blockCount, leases);
    }

    /** {@code node} no longer points to this content. */
    ContentRecord withoutNode(String node, long now) {
        return withNodes(nodes.stream().filter(n -> !n.equals(node)).toList(), now);
    }

    /** Abandoned before its commit: the blocks may go once no one reads them. */
    ContentRecord retired(long now) {
        return state == State.RETIRED ? this : new ContentRecord(State.RETIRED, now, List.of(), blockCount, leases);
    }

    /** Leases still valid at {@code now}. */
    List<Lease> liveLeases(long now) {
        return leases.stream().filter(l -> l.expiresAt() > now).toList();
    }

    /** This record with {@code reader}'s lease set to expire at {@code expiresAt}, expired leases dropped. */
    ContentRecord leased(String reader, long expiresAt, long now) {
        List<Lease> next = new ArrayList<>(
                liveLeases(now).stream().filter(l -> !l.reader().equals(reader)).toList());
        next.add(new Lease(reader, expiresAt));
        return new ContentRecord(state, since, nodes, blockCount, next);
    }

    /** This record without {@code reader}'s lease nor expired leases. */
    ContentRecord released(String reader, long now) {
        return new ContentRecord(
                state,
                since,
                nodes,
                blockCount,
                liveLeases(now).stream().filter(l -> !l.reader().equals(reader)).toList());
    }

    /** True when the blocks may be removed now: retired, and nobody reads them. */
    boolean removable(long now) {
        return state == State.RETIRED && liveLeases(now).isEmpty();
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeByte(state.ordinal());
            out.writeLong(since);
            out.writeInt(nodes.size());
            for (String p : nodes) {
                out.writeUTF(p);
            }
            out.writeInt(blockCount);
            out.writeInt(leases.size());
            for (Lease l : leases) {
                out.writeUTF(l.reader());
                out.writeLong(l.expiresAt());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static ContentRecord decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IOException("unknown content record format " + format);
            }
            State state = State.values()[in.readByte()];
            long since = in.readLong();
            int nodeCount = BoundedInput.count(in, 1);
            List<String> nodes = new ArrayList<>(nodeCount);
            for (int i = 0; i < nodeCount; i++) {
                nodes.add(in.readUTF());
            }
            int blockCount = in.readInt();
            int n = BoundedInput.count(in, 1);
            List<Lease> leases = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                leases.add(new Lease(in.readUTF(), in.readLong()));
            }
            return new ContentRecord(state, since, nodes, blockCount, leases);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
