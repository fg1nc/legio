package io.fginc.legio.files;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * What the directories map holds for one directory, under its node id: its children by name. This is
 * the directory's index: listing it is one read, and creating, deleting or renaming a child is one
 * compare-and-set on it, so two writers in the same directory never lose each other's change.
 *
 * <p>A directory being deleted (or replaced by a move) is first <em>closed</em>: empty, it takes no
 * new child, but it still exists until its parent drops its name. A closed directory whose closer
 * went silent for the stale delay is reopened by whoever needs it.
 *
 * @param closedBy {@code null} while open; otherwise the token of the delete or move closing it
 * @param since    epoch milliseconds of the closing, 0 while open
 * @param children children by name, sorted
 */
record DirectoryRecord(String closedBy, long since, SortedMap<String, Child> children) {

    /** An empty, open directory: what a new directory, or the root before its first child, holds. */
    static final DirectoryRecord EMPTY = new DirectoryRecord(null, 0, new TreeMap<>());

    private static final byte FORMAT = 1;

    DirectoryRecord {
        children = Collections.unmodifiableSortedMap(new TreeMap<>(children));
    }

    /**
     * One name in a directory: the node it designates, possibly in the middle of a move.
     *
     * <p>A move between two directories marks the name it leaves ({@code leaving}) and the name it
     * takes ({@code arriving}, with the child it replaces), then commits by one compare-and-set on
     * its {@link MoveRecord}. Until the commit, readers see the source and the replaced target;
     * after it, the target only. The marks are then cleared.
     *
     * @param node      node id of the file or directory
     * @param directory whether the node is a directory
     * @param move      id of the move this name is part of, {@code null} for a settled name
     * @param incoming  for a move: true on the target name, false on the source name
     * @param replaced  on an incoming name, the settled child it replaces once the move commits, or {@code null}
     */
    record Child(String node, boolean directory, String move, boolean incoming, Child replaced) {

        static Child of(String node, boolean directory) {
            return new Child(node, directory, null, false, null);
        }

        Child leaving(String moveId) {
            return new Child(node, directory, moveId, false, null);
        }

        Child arriving(String moveId, Child replacedChild) {
            return new Child(node, directory, moveId, true, replacedChild);
        }

        /** The same node with no move. */
        Child settled() {
            return of(node, directory);
        }

        boolean moving() {
            return move != null;
        }

        /** What readers see under this name, given whether its move committed; {@code null}: nothing. */
        Child visible(boolean committed) {
            if (move == null) {
                return this;
            }
            if (incoming) {
                return committed ? settled() : replaced;
            }
            return committed ? null : settled();
        }
    }

    boolean closed() {
        return closedBy != null;
    }

    /** True if any child is part of a move. */
    boolean hasMoves() {
        return children.values().stream().anyMatch(Child::moving);
    }

    DirectoryRecord with(String name, Child child) {
        SortedMap<String, Child> next = new TreeMap<>(children);
        next.put(name, child);
        return new DirectoryRecord(closedBy, since, next);
    }

    DirectoryRecord without(String name) {
        SortedMap<String, Child> next = new TreeMap<>(children);
        next.remove(name);
        return new DirectoryRecord(closedBy, since, next);
    }

    DirectoryRecord closed(String token, long now) {
        return new DirectoryRecord(Objects.requireNonNull(token), now, children);
    }

    DirectoryRecord reopened() {
        return new DirectoryRecord(null, 0, children);
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(32 + children.size() * 64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeUTF(closedBy == null ? "" : closedBy);
            out.writeLong(since);
            out.writeInt(children.size());
            for (Map.Entry<String, Child> e : children.entrySet()) {
                out.writeUTF(e.getKey());
                writeChild(out, e.getValue());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static void writeChild(DataOutputStream out, Child c) throws IOException {
        out.writeUTF(c.node());
        out.writeBoolean(c.directory());
        out.writeUTF(c.move() == null ? "" : c.move());
        out.writeBoolean(c.incoming());
        out.writeBoolean(c.replaced() != null);
        if (c.replaced() != null) {
            writeChild(out, c.replaced());
        }
    }

    static DirectoryRecord decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IOException("unknown directory record format " + format);
            }
            String closedBy = in.readUTF();
            long since = in.readLong();
            int count = in.readInt();
            SortedMap<String, Child> children = new TreeMap<>();
            for (int i = 0; i < count; i++) {
                String name = in.readUTF();
                children.put(name, readChild(in));
            }
            return new DirectoryRecord(closedBy.isEmpty() ? null : closedBy, since, children);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Child readChild(DataInputStream in) throws IOException {
        String node = in.readUTF();
        boolean directory = in.readBoolean();
        String move = in.readUTF();
        boolean incoming = in.readBoolean();
        Child replaced = in.readBoolean() ? readChild(in) : null;
        return new Child(node, directory, move.isEmpty() ? null : move, incoming, replaced);
    }
}
