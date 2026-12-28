package io.fginc.legio.files;

import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * The decision of one move between two directories, in the moves map under the move's id: the single
 * entry whose compare-and-set from {@code PREPARED} to {@code COMMITTED} makes the move happen.
 *
 * <pre>
 *   PREPARED ──commit (the mover)──► COMMITTED ──marks cleared──► removed
 *      └──abort (the mover on failure, or anyone the move is in the way of)──► ABORTED ──marks undone──► removed
 * </pre>
 *
 * <p>A mark whose move record is missing belongs to a move that never committed: a record is
 * removed only once its marks are cleared, and a commit needs the record.
 *
 * @param since epoch milliseconds of the last state change
 */
record MoveRecord(State state, long since, String fromDir, String fromName, String toDir, String toName) {

    enum State {
        PREPARED,
        COMMITTED,
        ABORTED
    }

    private static final byte FORMAT = 1;

    static MoveRecord prepared(long now, String fromDir, String fromName, String toDir, String toName) {
        return new MoveRecord(State.PREPARED, now, fromDir, fromName, toDir, toName);
    }

    MoveRecord in(State next, long now) {
        return new MoveRecord(next, now, fromDir, fromName, toDir, toName);
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeByte(state.ordinal());
            out.writeLong(since);
            out.writeUTF(fromDir);
            out.writeUTF(fromName);
            out.writeUTF(toDir);
            out.writeUTF(toName);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static MoveRecord decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            byte format = in.readByte();
            if (format != FORMAT) {
                throw new IOException("unknown move record format " + format);
            }
            State state = State.values()[in.readByte()];
            return new MoveRecord(state, in.readLong(), in.readUTF(), in.readUTF(), in.readUTF(), in.readUTF());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
