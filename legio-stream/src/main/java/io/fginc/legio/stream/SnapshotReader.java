package io.fginc.legio.stream;

import java.io.InputStream;
import java.util.Objects;
import java.util.function.IntFunction;

/**
 * Reads back a snapshot {@link SnapshotWriter} cut in pieces, one piece in memory at a time. It ends
 * after the piece marked as the last one; a missing piece before that is an error, never an end.
 */
final class SnapshotReader extends InputStream {

    private final IntFunction<byte[]> pieces;
    private byte[] piece;
    private int position;
    private int index;

    /**
     * Reads the first piece.
     *
     * @param pieces gives a piece by its index; throws when it is missing
     */
    SnapshotReader(IntFunction<byte[]> pieces) {
        this.pieces = pieces;
        next();
    }

    @Override
    public int read() {
        return more() ? piece[position++] & 0xff : -1;
    }

    @Override
    public int read(byte[] b, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, b.length);
        if (length == 0) {
            return 0;
        }
        if (!more()) {
            return -1;
        }
        int n = Math.min(length, piece.length - position);
        System.arraycopy(piece, position, b, offset, n);
        position += n;
        return n;
    }

    private boolean more() {
        while (position == piece.length) {
            if (last(piece)) {
                return false;
            }
            next();
        }
        return true;
    }

    private void next() {
        piece = pieces.apply(index++);
        position = 1;
    }

    /** Whether no piece follows {@code piece}. */
    static boolean last(byte[] piece) {
        return piece[0] == SnapshotWriter.LAST;
    }
}
