package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.api.SortedRecords;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * The records of one piece of a split partition: those whose key {@link Adaptation#pieceOf} sends to
 * it. Every record of a key falls in the same piece; sorted records stay sorted.
 */
final class Pieces {

    private Pieces() {}

    /** The records of {@code records} that belong to piece {@code piece} of {@code pieces}. */
    static Iterator<Record> of(Iterator<Record> records, int piece, int pieces) {
        return records instanceof SortedRecords
                ? new SortedPiece(records, piece, pieces)
                : new Piece(records, piece, pieces);
    }

    private static class Piece implements Iterator<Record> {
        private final Iterator<Record> records;
        private final int piece;
        private final int pieces;
        private Record next;

        Piece(Iterator<Record> records, int piece, int pieces) {
            this.records = records;
            this.piece = piece;
            this.pieces = pieces;
        }

        @Override
        public boolean hasNext() {
            while (next == null && records.hasNext()) {
                Record r = records.next();
                if (Adaptation.pieceOf(r.key(), pieces) == piece) {
                    next = r;
                }
            }
            return next != null;
        }

        @Override
        public Record next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Record r = next;
            next = null;
            return r;
        }
    }

    private static final class SortedPiece extends Piece implements SortedRecords {
        SortedPiece(Iterator<Record> records, int piece, int pieces) {
            super(records, piece, pieces);
        }
    }
}
