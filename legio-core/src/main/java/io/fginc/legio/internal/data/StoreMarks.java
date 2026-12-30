package io.fginc.legio.internal.data;

import io.fginc.legio.spi.Versioned;

/**
 * What a version of a write-behind map must do to the external store when it is queued there again, long after the
 * write: a suffix of its writer, so that it follows the version on every copy, in the journal and in the backups.
 * The writer only breaks ties between versions, and one member never writes two versions of a key at one time.
 */
final class StoreMarks {

    private static final String TRANSIENT = "/t";
    private static final String DELETION = "/d";

    private StoreMarks() {}

    /** A value that must stay out of the store. */
    static boolean isTransient(Versioned version) {
        return version.writer().endsWith(TRANSIENT);
    }

    /** A removal that must reach the store; the marker of an evicted, expired or cleared entry is not one. */
    static boolean isDeletion(Versioned version) {
        return version.removed() && version.writer().endsWith(DELETION);
    }

    /** {@code written} by {@code operation} over {@code current}, marked for the store. */
    static Versioned mark(MapOperation operation, Versioned current, Versioned written) {
        if (operation.reachesStore()) {
            return written.removed() ? marked(written, DELETION) : written;
        }
        if (written.removed()) return written; // evicted: the marker of the version it was
        boolean stays = operation instanceof MapOperation.Transient
                || !operation.changesValue() && current != null && isTransient(current);
        return stays ? marked(written, TRANSIENT) : written;
    }

    private static Versioned marked(Versioned version, String mark) {
        return new Versioned(version.value(), version.timestamp(), version.writer() + mark, version.expiry());
    }

    /** {@code version}, its writer the id of the member alone; same value array. */
    static Versioned unmarked(Versioned version) {
        String writer = version.writer();
        if (!writer.endsWith(TRANSIENT) && !writer.endsWith(DELETION)) return version;
        String member = writer.substring(0, writer.length() - TRANSIENT.length());
        return new Versioned(version.value(), version.timestamp(), member, version.expiry());
    }
}
