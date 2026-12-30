package io.fginc.legio.api;

/**
 * A {@link LegioRingBuffer} no longer holds what follows a position: newer elements took the place of the
 * ones there, or a failure lost them. Reading the same position again fails again. Go on from
 * {@link #resumeAt()} to accept the gap.
 */
public final class SequenceGoneException extends LegioException {
    private static final long serialVersionUID = 1L;

    private final long requested;
    private final long oldest;
    private final long resumeAt;

    public SequenceGoneException(String buffer, long requested, long oldest, long resumeAt) {
        super("Elements of " + buffer + " from sequence " + requested + " on are gone. The oldest kept is " + oldest
                + ". Resume at " + resumeAt);
        this.requested = requested;
        this.oldest = oldest;
        this.resumeAt = resumeAt;
    }

    /** The position given to the read. */
    public long requested() {
        return requested;
    }

    /** The oldest sequence kept, 0 for an empty buffer. */
    public long oldest() {
        return oldest;
    }

    /**
     * Where to read next: the first element kept after the gap, or the place of the next element when none
     * is left. Equal to {@link #oldest()} after an overwrite. Greater when elements were lost in the middle:
     * the reader already had those before the gap.
     */
    public long resumeAt() {
        return resumeAt;
    }
}
