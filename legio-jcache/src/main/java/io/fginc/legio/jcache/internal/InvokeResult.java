package io.fginc.legio.jcache.internal;

/**
 * What {@link PrimaryInvoke} sends back from the primary of a key.
 *
 * @param result         what the processor returned
 * @param needLoad       the processor read an absent value with read-through: the caller loads it
 *                       and sends the processor again with the value
 * @param hit            the key had a live value
 * @param operation      what the processor did ({@link EntryState.Operation#ordinal()})
 * @param removedVersion the version of the value removed, when the processor removed one
 * @param writtenVersion the version of the value written, 0 when none
 * @param failure        what the processor threw, already as the cache throws it; {@code null}
 *                       when it returned
 */
public record InvokeResult(
        Object result,
        boolean needLoad,
        boolean hit,
        int operation,
        long removedVersion,
        long writtenVersion,
        Failure failure) {

    public EntryState.Operation op() {
        return EntryState.Operation.values()[operation];
    }
}
