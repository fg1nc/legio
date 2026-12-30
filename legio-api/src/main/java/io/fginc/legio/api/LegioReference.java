package io.fginc.legio.api;

/**
 * One value shared by the whole cluster and kept by a majority of its CP members: every reader sees
 * the last value written, and a conditional replacement has a single winner. Get it with
 * {@link Legio#atomicReference(String, Codec)}, the same way on a member and on an HTTP client.
 *
 * <pre>{@code
 * var primary = legio.atomicReference("billing-primary", Codec.TEXT);
 * if (primary.compareAndSet(null, "node-7")) {
 *     // this caller alone made the replacement
 * }
 * }</pre>
 *
 * <p><b>Initial value.</b> A reference holds {@code null} until it is written. Writing {@code null}
 * erases it, and {@code null} is a legal argument everywhere. The empty text is a value, not
 * {@code null}. The codec is never called with {@code null}.
 *
 * <p><b>Comparison.</b> {@link #compareAndSet} compares the encoded bytes (the UTF-8 form of what
 * {@link Codec#encode} returns), never {@code equals} nor the identity of objects, so that two JVMs
 * agree. The codec must therefore write equal values identically: one whose text varies (fields of an
 * unordered collection, a timestamp) makes a comparison answer {@code false} for a value that is
 * equal, and one that drops a detail makes it succeed for a value that differs. All the users of a
 * reference must share one codec. Only the current value counts, not the changes in between: a value
 * that went from A to B and back to A matches A. Put a version in the value when that matters.
 *
 * <p><b>Size.</b> The encoded value takes at most {@link #MAX_BYTES}. A longer one is refused with
 * {@link IllegalArgumentException} before anything is sent: keep large data in a map or a file, and
 * its key here.
 *
 * <p><b>Failures.</b> An operation needs a majority of the CP members. A change that got no answer in
 * time, or whose caller was interrupted, throws {@link UnknownOutcomeException}: it is applied once
 * or not at all, possibly shortly after the failure. Read the reference before trying again. Finding a
 * value that no other caller writes (one with an identifier) proves that the change took place. Any other
 * {@link LegioException} means that nothing changed. A comparison never answers {@code false} for a
 * replacement that it made. The interrupt flag of an interrupted caller stays set.
 *
 * @param <T> the type of the value in the application
 */
public interface LegioReference<T> {
    /** The longest encoded value, in UTF-8 bytes. */
    int MAX_BYTES = 64 * 1024;

    /**
     * The last value written by any caller, {@code null} if there is none.
     *
     * @throws LegioException if a majority does not answer in time
     */
    T get();

    /**
     * Replaces the value, whatever it was. {@code null} erases it.
     *
     * @throws UnknownOutcomeException if the answer was lost
     */
    void set(T value);

    /**
     * Replaces the value and answers the one it replaced, in one step. When the codec cannot read the
     * replaced value, its exception reaches the caller although the replacement took place.
     *
     * @throws UnknownOutcomeException if the answer was lost
     */
    T getAndSet(T value);

    /**
     * Replaces the value only if its encoded form is the one of {@code expected}, in one step.
     *
     * @param expected the value to replace, {@code null} for a reference without a value
     * @param update   the new value, {@code null} to erase it
     * @return whether the value was replaced
     * @throws UnknownOutcomeException if the answer was lost
     */
    boolean compareAndSet(T expected, T update);

    /**
     * The text reference {@code text} seen through {@code codec}. Encoding and decoding run in the
     * caller's JVM.
     */
    static <T> LegioReference<T> encoded(LegioReference<String> text, Codec<T> codec) {
        return new EncodedReference<>(text, codec);
    }
}
