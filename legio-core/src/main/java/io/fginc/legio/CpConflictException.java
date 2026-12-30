package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/**
 * A change computed by a function gave up, whether a {@linkplain CpMap#transact CP map transaction} or
 * a function given to a {@link CpAtomicLong}: on each of its attempts, another write changed what it
 * had read before it could commit. Nothing of the last attempt was applied, and no earlier attempt
 * was either. Usually a sign of many writers on the same few values: retry later, or spread the
 * writes over more keys.
 */
public final class CpConflictException extends LegioException {

    private final int attempts;

    /**
     * @param map      the map whose transaction gave up
     * @param attempts how many times the transaction ran
     */
    public CpConflictException(String map, int attempts) {
        super("Transaction on CP map " + map + " gave up after " + attempts + " attempt" + (attempts == 1 ? "" : "s")
                + ": each time, another write changed a key it had read");
        this.attempts = attempts;
    }

    /**
     * @param structure what kind of value the function changes, for the message, such as {@code
     *                  atomic long}
     * @param name      the name of that value
     * @param attempts  how many times the function ran
     */
    public CpConflictException(String structure, String name, int attempts) {
        super("The change of CP " + structure + " " + name + " by a function gave up after " + attempts + " attempt"
                + (attempts == 1 ? "" : "s") + ": each time, another write replaced the value it had read");
        this.attempts = attempts;
    }

    /// {@return how many times the transaction or the function ran before giving up}
    public int attempts() {
        return attempts;
    }
}
