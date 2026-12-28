package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/**
 * A {@linkplain CpMap#transact CP map transaction} gave up: on each of its attempts, another write
 * changed a key it had read before it could commit. Nothing of the last attempt was applied, and no
 * earlier attempt was either. Usually a sign of many writers on the same few keys: retry later, with
 * more attempts, or spread the writes over more keys.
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

    /// {@return how many times the transaction ran before giving up}
    public int attempts() {
        return attempts;
    }
}
