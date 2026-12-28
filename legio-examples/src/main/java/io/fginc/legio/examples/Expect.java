package io.fginc.legio.examples;

/**
 * What a demo states, checked: a demo calls {@link #that} where it tells the reader what they should
 * see, so that the smoke test fails if Legio stops doing it.
 */
public final class Expect {

    private Expect() {}

    /**
     * @throws IllegalStateException with {@code what} when {@code condition} is false
     */
    public static void that(boolean condition, String what) {
        if (!condition) {
            throw new IllegalStateException("Demo expectation failed: " + what);
        }
    }
}
