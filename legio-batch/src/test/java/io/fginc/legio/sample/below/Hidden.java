package io.fginc.legio.sample.below;

/// Below a package that frozen code may see.
public final class Hidden {
    private Hidden() {}

    public static long value() {
        return 1;
    }
}
