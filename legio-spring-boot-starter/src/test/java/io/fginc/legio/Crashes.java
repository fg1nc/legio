package io.fginc.legio;

/** Stops a node as a killed process would, for the tests of the starter. */
public final class Crashes {
    private Crashes() {}

    /** No hand-over, no goodbye: the others find out the node is gone. */
    public static void crash(LegioNode node) {
        node.node().crash();
    }
}
