package io.fginc.legio;

/** Stops a node of a test as a killed process would: no hand-over of its partitions, no goodbye. */
public final class Crash {

    private Crash() {}

    public static void crash(LegioNode node) {
        node.node().crash();
    }
}
