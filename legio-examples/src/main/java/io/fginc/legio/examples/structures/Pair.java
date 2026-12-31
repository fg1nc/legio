package io.fginc.legio.examples.structures;

import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Expect;

/** Two members of one demo cluster, for the demos of the distributed structures. */
final class Pair {
    private Pair() {}

    @FunctionalInterface
    interface Example {
        void run(LegioNode a, LegioNode b) throws Exception;
    }

    /** Starts members {@code a} and {@code b}, shows {@code step}, runs {@code example}, stops both. */
    static void run(DemoOutput out, String step, Example example) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            out.step(step);
            example.run(a, b);
        }
    }

    /** Shows {@code actual}, checked against {@code expected}. */
    static void show(DemoOutput out, Object expected, Object actual) {
        Expect.that(java.util.Objects.equals(expected, actual), "expected " + expected + ", got " + actual);
        out.println(actual);
    }
}
