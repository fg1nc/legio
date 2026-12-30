package io.fginc.legio;

/** Stops a member the way a killed process does: no hand over, no goodbye to the other members. */
public final class TestCrash {
    private TestCrash() {}

    public static LegioNode restart(LegioConfig config, java.util.function.Consumer<LegioNode> beforeJoin) {
        return LegioNode.start(new io.fginc.legio.internal.node.Node(config, QuerySupport.provider()), beforeJoin);
    }

    public static void crash(LegioNode node) {
        node.node().crash();
    }
}
