package io.fginc.legio;

import io.fginc.legio.internal.node.Node;

/// Access to the simulated failures and stores used by cross-module integration tests.
public final class TestMember {
    public static Object decode(byte[] bytes) throws Exception {
        return TaskCodec.decode(bytes, io.fginc.legio.internal.serial.SerialFilter.DEFAULT);
    }

    private TestMember() {}

    public static Node node(LegioNode member) {
        return member.node();
    }
}
