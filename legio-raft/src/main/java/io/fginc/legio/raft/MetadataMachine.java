package io.fginc.legio.raft;

import io.fginc.legio.spi.StateMachine;
import java.util.function.Supplier;

/**
 * The state machine of the {@value #GROUP} group, which every member asks for at start: the CP
 * members form it as soon as they agree on their list, elect its leader and replace a CP member
 * that left for good, before any structure is used. It keeps no state; its log holds the leaders'
 * terms and the membership changes.
 */
public final class MetadataMachine implements StateMachine {

    /** The name of the group. */
    public static final String GROUP = "metadata";

    private static final byte[] NOTHING = new byte[0];

    @Override
    public byte[] apply(long index, long time, byte[] command) {
        return NOTHING;
    }

    @Override
    public void check(byte[] command) {
        throw new IllegalArgumentException("The " + GROUP + " group takes no command");
    }

    @Override
    public byte[] query(byte[] query) {
        return NOTHING;
    }

    @Override
    public Supplier<byte[]> captureSnapshot() {
        return () -> NOTHING;
    }

    @Override
    public void restore(byte[] snapshot) {
        // nothing kept
    }
}
