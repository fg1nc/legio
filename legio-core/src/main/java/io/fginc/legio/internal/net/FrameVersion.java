package io.fginc.legio.internal.net;

import java.io.DataInput;
import java.io.IOException;

/**
 * The format of the frames on one connection, apart from {@link ClusterProtocol}. Version 1 is
 * implicit. Validate explicit versions before decoding the payload.
 */
public final class FrameVersion {
    private FrameVersion() {}

    static int headerSize(byte version) {
        return version == 1 ? 9 : 10;
    }

    public static void check(byte negotiated, DataInput in) throws IOException {
        if (negotiated == 1) return;
        int actual = in.readUnsignedByte();
        if (actual != negotiated)
            throw new HandshakeException(
                    HandshakeException.Reason.VERSION,
                    "Refused Legio message version " + actual + ", negotiated " + negotiated);
    }
}
