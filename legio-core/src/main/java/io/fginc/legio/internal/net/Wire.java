package io.fginc.legio.internal.net;

import io.fginc.legio.spi.Address;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Encoding of the field types messages share. Nullable fields carry a presence flag.
 *
 * <p>Until Legio is first released, message formats may change freely: a cluster runs a single
 * version (see "Formats and versions" in docs/ARCHITECTURE.md).
 */
public final class Wire extends io.fginc.legio.engine.Fields {
    private Wire() {}

    public static void writeAddress(DataOutput out, Address a) throws IOException {
        out.writeBoolean(a != null);
        if (a != null) {
            out.writeUTF(a.host());
            out.writeInt(a.port());
        }
    }

    public static Address readAddress(DataInput in) throws IOException {
        return in.readBoolean() ? new Address(in.readUTF(), in.readInt()) : null;
    }
}
