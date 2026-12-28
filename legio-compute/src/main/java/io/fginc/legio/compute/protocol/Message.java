package io.fginc.legio.compute.protocol;

import java.io.DataOutput;
import java.io.IOException;

/**
 * A message between nodes. Each layer declares its own messages next to its code, with a
 * {@link MessageType} that the node registers in the {@link Messenger}.
 */
public interface Message {

    /** Writes the fields; the type id is written by the {@link Messenger}. */
    void write(DataOutput out) throws IOException;
}
