package io.fginc.legio.internal.net;

import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;

/** Response to a request the receiver could not handle. */
public record Failure(String message) implements Message {

    /**
     * The message of a node that is stopping and refused a request without running it. Its text is
     * part of the protocol: every generation answers it, and {@link Messenger#call} recognizes it.
     */
    public static final String NODE_STOPPED = "node stopped";

    public static final MessageType<Failure> TYPE =
            new MessageType<>(2, Failure.class, in -> new Failure(in.readUTF()));

    @Override
    public void write(DataOutput out) throws IOException {
        String text = String.valueOf(message);
        out.writeUTF(text.length() > 4000 ? text.substring(0, 4000) : text);
    }
}
