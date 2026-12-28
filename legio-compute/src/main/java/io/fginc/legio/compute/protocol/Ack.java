package io.fginc.legio.compute.protocol;

import java.io.DataOutput;

/** Empty response: the request was handled. */
public record Ack() implements Message {

    public static final MessageType<Ack> TYPE = new MessageType<>(1, Ack.class, in -> new Ack());

    @Override
    public void write(DataOutput out) {}
}
