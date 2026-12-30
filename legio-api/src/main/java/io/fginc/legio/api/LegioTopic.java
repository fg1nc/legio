package io.fginc.legio.api;

import java.io.IOException;

/** A topic that keeps its last messages, on a member and through a client. Every subscriber reads all of them. */
public interface LegioTopic<E> {
    /** Returns the sequence of the message. */
    long publish(E message) throws IOException, InterruptedException;

    /** Resume at the next expected sequence, or use -1 for the oldest retained message. */
    LegioFeed<E> subscribe(long next) throws IOException, InterruptedException;

    /** Starts at the oldest retained message. */
    default LegioFeed<E> subscribe() throws IOException, InterruptedException {
        return subscribe(-1);
    }
}
