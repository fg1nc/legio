package io.fginc.legio.api;

import java.io.IOException;

/** Single-reader stream. Always close it, including after a cancelled wait. */
public interface LegioFeed<E> extends AutoCloseable {
    /** Returns null periodically while idle. */
    Message<E> poll() throws IOException, InterruptedException;

    @Override
    void close();

    /** What a feed delivers: a message, or {@link Services.Kind#LOST} for messages that are gone. */
    interface Message<E> {
        /** The next sequence: pass it to {@link LegioTopic#subscribe(long)} to go on after this message. */
        long cursor();

        Services.Kind kind();

        /** Null when {@link #kind()} is {@link Services.Kind#LOST}. */
        E value();

        /** How many messages were lost. A negative count means an unknown gap. */
        long count();
    }
}
