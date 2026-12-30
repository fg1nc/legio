package io.fginc.legio.api;

/**
 * A registered listener of a map, a queue, a set or a topic. Closing it stops its calls, without interrupting a
 * callback that has started: that one may still finish after {@code close} returns. Closing twice does nothing.
 */
public interface Registration extends AutoCloseable {
    @Override
    void close();
}
