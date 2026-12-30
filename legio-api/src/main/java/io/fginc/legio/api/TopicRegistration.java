package io.fginc.legio.api;

/**
 * A registered {@link TopicListener}. Closing it stops its messages, without interrupting a callback that
 * has started: that one may still finish after {@code close} returns. Closing twice does nothing.
 */
public interface TopicRegistration extends AutoCloseable {
    @Override
    void close();
}
