package io.fginc.legio;

/** A registered {@link EntryListener}; closing it stops its events. Closing twice does nothing. */
public interface ListenerRegistration extends AutoCloseable {

    @Override
    void close();
}
