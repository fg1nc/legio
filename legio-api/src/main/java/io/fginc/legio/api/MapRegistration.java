package io.fginc.legio.api;

/** A registered {@link MapListener} or {@link ItemListener}. Closing it stops its events; closing twice does nothing. */
public interface MapRegistration extends AutoCloseable {
    @Override
    void close();
}
