package io.fginc.legio.reports.spi;

import io.fginc.legio.LegioNode;
import io.fginc.legio.spi.MapTracer;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;

/** What a launcher sends to an observability tool while its member runs. It never stops or slows the member. */
public interface Telemetry extends AutoCloseable {

    /**
     * What traces the map operations of the member, to give to its configuration before it starts.
     *
     * @return empty when no trace is sent: the member then does nothing more for each operation
     */
    default Optional<MapTracer> mapTracer() {
        return Optional.empty();
    }

    /**
     * Attaches what this thread does to the trace of the request it answers. Call it once the caller is
     * authorized: the trace decides whether its operations are sent.
     *
     * @param header the value of a request header by its name, null when it is absent
     * @return to close on the same thread, when the request is answered
     */
    default Scope received(UnaryOperator<String> header) {
        return () -> {};
    }

    /** The time a thread spends on a request. */
    interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    /** The member runs: what is sent from now on, and what was kept since the start, carries its identity. */
    void joined(LegioNode node);

    /** Sends what is left, for a few seconds at most. */
    @Override
    void close();

    /** Found with {@link java.util.ServiceLoader}. */
    interface Provider {
        /**
         * Starts before the member, so that a failed start is reported too.
         *
         * @param environment the launcher's variables, options applied
         * @return empty when the variables name no destination
         * @throws IllegalArgumentException for a wrong setting; the message never holds a secret
         */
        Optional<Telemetry> start(Map<String, String> environment);
    }
}
