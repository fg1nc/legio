package io.fginc.legio.spi;

/**
 * Traces one single-key operation, including routing and retries. The only argument
 * is the operation kind (e.g. Get). Map names, keys, values and exceptions stay private.
 * Implementations must support concurrent calls and should not block.
 */
@FunctionalInterface
public interface MapTracer {
    /// Starts a span in the caller's context.
    ///
    /// @param operation kind of single-key map operation being traced
    /// @return a span covering routing and retries
    Span start(String operation);

    /// Starts the span of an asynchronous operation, a batch included, in the caller's context. The caller
    /// goes on meanwhile: the span ends on another thread and must not become current on this one.
    /// By default, asynchronous operations have no span.
    ///
    /// @param operation kind of map operation being traced
    /// @return a span that ends once, on any thread
    default Span startDetached(String operation) {
        return successful -> {};
    }

    /** Completed once, on the initiating thread for the spans of {@link #start}. */
    @FunctionalInterface
    interface Span {
        /// Finishes the operation span once, reporting whether the operation completed successfully.
        ///
        /// @param successful whether the operation completed normally
        void end(boolean successful);
    }
}
