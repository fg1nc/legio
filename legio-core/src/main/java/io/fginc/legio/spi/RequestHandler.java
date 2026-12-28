package io.fginc.legio.spi;

/** Turns a request payload into its response payload. Must not throw: errors are encoded in the response. */
@FunctionalInterface
public interface RequestHandler {

    /// Processes an encoded request and returns an encoded response, including any error. Implementations
    /// must handle exceptions internally.
    ///
    /// @param request encoded request without transport framing
    /// @return the encoded response or error
    byte[] handle(byte[] request);
}
