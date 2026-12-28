package io.fginc.legio;

/// Completed request/reply exchanges initiated by one member on its current TCP connection.
/// Payload sizes include the Legio message envelope, excluding framing and TLS. For rates, compare
/// two samples from the same member generations and connection. Delays include remote handling.
///
/// @param connection connection sequence on the source, zero when no outbound connection exists
/// @param sampledNanos monotonic source clock, only differences on the same member are meaningful
/// @param requests completed exchanges since the connection opened
/// @param sentBytes request payload bytes for these exchanges
/// @param receivedBytes response payload bytes for these exchanges
/// @param elapsedNanos sum of round-trip durations
/// @param ageMillis age of the last response, or -1 before the first
public record TcpLinkStats(
        long connection,
        long sampledNanos,
        long requests,
        long sentBytes,
        long receivedBytes,
        long elapsedNanos,
        long ageMillis) {}
