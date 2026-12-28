package io.fginc.legio;

/**
 * Local TCP activity across all connections, including TLS. Counters start at zero with the
 * transport. A concurrent snapshot can observe different connections and counters at slightly
 * different times.
 *
 * @param queuedBytes           bytes of request and response frames waiting for a sender, headers
 *                              included; excludes batches being written and socket buffers
 * @param stalledWriteClosures  connections closed because a write stopped advancing
 * @param reconnects            successful outbound connections to one of the last 1024 distinct
 *                              addresses successfully dialled by this member
 * @param responses             outgoing requests that received a response before failing or timing out
 * @param requestNanos          total nanoseconds for those requests, from submission on an open
 *                              connection to receipt of the complete response, including queueing
 *                              and remote processing but excluding connection setup
 */
public record TcpStats(
        long queuedBytes, long stalledWriteClosures, long reconnects, long responses, long requestNanos) {}
