package io.fginc.legio;

/// A point-in-time JVM observation for one cluster member. Counters describe the entire
/// Java process, so embedded members sharing the same JVM may report similar readings.
/// Negative values indicate unsupported or unavailable measurements.
///
/// @param uuid member that answered the request
/// @param generation process generation of that member
/// @param sampledAt Unix timestamp on the sampled member, in milliseconds
/// @param javaVersion runtime version without VM arguments or system properties
/// @param uptimeMs time since the JVM started, in milliseconds
/// @param cpuPercent process CPU usage relative to the available processors since the previous sample
/// @param heapUsed bytes currently used in the Java heap
/// @param heapMax maximum heap size in bytes
/// @param directBytes memory used by direct NIO buffers in bytes, excluding other native allocations
/// @param threads live platform threads, excluding virtual threads
/// @param collections sum of completed garbage collections since startup
/// @param collectionMs accumulated collection time in milliseconds across garbage collectors
public record JvmInfo(
        String uuid,
        long generation,
        long sampledAt,
        String javaVersion,
        long uptimeMs,
        int cpuPercent,
        long heapUsed,
        long heapMax,
        long directBytes,
        int threads,
        long collections,
        long collectionMs) {
    /// Optional local sampler, one instance per member. Implementations own sampling and caching.
    public interface Sampler {
        /// Returns a reading for this incarnation of the local member.
        JvmInfo sample(String uuid, long generation);
    }
}
