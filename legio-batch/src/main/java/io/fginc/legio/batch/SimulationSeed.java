package io.fginc.legio.batch;

import java.io.Serializable;

/// A simulation seed shared by every worker. Use a fresh generator per index and
/// consume results in cursor order for stable reductions.
///
/// @param globalSeed seed shared by every worker in the simulation
public record SimulationSeed(long globalSeed) implements Serializable {
    /// Derives the seed for an absolute index, independent of packet boundaries and retries.
    /// Addition wraps modulo 2^64, preserving distinct seeds within the simulation.
    ///
    /// @param index non-negative absolute index
    /// @return the per-index seed
    /// @throws IllegalArgumentException if the index is negative
    public long forIndex(long index) {
        if (index < 0) throw new IllegalArgumentException("Expected a non-negative index");
        return globalSeed + index;
    }
}
