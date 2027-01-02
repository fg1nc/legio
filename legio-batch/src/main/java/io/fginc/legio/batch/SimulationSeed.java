package io.fginc.legio.batch;

import java.io.Serializable;

/// A simulation seed shared by every worker. Use a fresh generator per index and
/// consume results in cursor order for stable reductions. Neighbouring global seeds give
/// unrelated draws, so replications can simply use 1, 2, 3...
///
/// @param globalSeed seed shared by every worker in the simulation
public record SimulationSeed(long globalSeed) implements Serializable {
    /// Derives the seed for an absolute index, independent of packet boundaries and retries.
    /// Two indices of a simulation never share a seed. The derivation is part of the contract:
    /// the same global seed and index give the same seed on every version of Legio.
    ///
    /// The draws come from the generator, so from the JDK. Run every member on the same one:
    /// `SplittableRandom` does not promise the same sequence from one JDK to the next, and
    /// `nextGaussian` changed in JDK 22. Use `StrictMath` rather than `Math` for the same bits on
    /// every machine.
    ///
    /// Distinct seeds are not disjoint sequences: every `new SplittableRandom(seed)` walks the same
    /// cycle of 2^64 values from its own start. With N indices of L draws, expect about N²L/2^64 pairs
    /// that share part of their draws: 54 for a billion indices of 1,000 draws. The effect on a mean
    /// is negligible.
    ///
    /// @param index non-negative absolute index
    /// @return the per-index seed
    /// @throws IllegalArgumentException if the index is negative
    public long forIndex(long index) {
        if (index < 0) throw new IllegalArgumentException("Expected a non-negative index");
        // Both steps matter: without the inner one, seed 1 at index 1 would equal seed 2 at index 0.
        return mix(mix(globalSeed) + index);
    }

    /// The SplitMix64 finalizer, a bijection on 64 bits.
    private static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }
}
