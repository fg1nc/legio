package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class SimulationSeedTest {
    @Test
    void seedUsesAbsoluteIndexEvenAcrossOverflow() {
        assertEquals(2026L, new SimulationSeed(2026).forIndex(0));
        assertEquals(3027L, new SimulationSeed(2026).forIndex(1001));
        assertEquals(Long.MIN_VALUE, new SimulationSeed(Long.MAX_VALUE).forIndex(1));
        assertThrows(IllegalArgumentException.class, () -> new SimulationSeed(0).forIndex(-1));
    }

    @Test
    void replayInReverseOrderPreservesEachDraw() {
        var seed = new SimulationSeed(2026);
        long[] draws = new long[3017];
        for (int i = 0; i < draws.length; i++) draws[i] = new SplittableRandom(seed.forIndex(i)).nextLong();
        for (int i = draws.length - 1; i >= 0; i--) {
            assertEquals(draws[i], new SplittableRandom(seed.forIndex(i)).nextLong());
        }
    }
}
