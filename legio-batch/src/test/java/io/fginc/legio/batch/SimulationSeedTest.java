package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.SplittableRandom;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class SimulationSeedTest {
    /** Fixed values: another derivation would change the results of every existing simulation. */
    @Test
    void derivationIsPinned() {
        assertEquals(-2456901018657755889L, new SimulationSeed(2026).forIndex(0));
        assertEquals(3789484622874229346L, new SimulationSeed(2026).forIndex(1001));
        assertEquals(-4414066542010803805L, new SimulationSeed(Long.MAX_VALUE).forIndex(1));
        assertEquals(5864181357327296848L, new SimulationSeed(-1).forIndex(Long.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> new SimulationSeed(0).forIndex(-1));
    }

    /** A failure here means that this JDK draws other values: existing simulations would not replay on it. */
    @Test
    void drawsOfTheJdkArePinned() {
        var random = new SplittableRandom(new SimulationSeed(2026).forIndex(1001));
        assertEquals(-7475844963269846568L, random.nextLong());
        assertEquals(-1629861642, random.nextInt());
        assertEquals(-5, random.nextInt(-5, 6));
        assertEquals(227, random.nextLong(-500, 501));
        assertEquals(0.11502076608940281, random.nextDouble());
    }

    @Test
    void neighbouringSimulationsShareNoSeed() {
        var seen = new HashSet<Long>();
        for (long global = 1; global <= 10; global++) {
            var seed = new SimulationSeed(global);
            for (long i = 0; i < 10_000; i++) {
                assertTrue(seen.add(seed.forIndex(i)), "seed already used, global " + global + " index " + i);
            }
        }
    }

    /** Estimates of pi from neighbouring seeds must spread as independent ones do. */
    @Test
    void neighbouringSimulationsAreIndependent() {
        int draws = 10_000;
        double[] estimates = LongStream.range(0, 100)
                .mapToDouble(global -> {
                    var seed = new SimulationSeed(global);
                    long hits = LongStream.range(0, draws)
                            .filter(i -> {
                                var random = new SplittableRandom(seed.forIndex(i));
                                double x = random.nextDouble();
                                double y = random.nextDouble();
                                return x * x + y * y <= 1;
                            })
                            .count();
                    return 4.0 * hits / draws;
                })
                .toArray();
        double mean = LongStream.range(0, estimates.length)
                .mapToDouble(i -> estimates[(int) i])
                .average()
                .orElseThrow();
        double variance = 0;
        for (double estimate : estimates) variance += (estimate - mean) * (estimate - mean) / (estimates.length - 1);
        double expected = 16 * Math.PI / 4 * (1 - Math.PI / 4) / draws;
        assertEquals(1, Math.sqrt(variance / expected), 0.25, "spread over the one of independent draws");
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
