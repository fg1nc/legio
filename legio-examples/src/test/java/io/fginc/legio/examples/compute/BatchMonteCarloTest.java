package io.fginc.legio.examples.compute;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.batch.SimulationSeed;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class BatchMonteCarloTest {
    @Test
    @Timeout(90)
    void sameHitsAcrossClusterSizesAndPartialPages() throws Exception {
        var trial = new BatchMonteCarlo.Trial(new SimulationSeed(2026));
        int count = 3017;
        long reference = LongStream.range(0, count).filter(trial::apply).count();
        for (int members : new int[] {1, 3, 5}) {
            assertEquals(reference, BatchMonteCarlo.countHits(trial, count, members), "members=" + members);
        }
    }
}
