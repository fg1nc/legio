package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Dataset;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

class SimulatedDatasetAggregationTest {
    private static final AtomicInteger READS = new AtomicInteger();

    @Test
    void retriesDoNotCountALostPartialTwice() {
        Seeds.runOne(1, UnaryOperator.identity(), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitWorkers(3, a, b, c);
            READS.set(0);
            var result = a.datasets()
                    .range(0, 240, 6)
                    .keyBy(n -> n % 3)
                    .aggregateByKey(
                            n -> {
                                READS.incrementAndGet();
                                return Dataset.Statistics.of(n);
                            },
                            Dataset.Statistics::merge)
                    .collectAsMapAsync();
            sim.await("input read", () -> READS.get() >= 240, Duration.ofMinutes(1));
            c.crash();
            var states = sim.result(result, Duration.ofMinutes(2));
            assertTrue(READS.get() > 240, "the crash should force a retry");
            assertEquals(3, states.size());
            for (long key = 0; key < 3; key++) {
                assertEquals(new Dataset.Statistics(80, 40 * (237 + 2 * key), key, key + 237), states.get(key));
            }
        });
    }
}
