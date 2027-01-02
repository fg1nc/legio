package sample;

import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.SimulationSeed;
import java.util.SplittableRandom;
import java.util.function.Supplier;
import java.util.stream.LongStream;

/** The parameters of the closing, given by name on the command line. */
public record Scenario(long seed, int steps) implements Supplier<DurableBatch.Function<Long>> {
    @Override
    public DurableBatch.Function<Long> get() {
        return new Shock(seed, steps);
    }

    /** The loss or gain of the portfolio after a random walk drawn from the seed and the scenario number. */
    static final class Shock implements DurableBatch.Function<Long> {
        private final long seed;
        private final int steps;
        /** Read once by each member, then kept for its next scenarios. */
        private transient volatile long[] amounts;

        Shock(long seed, int steps) {
            this.seed = seed;
            this.steps = steps;
        }

        @Override
        public Long apply(long index, DurableBatch.Sources sources) {
            if (amounts == null) {
                var read = LongStream.builder();
                sources.<String, String>map("positions").forEach((name, cents) -> read.add(Long.parseLong(cents)));
                amounts = read.build().toArray();
            }
            long shock = new SplittableRandom(new SimulationSeed(seed).forIndex(index))
                    .longs(steps, -5, 6)
                    .sum();
            return LongStream.of(amounts).map(amount -> amount * shock / 10_000).sum();
        }
    }
}
