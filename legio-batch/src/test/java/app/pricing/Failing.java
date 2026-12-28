package app.pricing;

import io.fginc.legio.batch.DurableBatch;

/// Computes like `scenario`, then throws from index `from` to 255.
public record Failing(Scenario scenario, long from) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) throws Exception {
        long value = scenario.apply(index, sources);
        if (index >= from && index < 256) throw new IllegalArgumentException("No price for " + index);
        return value;
    }
}
