package app.pricing;

import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;

/// Adds up the published rows of another batch, without its failures.
public record Total(String map) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        long[] total = {0};
        sources.<Long, Batch.Result<Long>>map(map).forEach((key, row) -> {
            if (row instanceof Batch.Value<Long> value) total[0] += value.value();
        });
        return total[0];
    }
}
