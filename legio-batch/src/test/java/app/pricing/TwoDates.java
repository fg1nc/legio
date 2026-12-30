package app.pricing;

import io.fginc.legio.batch.DurableBatch;

/// Compares one position in two snapshots, under the names given here.
public record TwoDates(String before, String after) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        return sources.<String, Position>map(after).get("p0").amount()
                - sources.<String, Position>map(before).get("p0").amount();
    }
}
