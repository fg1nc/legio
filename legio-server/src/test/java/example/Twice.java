package example;

import io.fginc.legio.batch.DurableBatch;

/** Loaded from the code frozen for a durable batch. */
public record Twice() implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) {
        return 2 * index;
    }
}
